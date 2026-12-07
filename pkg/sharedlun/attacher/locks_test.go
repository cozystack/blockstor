// SPDX-License-Identifier: Apache-2.0

package attacher_test

import (
	"slices"
	"testing"
	"time"

	"github.com/go-logr/logr"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/sharedlun/attach"
	"github.com/cozystack/blockstor/pkg/sharedlun/attacher"
)

const (
	writeLocked   = crdv1alpha1.ResourceSharedHolderWriteLocked
	writeReleased = crdv1alpha1.ResourceSharedHolderWriteReleased
	unlocked      = crdv1alpha1.ResourceSharedHolderUnlocked
	noHolder      = crdv1alpha1.ResourceSharedHolderNone
	unknownHolder = crdv1alpha1.ResourceSharedHolderUnknown
	noLocks       = crdv1alpha1.ResourceSharedHolderNoLocks
)

// pair is a two-node qcow2 volume: self (A) the writer, serving, and
// other (B) standing by, each with its own attacher and data path.
type pair struct {
	e      *env
	fa, fb *fakeThin
	attB   *attacher.Attacher
}

func newPair(t *testing.T) *pair {
	t.Helper()

	e, fa := newThinEnv(t, crdv1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{self, other}, WriterNode: self})

	err := e.cli.Create(t.Context(), &crdv1alpha1.StoragePool{
		ObjectMeta: metav1.ObjectMeta{Name: "san." + other},
		Spec: crdv1alpha1.StoragePoolSpec{
			NodeName: other, PoolName: "san", ProviderKind: "SHARED_LVM", SharedSpaceID: "san-a",
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	fb := &fakeThin{e: e, node: other}
	p := &pair{e: e, fa: fa, fb: fb, attB: &attacher.Attacher{
		Node: other, Client: e.cli, Reader: e.cli, LVM: e.lvm, Devices: devices{}, Thin: fb, Log: logr.Discard(),
	}}

	fa.holder, fb.holder = writeLocked, noHolder
	p.syncA(t)
	p.syncB(t)

	if p.imageA(t) == nil || !fb.standby {
		t.Fatalf("start: A %+v, B standby %v", sharedOf(e.replica(t, self)), fb.standby)
	}

	return p
}

func (p *pair) syncA(t *testing.T) {
	t.Helper()

	if _, err := p.e.att.Sync(t.Context(), p.e.replica(t, self)); err != nil {
		t.Fatalf("sync A: %v", err)
	}
}

func (p *pair) syncB(t *testing.T) {
	t.Helper()

	if _, err := p.attB.Sync(t.Context(), p.e.replica(t, other)); err != nil {
		t.Fatalf("sync B: %v", err)
	}
}

func (p *pair) imageA(t *testing.T) *int64 {
	t.Helper()
	return sharedOf(p.e.replica(t, self)).ImageOpenEpoch
}

func (p *pair) imageB(t *testing.T) *int64 {
	t.Helper()
	return sharedOf(p.e.replica(t, other)).ImageOpenEpoch
}

// move is the controller's pass; it reports whether the writer moved.
func (p *pair) move(t *testing.T) bool {
	t.Helper()

	var vol crdv1alpha1.SharedVolume

	if err := p.e.cli.Get(t.Context(), client.ObjectKey{Name: volKey}, &vol); err != nil {
		t.Fatal(err)
	}

	reports := attach.Reports{}

	for _, node := range []string{self, other} {
		res := p.e.replica(t, node)
		rep := attach.Report{Node: node, Online: true, Present: true, NodeExists: true}

		if len(res.Status.Shared) > 0 {
			rep.Shared = &res.Status.Shared[0]
		}

		reports[node] = rep
	}

	change := attach.MoveWriter(&vol, reports)
	if !change.Changed {
		return false
	}

	vol.Spec.Attach = change.Attach

	if err := p.e.cli.Update(t.Context(), &vol); err != nil {
		t.Fatal(err)
	}

	return true
}

// QN8: a migration as X9 recorded it. The incoming target holds its
// device without a lock; the source drops its write lock at the
// inactivation and gives the image up before the switchover; the
// target takes the write lock, its first request waits and asks, and
// the image moves to it.
func TestMigrationFollowsTheLocks(t *testing.T) {
	t.Parallel()

	p := newPair(t)

	p.fb.holder = unlocked
	p.syncB(t)

	// The source's inactivation.
	p.fa.holder = writeReleased
	p.syncA(t)

	if p.imageA(t) != nil || !p.fa.standby || sharedOf(p.e.replica(t, self)).Holder != writeReleased {
		t.Fatalf("the source kept the image after its inactivation: %+v", sharedOf(p.e.replica(t, self)))
	}

	if p.move(t) {
		t.Fatal("the writer moved before the target asked")
	}

	// The switchover: the target locks, its first request waits.
	p.fb.holder, p.fb.waiting, p.fb.waitingSince = writeLocked, true, time.Now()
	p.syncB(t)

	if !p.move(t) {
		t.Fatal("the writer did not move to the target")
	}

	p.syncB(t)

	if open := p.imageB(t); open == nil || *open != 4 {
		t.Fatalf("the target has no image: %+v", sharedOf(p.e.replica(t, other)))
	}
}

// X9, F2/F3: a probe that waits on the target before the switchover
// asks for nothing: the source keeps the image and the writer does not
// move.
func TestProbeOnTheTargetTakesNothing(t *testing.T) {
	t.Parallel()

	p := newPair(t)

	p.fb.holder, p.fb.waiting, p.fb.waitingSince = unlocked, true, time.Now()
	p.syncB(t)

	if rep := sharedOf(p.e.replica(t, other)); !rep.Waiting || rep.Holder != unlocked {
		t.Fatalf("B's report %+v", rep)
	}

	p.syncA(t)

	if p.imageA(t) == nil || p.fa.standby {
		t.Fatal("a probe on the target took the image from the running guest")
	}

	if p.move(t) {
		t.Fatal("the writer moved for a probe")
	}
}

// A migration that fails after the source's inactivation: the source
// QEMU takes its write lock again and the image comes back to it, so
// the volume is never left without a writer that serves.
func TestCancelledMigrationTakesTheImageBack(t *testing.T) {
	t.Parallel()

	p := newPair(t)

	p.fb.holder = unlocked
	p.fa.holder = writeReleased
	p.syncA(t)

	if p.imageA(t) != nil {
		t.Fatal("the source kept the image")
	}

	before := len(p.fa.events)

	p.fa.holder = writeLocked
	p.syncA(t)

	if open := p.imageA(t); open == nil || *open != 3 || p.fa.standby ||
		!slices.Contains(p.fa.events[before:], "attach") {
		t.Fatalf("the source did not take the image back: %+v, events %v", sharedOf(p.e.replica(t, self)), p.fa.events)
	}
}

// The source QEMU killed after its inactivation, the target never
// activates: the image stays released and the next opener takes it,
// on either node.
func TestSourceKilledAfterInactivation(t *testing.T) {
	t.Parallel()

	for _, next := range []string{self, other} {
		t.Run("next opener on "+next, func(t *testing.T) {
			t.Parallel()

			p := newPair(t)

			p.fb.holder = unlocked
			p.fa.holder = writeReleased
			p.syncA(t)

			p.fa.holder, p.fb.holder = noHolder, noHolder
			p.syncA(t)
			p.syncB(t)

			if p.imageA(t) != nil || p.imageB(t) != nil || p.move(t) {
				t.Fatalf("the released image was taken with nobody asking: A %+v, B %+v",
					sharedOf(p.e.replica(t, self)), sharedOf(p.e.replica(t, other)))
			}

			if next == self {
				// A new QEMU on the source node locks at its open.
				p.fa.holder = writeLocked
				p.syncA(t)

				if p.imageA(t) == nil {
					t.Fatal("the next opener on A did not get the image")
				}

				return
			}

			// A new QEMU on B locks at its open and its first request
			// waits.
			p.fb.holder, p.fb.waiting, p.fb.waitingSince = writeLocked, true, time.Now()
			p.syncB(t)

			if !p.move(t) {
				t.Fatal("the writer did not move to the next opener")
			}

			p.syncB(t)

			if p.imageB(t) == nil {
				t.Fatal("the next opener on B did not get the image")
			}
		})
	}
}

// The bound on a request that waits without asking: it is failed after
// DrainAfter, unless the target holds the write lock or the source is
// inside the switchover.
func TestStuckProbeIsDrained(t *testing.T) {
	t.Parallel()

	now := time.Now()

	for _, tc := range []struct {
		name         string
		holder       crdv1alpha1.ResourceSharedHolder
		writerHolder crdv1alpha1.ResourceSharedHolder
		waited       time.Duration
		drained      bool
	}{
		{"a probe for longer than the bound", unlocked, writeLocked, 31 * time.Second, true},
		{"a probe within the bound", unlocked, writeLocked, 10 * time.Second, false},
		{"inside the switchover", unlocked, writeReleased, time.Minute, false},
		{"the target locked", writeLocked, writeLocked, time.Minute, false},
		{"M2: the probe's locks cannot be read", unknownHolder, writeLocked, time.Minute, true},
		{"M2: the writer's locks cannot be read", unlocked, unknownHolder, time.Minute, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			p := newPair(t)
			p.attB.Now = func() time.Time { return now }

			p.fa.holder = tc.writerHolder
			if tc.writerHolder == writeReleased {
				p.syncA(t)
			}

			// A's report carries its holder state.
			p.syncA(t)

			p.fb.holder, p.fb.waiting, p.fb.waitingSince = tc.holder, true, now.Add(-tc.waited)
			p.syncB(t)

			if got := p.fb.refused > 0; got != tc.drained {
				t.Fatalf("drained %v, want %v", got, tc.drained)
			}

			if rep := sharedOf(p.e.replica(t, other)); rep.Waiting == tc.drained {
				t.Fatalf("B's report %+v after drained=%v", rep, tc.drained)
			}
		})
	}
}

// inc1: the target's requests wait before its QEMU takes the write
// lock, after the source gave the image up at its inactivation. They
// ask for the image and get it, also when the source's pod restarted
// and lost the source's lock history, and they are never failed while
// the writer stands by with the image closed.
func TestTargetThatWaitsBeforeItsLock(t *testing.T) {
	t.Parallel()

	now := time.Now()

	for _, tc := range []struct {
		name         string
		holder       crdv1alpha1.ResourceSharedHolder
		writerHolder crdv1alpha1.ResourceSharedHolder
		waited       time.Duration
	}{
		{"right after the inactivation", unlocked, writeReleased, 0},
		{"after a restart of the source's pod", noLocks, unlocked, 17 * time.Minute},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			p := newPair(t)
			p.attB.Now = func() time.Time { return now }

			p.fb.holder = unlocked
			p.syncB(t)

			// The source's inactivation gives the image up.
			p.fa.holder = writeReleased
			p.syncA(t)

			if p.imageA(t) != nil {
				t.Fatal("the source kept the image after its inactivation")
			}

			p.fa.holder = tc.writerHolder
			p.syncA(t)

			p.fb.holder, p.fb.waiting, p.fb.waitingSince = tc.holder, true, now.Add(-tc.waited)
			p.syncB(t)

			if p.fb.refused > 0 {
				t.Fatal("the target's requests were failed while the source stood by with the image closed")
			}

			if !p.move(t) {
				t.Fatal("the writer did not move to the target that waits")
			}

			p.syncB(t)

			if open := p.imageB(t); open == nil || *open != 4 {
				t.Fatalf("the target has no image: %+v", sharedOf(p.e.replica(t, other)))
			}
		})
	}
}

// m2: the pod keeps the device armed when a holder has the write lock
// by the time the refuse runs; the requests stay reported as waiting.
func TestRefuseKeptArmed(t *testing.T) {
	t.Parallel()

	now := time.Now()
	p := newPair(t)
	p.attB.Now = func() time.Time { return now }
	p.fb.keptArmed = true
	p.fb.holder, p.fb.waiting, p.fb.waitingSince = unlocked, true, now.Add(-time.Minute)
	p.syncB(t)

	if !slices.Contains(p.fb.events, "refuse") || p.fb.refused != 0 {
		t.Fatalf("events %v", p.fb.events)
	}

	if rep := sharedOf(p.e.replica(t, other)); !rep.Waiting {
		t.Fatalf("B's report %+v", rep)
	}
}

// m5: a writer that gave the image up is served again only through the
// intent and the direct read, even when its pod lost the standby record
// and says the device is not standing by.
func TestRetakeAfterALostRecordChecks(t *testing.T) {
	t.Parallel()

	p := newPair(t)

	p.fb.holder = unlocked
	p.fa.holder = writeReleased
	p.syncA(t)

	if p.imageA(t) != nil {
		t.Fatal("the source kept the image")
	}

	// B holds the image by now; A's pod lost its record; A's QEMU locks.
	p.e.setReport(t, other, crdv1alpha1.ResourceSharedStatus{
		ObservedEpoch: 3, State: crdv1alpha1.ResourceSharedStateActive, ImageOpenEpoch: opened(3),
	})

	before := len(p.fa.events)
	p.fa.standby, p.fa.holder = false, writeLocked
	p.syncA(t)

	if slices.Contains(p.fa.events[before:], "attach") || p.imageA(t) != nil {
		t.Fatalf("served without the check while B has the image: %v, %+v", p.fa.events[before:],
			sharedOf(p.e.replica(t, self)))
	}
}

// The retake/move race: A, which gave the image up, retakes it (a
// cancelled migration) and writes its intent, while the controller moves
// the writer to B on reports read before that intent. B is refused by
// NobodyElse on A's intent, at an older epoch; A, no longer the writer,
// steps down; then B takes the image. Two nodes never have it open.
func TestRetakeAndMoveRace(t *testing.T) {
	t.Parallel()

	p := newPair(t)

	p.fb.holder = unlocked
	p.fa.holder = writeReleased
	p.syncA(t)

	// The controller reads the reports now: A gave up, B asks.
	p.fb.holder, p.fb.waiting, p.fb.waitingSince = writeLocked, true, time.Now()
	p.syncB(t)

	var vol crdv1alpha1.SharedVolume

	if err := p.e.cli.Get(t.Context(), client.ObjectKey{Name: volKey}, &vol); err != nil {
		t.Fatal(err)
	}

	stale := attach.Reports{}

	for _, node := range []string{self, other} {
		res := p.e.replica(t, node)
		stale[node] = attach.Report{
			Node: node, Online: true, Present: true, NodeExists: true, Shared: &res.Status.Shared[0],
		}
	}

	// A's QEMU locks again and A writes its intent, as activate does.
	p.e.setReport(t, self, crdv1alpha1.ResourceSharedStatus{
		ObservedEpoch: 3, State: crdv1alpha1.ResourceSharedStateActivating, ImageOpenEpoch: opened(3),
	})

	// The move, on the stale reports.
	change := attach.MoveWriter(&vol, stale)
	if !change.Changed {
		t.Fatal("no move on the stale reports")
	}

	vol.Spec.Attach = change.Attach

	if err := p.e.cli.Update(t.Context(), &vol); err != nil {
		t.Fatal(err)
	}

	p.syncB(t)

	if p.imageB(t) != nil || slices.Contains(p.fb.events, "attach") {
		t.Fatalf("B took the image while A's intent stands: %+v", sharedOf(p.e.replica(t, other)))
	}

	// A, no longer the writer, steps down; then B takes the image.
	p.fa.standby = true
	p.syncA(t)

	if p.imageA(t) != nil {
		t.Fatalf("A kept the image as a non-writer: %+v", sharedOf(p.e.replica(t, self)))
	}

	p.syncB(t)

	if open := p.imageB(t); open == nil || *open != 4 {
		t.Fatalf("B has no image: %+v", sharedOf(p.e.replica(t, other)))
	}
}

// Nodes whose qsd pods cannot see the holders at all report no holder
// state: a migration still hands the image over, as before QN8, on the
// target's waiting request, and nothing bounds that wait.
func TestLocksNotVisibleFallBack(t *testing.T) {
	t.Parallel()

	now := time.Now()
	p := newPair(t)
	p.attB.Now = func() time.Time { return now }

	p.fa.holder, p.fb.holder = "", ""
	p.syncA(t)

	p.fb.waiting, p.fb.waitingSince = true, now.Add(-time.Minute)
	p.syncB(t)

	if p.fb.refused != 0 {
		t.Fatal("a wait was bounded on nodes that cannot see the locks")
	}

	p.syncA(t)

	if p.imageA(t) != nil || !p.move(t) {
		t.Fatalf("the writer kept the image: %+v", sharedOf(p.e.replica(t, self)))
	}

	p.syncB(t)

	if p.imageB(t) == nil {
		t.Fatal("the target did not get the image")
	}
}

// unpublish is the controller's write for an unmake-available of node:
// it leaves nodes for releasing at the next epoch.
func (p *pair) unpublish(t *testing.T, node string) {
	t.Helper()

	var vol crdv1alpha1.SharedVolume

	if err := p.e.cli.Get(t.Context(), client.ObjectKey{Name: volKey}, &vol); err != nil {
		t.Fatal(err)
	}

	change, err := attach.UnmakeAvailable(&vol, node, nil)
	if err != nil || !change.Changed {
		t.Fatalf("unmake available %s: %+v %v", node, change, err)
	}

	vol.Spec.Attach = change.Attach

	if err := p.e.cli.Update(t.Context(), &vol); err != nil {
		t.Fatal(err)
	}
}

// The stand's hang: the source gave the image up at its inactivation,
// a request that is not the guest's still waits on its armed device,
// and the source is unpublished while that request's opener holds the
// device. A node in releasing never gets the image back, so the request
// is failed at once instead of keeping the device, the release and the
// target waiting for ever; the source reports Deactivating, never the
// image open, and releases once the opener has closed the device. A
// holder with QEMU's write lock keeps the device armed, and the wait
// stays reported.
func TestReleasedSourceFailsWhatWaitsOnItsDevice(t *testing.T) {
	t.Parallel()

	for _, locked := range []bool{false, true} {
		t.Run(map[bool]string{false: "a stray request", true: "a holder with the write lock"}[locked], func(t *testing.T) {
			t.Parallel()

			p := newPair(t)

			p.fb.holder = unlocked
			p.syncB(t)

			p.fa.holder = writeReleased
			p.syncA(t)

			if p.imageA(t) != nil || !p.fa.standby {
				t.Fatalf("the source kept the image: %+v", sharedOf(p.e.replica(t, self)))
			}

			p.fa.holder, p.fa.waiting, p.fa.waitingSince = unlocked, true, time.Now()
			p.fa.keptArmed = locked
			p.fa.dev.Open = true
			before := len(p.fa.events)

			p.unpublish(t, self)
			p.syncA(t)

			rep := sharedOf(p.e.replica(t, self))
			if rep.ImageOpenEpoch != nil || rep.State != crdv1alpha1.ResourceSharedStateDeactivating ||
				rep.ReleasedEpoch >= rep.ObservedEpoch {
				t.Fatalf("A's report while it lets go %+v", rep)
			}

			if !slices.Contains(p.fa.events, "refuse") {
				t.Fatalf("nothing failed what waits on A: %v", p.fa.events)
			}

			if slices.Contains(p.fa.events[before:], "attach") {
				t.Fatalf("A took the image while it lets go: %v", p.fa.events)
			}

			if locked {
				if p.fa.refused != 0 || !rep.Waiting {
					t.Fatalf("a device held with the write lock was refused: %+v, %v", rep, p.fa.events)
				}

				return
			}

			if p.fa.refused != 1 || rep.Waiting {
				t.Fatalf("refused %d, report %+v", p.fa.refused, rep)
			}

			// The opener gets an error and closes the device.
			p.fa.dev.Open = false
			p.syncA(t)

			if rep := sharedOf(p.e.replica(t, self)); rep.ReleasedEpoch != rep.ObservedEpoch ||
				!slices.Contains(p.fa.events, "detach") {
				t.Fatalf("A did not release: %+v, %v", rep, p.fa.events)
			}
		})
	}
}
