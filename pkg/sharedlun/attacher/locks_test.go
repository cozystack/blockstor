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
