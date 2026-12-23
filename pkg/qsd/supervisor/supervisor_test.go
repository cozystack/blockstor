// SPDX-License-Identifier: Apache-2.0

package supervisor_test

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/cozystack/blockstor/pkg/qsd/daemon"
	"github.com/cozystack/blockstor/pkg/qsd/permit"
	"github.com/cozystack/blockstor/pkg/qsd/supervisor"
)

const (
	name   = "bsq-pvc-1_00000"
	dmName = "bs-pvc-1_00000"
	image  = "/dev/san_a/pvc-1_00000"
	vsize  = 100 * gib
)

type rig struct {
	t    *testing.T
	w    *world
	root string
	perm permit.Dir
	sup  *supervisor.Supervisor
	stop context.CancelFunc
	spec supervisor.VolumeSpec
	// armAtStart is the fallback of 9.2 for the next boot.
	armAtStart bool
	// holderScan and holderPoll override the holder watch's periods,
	// lockless its LocklessAfter.
	holderScan, holderPoll, lockless time.Duration
	// clock is the time of the arming rule and the holder watch; the
	// waits of the test step it.
	clock *fakeClock
	// dmTimeout is the supervisor's DMTimeout.
	dmTimeout time.Duration
	// daemonStall and qmpTimeout override the supervisor's.
	daemonStall, qmpTimeout time.Duration
	// retry overrides the retry period of the actors.
	retry time.Duration
	// cutHold is the supervisor's CutHold.
	cutHold time.Duration
	// handoverWait is the HandoverWait of the pods of bootPod.
	handoverWait time.Duration
	// log, when set, is the supervisor's Log.
	log *slog.Logger
}

func newRig(t *testing.T) *rig {
	t.Helper()

	r := &rig{t: t, w: newWorld(), root: t.TempDir(), clock: newFakeClock(t)}
	r.perm = permit.In(r.root)
	r.w.lvBytes[image] = 4 * gib
	r.spec = supervisor.VolumeSpec{
		Spec:   daemon.Spec{Name: name, Image: image, Size: vsize},
		DMName: dmName,
		Policy: supervisor.DefaultPolicy(101*gib, extent),
	}
	r.boot()

	return r
}

// boot starts a supervisor on the rig's state directory, as a new pod
// does.
func (r *rig) boot() {
	r.t.Helper()

	ctx, stop := context.WithCancel(context.Background())
	r.stop = stop

	sup := &supervisor.Supervisor{
		Store: supervisor.Store{Root: r.root}, Permits: r.perm,
		Daemons: r.w, Host: r.w, DM: r.w,
		Layout: daemon.Layout{Root: "/run/blockstor/qsd"},
		Retry:  5 * time.Millisecond, Poll: time.Hour, FastPoll: time.Hour,
		ArmPoll: 2 * time.Millisecond, ArmAfter: 30 * time.Millisecond, DisarmAfter: 30 * time.Millisecond,
		ArmAtStart: r.armAtStart,
		Locks:      r.w, HolderPoll: 2 * time.Millisecond, HolderScan: r.holderScan,
		LocklessAfter: 100 * time.Millisecond, HolderConfirm: 10 * time.Millisecond,
		Clock: r.clock, DMTimeout: r.dmTimeout, Log: r.log,
		DaemonStall: r.daemonStall, QMPTimeout: r.qmpTimeout,
	}
	if sup.HolderScan == 0 {
		sup.HolderScan = 10 * time.Millisecond
	}

	if r.holderPoll != 0 {
		sup.HolderPoll = r.holderPoll
	}

	if r.lockless != 0 {
		sup.LocklessAfter = r.lockless
	}

	if r.retry != 0 {
		sup.Retry = r.retry
	}

	sup.CutHold, sup.CutPoll = r.cutHold, tick
	r.sup = sup

	// The actors are gone before the state directory is removed.
	r.t.Cleanup(func() {
		stop()
		sup.Shutdown(context.Background())
	})

	if err := r.sup.Start(ctx); err != nil {
		r.t.Fatal(err)
	}
}

func (r *rig) grant() {
	r.t.Helper()

	if err := r.perm.Grant(name); err != nil {
		r.t.Fatal(err)
	}
}

func (r *rig) revoke() {
	r.t.Helper()

	if err := r.perm.Revoke(name); err != nil {
		r.t.Fatal(err)
	}
}

func (r *rig) status() supervisor.Status {
	r.t.Helper()

	for _, st := range r.sup.Statuses(context.Background()) {
		if st.Name == name {
			return st
		}
	}

	return supervisor.Status{Name: "<gone>"}
}

// eventually waits for cond, stepping the test's clock: the rules that
// count time see it pass only here, one tick per check. The wall-clock
// bound is for a test that is stuck, not slow.
func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()

	deadline := time.Now().Add(30 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}

		step(t)
		time.Sleep(time.Millisecond)
	}
}

// advance moves the rig's clock by d, tick by tick, each handled.
func (r *rig) advance(d time.Duration) {
	r.t.Helper()
	r.clock.advance(r.t, d)
}

// never checks that cond stays false for a while.
func never(t *testing.T, what string, cond func() bool) {
	t.Helper()

	for range 50 {
		if cond() {
			t.Fatalf("%s happened", what)
		}

		step(t)
		time.Sleep(2 * time.Millisecond)
	}

	if cond() {
		t.Fatalf("%s happened", what)
	}
}

func TestPutServesTheConsumerDevice(t *testing.T) {
	r := newRig(t)
	r.grant()

	path, err := r.sup.Put(context.Background(), &r.spec)
	if err != nil {
		t.Fatal(err)
	}

	if path != "/dev/mapper/"+dmName {
		t.Fatalf("path = %q", path)
	}

	if got := r.w.attachedKinds(); !slices.Equal(got, []daemon.Kind{daemon.KindImage}) {
		t.Fatalf("attached = %v", got)
	}

	// The request limit comes before the device that inherits it: 4
	// queues of 256 within three quarters of 1 GiB is 768 KiB.
	calls := strings.Join(r.w.callLog(), "|")
	if !strings.Contains(calls, "max_sectors_kb 768|dm create 0 209715200 linear 252:0 0") {
		t.Fatalf("calls = %s", calls)
	}

	st := r.status()
	if !st.Running || st.DevicePath != path || st.Kind != supervisor.KindImage || !st.Permit {
		t.Fatalf("status = %+v", st)
	}

	// A repeated PUT changes nothing.
	if _, err := r.sup.Put(context.Background(), &r.spec); err != nil {
		t.Fatal(err)
	}

	if len(r.w.attachedKinds()) != 1 {
		t.Fatal("a repeated PUT started a second daemon")
	}
}

func TestNoPermitNoImage(t *testing.T) {
	r := newRig(t)

	if _, err := r.sup.Put(context.Background(), &r.spec); !errors.Is(err, supervisor.ErrNoPermit) {
		t.Fatalf("err = %v", err)
	}

	never(t, "a start without a permit", func() bool { return len(r.w.attachedKinds()) > 0 })

	if st := r.status(); st.Blocked != "NoPermit" || st.Running {
		t.Fatalf("status = %+v", st)
	}

	// The permit appears: the next retry starts the daemon.
	r.grant()
	eventually(t, "the start", func() bool { return r.status().Running })
}

func TestRestartOnExitOnlyWithPermit(t *testing.T) {
	r := newRig(t)
	r.grant()

	if _, err := r.sup.Put(context.Background(), &r.spec); err != nil {
		t.Fatal(err)
	}

	// Crash with the permit: restarted under the same name, and the
	// device is not created twice.
	time.Sleep(10 * time.Millisecond)
	r.w.lastHandle().die()
	eventually(t, "the restart", func() bool { return len(r.w.attachedKinds()) == 2 && r.status().Running })

	if strings.Count(strings.Join(r.w.callLog(), "|"), "dm create") != 1 {
		t.Fatalf("calls = %v", r.w.callLog())
	}

	// Crash after the permit was removed: no image daemon comes back;
	// a drain daemon answers what was in flight with EIO, since nothing
	// may write and a request nobody answers would hang a later removal
	// of the device (Q19).
	r.revoke()
	time.Sleep(10 * time.Millisecond)
	r.w.lastHandle().die()
	eventually(t, "the drain daemon", func() bool {
		return slices.Equal(r.w.attachedKinds(), []daemon.Kind{daemon.KindImage, daemon.KindImage, daemon.KindDrain})
	})
	never(t, "an image daemon without a permit, or a second drain", func() bool { return len(r.w.attachedKinds()) > 3 })

	if st := r.status(); st.Blocked != "NoPermit" || st.Kind != supervisor.KindImage || !st.Running {
		t.Fatalf("status = %+v", st)
	}

	// The permit is back: the drain daemon goes and the image daemon
	// serves the device again.
	r.grant()
	eventually(t, "the image served again", func() bool {
		kinds := r.w.attachedKinds()

		return len(kinds) == 4 && kinds[3] == daemon.KindImage && r.status().Blocked == ""
	})

	if !strings.Contains(strings.Join(r.w.callLog(), "|"), "attach drain|quit drain|attach image") {
		t.Fatalf("calls = %v", r.w.callLog())
	}
}

func TestRestartFromTheRecordedSet(t *testing.T) {
	r := newRig(t)
	r.grant()

	if _, err := r.sup.Put(context.Background(), &r.spec); err != nil {
		t.Fatal(err)
	}

	// SIGTERM: every daemon quits, nothing is torn down.
	r.sup.Shutdown(context.Background())
	r.stop()

	if got := strings.Join(r.w.callLog(), "|"); !strings.HasSuffix(got, "quit image") ||
		strings.Contains(got, "dm remove") {
		t.Fatalf("calls = %s", got)
	}

	// A new pod, permit still there: the daemon is started again.
	r.boot()
	eventually(t, "the start from the recorded set", func() bool { return len(r.w.attachedKinds()) == 2 })

	// A new pod after the permit was removed: nothing is started.
	r.sup.Shutdown(context.Background())
	r.stop()
	r.revoke()
	r.boot()
	never(t, "a start from the recorded set without a permit", func() bool { return len(r.w.attachedKinds()) > 2 })
}

func TestShutdownQuitsInParallel(t *testing.T) {
	r := newRig(t)
	r.grant()

	other := r.spec
	other.Name, other.DMName = "bsq-other", "bs-other"

	if err := r.perm.Grant(other.Name); err != nil {
		t.Fatal(err)
	}

	for _, spec := range []*supervisor.VolumeSpec{&r.spec, &other} {
		if _, err := r.sup.Put(context.Background(), spec); err != nil {
			t.Fatal(err)
		}
	}

	gate := make(chan struct{})
	r.w.mu.Lock()
	r.w.quitGate = gate
	r.w.mu.Unlock()

	done := make(chan struct{})

	go func() {
		r.sup.Shutdown(context.Background())
		close(done)
	}()

	// Both quits are under way before either finishes.
	eventually(t, "two quits at once", func() bool {
		r.w.mu.Lock()
		defer r.w.mu.Unlock()

		return len(r.w.quit) == 2
	})
	close(gate)
	<-done
}

func TestNoStartOnWaitingRequestsWithoutRoom(t *testing.T) {
	r := newRig(t)
	r.grant()

	// A device whose daemon died with requests waiting below it, on an
	// LV whose free space above the allocation is under the second
	// mark.
	r.w.vduse[name] = true
	r.w.disks[name] = "/dev/vdz"
	r.w.inflight["/dev/vdz"] = 3
	r.spec.Allocated = 3*gib + 512*mib

	if _, err := r.sup.Put(context.Background(), &r.spec); !errors.Is(err, supervisor.ErrNoRoom) {
		t.Fatalf("err = %v", err)
	}

	never(t, "a start without room", func() bool { return len(r.w.attachedKinds()) > 0 })

	st := r.status()
	if st.Blocked != "WaitingForSpace" || st.Requested <= 4*gib {
		t.Fatalf("status = %+v", st)
	}

	// The LV grew: the daemon starts.
	r.w.set(r.w.lvBytes, image, st.Requested)
	eventually(t, "the start after growth", func() bool { return r.status().Running })
}

func TestStartWithoutWaitingRequestsIgnoresRoom(t *testing.T) {
	r := newRig(t)
	r.grant()
	r.spec.Allocated = 3*gib + 512*mib

	if _, err := r.sup.Put(context.Background(), &r.spec); err != nil {
		t.Fatal(err)
	}
}

func TestKillGoesThroughADrainDaemon(t *testing.T) {
	r := newRig(t)
	r.grant()

	if _, err := r.sup.Put(context.Background(), &r.spec); err != nil {
		t.Fatal(err)
	}

	r.w.setOpen(dmName, 1)

	// The kind change is on disk before the signal.
	var recorded bool

	r.w.onKill = func(string) {
		recs, _ := supervisor.Store{Root: r.root}.Load()
		recorded = len(recs) == 1 && recs[0].Teardown
	}

	r.revoke()

	if err := r.sup.Kill(context.Background(), name); err != nil {
		t.Fatal(err)
	}

	if !recorded {
		t.Fatal("killed before the teardown was recorded")
	}

	calls := strings.Join(r.w.callLog(), "|")
	if !strings.Contains(calls, "kill image|attach drain|dm error") || strings.Contains(calls, "quit image") {
		t.Fatalf("calls = %s", calls)
	}

	if st := r.status(); st.Kind != supervisor.KindTeardown || !strings.HasSuffix(r.w.dm(dmName).table, "error") {
		t.Fatalf("status = %+v, dm = %+v", st, r.w.dm(dmName))
	}

	// A PUT for it is refused while it is torn down.
	r.grant()

	if _, err := r.sup.Put(context.Background(), &r.spec); !errors.Is(err, supervisor.ErrTearingDown) {
		t.Fatalf("put during teardown: %v", err)
	}

	// The consumer closes: the device goes, then the drain daemon.
	r.w.setOpen(dmName, 0)
	eventually(t, "the teardown", func() bool { return r.status().Name == "<gone>" })

	calls = strings.Join(r.w.callLog(), "|")
	if !strings.HasSuffix(calls, "dm remove|detach drain") {
		t.Fatalf("calls = %s", calls)
	}

	if slices.Contains(r.w.attachedKinds()[1:], daemon.KindImage) {
		t.Fatal("an image daemon was started after the kill")
	}

	if recs, _ := (supervisor.Store{Root: r.root}).Load(); len(recs) != 0 {
		t.Fatalf("left in the store: %+v", recs)
	}
}

func TestTeardownSurvivesARestart(t *testing.T) {
	r := newRig(t)
	r.grant()

	if _, err := r.sup.Put(context.Background(), &r.spec); err != nil {
		t.Fatal(err)
	}

	r.w.setOpen(dmName, 1)

	if err := r.sup.Kill(context.Background(), name); err != nil {
		t.Fatal(err)
	}

	// The pod is replaced while the consumer still holds the device.
	// The permit is still there, and still the image is not reopened.
	r.sup.Shutdown(context.Background())
	r.stop()
	r.boot()

	eventually(t, "the drain daemon after the restart", func() bool {
		kinds := r.w.attachedKinds()

		return kinds[len(kinds)-1] == daemon.KindDrain && len(kinds) == 3
	})

	if slices.Contains(r.w.attachedKinds()[1:], daemon.KindImage) {
		t.Fatalf("attached = %v", r.w.attachedKinds())
	}

	r.w.setOpen(dmName, 0)
	eventually(t, "the teardown", func() bool { return r.status().Name == "<gone>" })
}

func TestStopInOrder(t *testing.T) {
	r := newRig(t)
	r.grant()

	if _, err := r.sup.Put(context.Background(), &r.spec); err != nil {
		t.Fatal(err)
	}

	r.w.setOpen(dmName, 1)

	if err := r.sup.Stop(context.Background(), name); !errors.Is(err, supervisor.ErrInUse) {
		t.Fatalf("stop of an open device: %v", err)
	}

	r.w.setOpen(dmName, 0)
	r.revoke()

	if err := r.sup.Stop(context.Background(), name); err != nil {
		t.Fatal(err)
	}

	// The image daemon quits first and the device is removed behind a
	// drain daemon (X8).
	if calls := strings.Join(r.w.callLog(), "|"); !strings.HasSuffix(calls, "dm remove|quit image|attach drain|detach drain") {
		t.Fatalf("calls = %s", calls)
	}

	if r.status().Name != "<gone>" {
		t.Fatal("still listed")
	}

	if err := r.sup.Stop(context.Background(), name); err != nil {
		t.Fatalf("a second stop: %v", err)
	}
}

func TestStopOfADeadDaemonDrains(t *testing.T) {
	r := newRig(t)
	r.grant()

	if _, err := r.sup.Put(context.Background(), &r.spec); err != nil {
		t.Fatal(err)
	}

	r.revoke()
	time.Sleep(10 * time.Millisecond)
	r.w.lastHandle().die()

	// Without the permit the dead daemon's device gets a drain daemon
	// at once, and the stop removes the device behind it.
	eventually(t, "the drain daemon", func() bool {
		return strings.HasSuffix(strings.Join(r.w.callLog(), "|"), "attach drain")
	})

	if err := r.sup.Stop(context.Background(), name); err != nil {
		t.Fatal(err)
	}

	if calls := strings.Join(r.w.callLog(), "|"); !strings.HasSuffix(calls, "attach drain|dm remove|detach drain") {
		t.Fatalf("calls = %s", calls)
	}
}

func TestResizeByPut(t *testing.T) {
	r := newRig(t)
	r.grant()

	if _, err := r.sup.Put(context.Background(), &r.spec); err != nil {
		t.Fatal(err)
	}

	bigger := r.spec
	bigger.Size = 200 * gib
	bigger.Policy.MaxPhysical = 202 * gib

	if _, err := r.sup.Put(context.Background(), &bigger); err != nil {
		t.Fatal(err)
	}

	calls := strings.Join(r.w.callLog(), "|")
	if !strings.Contains(calls, "block_resize 214748364800|dm reload 0 419430400 linear 252:0 0|dm resume") {
		t.Fatalf("calls = %s", calls)
	}

	smaller := r.spec

	if _, err := r.sup.Put(context.Background(), &smaller); !errors.Is(err, supervisor.ErrShrink) {
		t.Fatalf("shrink: %v", err)
	}
}

func TestRecordedSuspendIsApplied(t *testing.T) {
	r := newRig(t)
	r.grant()

	// The watch state says the device was held for growth; a device
	// left from before exists and is not suspended.
	store := supervisor.Store{Root: r.root}
	if err := store.SaveWatch(name, &supervisor.WatchState{Highest: 3*gib + mib, Suspended: true, LVSize: 4 * gib}); err != nil {
		t.Fatal(err)
	}

	r.w.dms[dmName] = &fakeDM{table: "0 209715200 linear 252:0 0"}

	if _, err := r.sup.Put(context.Background(), &r.spec); err != nil {
		t.Fatal(err)
	}

	if !r.w.dm(dmName).suspended {
		t.Fatal("the recorded suspend was not applied")
	}
}

func TestValidateRefusesASpecItCannotKeepSafe(t *testing.T) {
	r := newRig(t)
	layout := daemon.Layout{Root: "/run/blockstor/qsd"}

	if err := r.spec.Validate(layout); err != nil {
		t.Fatal(err)
	}

	// 64 queues of 1024 pages are 256 MiB in flight, more than three
	// quarters of a 256 MiB second mark.
	deep := r.spec
	deep.Queues, deep.QueueSize = 64, 1024
	deep.Policy.SuspendBelow, deep.Policy.ExtendBelow = 256*mib, 512*mib

	if err := deep.Validate(layout); !errors.Is(err, supervisor.ErrBadPolicy) {
		t.Fatalf("err = %v", err)
	}

	drain := r.spec
	drain.Kind = daemon.KindDrain

	if err := drain.Validate(layout); !errors.Is(err, daemon.ErrInvalidSpec) {
		t.Fatalf("drain asked for: %v", err)
	}

	noDM := r.spec
	noDM.DMName = ""

	if err := noDM.Validate(layout); !errors.Is(err, daemon.ErrInvalidSpec) {
		t.Fatalf("no dm name: %v", err)
	}
}

// keep sync imported for the fakes' users.
var _ sync.Locker = (*sync.Mutex)(nil)

// stallRig is a rig whose daemons are killed after 60 ms without an
// answer to their watcher, each QMP call bounded at 10 ms, and the log
// it writes.
func stallRig(t *testing.T) (*rig, *syncBuffer) {
	t.Helper()

	var logged syncBuffer

	r := newRig(t)
	r.daemonStall, r.qmpTimeout = 60*time.Millisecond, 10*time.Millisecond
	r.log = slog.New(slog.NewTextHandler(&logged, nil))
	r.stop()
	r.sup.Shutdown(context.Background())
	r.boot()
	r.grant()

	return r, &logged
}

// QN6: a daemon that leaves its watcher without an answer, a frozen one,
// is killed alone once DaemonStall passed, and the volume takes the
// usual exit path: a new image daemon while the permit exists. The
// liveness probe holds throughout, and no other volume is touched.
func TestAStalledDaemonIsKilledAlone(t *testing.T) {
	r, logged := stallRig(t)

	other := r.spec
	other.Name, other.DMName = "bsq-other", "bs-other"

	if err := r.perm.Grant(other.Name); err != nil {
		t.Fatal(err)
	}

	r.w.mu.Lock()
	r.w.qmpGates = map[string]chan struct{}{name: make(chan struct{})}
	r.w.mu.Unlock()

	for _, spec := range []*supervisor.VolumeSpec{&r.spec, &other} {
		if _, err := r.sup.Put(context.Background(), spec); err != nil {
			t.Fatal(err)
		}
	}

	killedOf := func(n string) int {
		r.w.mu.Lock()
		defer r.w.mu.Unlock()

		return len(slices.DeleteFunc(slices.Clone(r.w.killed), func(k string) bool { return k != n }))
	}

	eventually(t, "the frozen daemon killed and started again", func() bool {
		return killedOf(name) >= 1 && r.status().Running && r.status().StallKills >= 1
	})

	never(t, "a liveness failure or a kill of the other volume", func() bool {
		return r.sup.Live(context.Background()) != nil || killedOf(other.Name) != 0
	})

	if !r.statusOf(other.Name).Running || r.statusOf(other.Name).StallKills != 0 {
		t.Fatalf("the other volume %+v", r.statusOf(other.Name))
	}

	if !strings.Contains(logged.String(), "daemon does not answer; killed") {
		t.Fatalf("no log of the kill: %s", logged.String())
	}

	// The daemon answers again: no further kill.
	r.w.mu.Lock()
	close(r.w.qmpGates[name])
	r.w.mu.Unlock()

	time.Sleep(100 * time.Millisecond)

	settled := killedOf(name)
	never(t, "a kill of a daemon that answers", func() bool { return killedOf(name) != settled })
}

// QN6: each daemon that does not answer is killed once, not on every
// round of the stall check; with the permit gone a drain daemon takes
// the device, which has no watcher and is not killed.
func TestAStalledDaemonIsKilledOnce(t *testing.T) {
	r, _ := stallRig(t)

	r.w.mu.Lock()
	r.w.qmpGates = map[string]chan struct{}{name: make(chan struct{})}
	r.w.mu.Unlock()

	t.Cleanup(func() {
		r.w.mu.Lock()
		close(r.w.qmpGates[name])
		r.w.mu.Unlock()
	})

	if _, err := r.sup.Put(context.Background(), &r.spec); err != nil {
		t.Fatal(err)
	}

	r.revoke()

	// A kill that takes a while, as one of a process the kernel is slow
	// to reap: the stall check runs several rounds meanwhile.
	r.w.mu.Lock()
	r.w.onKill = func(string) { time.Sleep(100 * time.Millisecond) }
	r.w.mu.Unlock()

	eventually(t, "the frozen daemon killed", func() bool { return r.status().StallKills == 1 })
	never(t, "a second kill", func() bool {
		r.w.mu.Lock()
		defer r.w.mu.Unlock()

		return len(r.w.killed) > 1
	})

	if kinds := r.w.attachedKinds(); kinds[len(kinds)-1] != daemon.KindDrain {
		t.Fatalf("attached %v, want a drain daemon last", kinds)
	}

	if st := r.status(); st.StallKills != 1 || st.Blocked != "NoPermit" {
		t.Fatalf("status %+v", st)
	}
}

// QN6: a watcher that still observes Stall after its daemon was killed
// is held by something below the supervisor that no kill ends; that is
// the supervisor hung, and the liveness probe fails until it returns.
func TestLiveFailsWhenAWatcherOutlivesItsDaemon(t *testing.T) {
	r, _ := stallRig(t)
	r.sup.Stall = 50 * time.Millisecond

	hang := make(chan struct{})
	r.w.mu.Lock()
	r.w.qmpHang = hang
	r.w.mu.Unlock()

	if _, err := r.sup.Put(context.Background(), &r.spec); err != nil {
		t.Fatal(err)
	}

	if err := r.sup.Live(context.Background()); err != nil {
		t.Fatalf("live before the stall: %v", err)
	}

	eventually(t, "the daemon killed", func() bool { return r.status().StallKills >= 1 })
	eventually(t, "the hang found", func() bool {
		return errors.Is(r.sup.Live(context.Background()), supervisor.ErrHung)
	})

	r.w.mu.Lock()
	r.w.qmpHang = nil
	r.w.mu.Unlock()
	close(hang)

	eventually(t, "live again", func() bool { return r.sup.Live(context.Background()) == nil })
}

// A call that meets an actor whose volume was just stopped, after its
// loop ended and before it left the map, does not wait for an answer
// that never comes: a stop of a gone volume succeeds, a put gets a new
// actor.
func TestCallOnAnEndedActor(t *testing.T) {
	r := newRig(t)
	r.grant()

	for range 200 {
		if _, err := r.sup.Put(context.Background(), &r.spec); err != nil {
			t.Fatal(err)
		}

		if err := r.sup.Stop(context.Background(), name); err != nil {
			t.Fatal(err)
		}

		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		err := r.sup.Stop(ctx, name)

		cancel()

		if err != nil {
			t.Fatalf("a stop of a stopped volume: %v", err)
		}
	}
}
