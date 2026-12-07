// SPDX-License-Identifier: Apache-2.0

package supervisor_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/cozystack/blockstor/pkg/qsd/daemon"
	"github.com/cozystack/blockstor/pkg/qsd/holders"
	"github.com/cozystack/blockstor/pkg/qsd/supervisor"
)

// reboot starts the rig's supervisor again with what the test changed.
func (r *rig) reboot() {
	r.t.Helper()

	r.stop()
	r.sup.Shutdown(context.Background())
	r.boot()
}

// lockedFD is a QEMU descriptor num on the device with the write lock.
func lockedFD(num int, write bool) holders.FD {
	fd := qemu(100, write)
	fd.FD = num

	return fd
}

// M1: a node without volumes walks no process.
func TestNoWalkWithoutDevices(t *testing.T) {
	r := newRig(t)

	r.advance(60 * time.Millisecond)

	if n := r.w.scanCount(); n != 0 {
		t.Fatalf("%d walks with no device", n)
	}
}

// M1: between safety walks a new holder of a standby device is found
// by its open count, which the arming watch reads anyway.
func TestWalkOnOpenCount(t *testing.T) {
	r := newRig(t)
	r.holderScan = time.Hour
	r.reboot()
	r.standby()

	eventually(t, "the first walk", func() bool { return r.status().Holder == supervisor.HolderNone })

	r.w.setHolders(qemu(100, false))
	never(t, "a holder found without a trigger", func() bool { return r.status().Holder != supervisor.HolderNone })

	r.w.setOpen(dmName, 1)
	eventually(t, "the opener found", func() bool { return r.status().Holder == supervisor.HolderUnlocked })
}

// m1: QEMU swaps its descriptor when its permissions change. Between
// the close of one and the locks of the next, no state other than
// WriteLocked is published; a real release still is.
func TestDescriptorSwapIsNoRelease(t *testing.T) {
	r := newRig(t)
	r.holderScan = time.Hour
	r.reboot()
	r.standby()
	r.w.setOpen(dmName, 1)
	r.w.setHolders(lockedFD(17, true))
	eventually(t, "armed", func() bool { return r.status().Standby == supervisor.StandbyArmed })
	eventually(t, "write locked", func() bool { return r.status().Holder == supervisor.HolderWriteLocked })

	// Each step of the clock is one poll of the holders, read after it.
	seen := map[supervisor.Holder]bool{}
	poll := func(d time.Duration) {
		for moved := time.Duration(0); moved < d; moved += tick {
			r.advance(tick)
			seen[r.status().Holder] = true
		}
	}

	steps := [][]holders.FD{
		{lockedFD(18, true)},  // a new descriptor at once
		nil,                   // a gap with no descriptor
		{lockedFD(19, true)},  //
		{lockedFD(19, false)}, // the locks go before
		{lockedFD(19, false), lockedFD(20, true)}, // the next one has them
		{lockedFD(20, true)},
	}

	for _, fds := range steps {
		r.w.setHolders(fds...)
		poll(2 * tick)
	}

	poll(30 * time.Millisecond)

	if len(seen) != 1 || !seen[supervisor.HolderWriteLocked] {
		t.Fatalf("states published during the swaps: %v", seen)
	}

	r.w.setHolders(lockedFD(20, false))
	eventually(t, "a real release", func() bool { return r.status().Holder == supervisor.HolderWriteReleased })
}

// m1: a descriptor swapped while the holder has no write lock is not a
// close either: the walk on a lost descriptor finds the new one before
// a state is published.
func TestUnlockedSwapIsNoClose(t *testing.T) {
	r := newRig(t)
	r.holderScan = time.Hour
	// The arming and the polls below hold the unlocked descriptor for
	// about LocklessAfter, after which NoLocksSeen is the right answer.
	r.lockless = time.Hour
	r.reboot()
	r.standby()
	r.w.setOpen(dmName, 1)
	r.w.setHolders(lockedFD(30, false))
	// Armed: the open count was seen, and the walk it brings is done.
	eventually(t, "armed", func() bool { return r.status().Standby == supervisor.StandbyArmed })
	eventually(t, "unlocked", func() bool { return r.status().Holder == supervisor.HolderUnlocked })

	r.w.setHolders(lockedFD(31, false))

	for range 30 {
		r.advance(tick)

		if got := r.status().Holder; got != supervisor.HolderUnlocked {
			t.Fatalf("after the swap: %s", got)
		}
	}
}

var errNotHost = errors.New("not the host's PID namespace")

// M2: what cannot be read is Unknown, never "no holder" or "no locks",
// and the pod says so.
func TestUnreadableLocksAreUnknown(t *testing.T) {
	r := newRig(t)
	r.standby()
	r.w.setHolders(qemu(100, true))
	eventually(t, "write locked", func() bool { return r.status().Holder == supervisor.HolderWriteLocked })

	if v := r.sup.Visibility().Locks; !v.Visible || v.Unknown != 0 {
		t.Fatalf("visibility %+v", v)
	}

	// A process that cannot be read.
	r.w.setLockErrors(true, nil)
	eventually(t, "unknown on a walk error", func() bool { return r.status().Holder == supervisor.HolderUnknown })

	if v := r.sup.Visibility().Locks; v.Unknown != 1 || v.Unreadable == 0 {
		t.Fatalf("visibility %+v", v)
	}

	r.w.setLockErrors(false, nil)
	eventually(t, "readable again", func() bool { return r.status().Holder == supervisor.HolderWriteLocked })

	// No host PID namespace: nothing of other pods is visible. The node
	// reports no holder state, so the takeover falls back to the waiting
	// requests as before QN8, and says it is degraded.
	r.w.setLockErrors(false, errNotHost)
	eventually(t, "no state without host PIDs", func() bool { return r.status().Holder == "" })

	if v := r.sup.Visibility().Locks; v.Visible || v.Unknown != 0 || !strings.Contains(v.Reason, errNotHost.Error()) {
		t.Fatalf("visibility %+v", v)
	}

	r.w.setLockErrors(false, nil)
	eventually(t, "visible again", func() bool { return r.status().Holder == supervisor.HolderWriteLocked })

	// A descriptor whose fdinfo cannot be read.
	r.w.setHolders(holders.FD{PID: 100, FD: 17, Comm: "qemu-kvm", Unreadable: true})
	eventually(t, "unknown on an fdinfo error", func() bool { return r.status().Holder == supervisor.HolderUnknown })
}

// m4: a device whose holders were not read yet is Pending, not empty;
// empty is only a pod that does not read the locks (m8: ArmAtStart).
func TestHolderPendingAndArmAtStart(t *testing.T) {
	r := newRig(t)
	r.holderPoll = time.Hour
	r.reboot()

	// The watch's first pass runs at its start; it has to have read its
	// devices, none yet, before the standby, or it reads that one. The
	// pass checks the locks' visibility after it read the devices.
	eventually(t, "the first pass of the holder watch", func() bool { return r.sup.LockHealth().Reason != "not checked yet" })

	r.standby()

	if got := r.status().Holder; got != supervisor.HolderPending {
		t.Fatalf("before the first read: %q", got)
	}

	r.holderPoll = 0
	r.armAtStart = true
	r.reboot()
	r.w.setHolders(qemu(100, true))
	r.advance(30 * time.Millisecond)

	if got := r.status().Holder; got != "" {
		t.Fatalf("with ArmAtStart: %q", got)
	}

	if n := r.w.scanCount(); n != 0 {
		t.Fatalf("%d walks with ArmAtStart", n)
	}
}

// m2: a refuse is decided on a report that may be old; when it runs, a
// holder with the write lock keeps the device armed: its requests are
// a guest's after the switchover.
func TestRefuseKeepsAWriteLockedDeviceArmed(t *testing.T) {
	for _, tc := range []struct {
		name string
		poll time.Duration
	}{
		{"the watch saw the lock", 0},
		{"only the walk at the refuse sees it", time.Hour},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRig(t)
			r.holderPoll = tc.poll
			r.reboot()
			r.standby()
			r.w.setOpen(dmName, 1)
			eventually(t, "armed", func() bool { return r.status().Standby == supervisor.StandbyArmed })

			r.w.setHolders(qemu(100, true))

			if tc.poll == 0 {
				eventually(t, "write locked", func() bool { return r.status().Holder == supervisor.HolderWriteLocked })
			}

			err := r.sup.Refuse(t.Context(), name)
			if !errors.Is(err, supervisor.ErrWriteLocked) {
				t.Fatalf("refuse: %v", err)
			}

			if got := r.status().Standby; got != supervisor.StandbyArmed {
				t.Fatalf("after the refuse: %s", got)
			}
		})
	}
}

// m6: a daemon killed while it gives the image up leaves its requests in
// its reconnect log. A drain daemon fails them before the release is
// answered; while they stay, it is not answered at all.
func TestGiveUpAfterAKillDrainsTheLog(t *testing.T) {
	for _, drained := range []bool{true, false} {
		t.Run(map[bool]string{true: "drained", false: "never drained"}[drained], func(t *testing.T) {
			r := newRig(t)
			r.grant()

			if _, err := r.sup.Put(context.Background(), &r.spec); err != nil {
				t.Fatal(err)
			}

			r.w.setOpen(dmName, 1)
			r.w.set(r.w.inflight, "/dev/vdz", 1)
			r.w.mu.Lock()
			r.w.quitFail = daemon.KindImage
			r.w.mu.Unlock()
			r.sup.LogDrainWait = 80 * time.Millisecond

			done := make(chan error, 1)

			go func() {
				_, err := r.sup.Standby(context.Background(), &r.spec)
				done <- err
			}()

			eventually(t, "the drain daemon", func() bool { return slices.Contains(r.w.callLog(), "attach drain") })

			select {
			case err := <-done:
				t.Fatalf("answered with requests in flight: %v", err)
			case <-time.After(20 * time.Millisecond):
			}

			if drained {
				r.w.set(r.w.inflight, "/dev/vdz", 0)
			}

			// The drain waits on the clock: step it until the answer.
			var err error

			eventually(t, "the answer", func() bool {
				select {
				case err = <-done:
					return true
				default:
					return false
				}
			})

			if drained != (err == nil) || (!drained && !errors.Is(err, supervisor.ErrLogNotDrained)) {
				t.Fatalf("standby: %v", err)
			}

			calls := strings.Join(r.w.callLog(), "|")
			if !strings.Contains(calls, "kill image|attach drain") {
				t.Fatalf("calls %s", calls)
			}

			if drained && !strings.Contains(calls, "attach drain|quit drain") {
				t.Fatalf("the drain daemon did not quit: %s", calls)
			}
		})
	}
}

// The stand's hang: the give-up's quit waits on a daemon that does not
// answer, the stall check kills it meanwhile, and the quit then meets a
// closed connection, which it takes for success. The daemon ended by the
// kill with requests in its reconnect log, so the give-up drains them
// before it answers, as after a kill of its own. A daemon that ends by
// its quit leaves what waits on the device alone: those requests ask for
// the image back. A daemon that dies by itself meanwhile, killed by the
// OOM killer or crashed, ends the same way.
func TestGiveUpDrainsWhenTheDaemonDiedDuringItsQuit(t *testing.T) {
	for _, tc := range []struct {
		name string
		end  func(w *world, h *fakeHandle)
	}{
		{"the stall check's kill during the quit", func(w *world, h *fakeHandle) { w.Kill(h) }},
		{"a death of its own during the quit", (*world).crash},
		{"quit", nil},
	} {
		killed := tc.end != nil

		t.Run(tc.name, func(t *testing.T) {
			r := newRig(t)
			r.grant()

			if _, err := r.sup.Put(context.Background(), &r.spec); err != nil {
				t.Fatal(err)
			}

			r.w.setOpen(dmName, 1)
			r.w.set(r.w.inflight, "/dev/vdz", 1)

			gate := make(chan struct{})

			r.w.mu.Lock()
			r.w.quitGate = gate
			image := r.w.handles[len(r.w.handles)-1]
			r.w.mu.Unlock()

			done := make(chan error, 1)

			go func() {
				_, err := r.sup.Standby(context.Background(), &r.spec)
				done <- err
			}()

			eventually(t, "the quit", func() bool { return slices.Contains(r.w.callLog(), "quit image") })

			if killed {
				// The daemon ends while the quit waits on it.
				tc.end(r.w, image)
			}

			close(gate)

			if !killed {
				if err := <-done; err != nil {
					t.Fatalf("standby: %v", err)
				}

				if slices.Contains(r.w.callLog(), "attach drain") {
					t.Fatalf("a quit daemon's waiting requests drained: %v", r.w.callLog())
				}

				return
			}

			eventually(t, "the drain daemon", func() bool { return slices.Contains(r.w.callLog(), "attach drain") })

			select {
			case err := <-done:
				t.Fatalf("answered with requests in flight: %v", err)
			case <-time.After(20 * time.Millisecond):
			}

			r.w.set(r.w.inflight, "/dev/vdz", 0)

			var err error

			eventually(t, "the answer", func() bool {
				select {
				case err = <-done:
					return true
				default:
					return false
				}
			})

			if err != nil {
				t.Fatalf("standby: %v", err)
			}

			if calls := strings.Join(r.w.callLog(), "|"); !strings.Contains(calls, "attach drain|quit drain") {
				t.Fatalf("the drain daemon did not quit: %s", calls)
			}
		})
	}
}

// inc1: a pod killed while its image daemon had requests in flight
// leaves them in the reconnect log, and the next daemon on the device
// would resubmit them. The new pod, without the permit, fails them with
// a drain daemon, at its start and before it answers a give-up, instead
// of letting a later image daemon write them after the other node did.
func TestStrandedRequestsAfterAPodKill(t *testing.T) {
	for _, standby := range []bool{false, true} {
		t.Run(map[bool]string{false: "at the start", true: "at the give-up"}[standby], func(t *testing.T) {
			r := newRig(t)
			r.grant()

			if _, err := r.sup.Put(context.Background(), &r.spec); err != nil {
				t.Fatal(err)
			}

			// SIGKILL of the pod: the daemon dies with requests in
			// flight, nothing quits.
			r.w.set(r.w.inflight, "/dev/vdz", 1)
			r.stop()
			r.w.lastHandle().die()
			r.revoke()

			if standby {
				r.w.mu.Lock()
				r.w.failOn = daemon.KindDrain
				r.w.mu.Unlock()
			}

			r.boot()

			if !standby {
				eventually(t, "the drain daemon", func() bool { return slices.Contains(r.w.callLog(), "attach drain") })

				return
			}

			// The start's drain failed; the give-up drains again.
			eventually(t, "the start's drain", func() bool { return slices.Contains(r.w.callLog(), "attach drain") })
			r.w.mu.Lock()
			r.w.failOn = ""
			r.w.mu.Unlock()

			r.sup.LogDrainWait = time.Second
			before := len(r.w.callLog())
			done := make(chan error, 1)

			go func() {
				_, err := r.sup.Standby(context.Background(), &r.spec)
				done <- err
			}()

			eventually(t, "the give-up's drain", func() bool {
				return slices.Contains(r.w.callLog()[before:], "attach drain")
			})

			select {
			case err := <-done:
				t.Fatalf("answered with requests in flight: %v", err)
			case <-time.After(20 * time.Millisecond):
			}

			r.w.set(r.w.inflight, "/dev/vdz", 0)

			var err error

			eventually(t, "the answer", func() bool {
				select {
				case err = <-done:
					return true
				default:
					return false
				}
			})

			if err != nil {
				t.Fatalf("standby: %v", err)
			}

			if image := slices.Index(r.w.callLog()[before:], "attach image"); image >= 0 {
				t.Fatalf("an image daemon started without the permit: %v", r.w.callLog()[before:])
			}
		})
	}
}

// inc1: a drain daemon this pod put behind the device for want of the
// permit may still be failing what the killed image daemon left; a
// give-up quits it, and answers only once a drain of its own found
// nothing in flight.
func TestAGiveUpOverAnUnpermittedDrainWaitsForIt(t *testing.T) {
	r := newRig(t)
	r.grant()

	if _, err := r.sup.Put(context.Background(), &r.spec); err != nil {
		t.Fatal(err)
	}

	r.w.set(r.w.inflight, "/dev/vdz", 1)
	r.stop()
	r.w.lastHandle().die()
	r.revoke()
	r.boot()

	// The start found no permit and left a drain daemon serving the
	// device.
	eventually(t, "the start's drain", func() bool { return slices.Contains(r.w.callLog(), "attach drain") })
	never(t, "the drain daemon quit", func() bool { return slices.Contains(r.w.callLog(), "quit drain") })

	r.sup.LogDrainWait = time.Second
	before := len(r.w.callLog())
	done := make(chan error, 1)

	go func() {
		_, err := r.sup.Standby(context.Background(), &r.spec)
		done <- err
	}()

	eventually(t, "the give-up's own drain", func() bool {
		calls := r.w.callLog()[before:]
		quit := slices.Index(calls, "quit drain")

		return quit >= 0 && slices.Contains(calls[quit:], "attach drain")
	})

	select {
	case err := <-done:
		t.Fatalf("answered with requests in flight: %v; calls %q", err, r.w.callLog()[before:])
	case <-time.After(50 * time.Millisecond):
	}

	r.w.set(r.w.inflight, "/dev/vdz", 0)

	var err error

	eventually(t, "the answer", func() bool {
		select {
		case err = <-done:
			return true
		default:
			return false
		}
	})

	if err != nil {
		t.Fatalf("standby: %v", err)
	}

	if calls := r.w.callLog()[before:]; slices.Contains(calls, "attach image") {
		t.Fatalf("an image daemon started without the permit: %q", calls)
	}
}

// inc1: requests that wait on an armed standby device are a member's
// ask for the image, not what a dead image daemon left: a restart of
// the pod, a serve refused for want of the permit, and a stand-by again
// leave them waiting, and no drain daemon fails them.
func TestWaitingOnAStandbyAreNotStranded(t *testing.T) {
	r := newRig(t)
	r.armAtStart = true
	r.stop()
	r.sup.Shutdown(context.Background())
	r.boot()
	r.standby()

	r.w.set(r.w.inflight, "/dev/vdz", 2)
	r.w.setOpen(dmName, 1)

	r.stop()
	r.boot()

	before := len(r.w.callLog())

	if _, err := r.sup.Put(context.Background(), &r.spec); err == nil {
		t.Fatal("served without a permit")
	}

	r.standby()

	never(t, "a drain daemon on the waiting requests", func() bool {
		return slices.Contains(r.w.callLog()[before:], "attach drain")
	})

	if st := r.status(); !st.Waiting || st.Standby != supervisor.StandbyArmed {
		t.Fatalf("status = %+v", st)
	}
}

// m7: without debugfs, flushes are not counted, and the pod says so.
func TestNoDebugfsIsReported(t *testing.T) {
	r := newRig(t)
	r.w.mu.Lock()
	r.w.noDebugfs = true
	r.w.mu.Unlock()
	r.standby()
	r.w.setOpen(dmName, 1)
	eventually(t, "armed", func() bool { return r.status().Standby == supervisor.StandbyArmed })
	r.w.set(r.w.inflight, "/dev/vdz", 1)

	eventually(t, "reported", func() bool { return !r.sup.Visibility().Flushes.Counted })

	r.w.mu.Lock()
	r.w.noDebugfs = false
	r.w.mu.Unlock()

	eventually(t, "counted again", func() bool { return r.sup.Visibility().Flushes.Counted })
}
