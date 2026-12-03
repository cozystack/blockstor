// SPDX-License-Identifier: Apache-2.0

package supervisor_test

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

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

	time.Sleep(60 * time.Millisecond)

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

	seen := map[supervisor.Holder]bool{}

	var mu sync.Mutex

	stop := make(chan struct{})
	done := make(chan struct{})

	go func() {
		defer close(done)

		for {
			select {
			case <-stop:
				return
			case <-time.After(time.Millisecond):
			}

			state := r.status().Holder

			mu.Lock()
			seen[state] = true
			mu.Unlock()
		}
	}()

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
		time.Sleep(3 * time.Millisecond)
	}

	time.Sleep(30 * time.Millisecond)
	close(stop)
	<-done

	mu.Lock()
	defer mu.Unlock()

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
	r.reboot()
	r.standby()
	r.w.setOpen(dmName, 1)
	r.w.setHolders(lockedFD(30, false))
	// Armed: the open count was seen, and the walk it brings is done.
	eventually(t, "armed", func() bool { return r.status().Standby == supervisor.StandbyArmed })
	eventually(t, "unlocked", func() bool { return r.status().Holder == supervisor.HolderUnlocked })

	r.w.setHolders(lockedFD(31, false))

	for range 30 {
		if got := r.status().Holder; got != supervisor.HolderUnlocked {
			t.Fatalf("after the swap: %s", got)
		}

		time.Sleep(time.Millisecond)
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

	// No host PID namespace: nothing of other pods is visible.
	r.w.setLockErrors(false, errNotHost)
	eventually(t, "unknown without host PIDs", func() bool { return r.status().Holder == supervisor.HolderUnknown })

	if v := r.sup.Visibility().Locks; v.Visible || !strings.Contains(v.Reason, errNotHost.Error()) {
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
	r.standby()

	if got := r.status().Holder; got != supervisor.HolderPending {
		t.Fatalf("before the first read: %q", got)
	}

	r.holderPoll = 0
	r.armAtStart = true
	r.reboot()
	r.w.setHolders(qemu(100, true))
	time.Sleep(30 * time.Millisecond)

	if got := r.status().Holder; got != "" {
		t.Fatalf("with ArmAtStart: %q", got)
	}

	if n := r.w.scanCount(); n != 0 {
		t.Fatalf("%d walks with ArmAtStart", n)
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
