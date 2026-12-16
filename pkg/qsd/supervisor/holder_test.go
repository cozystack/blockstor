// SPDX-License-Identifier: Apache-2.0

package supervisor_test

import (
	"testing"
	"time"

	"github.com/cozystack/blockstor/pkg/qsd/holders"
	"github.com/cozystack/blockstor/pkg/qsd/supervisor"
)

// qemu is a QEMU descriptor on the consumer's device; with write it
// holds the locks of a QEMU that runs the guest (X9, F5).
func qemu(pid int, write bool) holders.FD {
	fd := holders.FD{PID: pid, FD: 17, Comm: "qemu-kvm"}
	if write {
		fd.Locks = []holders.Lock{
			{Class: "OFDLCK", Type: "READ", Start: 100, End: 101},
			{Class: "OFDLCK", Type: "READ", Start: 201, End: 201},
		}
	}

	return fd
}

// waitHolder waits for the holder state want and that the change feed
// told of it.
func waitHolder(t *testing.T, r *rig, seq uint64, want supervisor.Holder) uint64 {
	t.Helper()

	eventually(t, "holder "+string(want), func() bool { return r.status().Holder == want })

	return waitChange(t, r.sup, seq, time.Second)
}

// docs/shared-lun-qcow2.md 9.2, QN8: the holder state follows QEMU's
// write lock through a migration: the incoming target holds the device
// without a lock, takes the write lock at the switchover, and a source
// drops it before it closes. Each change reaches the feed.
func TestHolderFollowsQEMULocks(t *testing.T) {
	r := newRig(t)
	r.standby()

	seq := waitHolder(t, r, 0, supervisor.HolderNone)

	r.w.setHolders(qemu(100, false))
	seq = waitHolder(t, r, seq, supervisor.HolderUnlocked)

	r.w.setHolders(qemu(100, true))
	seq = waitHolder(t, r, seq, supervisor.HolderWriteLocked)

	// Inactivation: the locks go, the descriptor stays.
	r.w.setHolders(qemu(100, false))
	seq = waitHolder(t, r, seq, supervisor.HolderWriteReleased)

	// A cancelled migration: the source takes the lock again.
	r.w.setHolders(qemu(100, true))
	seq = waitHolder(t, r, seq, supervisor.HolderWriteLocked)

	r.w.setHolders()
	waitHolder(t, r, seq, supervisor.HolderNone)
}

// inc1: a restart of the pod keeps what the holders did. A migration
// source that dropped its write lock stays WriteReleased for the same
// process, and is never taken for locking=off; a process that holds the
// device after the restart and is not the one recorded gets no history.
func TestHolderHistorySurvivesARestart(t *testing.T) {
	r := newRig(t)
	r.standby()

	seq := waitHolder(t, r, 0, supervisor.HolderNone)

	r.w.setHolders(qemu(100, true))
	seq = waitHolder(t, r, seq, supervisor.HolderWriteLocked)

	r.w.setHolders(qemu(100, false))
	waitHolder(t, r, seq, supervisor.HolderWriteReleased)

	r.stop()
	r.boot()

	eventually(t, "the source still released", func() bool { return r.status().Holder == supervisor.HolderWriteReleased })
	r.advance(200 * time.Millisecond)
	never(t, "the source read as another state", func() bool { return r.status().Holder != supervisor.HolderWriteReleased })

	// Another process holds the device when the next pod starts.
	r.stop()
	r.w.setHolders(qemu(200, false))
	r.boot()

	eventually(t, "a new holder without history", func() bool { return r.status().Holder == supervisor.HolderUnlocked })
	eventually(t, "its locks say nothing", func() bool { return r.status().Holder == supervisor.HolderNoLocks })

	// Nothing holds the device: the history is forgotten, and the same
	// process number later is a new holder.
	r.w.setHolders()
	eventually(t, "no holder", func() bool { return r.status().Holder == supervisor.HolderNone })
	r.stop()
	r.w.setHolders(qemu(100, false))
	r.boot()

	eventually(t, "no history after the holder left", func() bool { return r.status().Holder == supervisor.HolderUnlocked })
}

// A holder that never takes a lock is QEMU with locking=off or a
// consumer that is not QEMU: after LocklessAfter the locks say nothing.
// One that held a lock once is never taken for that.
func TestHolderWithoutLocks(t *testing.T) {
	r := newRig(t)
	r.standby()

	r.w.setHolders(holders.FD{PID: 300, FD: 3, Comm: "dd"})
	eventually(t, "unlocked first", func() bool { return r.status().Holder == supervisor.HolderUnlocked })
	eventually(t, "no locks seen", func() bool { return r.status().Holder == supervisor.HolderNoLocks })

	r.w.setHolders()
	eventually(t, "no holder", func() bool { return r.status().Holder == supervisor.HolderNone })

	r.w.setHolders(holders.FD{PID: 301, FD: 3, Comm: "qemu-kvm", Locks: []holders.Lock{
		{Class: "OFDLCK", Type: "READ", Start: 100, End: 100},
	}})
	r.advance(200 * time.Millisecond)

	if got := r.status().Holder; got != supervisor.HolderUnlocked {
		t.Fatalf("a holder with a read lock: %s", got)
	}
}

// The satellite's bound on a request that waits without a write lock:
// Refuse fails what waits, and the rule arms the held device again.
func TestRefuseDrainsAndRearms(t *testing.T) {
	r := newRig(t)
	r.standby()
	r.w.setOpen(dmName, 1)
	eventually(t, "the arming", func() bool { return r.status().Standby == supervisor.StandbyArmed })

	r.w.set(r.w.inflight, "/dev/vdz", 1)
	eventually(t, "waiting", func() bool { return r.status().WaitingSince != nil })

	st := r.status()
	if st.WaitingSince == nil || r.clock.Now().Sub(*st.WaitingSince) > time.Second {
		t.Fatalf("waiting since %v", st.WaitingSince)
	}

	first := *st.WaitingSince

	r.advance(20 * time.Millisecond)

	if again := r.status().WaitingSince; again == nil || !again.Equal(first) {
		t.Fatalf("waiting since moved: %v, was %v", again, first)
	}

	refused := r.clock.Now()

	if err := r.sup.Refuse(t.Context(), name); err != nil {
		t.Fatal(err)
	}

	if got := r.status().Standby; got != supervisor.StandbyRefusing {
		t.Fatalf("after refuse: %s", got)
	}

	// A request that waits on the device armed again is a new wait: the
	// bound starts over.
	eventually(t, "armed again", func() bool { return r.status().Standby == supervisor.StandbyArmed })
	eventually(t, "waiting again", func() bool { return r.status().WaitingSince != nil })

	if again := r.status().WaitingSince; again.Before(refused) {
		t.Fatalf("waiting since %v, before the refuse at %v", again, refused)
	}

	r.w.set(r.w.inflight, "/dev/vdz", 0)
	eventually(t, "nothing waits", func() bool { return !r.status().Waiting })

	if st := r.status(); st.WaitingSince != nil {
		t.Fatalf("after the requests: %+v", st)
	}
}
