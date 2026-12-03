// SPDX-License-Identifier: Apache-2.0

package supervisor_test

import (
	"context"
	"testing"
	"time"

	"github.com/cozystack/blockstor/pkg/qsd/supervisor"
)

// waitChange returns the counter after since, or fails after within.
func waitChange(t *testing.T, sup *supervisor.Supervisor, since uint64, within time.Duration) uint64 {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), within)
	defer cancel()

	got := sup.Changes(ctx, since)
	if got == since {
		t.Fatalf("no change after %d within %s", since, within)
	}

	return got
}

// docs/shared-lun-qcow2.md 9.3: the satellite learns at once, not on a
// poll, that a standby device armed, that requests started to wait on
// it and that they stopped.
func TestChangesWakeOnArmingAndWaiting(t *testing.T) {
	r := newRig(t)

	seq := waitChange(t, r.sup, 0, time.Second)

	r.standby()
	seq = waitChange(t, r.sup, seq, time.Second)

	// Nothing changes while nothing happens.
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	idle := r.sup.Changes(ctx, seq)

	cancel()

	if idle != seq {
		// The standby call itself may publish twice; settle on the last.
		seq = idle
	}

	r.w.setOpen(dmName, 1)
	seq = waitChange(t, r.sup, seq, time.Second)
	eventually(t, "the arming", func() bool { return r.status().Standby == supervisor.StandbyArmed })

	// Settle: the arming may still publish.
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		next := r.sup.Changes(ctx, seq)

		cancel()

		if next == seq {
			break
		}

		seq = next
	}

	start := time.Now()

	r.w.set(r.w.inflight, "/dev/vdz", 1)

	seq = waitChange(t, r.sup, seq, time.Second)
	if took := time.Since(start); took > 200*time.Millisecond || !r.status().Waiting {
		t.Fatalf("the waiting mark took %s, waiting %v", took, r.status().Waiting)
	}

	r.w.set(r.w.inflight, "/dev/vdz", 0)

	waitChange(t, r.sup, seq, time.Second)

	if r.status().Waiting {
		t.Fatal("still waiting after the change")
	}
}
