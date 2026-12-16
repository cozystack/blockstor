// SPDX-License-Identifier: Apache-2.0

package supervisor

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
)

// QN6: the stall check that kills daemons which do not answer is the
// supervisor's own work; when it has not run for Stall plus DaemonStall
// the supervisor is hung and liveness fails, and it holds again once the
// check runs. Both bounds are shortened here, the hang bound far above
// the check's period: a check that runs every few milliseconds may still
// wait for the scheduler for tens of them under load, which is no hang.
func TestLiveFailsWhenTheStallCheckStops(t *testing.T) {
	t.Parallel()

	s := &Supervisor{Stall: 500 * time.Millisecond, DaemonStall: 20 * time.Millisecond}
	s.volumes = map[string]*volume{}
	s.checkedAt.Store(time.Now().UnixNano())
	hung := s.Stall + s.DaemonStall

	ctx, stop := context.WithCancel(t.Context())
	done := make(chan struct{})

	go func() {
		defer close(done)

		s.watchStalls(ctx)
	}()

	// The check runs: it has stamped its time again since the start.
	started := s.checkedAt.Load()

	waitFor(t, func() bool { return s.checkedAt.Load() != started })

	if err := s.stalled(); err != nil {
		t.Fatalf("a running stall check: %v", err)
	}

	// The check stops.
	stop()
	<-done
	time.Sleep(hung + 100*time.Millisecond)

	err := s.stalled()
	if !errors.Is(err, ErrHung) || !strings.Contains(err.Error(), "the stall check has not run") {
		t.Fatalf("a stopped stall check: %v", err)
	}

	// It runs again.
	go s.watchStalls(t.Context())

	waitFor(t, func() bool { return s.stalled() == nil })
}

// waitFor waits up to 5 s for cond.
func waitFor(t *testing.T, cond func() bool) {
	t.Helper()

	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("timed out")
		}

		time.Sleep(5 * time.Millisecond)
	}
}
