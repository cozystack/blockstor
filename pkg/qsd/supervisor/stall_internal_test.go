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
// check runs. Both bounds are shortened here.
func TestLiveFailsWhenTheStallCheckStops(t *testing.T) {
	t.Parallel()

	s := &Supervisor{Stall: 20 * time.Millisecond, DaemonStall: 20 * time.Millisecond}
	s.volumes = map[string]*volume{}
	s.checkedAt.Store(time.Now().UnixNano())

	ctx, stop := context.WithCancel(t.Context())
	done := make(chan struct{})

	go func() {
		defer close(done)

		s.watchStalls(ctx)
	}()

	time.Sleep(100 * time.Millisecond)

	if err := s.stalled(); err != nil {
		t.Fatalf("a running stall check: %v", err)
	}

	// The check stops.
	stop()
	<-done
	time.Sleep(100 * time.Millisecond)

	err := s.stalled()
	if !errors.Is(err, ErrHung) || !strings.Contains(err.Error(), "the stall check has not run") {
		t.Fatalf("a stopped stall check: %v", err)
	}

	// It runs again.
	go s.watchStalls(t.Context())

	deadline := time.Now().Add(2 * time.Second)
	for s.stalled() != nil {
		if time.Now().After(deadline) {
			t.Fatalf("still hung once the check runs: %v", s.stalled())
		}

		time.Sleep(5 * time.Millisecond)
	}
}
