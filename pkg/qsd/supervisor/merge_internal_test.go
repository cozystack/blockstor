// SPDX-License-Identifier: Apache-2.0

package supervisor

import (
	"context"
	"slices"
	"testing"
)

// jobQMP records the job calls of a daemon in the device's call log.
type jobQMP struct {
	QMP

	d *tableDM
}

func (q jobQMP) BlockJobPause(_ context.Context, id string) error {
	q.d.calls = append(q.d.calls, "pause "+id)

	return nil
}

func (q jobQMP) BlockJobResume(_ context.Context, id string) error {
	q.d.calls = append(q.d.calls, "resume "+id)

	return nil
}

// jobHandle is a running daemon with a merge job.
type jobHandle struct {
	daemonHandle

	q jobQMP
}

func (h jobHandle) QMP() QMP { return h.q }

// 8.2: the device sits above the daemon and does not hold a merge job:
// the job is paused before the device is held for growth and resumed
// after the device is released.
func TestAGrowthHoldPausesTheMerge(t *testing.T) {
	d := &tableDM{}
	v := consumerVolume(d, nil)
	handle := jobHandle{daemonHandle: daemonHandle{exited: make(chan struct{})}, q: jobQMP{d: d}}
	hold := v.suspendFunc("bs-v_00000", handle)

	if err := hold(context.Background(), true); err != nil {
		t.Fatal(err)
	}

	if err := hold(context.Background(), false); err != nil {
		t.Fatal(err)
	}

	want := []string{"pause merge", "suspend", "resume", "resume merge"}
	if !slices.Equal(d.calls, want) {
		t.Fatalf("calls = %v, want %v", d.calls, want)
	}
}
