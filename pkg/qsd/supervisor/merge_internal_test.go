// SPDX-License-Identifier: Apache-2.0

package supervisor

import (
	"context"
	"slices"
	"testing"

	"github.com/cockroachdb/errors"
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

// 8.2: the job has one pause in QEMU; held for the device and for the
// base, it is paused once and resumed only when both reasons are gone.
func TestAJobHeldForTwoReasonsResumesWhenBothGo(t *testing.T) {
	d := &tableDM{}
	v := consumerVolume(d, nil)
	handle := jobHandle{daemonHandle: daemonHandle{exited: make(chan struct{})}, q: jobQMP{d: d}}
	ctx := context.Background()

	v.holdJob(ctx, handle, jobHoldDevice, true)
	v.holdJob(ctx, handle, jobHoldBase, true)
	v.holdJob(ctx, handle, jobHoldDevice, false)

	if !slices.Equal(d.calls, []string{"pause merge"}) {
		t.Fatalf("calls = %v", d.calls)
	}

	v.holdJob(ctx, handle, jobHoldBase, false)

	if !slices.Equal(d.calls, []string{"pause merge", "resume merge"}) {
		t.Fatalf("calls = %v", d.calls)
	}
}

// A growth hold of the device that failed does not hold the job: the
// watcher tries again, and the job follows the device, not the attempt.
func TestAFailedGrowthHoldDoesNotHoldTheMerge(t *testing.T) {
	d := &tableDM{suspendErr: errors.New("suspend failed")}
	v := consumerVolume(d, nil)
	handle := jobHandle{daemonHandle: daemonHandle{exited: make(chan struct{})}, q: jobQMP{d: d}}

	if err := v.suspendFunc("bs-v_00000", handle)(context.Background(), true); err == nil {
		t.Fatal("the hold did not fail")
	}

	if v.jobs.held() || d.calls[len(d.calls)-1] != "resume merge" {
		t.Fatalf("held %v, calls %v", v.jobs.held(), d.calls)
	}
}
