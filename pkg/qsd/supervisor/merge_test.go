// SPDX-License-Identifier: Apache-2.0

package supervisor_test

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/cozystack/blockstor/pkg/qsd/daemon"
	"github.com/cozystack/blockstor/pkg/qsd/supervisor"
)

const (
	bottomID    = "0000000a"
	bottomImage = "/dev/san_a/bsl_0000000a"
)

// chained is the rig's spec over a chain of two layers, bottom first:
// bottomImage, then image, under the top nextTop.
func (r *rig) chained() supervisor.VolumeSpec {
	spec := r.spec
	spec.Image = nextTop
	spec.Backing = []daemon.Layer{{ID: bottomID, Image: bottomImage}, {ID: frozenID, Image: image}}

	return spec
}

// serveMerge serves the chained spec, then asks for merge on it.
func (r *rig) serveMerge(merge *supervisor.MergeSpec) supervisor.VolumeSpec {
	r.t.Helper()
	r.grant()
	r.w.lvBytes[nextTop] = 4 * gib

	spec := r.chained()
	r.put(&spec)

	spec.Merge = merge
	r.put(&spec)

	return spec
}

func (r *rig) mergeState() string {
	if m := r.status().Merge; m != nil {
		return m.State
	}

	return ""
}

func (r *rig) called(call string) int {
	n := 0

	for _, c := range r.w.callLog() {
		if c == call {
			n++
		}
	}

	return n
}

// 8.2, stream into a top: the job streams the last layer into the top
// with the layer under it as the base; once it completes it is dismissed
// before the graph is read back (the fake daemon fails a read of the
// graph while a concluded stream job waits, as qemu-storage-daemon 9.2
// crashes), the layer's nodes go, and the daemon runs the record less
// that layer until the record catches up, without a restart.
func TestAStreamDropsTheLayerFromTheRunningGraph(t *testing.T) {
	r := newRig(t)
	spec := r.serveMerge(&supervisor.MergeSpec{Kind: supervisor.MergeStream, Layer: frozenID})
	q := r.w.lastHandle().qmp

	eventually(t, "the stream", func() bool { return r.called("block-stream fmt base=fmt-"+bottomID) == 1 })

	if s := r.status().Merge; s == nil || s.State != supervisor.MergeRunning || s.Layer != frozenID {
		t.Fatalf("merge status = %+v", s)
	}

	q.completeJob("")
	eventually(t, "the merge done", func() bool { return r.mergeState() == supervisor.MergeDone })

	if got := q.exportChain(); !slices.Equal(got, []string{nextTop, bottomImage}) {
		t.Fatalf("export chain = %v", got)
	}

	calls := strings.Join(r.w.callLog(), "|")
	if !strings.Contains(calls, "block-job-dismiss merge|blockdev-del fmt-"+frozenID+"|blockdev-del proto-"+frozenID) {
		t.Fatalf("calls = %s", calls)
	}

	// The record still has the layer, and the satellite puts it again:
	// the daemon runs ahead of it and is kept.
	r.put(&spec)
	never(t, "a restart before the record", func() bool { return len(r.w.attachedKinds()) != 1 })

	// The record catches up before it drops the merge: the merge stays
	// done.
	spec.Backing = spec.Backing[:1]
	r.put(&spec)
	never(t, "the done merge taken again", func() bool { return r.mergeState() != supervisor.MergeDone })

	spec.Merge = nil
	r.put(&spec)

	if g := r.graph(); !g.Live || len(r.w.attachedKinds()) != 1 || r.status().Merge != nil {
		t.Fatalf("graph %+v, %d daemons, merge %+v", g, len(r.w.attachedKinds()), r.status().Merge)
	}

	if n := r.called("block-stream fmt base=fmt-" + bottomID); n != 1 {
		t.Fatalf("the stream ran %d times", n)
	}
}

// 8.2, intermediate commit: C into H, with C's nodes gone afterwards and
// the top over H.
func TestACommitDropsTheLayerAbove(t *testing.T) {
	r := newRig(t)
	r.serveMerge(&supervisor.MergeSpec{Kind: supervisor.MergeCommit, Layer: bottomID, Into: frozenID})
	q := r.w.lastHandle().qmp

	eventually(t, "the commit", func() bool {
		return r.called("block-commit fmt top=fmt-"+frozenID+" base=fmt-"+bottomID) == 1
	})

	q.completeJob("")
	eventually(t, "the merge done", func() bool { return r.mergeState() == supervisor.MergeDone })

	if got := q.exportChain(); !slices.Equal(got, []string{nextTop, bottomImage}) {
		t.Fatalf("export chain = %v", got)
	}

	if r.called("blockdev-del fmt-"+frozenID) != 1 || r.called("blockdev-del proto-"+frozenID) != 1 {
		t.Fatalf("calls = %v", r.w.callLog())
	}
}

// A merge that does not fit the graph is not started: a commit whose
// layer above is not the one named, and a stream of a layer that is not
// the last.
func TestAMergeThatDoesNotFitIsNotStarted(t *testing.T) {
	for _, merge := range []supervisor.MergeSpec{
		{Kind: supervisor.MergeCommit, Layer: bottomID, Into: "0c0c0c0c"},
		{Kind: supervisor.MergeStream, Layer: bottomID},
	} {
		r := newRig(t)
		r.serveMerge(&merge)

		eventually(t, "the refusal", func() bool { return r.mergeState() == supervisor.MergeFailed })

		if calls := strings.Join(r.w.callLog(), "|"); strings.Contains(calls, "block-stream") ||
			strings.Contains(calls, "block-commit") {
			t.Fatalf("%+v started: %s", merge, calls)
		}
	}
}

// S25, cancel: a record without the merge cancels the job, which is
// dismissed; the graph is left as it was and the daemon keeps running.
func TestARecordWithoutTheMergeCancelsIt(t *testing.T) {
	r := newRig(t)
	spec := r.serveMerge(&supervisor.MergeSpec{Kind: supervisor.MergeStream, Layer: frozenID})
	q := r.w.lastHandle().qmp

	eventually(t, "the stream", func() bool { return q.jobState() != nil })

	spec.Merge = nil
	r.put(&spec)

	eventually(t, "the cancel", func() bool { return r.called("block-job-cancel merge") == 1 && q.jobState() == nil })

	if got := q.exportChain(); !slices.Equal(got, []string{nextTop, image, bottomImage}) || len(r.w.attachedKinds()) != 1 {
		t.Fatalf("export chain = %v, %d daemons", got, len(r.w.attachedKinds()))
	}

	eventually(t, "no merge in the status", func() bool { return r.status().Merge == nil })
}

// 8.2: a job that ends with an error leaves the graph as it was and is
// started again from the beginning.
func TestAFailedMergeStartsAgain(t *testing.T) {
	r := newRig(t)
	r.serveMerge(&supervisor.MergeSpec{Kind: supervisor.MergeStream, Layer: frozenID})
	q := r.w.lastHandle().qmp

	eventually(t, "the stream", func() bool { return q.jobState() != nil })
	q.completeJob("Permission denied")

	eventually(t, "the second start", func() bool { return r.called("block-stream fmt base=fmt-"+bottomID) == 2 })

	if len(r.w.attachedKinds()) != 1 {
		t.Fatal("a failed merge restarted the daemon")
	}
}

// A merge that fails at once is started again after a pause, not on
// every pass of the loop.
func TestAFailingMergeIsNotRetriedInALoop(t *testing.T) {
	r := newRig(t)
	r.w.mu.Lock()
	r.w.refuseJobs = true
	r.w.mu.Unlock()

	start := time.Now()
	r.serveMerge(&supervisor.MergeSpec{Kind: supervisor.MergeStream, Layer: frozenID})

	eventually(t, "the refusal", func() bool { return r.mergeState() == supervisor.MergeFailed })
	never(t, "a start on every pass", func() bool {
		// Ten retry intervals of the rig apart, and one in flight.
		return r.called("block-stream fmt base=fmt-"+bottomID) > 2+int(time.Since(start)/(50*time.Millisecond))
	})
}

// 8.2, on-error stop: a job QEMU stopped at the end of its LV is resumed
// once the LV grew, not before, and not started again.
func TestAStoppedMergeResumesOnceTheLVGrew(t *testing.T) {
	r := newRig(t)
	r.serveMerge(&supervisor.MergeSpec{Kind: supervisor.MergeStream, Layer: frozenID})
	q := r.w.lastHandle().qmp

	eventually(t, "the stream", func() bool { return q.jobState() != nil })
	q.stopJob()

	eventually(t, "paused", func() bool { return r.mergeState() == supervisor.MergePaused })
	never(t, "a resume before the LV grew", func() bool { return r.called("block-job-resume merge") > 0 })

	r.w.mu.Lock()
	r.w.lvBytes[nextTop] = 5 * gib
	r.w.mu.Unlock()

	eventually(t, "the resume", func() bool { return r.called("block-job-resume merge") == 1 })

	if n := r.called("block-stream fmt base=fmt-" + bottomID); n != 1 {
		t.Fatalf("the stream started %d times", n)
	}
}
