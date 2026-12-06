// SPDX-License-Identifier: Apache-2.0

package supervisor_test

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/cozystack/blockstor/pkg/qsd/daemon"
	"github.com/cozystack/blockstor/pkg/qsd/qmp"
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
	never(t, "a restart after the cancel", func() bool { return len(r.w.attachedKinds()) != 1 })

	if got := q.exportChain(); !slices.Equal(got, []string{nextTop, image, bottomImage}) || !r.graph().Live {
		t.Fatalf("export chain = %v, graph %+v", got, r.graph())
	}

	eventually(t, "no merge in the status", func() bool { return r.status().Merge == nil })
}

// S23, review r1 M6: a job asked to cancel still writes until it
// concludes; until then the daemon does not run the recorded graph and
// its job list, and its status says so.
func TestAJobBeingCancelledIsNotTheRecordedGraph(t *testing.T) {
	for name, next := range map[string]*supervisor.MergeSpec{
		"no merge":      nil,
		"another merge": {Kind: supervisor.MergeStream, Layer: frozenID},
	} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t)
			r.w.cancel = cancelAborting
			spec := r.serveMerge(&supervisor.MergeSpec{Kind: supervisor.MergeCommit, Layer: bottomID, Into: frozenID})
			q := r.w.lastHandle().qmp

			eventually(t, "the commit", func() bool { return q.jobState() != nil && r.graph().Live })

			spec.Merge = next
			r.put(&spec)

			eventually(t, "the cancel", func() bool { return r.called("block-job-cancel merge") == 1 })
			never(t, "a live graph while the job aborts", func() bool { return r.graph().Live })

			q.concludeCancel()
			eventually(t, "the live graph once the job concluded", func() bool {
				return r.graph().Live && r.called("block-job-dismiss merge") == 1
			})
		})
	}
}

// M8: a commit that completed while its cancel was asked changed the
// daemon's graph; the daemon is brought back to the record, and is not
// reported as running it before.
func TestACommitThatCompletedUnderItsCancelIsNotLive(t *testing.T) {
	r := newRig(t)
	r.w.cancel = cancelTooLate
	spec := r.serveMerge(&supervisor.MergeSpec{Kind: supervisor.MergeCommit, Layer: bottomID, Into: frozenID})
	q := r.w.lastHandle().qmp

	eventually(t, "the commit", func() bool { return q.jobState() != nil })

	spec.Merge = nil
	r.put(&spec)

	eventually(t, "the job dismissed", func() bool { return q.jobState() == nil && r.status().Merge == nil })

	if r.graph().Live {
		t.Fatal("the daemon is reported on the record without the layer the commit dropped")
	}

	// The satellite's next pass puts the record again.
	r.put(&spec)
	eventually(t, "the daemon on the record", func() bool {
		return r.graph().Live && slices.Equal(r.w.lastHandle().qmp.exportChain(), []string{nextTop, image, bottomImage})
	})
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

// writeLayer has the daemon write the protocol node up to highest and
// fires its write threshold, as QEMU does when a write crosses it.
func (r *rig) writeLayer(h *fakeHandle, node string, highest int64) {
	r.t.Helper()

	r.w.mu.Lock()
	if h.qmp.layerHighest == nil {
		h.qmp.layerHighest = map[string]int64{}
	}

	h.qmp.layerHighest[node] = highest
	r.w.mu.Unlock()

	data, err := json.Marshal(qmp.WriteThresholdEvent{NodeName: node, WriteThreshold: highest})
	if err != nil {
		r.t.Fatal(err)
	}

	h.emit(qmp.Event{Name: qmp.EventBlockWriteThreshold, Data: data})
}

func (r *rig) baseGrowth() supervisor.LayerGrowth {
	if layers := r.status().Layers; len(layers) == 1 {
		return layers[0]
	}

	return supervisor.LayerGrowth{}
}

// 8.2, during the job H grows like a top: its first mark asks for
// growth of H, reported apart from the top's; its second pauses the job,
// not the consumer's device; the job is resumed once H's LV grew, and
// the growth loop ends with the job.
func TestACommitsBaseGrowsLikeATop(t *testing.T) {
	r := newRig(t)
	r.w.lvBytes[bottomImage] = 4 * gib
	r.serveMerge(&supervisor.MergeSpec{Kind: supervisor.MergeCommit, Layer: bottomID, Into: frozenID})
	h := r.w.lastHandle()
	proto := daemon.LayerProtocol(bottomID)

	eventually(t, "the base's growth loop", func() bool { return r.baseGrowth().LVSize == 4*gib })

	if g := r.baseGrowth(); g.ID != bottomID || g.Requested != 0 || r.status().Requested != 0 {
		t.Fatalf("growth %+v, top requested %d", g, r.status().Requested)
	}

	r.writeLayer(h, proto, 4*gib-supervisor.DefaultExtendBelow+1)
	eventually(t, "a request for H", func() bool { return r.baseGrowth().Requested > 4*gib })

	if r.status().Requested != 0 || r.called("block-job-pause merge") != 0 {
		t.Fatalf("top requested %d, calls %v", r.status().Requested, r.w.callLog())
	}

	r.writeLayer(h, proto, 4*gib-supervisor.DefaultSuspendBelow+1)
	eventually(t, "the job paused", func() bool { return r.mergeState() == supervisor.MergePaused })

	if r.w.dm(dmName).suspended || r.called("block-job-pause merge") != 1 {
		t.Fatalf("device %+v, calls %v", r.w.dm(dmName), r.w.callLog())
	}

	never(t, "a resume before H grew", func() bool { return r.called("block-job-resume merge") > 0 })

	r.w.mu.Lock()
	r.w.lvBytes[bottomImage] = 8 * gib
	r.w.mu.Unlock()
	r.writeLayer(h, proto, 4*gib-supervisor.DefaultSuspendBelow+1)

	eventually(t, "the resume", func() bool { return r.mergeState() == supervisor.MergeRunning })

	if r.called("block-job-resume merge") != 1 {
		t.Fatalf("calls %v", r.w.callLog())
	}

	h.qmp.completeJob("")
	eventually(t, "the loop gone with the job", func() bool { return r.status().Layers == nil })
}

// A stream has no base to grow.
func TestAStreamHasNoBaseGrowth(t *testing.T) {
	r := newRig(t)
	r.serveMerge(&supervisor.MergeSpec{Kind: supervisor.MergeStream, Layer: frozenID})

	eventually(t, "the stream", func() bool { return r.called("block-stream fmt base=fmt-"+bottomID) == 1 })
	never(t, "a base growth loop", func() bool { return r.status().Layers != nil })
}

// 8.2: a job started while the consumer's device is held for growth of
// the top is paused, since the device does not hold it.
func TestAMergeStartedUnderAGrowthHoldIsPaused(t *testing.T) {
	r := newRig(t)
	r.grant()
	r.w.lvBytes[nextTop] = 4 * gib

	spec := r.chained()
	r.put(&spec)

	h := r.w.lastHandle()

	r.w.mu.Lock()
	top := h.qmp.nodes[h.qmp.export].file
	r.w.mu.Unlock()

	r.writeLayer(h, top, 4*gib-supervisor.DefaultSuspendBelow+1)
	eventually(t, "the device held", func() bool { return r.w.dm(dmName).suspended })

	spec.Merge = &supervisor.MergeSpec{Kind: supervisor.MergeStream, Layer: frozenID}
	r.put(&spec)

	eventually(t, "the job paused", func() bool { return r.mergeState() == supervisor.MergePaused })
	never(t, "a resume while the device is held", func() bool { return r.called("block-job-resume merge") > 0 })
}

func (w *world) handleCount() int {
	w.mu.Lock()
	defer w.mu.Unlock()

	return len(w.handles)
}

// S25: a commit runs into a base only in a daemon that opened the base
// at the generation the record names; a daemon that opened it before a
// raise is revived on the record first. A stream writes no frozen layer
// and needs no revive.
func TestACommitIntoABaseOfAnOlderGenerationRevivesTheDaemon(t *testing.T) {
	commit := &supervisor.MergeSpec{Kind: supervisor.MergeCommit, Layer: bottomID, Into: frozenID}
	stream := &supervisor.MergeSpec{Kind: supervisor.MergeStream, Layer: frozenID}

	for _, merge := range []*supervisor.MergeSpec{commit, stream} {
		r := newRig(t)
		r.grant()
		r.w.lvBytes[nextTop] = 4 * gib

		spec := r.chained()
		spec.Generations = map[string]int64{bottomID: 1, frozenID: 1}
		r.put(&spec)

		started := r.w.handleCount()

		spec.Merge = merge
		spec.Generations = map[string]int64{bottomID: 2, frozenID: 2}
		r.put(&spec)

		if merge == stream {
			eventually(t, "the stream", func() bool { return r.called("block-stream fmt base=fmt-"+bottomID) == 1 })

			if n := r.w.handleCount(); n != started {
				t.Fatalf("a stream revived the daemon: %d handles, %d before", n, started)
			}

			continue
		}

		eventually(t, "the commit in a revived daemon", func() bool {
			return r.called("block-commit fmt top=fmt-"+frozenID+" base=fmt-"+bottomID) == 1
		})

		if n := r.w.handleCount(); n != started+1 {
			t.Fatalf("%d handles, %d before", n, started)
		}

		never(t, "a second revive", func() bool { return r.w.handleCount() != started+1 })
	}
}
