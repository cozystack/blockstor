// SPDX-License-Identifier: Apache-2.0

package supervisor_test

import (
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/cozystack/blockstor/pkg/qsd/daemon"
	"github.com/cozystack/blockstor/pkg/qsd/qmp"
	"github.com/cozystack/blockstor/pkg/qsd/supervisor"
)

const (
	aboveID    = "0000000c"
	aboveImage = "/dev/san_a/bsl_0000000c"
)

// The layers of the tests' chains, bottom to top.
func bottomLayer() daemon.Layer { return daemon.Layer{ID: bottomID, Image: bottomImage} }
func frozenLayer() daemon.Layer { return daemon.Layer{ID: frozenID, Image: image} }
func aboveLayer() daemon.Layer  { return daemon.Layer{ID: aboveID, Image: aboveImage} }

// reopens are the options of the blockdev-reopens so far.
func (w *world) reopenLog() [][]map[string]any {
	w.mu.Lock()
	defer w.mu.Unlock()

	return slices.Clone(w.reopens)
}

// readOnly reports whether the fake daemon's node is read-only.
func (q *fakeQMP) readOnly(node string) bool {
	q.w.mu.Lock()
	defer q.w.mu.Unlock()

	return q.nodes[node].ro
}

// before reports whether the first call with prefix a comes before the
// first with prefix b in the call log.
func (r *rig) before(a, b string) bool {
	calls := r.w.callLog()
	i := slices.IndexFunc(calls, func(c string) bool { return strings.HasPrefix(c, a) })
	j := slices.IndexFunc(calls, func(c string) bool { return strings.HasPrefix(c, b) })

	return i >= 0 && j >= 0 && i < j
}

// wantReopen fails the test unless the reopen n has the options of the
// layers' nodes as the daemon opens them, read-only as ro says.
func (r *rig) wantReopen(n int, want []map[string]any) {
	r.t.Helper()

	got := r.w.reopenLog()
	if len(got) <= n || !reflect.DeepEqual(got[n], want) {
		r.t.Fatalf("reopen %d of %d:\n got %v\nwant %v", n, len(got), got, want)
	}
}

// layerNodes are the options of the layers' nodes, each over its backing
// in backings, read-only as ro says.
func layerNodes(spec *supervisor.VolumeSpec, layers []daemon.Layer, backings []any, ro bool) []map[string]any {
	out := make([]map[string]any, 0, 2*len(layers))

	for i, l := range layers {
		out = append(out, daemon.LayerNodes(&spec.Spec, l, backings[i], ro)...)
	}

	return out
}

const commitCall = "block-commit fmt top=fmt-" + frozenID + " base=fmt-" + bottomID

// Z2, 8.2: the daemon opens the frozen layers read-only, protocol node
// and qcow2 node, and QEMU's own reopen of the base for the commit does
// not reach the protocol node. The base is reopened read-write with the
// options it was opened with before block-commit, and read-only again
// once the job completed. The top above the committed layer is writable
// already and is not reopened.
func TestACommitReopensItsBaseReadWriteForTheJob(t *testing.T) {
	r := newRig(t)
	spec := r.serveMerge(&supervisor.MergeSpec{Kind: supervisor.MergeCommit, Layer: bottomID, Into: frozenID})
	q := r.w.lastHandle().qmp

	eventually(t, "the commit", func() bool { return r.called(commitCall) == 1 })

	r.wantReopen(0, layerNodes(&spec, []daemon.Layer{bottomLayer()}, []any{nil}, false))

	if !r.before("blockdev-reopen", "block-commit") || q.readOnly(daemon.LayerProtocol(bottomID)) ||
		q.readOnly(daemon.LayerFormat(bottomID)) || !q.readOnly(daemon.LayerFormat(frozenID)) {
		t.Fatalf("calls %v", r.w.callLog())
	}

	q.completeJob("")
	eventually(t, "the merge done", func() bool { return r.mergeState() == supervisor.MergeDone })

	r.wantReopen(1, layerNodes(&spec, []daemon.Layer{bottomLayer()}, []any{nil}, true))

	if n := len(r.w.reopenLog()); n != 2 || !q.readOnly(daemon.LayerProtocol(bottomID)) ||
		!q.readOnly(daemon.LayerFormat(bottomID)) {
		t.Fatalf("%d reopens, calls %v", n, r.w.callLog())
	}

	if !r.before("block-job-dismiss", "blockdev-reopen "+daemon.LayerProtocol(bottomID)+":ro=true") {
		t.Fatalf("calls %v", r.w.callLog())
	}
}

// Z2, 8.2: with a frozen layer O above the committed one, O's header is
// rewritten at the end of the job, so O is reopened read-write with the
// base, over the committed layer; once the job completed both are
// reopened read-only, O over the base.
func TestACommitReopensTheFrozenLayerAbove(t *testing.T) {
	r := newRig(t)
	r.grant()
	r.w.lvBytes[nextTop] = 4 * gib

	spec := r.spec
	spec.Image = nextTop
	spec.Backing = []daemon.Layer{bottomLayer(), frozenLayer(), aboveLayer()}
	r.put(&spec)

	spec.Merge = &supervisor.MergeSpec{Kind: supervisor.MergeCommit, Layer: bottomID, Into: frozenID}
	r.put(&spec)

	q := r.w.lastHandle().qmp

	eventually(t, "the commit", func() bool { return r.called(commitCall) == 1 })

	layers := []daemon.Layer{bottomLayer(), aboveLayer()}
	r.wantReopen(0, layerNodes(&spec, layers, []any{nil, daemon.LayerFormat(frozenID)}, false))

	q.completeJob("")
	eventually(t, "the merge done", func() bool { return r.mergeState() == supervisor.MergeDone })

	r.wantReopen(1, layerNodes(&spec, layers, []any{nil, daemon.LayerFormat(bottomID)}, true))

	if got := q.exportChain(); !slices.Equal(got, []string{nextTop, aboveImage, bottomImage}) {
		t.Fatalf("export chain = %v", got)
	}

	for _, node := range []string{
		daemon.LayerProtocol(bottomID), daemon.LayerFormat(bottomID),
		daemon.LayerProtocol(aboveID), daemon.LayerFormat(aboveID),
	} {
		if !q.readOnly(node) {
			t.Fatalf("%s is writable after the commit", node)
		}
	}
}

// Without the reopen of O the job fails at its end, when QEMU rewrites
// O's header, as on the stand; the fake daemon models that, and with the
// reopen the job completes (above). This pins the model: a commit whose
// O is not reopened fails.
func TestAFakeCommitFailsOnAReadOnlyLayerAbove(t *testing.T) {
	r := newRig(t)
	r.grant()
	r.w.lvBytes[nextTop] = 4 * gib

	spec := r.spec
	spec.Image = nextTop
	spec.Backing = []daemon.Layer{bottomLayer(), frozenLayer(), aboveLayer()}
	r.put(&spec)

	q := r.w.lastHandle().qmp

	eventually(t, "the daemon", func() bool { return r.graph().Live })

	if err := q.BlockdevReopen(t.Context(), layerNodes(&spec, []daemon.Layer{bottomLayer()}, []any{nil}, false)); err != nil {
		t.Fatal(err)
	}

	job := &qmp.CommitJob{
		JobID: "merge", Device: daemon.NodeFormat, TopNode: daemon.LayerFormat(frozenID),
		BaseNode: daemon.LayerFormat(bottomID), OnError: qmp.OnErrorStop,
	}
	if err := q.BlockCommit(t.Context(), job); err != nil {
		t.Fatal(err)
	}

	q.completeJob("")

	if j := q.jobState(); j == nil || j.err == "" {
		t.Fatalf("job %+v", j)
	}
}

// A job that ends without a change, with an error or cancelled because
// the record dropped the merge, leaves the base read-only again, in the
// same daemon.
func TestACommitThatEndsWithoutAChangeLeavesItsLayersReadOnly(t *testing.T) {
	for _, how := range []string{"error", "cancel"} {
		t.Run(how, func(t *testing.T) {
			r := newRig(t)
			spec := r.serveMerge(&supervisor.MergeSpec{Kind: supervisor.MergeCommit, Layer: bottomID, Into: frozenID})
			q := r.w.lastHandle().qmp

			eventually(t, "the commit", func() bool { return r.called(commitCall) == 1 })

			started := r.w.handleCount()

			if how == "error" {
				q.completeJob("No space left on device")
			} else {
				spec.Merge = nil
				r.put(&spec)
			}

			eventually(t, "the base reopened read-only", func() bool { return len(r.w.reopenLog()) == 2 })
			r.wantReopen(1, layerNodes(&spec, []daemon.Layer{bottomLayer()}, []any{nil}, true))

			if !q.readOnly(daemon.LayerProtocol(bottomID)) || !q.readOnly(daemon.LayerFormat(bottomID)) ||
				r.w.handleCount() != started {
				t.Fatalf("calls %v", r.w.callLog())
			}

			if got := q.exportChain(); !slices.Equal(got, []string{nextTop, image, bottomImage}) {
				t.Fatalf("export chain = %v", got)
			}
		})
	}
}

// S5: a base whose mapping is still read-only cannot be reopened
// read-write; the commit does not start, nothing stays writable, and the
// merge is started again later, once the reopen takes.
func TestACommitWaitsForAWritableBase(t *testing.T) {
	r := newRig(t)
	r.w.mu.Lock()
	r.w.refuseWritable = true
	r.w.mu.Unlock()

	r.serveMerge(&supervisor.MergeSpec{Kind: supervisor.MergeCommit, Layer: bottomID, Into: frozenID})
	q := r.w.lastHandle().qmp

	eventually(t, "the refusal", func() bool { return r.mergeState() == supervisor.MergeFailed })

	if r.called(commitCall) != 0 || !q.readOnly(daemon.LayerProtocol(bottomID)) || !q.readOnly(daemon.LayerFormat(bottomID)) {
		t.Fatalf("calls %v", r.w.callLog())
	}

	r.w.mu.Lock()
	r.w.refuseWritable = false
	r.w.mu.Unlock()

	eventually(t, "the commit", func() bool { return r.called(commitCall) == 1 })

	if len(r.w.attachedKinds()) != 1 {
		t.Fatal("a refused reopen restarted the daemon")
	}
}

// Rule 1: a daemon that cannot reopen the merge's layers read-only after
// the job is quit and revived on the record, which opens every frozen
// layer read-only.
func TestALayerThatStaysWritableRevivesTheDaemon(t *testing.T) {
	r := newRig(t)
	r.serveMerge(&supervisor.MergeSpec{Kind: supervisor.MergeCommit, Layer: bottomID, Into: frozenID})
	q := r.w.lastHandle().qmp

	eventually(t, "the commit", func() bool { return r.called(commitCall) == 1 })

	started := r.w.handleCount()

	r.w.mu.Lock()
	r.w.refuseReadOnly = true
	r.w.mu.Unlock()

	q.completeJob("cancelled by the test")

	eventually(t, "the revived daemon", func() bool { return r.w.handleCount() == started+1 })

	r.w.mu.Lock()
	r.w.refuseReadOnly = false
	r.w.mu.Unlock()

	// The revived daemon opened the record, every frozen layer
	// read-only, and runs the merge again from the beginning.
	eventually(t, "the commit in the revived daemon", func() bool { return r.called(commitCall) == 2 })
}

// A layer a switch froze keeps the names and the options of the top it
// was: its reopen is built from those, not from a layer's.
func TestACommitReopensALayerASwitchFroze(t *testing.T) {
	r := newRig(t)
	r.grant()

	for _, lv := range []string{bottomImage, image, nextTop} {
		r.w.lvBytes[lv] = 4 * gib
	}

	spec := r.spec
	spec.Image = bottomImage
	r.put(&spec)

	spec.Image, spec.Backing = image, []daemon.Layer{bottomLayer()}
	r.put(&spec)
	eventually(t, "the first switch", func() bool { return r.graph().Live && r.graph().Top == image })

	spec.Image, spec.Backing = nextTop, []daemon.Layer{bottomLayer(), frozenLayer()}
	r.put(&spec)
	eventually(t, "the second switch", func() bool { return r.graph().Live && r.graph().Top == nextTop })

	spec.Merge = &supervisor.MergeSpec{Kind: supervisor.MergeCommit, Layer: bottomID, Into: frozenID}
	r.put(&spec)

	eventually(t, "the commit", func() bool {
		return r.called("block-commit fmt-top2 top=fmt-top1 base=fmt") == 1
	})

	r.wantReopen(0, daemon.FrozenTopNodes(&spec.Spec, bottomImage, daemon.NodeProtocol, daemon.NodeFormat, nil, false))

	r.w.lastHandle().qmp.completeJob("")
	eventually(t, "the merge done", func() bool { return r.mergeState() == supervisor.MergeDone })

	r.wantReopen(1, daemon.FrozenTopNodes(&spec.Spec, bottomImage, daemon.NodeProtocol, daemon.NodeFormat, nil, true))
}
