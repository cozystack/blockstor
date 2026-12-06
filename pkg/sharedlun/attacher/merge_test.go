// SPDX-License-Identifier: Apache-2.0

package attacher_test

import (
	"context"
	"maps"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/qsd/supervisor"
	"github.com/cozystack/blockstor/pkg/sharedlun/layer"
	"github.com/cozystack/blockstor/pkg/sharedlun/vg"
)

// commitAIntoB asks for the commit of B into A on the chained volume
// (8.2): A is the base, B the top of the range, and the volume's top C
// is above it, so no frozen layer has its header rewritten. records are
// the records on A and B, by role.
func commitAIntoB(t *testing.T, e *env, records map[string]*crdv1alpha1.SharedLayerMerge) {
	t.Helper()

	var vol crdv1alpha1.SharedVolume

	err := e.cli.Get(t.Context(), client.ObjectKey{Name: volKey}, &vol)
	if err != nil {
		t.Fatal(err)
	}

	vol.Spec.Merge = &crdv1alpha1.SharedVolumeMerge{Kind: crdv1alpha1.SharedVolumeMergeCommit, Layer: layerA, Into: layerB}

	err = e.cli.Update(t.Context(), &vol)
	if err != nil {
		t.Fatal(err)
	}

	for id, rec := range records {
		err = e.cli.Create(t.Context(), &crdv1alpha1.SharedLayer{
			ObjectMeta: metav1.ObjectMeta{Name: layer.ObjectName("san-a", id)},
			Spec:       crdv1alpha1.SharedLayerSpec{SharedSpaceID: "san-a", Merge: rec},
		})
		if err != nil {
			t.Fatal(err)
		}
	}
}

func record(node string, epoch int64, role crdv1alpha1.SharedLayerMergeRole) *crdv1alpha1.SharedLayerMerge {
	return &crdv1alpha1.SharedLayerMerge{Volume: volKey, Node: node, Epoch: epoch, Role: role}
}

func (e *env) syncThin(t *testing.T) crdv1alpha1.ResourceSharedStatus {
	t.Helper()

	_, err := e.sync(t)
	if err != nil {
		t.Fatal(err)
	}

	return sharedOf(e.replica(t, self))
}

// S25, who runs it: the writer hands the pod the volume's merge only
// when the record on every layer it touches names this node, the
// volume, the layer's role and an epoch not newer than its own.
func TestTheWriterRunsAMergeOnlyUnderItsRecords(t *testing.T) {
	t.Parallel()

	base, top := crdv1alpha1.SharedLayerMergeRoleBase, crdv1alpha1.SharedLayerMergeRoleTop

	for _, tc := range []struct {
		name    string
		records map[string]*crdv1alpha1.SharedLayerMerge
		runs    bool
	}{
		{name: "records", records: map[string]*crdv1alpha1.SharedLayerMerge{layerA: record(self, 3, base), layerB: record(self, 3, top)}, runs: true},
		{name: "another node", records: map[string]*crdv1alpha1.SharedLayerMerge{layerA: record(other, 3, base), layerB: record(other, 3, top)}},
		{name: "a newer epoch", records: map[string]*crdv1alpha1.SharedLayerMerge{layerA: record(self, 4, base), layerB: record(self, 4, top)}},
		{name: "a wrong role", records: map[string]*crdv1alpha1.SharedLayerMerge{layerA: record(self, 3, top), layerB: record(self, 3, top)}},
		{name: "a record missing", records: map[string]*crdv1alpha1.SharedLayerMerge{layerA: record(self, 3, base), layerB: nil}},
		{name: "a layer missing", records: map[string]*crdv1alpha1.SharedLayerMerge{layerA: record(self, 3, base)}},
		{name: "another volume", records: map[string]*crdv1alpha1.SharedLayerMerge{
			layerA: {Volume: "pvc-2-00000", Node: self, Epoch: 3, Role: base},
			layerB: {Volume: "pvc-2-00000", Node: self, Epoch: 3, Role: top},
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			e, fake := newThinEnv(t, crdv1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{self}, WriterNode: self})
			chained(t, e)
			commitAIntoB(t, e, tc.records)
			e.syncThin(t)

			want := &supervisor.MergeSpec{Kind: supervisor.MergeCommit, Layer: layerA, Into: layerB}
			if got := fake.got.Merge; (got != nil) != tc.runs || (got != nil && *got != *want) {
				t.Fatalf("merge %+v", got)
			}
		})
	}
}

// 8.2, S5: the writer refreshes its mapping of a commit's base once the
// coordinator made it writable, and again once it extended it, and
// reports the base's growth apart from the top's.
func TestTheWriterGrowsACommitsBase(t *testing.T) {
	t.Parallel()

	e, fake := newThinEnv(t, crdv1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{self}, WriterNode: self})
	chained(t, e)
	commitAIntoB(t, e, map[string]*crdv1alpha1.SharedLayerMerge{
		layerA: record(self, 3, crdv1alpha1.SharedLayerMergeRoleBase),
		layerB: record(self, 3, crdv1alpha1.SharedLayerMergeRoleTop),
	})

	// The first pass maps the chain read-only.
	e.syncThin(t)

	err := e.lvm.LVPermission(t.Context(), vgName, nil, lvName, true)
	if err != nil {
		t.Fatal(err)
	}

	got := e.syncThin(t)
	if called(e.lvm, "lvchange --refresh") || len(got.Layers) != 1 || got.Layers[0].RefreshedSizeKib != 0 {
		t.Fatalf("a read-only base: commands %v, layers %+v", e.lvm.Commands(), got.Layers)
	}

	err = e.lvm.LVPermission(t.Context(), vgName, nil, lvName, false)
	if err != nil {
		t.Fatal(err)
	}

	// A loop that asks for nothing beyond the LV asks for nothing.
	fake.layers = []supervisor.LayerGrowth{{ID: layerA, LVSize: 4 << 20, Highest: 1 << 20, Requested: 4 << 20}}

	if got = e.syncThin(t); got.Layers[0].RequestedPhysicalSizeKib != 0 {
		t.Fatalf("a request within the LV: %+v", got.Layers)
	}

	fake.layers = []supervisor.LayerGrowth{{ID: layerA, LVSize: 4 << 20, Highest: 3 << 20, Requested: 6 << 20}}

	got = e.syncThin(t)
	if !called(e.lvm, "lvchange --refresh") || e.lvm.MappedReadOnly(lvName) {
		t.Fatalf("the writable base not refreshed: %v", e.lvm.Commands())
	}

	want := crdv1alpha1.ResourceSharedLayerStatus{
		ID: layerA, RefreshedSizeKib: 4096, RequestedPhysicalSizeKib: 6 << 10, AllocatedKib: 3 << 10,
	}
	if len(got.Layers) != 1 || got.Layers[0] != want || got.RequestedPhysicalSizeKib != 0 {
		t.Fatalf("report %+v", got)
	}

	refreshes := len(e.lvm.Commands())
	e.syncThin(t)

	// The seed of the base's growth loop is its last allocation.
	if fake.got.MergeAllocated != 3<<20 {
		t.Fatalf("seed %d", fake.got.MergeAllocated)
	}

	if n := count(e.lvm.Commands()[refreshes:], "lvchange --refresh "+lvName); n != 0 {
		t.Fatalf("refreshed %d more times at the same size", n)
	}

	e.setLV(func(lv *vg.LVInfo) { lv.SizeKib = 8192 })

	if got = e.syncThin(t); got.Layers[0].RefreshedSizeKib != 8192 {
		t.Fatalf("after the extend: %+v", got.Layers)
	}
}

// setGeneration writes the layer's status.writeGeneration.
func (e *env) setGeneration(t *testing.T, id string, gen int64) {
	t.Helper()

	var item crdv1alpha1.SharedLayer

	err := e.cli.Get(t.Context(), client.ObjectKey{Name: layer.ObjectName("san-a", id)}, &item)
	if err != nil {
		t.Fatal(err)
	}

	item.Status.WriteGeneration = gen

	err = e.cli.Status().Update(t.Context(), &item)
	if err != nil {
		t.Fatal(err)
	}
}

// laggingLayers is a cache whose layers still carry an older
// writeGeneration.
type laggingLayers struct {
	client.Client

	gen int64
}

func (l laggingLayers) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	err := l.Client.Get(ctx, key, obj, opts...)
	if item, ok := obj.(*crdv1alpha1.SharedLayer); ok && err == nil {
		item.Status.WriteGeneration = l.gen
	}

	return err //nolint:wrapcheck // the fake's error as is
}

// S25: the writer hands the pod the generation of every frozen layer of
// the chain, from the cache, but read directly for the layers of the
// merge it runs: a cache that lags would let a daemon that opened the
// base before a raise run a commit into it.
func TestTheWriterHandsThePodTheLayersGenerations(t *testing.T) {
	t.Parallel()

	for _, runs := range []bool{false, true} {
		e, fake := newThinEnv(t, crdv1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{self}, WriterNode: self})
		chained(t, e)

		records := map[string]*crdv1alpha1.SharedLayerMerge{layerA: nil, layerB: nil}
		if runs {
			records = map[string]*crdv1alpha1.SharedLayerMerge{
				layerA: record(self, 3, crdv1alpha1.SharedLayerMergeRoleBase),
				layerB: record(self, 3, crdv1alpha1.SharedLayerMergeRoleTop),
			}
		}

		commitAIntoB(t, e, records)
		e.setGeneration(t, layerA, 2)
		e.setGeneration(t, layerB, 5)
		e.att.Client = laggingLayers{Client: e.cli, gen: 1}
		e.syncThin(t)

		want := map[string]int64{layerA: 1, layerB: 1}
		if runs {
			want = map[string]int64{layerA: 2, layerB: 5}
		}

		if got := fake.got.Generations; !maps.Equal(got, want) {
			t.Fatalf("merge %v: generations %v, want %v", runs, got, want)
		}
	}
}

func count(calls []string, call string) int {
	n := 0

	for _, c := range calls {
		if c == call {
			n++
		}
	}

	return n
}

// 8.2: the writer reports the job of the volume's spec.merge, by its
// layer ids; a job of another merge, or one in a state the writer does
// not know, is not reported.
func TestTheWriterReportsTheJobOfTheVolumesMerge(t *testing.T) {
	t.Parallel()

	spec := supervisor.MergeSpec{Kind: supervisor.MergeCommit, Layer: layerA, Into: layerB}
	done := crdv1alpha1.ResourceSharedMerge{
		Kind: crdv1alpha1.SharedVolumeMergeCommit, Layer: layerA, Into: layerB, State: crdv1alpha1.ResourceSharedMergeDone,
	}

	for _, tc := range []struct {
		name   string
		status *supervisor.MergeStatus
		want   *crdv1alpha1.ResourceSharedMerge
	}{
		{name: "none"},
		{name: "done", status: &supervisor.MergeStatus{MergeSpec: spec, State: supervisor.MergeDone}, want: &done},
		{
			name: "failed", status: &supervisor.MergeStatus{MergeSpec: spec, State: supervisor.MergeFailed, Error: "boom"},
			want: &crdv1alpha1.ResourceSharedMerge{
				Kind: done.Kind, Layer: layerA, Into: layerB, State: crdv1alpha1.ResourceSharedMergeFailed, Message: "boom",
			},
		},
		{name: "a long message", status: &supervisor.MergeStatus{
			MergeSpec: spec, State: supervisor.MergeFailed, Error: strings.Repeat("x", 2000),
		}, want: &crdv1alpha1.ResourceSharedMerge{
			Kind: done.Kind, Layer: layerA, Into: layerB, State: crdv1alpha1.ResourceSharedMergeFailed,
			Message: strings.Repeat("x", 1024),
		}},
		{name: "another layer", status: &supervisor.MergeStatus{
			MergeSpec: supervisor.MergeSpec{Kind: supervisor.MergeCommit, Layer: layerB, Into: layerB}, State: supervisor.MergeDone,
		}},
		{name: "another into", status: &supervisor.MergeStatus{
			MergeSpec: supervisor.MergeSpec{Kind: supervisor.MergeCommit, Layer: layerA, Into: layerA}, State: supervisor.MergeDone,
		}},
		{name: "another kind", status: &supervisor.MergeStatus{
			MergeSpec: supervisor.MergeSpec{Kind: supervisor.MergeStream, Layer: layerA, Into: layerB}, State: supervisor.MergeDone,
		}},
		{name: "an unknown state", status: &supervisor.MergeStatus{MergeSpec: spec, State: "odd"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			e, fake := newThinEnv(t, crdv1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{self}, WriterNode: self})
			chained(t, e)
			commitAIntoB(t, e, map[string]*crdv1alpha1.SharedLayerMerge{
				layerA: record(self, 3, crdv1alpha1.SharedLayerMergeRoleBase),
				layerB: record(self, 3, crdv1alpha1.SharedLayerMergeRoleTop),
			})

			fake.merge = tc.status

			got := e.syncThin(t).Merge
			if (got == nil) != (tc.want == nil) || (got != nil && *got != *tc.want) {
				t.Fatalf("report %+v, want %+v", got, tc.want)
			}
		})
	}
}
