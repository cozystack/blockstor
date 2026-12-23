// SPDX-License-Identifier: Apache-2.0

package coordinator

import (
	"context"
	"slices"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/sharedlun/layer"
	"github.com/cozystack/blockstor/pkg/sharedlun/vg"
)

// baseWriter is the Resource of node reporting the base's growth of
// volume 0 of pvc-1.
func baseWriter(node string, requested, allocated int64) *crdv1alpha1.Resource {
	return &crdv1alpha1.Resource{
		ObjectMeta: metav1.ObjectMeta{Name: "pvc-1." + node},
		Spec:       crdv1alpha1.ResourceSpec{ResourceDefinitionName: "pvc-1", NodeName: node},
		Status: crdv1alpha1.ResourceStatus{Shared: []crdv1alpha1.ResourceSharedStatus{{
			VolumeNumber: 0,
			Layers: []crdv1alpha1.ResourceSharedLayerStatus{
				{ID: idA, RequestedPhysicalSizeKib: requested, AllocatedKib: allocated},
			},
		}}},
	}
}

func baseOf(epoch, closed int64, role crdv1alpha1.SharedLayerMergeRole, recorded ...int64) *crdv1alpha1.SharedLayer {
	return sharedLayer(idA, layer.LVName(idA), func(l *crdv1alpha1.SharedLayer) {
		l.Status.Phase = crdv1alpha1.SharedLayerPhaseReady
		l.Status.GrowthClosedEpoch = closed

		for _, size := range recorded {
			l.Status.PhysicalSizeKib = size
		}
		l.Spec.Merge = &crdv1alpha1.SharedLayerMerge{Volume: "pvc-1", Node: "n1", Epoch: epoch, Role: role}
	})
}

// 8.2, S25: the coordinator extends a commit's base to what the writer
// the record names asks for, up to the volume's cap, and records the
// LV's size and the base's allocation; another node's report, a closed
// growth or a layer that is no base are not extended.
func TestTheCoordinatorGrowsACommitsBase(t *testing.T) {
	t.Parallel()

	base, top := crdv1alpha1.SharedLayerMergeRoleBase, crdv1alpha1.SharedLayerMergeRoleTop

	for _, tc := range []struct {
		name    string
		item    *crdv1alpha1.SharedLayer
		writers []*crdv1alpha1.Resource
		want    int64
		records bool
	}{
		{name: "the request", item: baseOf(3, 0, base), writers: []*crdv1alpha1.Resource{baseWriter("n1", 8192, 3000)}, want: 8192, records: true},
		{name: "an allocation alone", item: baseOf(3, 0, base, 4096), writers: []*crdv1alpha1.Resource{baseWriter("n1", 0, 3000)}, want: 4096, records: true},
		{name: "the cap", item: baseOf(3, 0, base), writers: []*crdv1alpha1.Resource{baseWriter("n1", 1<<20, 3000)}, want: 10240, records: true},
		{name: "another node", item: baseOf(3, 0, base), writers: []*crdv1alpha1.Resource{baseWriter("n2", 8192, 3000)}, want: 4096},
		{name: "a closed growth", item: baseOf(3, 3, base), writers: []*crdv1alpha1.Resource{baseWriter("n1", 8192, 3000)}, want: 4096},
		{name: "a growth closed for an older record", item: baseOf(4, 3, base), writers: []*crdv1alpha1.Resource{baseWriter("n1", 8192, 3000)}, want: 8192, records: true},
		{name: "a top", item: baseOf(3, 0, top), writers: []*crdv1alpha1.Resource{baseWriter("n1", 8192, 3000)}, want: 4096},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			lvm := vg.NewFake()
			space := initialised(lvm)
			lvm.SetLV(&vg.LVInfo{Name: layer.LVName(idA), UUID: "u-a", SizeKib: 4096, ReadOnly: true})

			vol := volume("pvc-1", qcow2, ready, func(v *crdv1alpha1.SharedVolume) { v.Spec.MaxPhysicalSizeKib = 10240 })
			lvm.SetLV(&vg.LVInfo{Name: "pvc-1_00000", UUID: "u", SizeKib: 4096})

			objs := []client.Object{space, vol, tc.item}
			for _, w := range tc.writers {
				objs = append(objs, w)
			}

			cli := newClient(t, objs...)

			_ = leading(t, cli, lvm).pass(t.Context())

			if lv, _ := lvm.LV(layer.LVName(idA)); lv.SizeKib != tc.want {
				t.Fatalf("lv %+v, want %d KiB", lv, tc.want)
			}

			got := getLayer(t, cli, tc.item.Name).Status
			if tc.records && (got.PhysicalSizeKib != tc.want || got.AllocatedKib != 3000) {
				t.Fatalf("status %+v", got)
			}

			// A growth nobody asked closed stays open.
			if got.WriteGeneration != 0 || got.GrowthClosedEpoch != tc.item.Status.GrowthClosedEpoch {
				t.Fatalf("closed unasked: %+v", got)
			}
		})
	}
}

// S5, S25: the coordinator makes a layer's LV writable only for a
// rechecked record of a commit's base whose growth was not asked closed,
// or of the frozen layer above a commit's top, and returns every other
// layer to r, a layer whose record went included.
func TestTheCoordinatorRaisesOnlyARecheckedMergesPermissions(t *testing.T) {
	t.Parallel()

	rec := func(role crdv1alpha1.SharedLayerMergeRole, rechecked, closeGrowth bool) *crdv1alpha1.SharedLayerMerge {
		return &crdv1alpha1.SharedLayerMerge{
			Volume: "pvc-1", Node: "n1", Epoch: 3, Role: role, Rechecked: rechecked, CloseGrowth: closeGrowth,
		}
	}

	for _, tc := range []struct {
		name     string
		merge    *crdv1alpha1.SharedLayerMerge
		writable bool
	}{
		{name: "no record"},
		{name: "a base not rechecked", merge: rec(crdv1alpha1.SharedLayerMergeRoleBase, false, false)},
		{name: "a rechecked base", merge: rec(crdv1alpha1.SharedLayerMergeRoleBase, true, false), writable: true},
		{name: "a base whose growth closes", merge: rec(crdv1alpha1.SharedLayerMergeRoleBase, true, true)},
		{name: "the layer above", merge: rec(crdv1alpha1.SharedLayerMergeRoleAbove, true, false), writable: true},
		{name: "a commit's top", merge: rec(crdv1alpha1.SharedLayerMergeRoleTop, true, false)},
		{name: "a streamed layer", merge: rec(crdv1alpha1.SharedLayerMergeRoleStreamed, true, false)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			lvm := vg.NewFake()
			space := initialised(lvm)
			// Every LV starts writable: a lapse after a crash is returned.
			lvm.SetLV(&vg.LVInfo{Name: layer.LVName(idA), UUID: "u-a", SizeKib: 4096})

			item := sharedLayer(idA, layer.LVName(idA), func(l *crdv1alpha1.SharedLayer) {
				l.Status.Phase = crdv1alpha1.SharedLayerPhaseReady
				l.Status.GrowthClosedEpoch = 3
				l.Spec.Merge = tc.merge
			})
			cli := newClient(t, space, item)

			_ = leading(t, cli, lvm).pass(t.Context())

			want := crdv1alpha1.SharedLayerPermissionRead
			if tc.writable {
				want = crdv1alpha1.SharedLayerPermissionReadWrite
			}

			got := getLayer(t, cli, item.Name).Status.Permission
			if lvm.ReadOnly(layer.LVName(idA)) == tc.writable || got != want {
				t.Fatalf("read-only %v, status %q", lvm.ReadOnly(layer.LVName(idA)), got)
			}
		})
	}
}

// S25, growth before the release: asked to close a base's growth, the
// coordinator records the LV's final size, raises writeGeneration,
// writes growthClosedEpoch, extends the base no more, and returns its
// permission to r; a closed growth is not closed again.
func TestTheCoordinatorClosesABasesGrowth(t *testing.T) {
	t.Parallel()

	lvm := vg.NewFake()
	space := initialised(lvm)
	lvm.SetLV(&vg.LVInfo{Name: layer.LVName(idA), UUID: "u-a", SizeKib: 8192})
	lvm.SetLV(&vg.LVInfo{Name: "pvc-1_00000", UUID: "u", SizeKib: 4096})

	item := baseOf(3, 0, crdv1alpha1.SharedLayerMergeRoleBase, 4096)
	item.Status.WriteGeneration = 1
	item.Spec.Merge.Rechecked, item.Spec.Merge.CloseGrowth = true, true

	vol := volume("pvc-1", qcow2, ready, func(v *crdv1alpha1.SharedVolume) { v.Spec.MaxPhysicalSizeKib = 1 << 20 })
	written := []crdv1alpha1.SharedLayerStatus{}
	cli := recordingLayers(newClient(t, space, vol, item, baseWriter("n1", 16384, 3000)), &written)

	for range 2 {
		_ = leading(t, cli, lvm).pass(t.Context())
	}

	// The final size, then the generation, then the epoch: each step is
	// written after the one before.
	raised := slices.IndexFunc(written, func(s crdv1alpha1.SharedLayerStatus) bool { return s.WriteGeneration == 2 })
	closed := slices.IndexFunc(written, func(s crdv1alpha1.SharedLayerStatus) bool { return s.GrowthClosedEpoch == 3 })

	if raised < 0 || closed <= raised || written[raised].PhysicalSizeKib != 8192 || written[raised].GrowthClosedEpoch != 0 {
		t.Fatalf("writes %+v", written)
	}

	got := getLayer(t, cli, item.Name).Status
	if got.PhysicalSizeKib != 8192 || got.WriteGeneration != 2 || got.GrowthClosedEpoch != 3 ||
		got.Permission != crdv1alpha1.SharedLayerPermissionRead {
		t.Fatalf("status %+v", got)
	}

	if lv, _ := lvm.LV(layer.LVName(idA)); lv.SizeKib != 8192 || !lvm.ReadOnly(lv.Name) {
		t.Fatalf("lv %+v, read-only %v", lv, lvm.ReadOnly(lv.Name))
	}
}

// layerWrites records every status a client writes to a SharedLayer.
type layerWrites struct {
	client.Client

	written *[]crdv1alpha1.SharedLayerStatus
}

func recordingLayers(cli client.Client, written *[]crdv1alpha1.SharedLayerStatus) client.Client {
	return &layerWrites{Client: cli, written: written}
}

func (l *layerWrites) Status() client.SubResourceWriter {
	return &layerStatusWrites{SubResourceWriter: l.Client.Status(), written: l.written}
}

type layerStatusWrites struct {
	client.SubResourceWriter

	written *[]crdv1alpha1.SharedLayerStatus
}

func (l *layerStatusWrites) Update(ctx context.Context, obj client.Object, opts ...client.SubResourceUpdateOption) error {
	if item, ok := obj.(*crdv1alpha1.SharedLayer); ok {
		*l.written = append(*l.written, item.Status)
	}

	return l.SubResourceWriter.Update(ctx, obj, opts...) //nolint:wrapcheck // the fake's error as is
}
