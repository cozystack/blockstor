// SPDX-License-Identifier: Apache-2.0

package coordinator

import (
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
		})
	}
}
