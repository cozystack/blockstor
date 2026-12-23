// SPDX-License-Identifier: Apache-2.0

package attacher_test

import (
	"errors"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/sharedlun/layer"
	"github.com/cozystack/blockstor/pkg/sharedlun/thin"
)

var errNoMap = errors.New("the pod cannot read the map")

const baseAllocatedKib = 2048

// heldForCommit records a commit of B into A on the chained volume
// without its spec.merge: A carries the base's record, B the top's, and
// A's last allocation.
func heldForCommit(t *testing.T, e *env, base *crdv1alpha1.SharedLayerMerge) {
	t.Helper()

	top := *base
	top.Role = crdv1alpha1.SharedLayerMergeRoleTop

	for id, rec := range map[string]*crdv1alpha1.SharedLayerMerge{layerA: base, layerB: &top} {
		item := &crdv1alpha1.SharedLayer{
			ObjectMeta: metav1.ObjectMeta{Name: layer.ObjectName("san-a", id)},
			Spec:       crdv1alpha1.SharedLayerSpec{SharedSpaceID: "san-a", ID: id, Merge: rec},
		}
		if err := e.cli.Create(t.Context(), item); err != nil {
			t.Fatal(err)
		}

		item.Status.AllocatedKib = baseAllocatedKib
		if err := e.cli.Status().Update(t.Context(), item); err != nil {
			t.Fatal(err)
		}
	}
}

func allocationReads(fake *fakeThin) int {
	n := 0

	for _, ev := range fake.events {
		if ev == "allocation /dev/"+vgName+"/"+layer.LVName(layerB) {
			n++
		}
	}

	return n
}

// 8.2, before the job: once the base's record names the writer and the
// re-check passed, and before spec.merge, the writer asks for the base's
// last allocation plus C's allocated clusters and their metadata; the
// estimate is read once and kept.
func TestTheWriterEstimatesACommitBeforeItsJob(t *testing.T) {
	t.Parallel()

	e, fake := newThinEnv(t, crdv1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{self}, WriterNode: self})
	chained(t, e)

	rec := record(self, 3, crdv1alpha1.SharedLayerMergeRoleBase)
	rec.Rechecked = true
	heldForCommit(t, e, rec)

	const cAllocated = int64(1) << 30

	fake.allocation = map[string]int64{"/dev/" + vgName + "/" + layer.LVName(layerB): cAllocated}

	got := e.syncThin(t)

	want := baseAllocatedKib + (thin.Measure(cAllocated)+1023)/1024
	if len(got.Layers) != 1 || got.Layers[0].ID != layerA || got.Layers[0].RequestedPhysicalSizeKib != want {
		t.Fatalf("layers %+v, want %d", got.Layers, want)
	}

	e.syncThin(t)

	if n := allocationReads(fake); n != 1 {
		t.Fatalf("the allocation was read %d times", n)
	}

	// spec.merge written: the job's report of the base takes over the
	// request, once.
	var vol crdv1alpha1.SharedVolume
	if err := e.cli.Get(t.Context(), client.ObjectKey{Name: volKey}, &vol); err != nil {
		t.Fatal(err)
	}

	vol.Spec.Merge = &crdv1alpha1.SharedVolumeMerge{Kind: crdv1alpha1.SharedVolumeMergeCommit, Layer: layerA, Into: layerB}
	if err := e.cli.Update(t.Context(), &vol); err != nil {
		t.Fatal(err)
	}

	got = e.syncThin(t)
	if len(got.Layers) != 1 || got.Layers[0].ID != layerA || got.Layers[0].RequestedPhysicalSizeKib != want {
		t.Fatalf("layers under the job %+v", got.Layers)
	}
}

// 8.2: no estimate before the re-check, for another node's record, or
// when the pod cannot read the map; the volume's report goes on.
func TestTheWriterEstimatesOnlyUnderARecheckedRecord(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		rec     *crdv1alpha1.SharedLayerMerge
		noMap   bool
		readMap bool
	}{
		"not rechecked":  {rec: record(self, 3, crdv1alpha1.SharedLayerMergeRoleBase)},
		"another writer": {rec: &crdv1alpha1.SharedLayerMerge{Volume: volKey, Node: other, Epoch: 3, Role: crdv1alpha1.SharedLayerMergeRoleBase, Rechecked: true}},
		"growth closed": {rec: &crdv1alpha1.SharedLayerMerge{
			Volume: volKey, Node: self, Epoch: 3, Role: crdv1alpha1.SharedLayerMergeRoleBase, Rechecked: true, CloseGrowth: true,
		}},
		"no map": {rec: &crdv1alpha1.SharedLayerMerge{
			Volume: volKey, Node: self, Epoch: 3, Role: crdv1alpha1.SharedLayerMergeRoleBase, Rechecked: true,
		}, noMap: true, readMap: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			e, fake := newThinEnv(t, crdv1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{self}, WriterNode: self})
			chained(t, e)
			heldForCommit(t, e, tc.rec)

			if !tc.noMap {
				fake.allocation = map[string]int64{"/dev/" + vgName + "/" + layer.LVName(layerB): 1 << 30}
			}

			got := e.syncThin(t)
			if len(got.Layers) != 0 || got.ObservedEpoch != 3 {
				t.Fatalf("report %+v", got)
			}

			if read := allocationReads(fake) > 0; read != tc.readMap {
				t.Fatalf("events %v", fake.events)
			}
		})
	}
}

// 8.2: a base whose last allocation is not known counts its whole LV.
func TestAnEstimateOverABaseOfUnknownAllocationCountsItsLV(t *testing.T) {
	t.Parallel()

	e, fake := newThinEnv(t, crdv1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{self}, WriterNode: self})
	chained(t, e)

	rec := record(self, 3, crdv1alpha1.SharedLayerMergeRoleBase)
	rec.Rechecked = true
	heldForCommit(t, e, rec)

	var base crdv1alpha1.SharedLayer
	if err := e.cli.Get(t.Context(), client.ObjectKey{Name: layer.ObjectName("san-a", layerA)}, &base); err != nil {
		t.Fatal(err)
	}

	base.Status.AllocatedKib = 0
	if err := e.cli.Status().Update(t.Context(), &base); err != nil {
		t.Fatal(err)
	}

	fake.allocation = map[string]int64{"/dev/" + vgName + "/" + layer.LVName(layerB): 1 << 30}

	got := e.syncThin(t)
	lv, _ := e.lvm.LV(lvName)

	want := lv.SizeKib + (thin.Measure(1<<30)+1023)/1024
	if len(got.Layers) != 1 || got.Layers[0].RequestedPhysicalSizeKib != want || lv.SizeKib == 0 {
		t.Fatalf("layers %+v, want %d", got.Layers, want)
	}
}
