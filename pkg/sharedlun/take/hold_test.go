// SPDX-License-Identifier: Apache-2.0

package take_test

import (
	"errors"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/sharedlun/layer"
	"github.com/cozystack/blockstor/pkg/sharedlun/take"
	"github.com/cozystack/blockstor/pkg/store"
)

// world is what the layer controller's planner reads of st, with room
// in the space for any merge.
func world(t *testing.T, st *store.InMemory) *layer.World {
	t.Helper()

	vols, err := st.SharedVolumes().List(t.Context())
	if err != nil {
		t.Fatal(err)
	}

	layers, err := st.SharedLayers().List(t.Context())
	if err != nil {
		t.Fatal(err)
	}

	snaps, err := st.SnapshotLayers().List(t.Context())
	if err != nil {
		t.Fatal(err)
	}

	return &layer.World{Volumes: vols, Layers: layers, Snaps: snaps, Spaces: map[string]*crdv1alpha1.SharedSpace{space: {
		ObjectMeta: metav1.ObjectMeta{Name: space},
		Status:     crdv1alpha1.SharedSpaceStatus{TotalCapacity: 1 << 30, FreeCapacity: 1 << 29},
	}}}
}

// switched runs the online take of the attached volume up to its end:
// the writer runs the new top, the frozen layer is Ready, and no
// snapshot names it yet.
func switched(t *testing.T, st *store.InMemory) take.Plan {
	t.Helper()

	vol := volume(t, st)
	writer := &writerReport{epoch: 3, top: idA}

	plan, err := take.NewPlan(&vol, ids())
	if err != nil {
		t.Fatal(err)
	}

	_ = onlineStep(t, st, writer, plan)
	created(t, st, plan.Next)
	_ = onlineStep(t, st, writer, plan)

	writer.epoch, writer.top = 4, plan.Next

	if res := onlineStep(t, st, writer, plan); !res.Done {
		t.Fatalf("the take did not complete: %+v", res)
	}

	return plan
}

// Stand Z1 defect 1 (S25, 5.2): between the writer's switch and the
// snapshot's write, the frozen layer is Ready and no snapshot names it,
// a hidden layer whose one dependant is the top. The take holds it off
// merges from its creation, so the planner does not take it for a
// stream, and the snapshot's check of S22 lets the name stand. A take
// that ends releases the layer: one no snapshot names is then the
// stream's, as the layer of a failed take must be.
func TestATakeHoldsItsLayerOffMerges(t *testing.T) {
	t.Parallel()

	st := setup(t, attached)
	plan := switched(t, st)
	frozen := layer.ObjectName(space, plan.Frozen)

	m, err := layer.PlanMerge(world(t, st), frozen, time.Now())

	var wait *layer.WaitError
	if !errors.As(err, &wait) || wait.Reason != layer.MergeHoldTakePending || m != nil {
		t.Fatalf("the planner took the layer of a take in progress: merge %+v, %v", m, err)
	}

	err = layer.CheckReferences(t.Context(), st, &layer.Check{Layers: []string{frozen}})
	if err != nil {
		t.Fatalf("the snapshot's name was refused: %v", err)
	}

	err = take.Release(t.Context(), st, space, plan)
	if err != nil {
		t.Fatal(err)
	}

	m, err = layer.PlanMerge(world(t, st), frozen, time.Now())
	if err != nil || m == nil || m.Kind != crdv1alpha1.SharedVolumeMergeStream || m.Layer != frozen {
		t.Fatalf("the layer of an ended take is not merged: %+v, %v", m, err)
	}
}

// S25, the reverse race: a merge whose records were taken before the
// take held the layer under a pristine top is cancelled, and the take
// names the layer only once its records are gone.
func TestATakeWaitsForAMergeOnItsLayer(t *testing.T) {
	t.Parallel()

	st := setup(t, func(v *crdv1alpha1.SharedVolume) {
		attached(v)
		v.Spec.Top = &crdv1alpha1.SharedVolumeTop{ID: idB, LVName: layer.LVName(idB), PhysicalSizeKib: 4096, Pristine: true}
		v.Spec.Chain = []crdv1alpha1.SharedChainEntry{{Layer: layer.ObjectName(space, idA), ID: idA, LVName: layer.LVName(idA)}}
		v.Spec.Merge = &crdv1alpha1.SharedVolumeMerge{Kind: crdv1alpha1.SharedVolumeMergeStream, Layer: idA, Into: idB}
	})
	frozen := layer.ObjectName(space, idA)

	frozenLayer(t, st, idA, "", func(l *crdv1alpha1.SharedLayer) {
		l.Spec.Merge = &crdv1alpha1.SharedLayerMerge{Volume: vname, Node: "node-a", Epoch: 3, Role: crdv1alpha1.SharedLayerMergeRoleStreamed}
	})

	plan := take.Plan{Frozen: idA}

	res, err := step(t, st, plan)
	if err != nil || res.Done {
		t.Fatalf("named a layer a merge holds: %+v, %v", res, err)
	}

	if got := volume(t, st); got.Spec.Merge != nil || got.Spec.Attach.Epoch != 4 {
		t.Fatalf("the merge was not cancelled: %+v", got.Spec)
	}

	held, err := st.SharedLayers().Get(t.Context(), frozen)
	if err != nil || held.Spec.MergeHold == nil || held.Spec.MergeHold.Reason != layer.MergeHoldTakePending {
		t.Fatalf("the layer is not held off merges: %+v, %v", held.Spec.MergeHold, err)
	}

	// The merge's flow clears its records once the writer reported the
	// cancel.
	_, err = st.SharedLayers().Update(t.Context(), frozen, func(l *crdv1alpha1.SharedLayer) (bool, error) {
		l.Spec.Merge = nil

		return true, nil
	})
	if err != nil {
		t.Fatal(err)
	}

	res, err = step(t, st, plan)
	if err != nil || !res.Done || res.Layer != frozen {
		t.Fatalf("after the merge went: %+v, %v", res, err)
	}
}
