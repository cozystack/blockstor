// SPDX-License-Identifier: Apache-2.0

package take_test

import (
	"context"
	"testing"
	"time"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/sharedlun/attach"
	"github.com/cozystack/blockstor/pkg/sharedlun/layer"
	"github.com/cozystack/blockstor/pkg/sharedlun/take"
	"github.com/cozystack/blockstor/pkg/store"
)

// writerReport is node-a's report: at epoch, with the image open on the
// top top, or closed when top is empty.
type writerReport struct {
	epoch int64
	top   string
	// cut is how the writer says the cut of the volume ended.
	cut *crdv1alpha1.ResourceSharedCut
}

func (w *writerReport) reports(context.Context, *crdv1alpha1.SharedVolume) (attach.Reports, error) {
	shared := &crdv1alpha1.ResourceSharedStatus{ObservedEpoch: w.epoch, State: crdv1alpha1.ResourceSharedStateActive, TopID: w.top, Cut: w.cut}
	if w.top != "" {
		opened := w.epoch
		shared.ImageOpenEpoch = &opened
	}

	return attach.Reports{"node-a": {Node: "node-a", Present: true, Shared: shared}}, nil
}

func attached(v *crdv1alpha1.SharedVolume) {
	v.Spec.Attach = crdv1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{"node-a"}, WriterNode: "node-a"}
}

func onlineStep(t *testing.T, st *store.InMemory, writer *writerReport, plan take.Plan) take.Result {
	t.Helper()

	res, err := take.Step(t.Context(), st, writer.reports, vname, plan, nil, time.Now())
	if err != nil {
		t.Fatal(err)
	}

	return res
}

// 5.2: the record moves first, with a new top that is not pristine; the
// layer stays Freezing and unnamed while the writer reports the image
// open on the old top, and is named once it reports the new one.
func TestOnlineTake(t *testing.T) {
	t.Parallel()

	st := setup(t, attached)
	vol := volume(t, st)
	writer := &writerReport{epoch: 3, top: idA}

	plan, err := take.NewPlan(&vol, ids())
	if err != nil {
		t.Fatal(err)
	}

	_ = onlineStep(t, st, writer, plan)
	created(t, st, plan.Next)

	if res := onlineStep(t, st, writer, plan); res.Done {
		t.Fatalf("done while the writer runs the old top: %+v", res)
	}

	got := volume(t, st)
	if got.Spec.Top == nil || got.Spec.Top.ID != plan.Next || got.Spec.Top.Pristine || got.Spec.Attach.Epoch != 4 ||
		len(got.Spec.Chain) != 1 || got.Spec.Chain[0].ID != idA || got.Spec.Attach.WriterNode != "node-a" {
		t.Fatalf("the volume after the record: %+v", got.Spec)
	}

	frozen, err := st.SharedLayers().Get(t.Context(), layer.ObjectName(space, idA))
	if err != nil || frozen.Status.Phase != crdv1alpha1.SharedLayerPhaseFreezing {
		t.Fatalf("the layer while the writer switches: %+v, %v", frozen.Status, err)
	}

	// The writer reports the new epoch with the new top live.
	writer.epoch, writer.top = 4, plan.Next

	res := onlineStep(t, st, writer, plan)
	if !res.Done || res.Layer != layer.ObjectName(space, idA) {
		t.Fatalf("after the writer's report: %+v", res)
	}

	frozen, err = st.SharedLayers().Get(t.Context(), layer.ObjectName(space, idA))
	if err != nil || frozen.Status.Phase != crdv1alpha1.SharedLayerPhaseReady {
		t.Fatalf("the layer after the switch: %+v, %v", frozen.Status, err)
	}

	if again := volume(t, st); again.Spec.Attach.Epoch != 4 {
		t.Fatalf("a repeated step wrote the volume again: %+v", again.Spec.Attach)
	}
}

// S23: a chain change is written only over a graph the writer reported:
// the take waits while the writer's report is of an older epoch.
func TestOnlineTakeWaitsForTheWritersReport(t *testing.T) {
	t.Parallel()

	st := setup(t, attached)
	vol := volume(t, st)
	writer := &writerReport{epoch: 2, top: idA}

	plan, err := take.NewPlan(&vol, ids())
	if err != nil {
		t.Fatal(err)
	}

	_ = onlineStep(t, st, writer, plan)
	created(t, st, plan.Next)
	_ = onlineStep(t, st, writer, plan)

	if got := volume(t, st); got.Spec.Attach.Epoch != 3 || got.Spec.Top.ID != idA {
		t.Fatalf("the chain moved over an unreported epoch: %+v", got.Spec)
	}

	writer.epoch = 3
	_ = onlineStep(t, st, writer, plan)

	if got := volume(t, st); got.Spec.Attach.Epoch != 4 || got.Spec.Top.ID != plan.Next {
		t.Fatalf("the chain did not move: %+v", got.Spec)
	}
}

// A writer that closed the image before it saw the new top, as one that
// detached, writes the layer no more: the take completes.
func TestOnlineTakeOfAWriterThatClosedTheImage(t *testing.T) {
	t.Parallel()

	st := setup(t, attached)
	vol := volume(t, st)
	writer := &writerReport{epoch: 3, top: idA}

	plan, err := take.NewPlan(&vol, ids())
	if err != nil {
		t.Fatal(err)
	}

	_ = onlineStep(t, st, writer, plan)
	created(t, st, plan.Next)
	_ = onlineStep(t, st, writer, plan)

	writer.top = ""

	if res := onlineStep(t, st, writer, plan); !res.Done {
		t.Fatalf("%+v", res)
	}
}
