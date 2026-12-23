// SPDX-License-Identifier: Apache-2.0

/*
Copyright 2026 Cozystack contributors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package take_test

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/sharedlun/attach"
	"github.com/cozystack/blockstor/pkg/sharedlun/layer"
	"github.com/cozystack/blockstor/pkg/sharedlun/take"
	"github.com/cozystack/blockstor/pkg/store"
)

const (
	space = "san-a"
	vname = "pvc-1-00000"
	idA   = "0000000a"
	idB   = "0000000b"
)

// ids makes NewPlan's random ids 0a0a0a0a, then 0b0b0b0b.
func ids() *bytes.Reader {
	return bytes.NewReader([]byte{10, 10, 10, 10, 11, 11, 11, 11})
}

func setup(t *testing.T, mutate func(*crdv1alpha1.SharedVolume)) *store.InMemory {
	t.Helper()

	st := store.NewInMemory()

	sp := &crdv1alpha1.SharedSpace{ObjectMeta: metav1.ObjectMeta{Name: space}}
	sp.Status.ExtentSizeKib = 4096

	err := st.SharedSpaces().Create(t.Context(), sp)
	if err != nil {
		t.Fatal(err)
	}

	vol := &crdv1alpha1.SharedVolume{ObjectMeta: metav1.ObjectMeta{Name: vname}}
	vol.Spec = crdv1alpha1.SharedVolumeSpec{
		SharedSpaceID: space, ResourceDefinition: "pvc-1", Format: crdv1alpha1.SharedVolumeFormatQcow2,
		VirtualSizeKib: 1 << 20, PhysicalSizeKib: 4096, MaxPhysicalSizeKib: 1 << 21,
		Attach: crdv1alpha1.SharedVolumeAttach{Epoch: 3},
		Top:    &crdv1alpha1.SharedVolumeTop{ID: idA, LVName: layer.LVName(idA), PhysicalSizeKib: 4096},
	}

	if mutate != nil {
		mutate(vol)
	}

	err = st.SharedVolumes().Create(t.Context(), vol)
	if err != nil {
		t.Fatal(err)
	}

	return st
}

func volume(t *testing.T, st *store.InMemory) crdv1alpha1.SharedVolume {
	t.Helper()

	vol, err := st.SharedVolumes().Get(t.Context(), vname)
	if err != nil {
		t.Fatal(err)
	}

	return vol
}

// created is the coordinator's report of the next top (S31).
func created(t *testing.T, st *store.InMemory, id string) {
	t.Helper()

	err := st.SharedVolumes().PatchStatus(t.Context(), vname, func(s *crdv1alpha1.SharedVolumeStatus) {
		s.NextTop = &crdv1alpha1.SharedVolumeTopStatus{ID: id, LVUUID: "uuid-" + id, PhysicalSizeKib: 4096}
	})
	if err != nil {
		t.Fatal(err)
	}
}

func step(t *testing.T, st *store.InMemory, plan take.Plan) (take.Result, error) {
	t.Helper()

	return take.Step(t.Context(), st, noReports, vname, plan, nil, time.Now()) //nolint:wrapcheck // the step's own answer
}

// noReports are the reports of a volume no node has reported on.
func noReports(context.Context, *crdv1alpha1.SharedVolume) (attach.Reports, error) {
	return attach.Reports{}, nil
}

// 5.1: the old top becomes a frozen layer under a new pristine top, in
// one write at epoch +1, once the coordinator created the next top.
func TestTakeFreezesTheTop(t *testing.T) {
	t.Parallel()

	st := setup(t, nil)
	vol := volume(t, st)

	plan, err := take.NewPlan(&vol, ids())
	if err != nil || plan.Frozen != idA || plan.Next != "0a0a0a0a" {
		t.Fatalf("plan %+v, %v", plan, err)
	}

	for range 2 {
		res, err := step(t, st, plan)
		if err != nil || res.Done {
			t.Fatalf("before the create: %+v, %v", res, err)
		}
	}

	asked := volume(t, st)
	if asked.Spec.NextTop == nil || asked.Spec.NextTop.ID != plan.Next || asked.Spec.NextTop.LVName != layer.LVName(plan.Next) ||
		asked.Spec.NextTop.PhysicalSizeKib <= 0 || asked.Spec.Attach.Epoch != 3 {
		t.Fatalf("the ask: %+v", asked.Spec)
	}

	created(t, st, plan.Next)

	for range 2 {
		res, err := step(t, st, plan)
		if err != nil || !res.Done || res.Layer != layer.ObjectName(space, idA) {
			t.Fatalf("after the create: %+v, %v", res, err)
		}
	}

	got := volume(t, st)
	if got.Spec.Top == nil || got.Spec.Top.ID != plan.Next || !got.Spec.Top.Pristine || got.Spec.NextTop != nil ||
		got.Spec.Attach.Epoch != 4 || len(got.Spec.Chain) != 1 || got.Spec.Chain[0].ID != idA ||
		got.Spec.Chain[0].LVName != layer.LVName(idA) {
		t.Fatalf("the volume after the take: %+v", got.Spec)
	}

	frozen, err := st.SharedLayers().Get(t.Context(), layer.ObjectName(space, idA))
	if err != nil || frozen.Status.Phase != crdv1alpha1.SharedLayerPhaseReady || frozen.Spec.Backing != "" ||
		frozen.Spec.LVName != layer.LVName(idA) || frozen.Spec.VirtualSizeKib != 1<<20 {
		t.Fatalf("the frozen layer: %+v, %v", frozen, err)
	}
}

// A volume deleted under its take fails the take at once: the take can
// never complete, and a batch it is in fails with it (S46).
func TestTakeOfAVolumeGoneFails(t *testing.T) {
	t.Parallel()

	st := setup(t, nil)
	vol := volume(t, st)

	plan, err := take.NewPlan(&vol, ids())
	if err != nil {
		t.Fatal(err)
	}

	if _, err := step(t, st, plan); err != nil {
		t.Fatal(err)
	}

	if err := st.SharedVolumes().Delete(t.Context(), vname); err != nil {
		t.Fatal(err)
	}

	if _, err := step(t, st, plan); !errors.Is(err, take.ErrFailed) {
		t.Fatalf("the step of a volume gone: %v", err)
	}
}

// S9: a pristine top over a chain is not frozen again; the snapshot
// names the layer under it and nothing is written.
func TestTakeOfAPristineTopNamesTheLayerBelow(t *testing.T) {
	t.Parallel()

	st := setup(t, func(v *crdv1alpha1.SharedVolume) {
		v.Spec.Top = &crdv1alpha1.SharedVolumeTop{ID: idB, LVName: layer.LVName(idB), PhysicalSizeKib: 4096, Pristine: true}
		v.Spec.Chain = []crdv1alpha1.SharedChainEntry{{Layer: layer.ObjectName(space, idA), ID: idA, LVName: layer.LVName(idA)}}
	})
	frozenLayer(t, st, idA, "", nil)

	vol := volume(t, st)

	plan, err := take.NewPlan(&vol, ids())
	if err != nil || plan != (take.Plan{Frozen: idA}) {
		t.Fatalf("plan %+v, %v", plan, err)
	}

	res, err := step(t, st, plan)
	if err != nil || !res.Done || res.Layer != layer.ObjectName(space, idA) {
		t.Fatalf("%+v, %v", res, err)
	}

	if got := volume(t, st); got.Spec.Attach.Epoch != 3 || got.Spec.NextTop != nil {
		t.Fatalf("a pristine take wrote the volume: %+v", got.Spec)
	}
}

// A volume older than this phase has no top: its own LV is frozen.
func TestTakeOfAVolumeWithoutATop(t *testing.T) {
	t.Parallel()

	st := setup(t, func(v *crdv1alpha1.SharedVolume) { v.Spec.Top = nil })
	vol := volume(t, st)

	plan, err := take.NewPlan(&vol, ids())
	if err != nil || plan.Frozen != "0a0a0a0a" || plan.Next != "0b0b0b0b" {
		t.Fatalf("plan %+v, %v", plan, err)
	}

	_, _ = step(t, st, plan)
	created(t, st, plan.Next)

	res, err := step(t, st, plan)
	if err != nil || !res.Done {
		t.Fatalf("%+v, %v", res, err)
	}

	got := volume(t, st)
	if got.Spec.Chain[0].LVName != "pvc-1_00000" || got.Spec.Top.ID != plan.Next {
		t.Fatalf("%+v", got.Spec)
	}
}

// S25, review r2 N3: a take of a volume with a merge asks for the next
// top first, so the planner yields, then cancels the merge (epoch +1)
// and holds merges off its layers; the switch waits while the merge's
// records stand.
func TestATakeCancelsAMergeFirst(t *testing.T) {
	t.Parallel()

	st := setup(t, func(v *crdv1alpha1.SharedVolume) {
		v.Spec.Chain = []crdv1alpha1.SharedChainEntry{{Layer: layer.ObjectName(space, idB), ID: idB, LVName: layer.LVName(idB)}}
		v.Spec.Merge = &crdv1alpha1.SharedVolumeMerge{Kind: crdv1alpha1.SharedVolumeMergeStream, Layer: idB, Into: idA}
	})

	err := st.SharedLayers().Create(t.Context(), &crdv1alpha1.SharedLayer{
		ObjectMeta: metav1.ObjectMeta{Name: layer.ObjectName(space, idB)},
		Spec: crdv1alpha1.SharedLayerSpec{
			SharedSpaceID: space, ID: idB, LVName: layer.LVName(idB), VirtualSizeKib: 1 << 20,
			Merge: &crdv1alpha1.SharedLayerMerge{Volume: vname, Node: "node-a", Epoch: 3, Role: crdv1alpha1.SharedLayerMergeRoleStreamed},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	vol := volume(t, st)
	epoch := vol.Spec.Attach.Epoch

	plan, err := take.NewPlan(&vol, ids())
	if err != nil {
		t.Fatalf("plan: %v", err)
	}

	for range 2 {
		res, err := step(t, st, plan)
		if err != nil || res.Done {
			t.Fatalf("%+v, %v", res, err)
		}
	}

	if vol = volume(t, st); vol.Spec.Merge != nil || vol.Spec.NextTop == nil || vol.Spec.Attach.Epoch != epoch+1 {
		t.Fatalf("volume %+v", vol.Spec)
	}

	held, err := st.SharedLayers().Get(t.Context(), layer.ObjectName(space, idB))
	if err != nil || held.Spec.MergeHold == nil || held.Spec.MergeHold.Reason != layer.MergeHoldTakePending ||
		!held.Spec.MergeHold.Until.After(time.Now()) {
		t.Fatalf("no hold on the merge's layer: %+v, %v", held.Spec.MergeHold, err)
	}

	_, err = st.SharedLayers().Update(t.Context(), layer.ObjectName(space, idB), func(l *crdv1alpha1.SharedLayer) (bool, error) {
		l.Spec.Merge = nil

		return true, nil
	})
	if err != nil {
		t.Fatal(err)
	}

	_, err = step(t, st, plan)
	if err != nil || volume(t, st).Spec.NextTop == nil || volume(t, st).Spec.NextTop.ID != plan.Next {
		t.Fatalf("the take did not go on once the records went: %v, %+v", err, volume(t, st).Spec)
	}
}

// S7, S23: refused while attached on two nodes, or while another next
// top is pending.
func TestTakeRefusals(t *testing.T) {
	t.Parallel()

	for name, mutate := range map[string]func(*crdv1alpha1.SharedVolume){
		"attached on two nodes": func(v *crdv1alpha1.SharedVolume) {
			v.Spec.Attach = crdv1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{"node-a", "node-b"}, WriterNode: "node-a"}
		},
	} {
		st := setup(t, mutate)
		vol := volume(t, st)

		_, err := take.NewPlan(&vol, ids())
		if !errors.Is(err, take.ErrInUse) {
			t.Errorf("%s: %v", name, err)
		}
	}

	st := setup(t, func(v *crdv1alpha1.SharedVolume) {
		v.Spec.NextTop = &crdv1alpha1.SharedVolumeTop{ID: idB, LVName: layer.LVName(idB), PhysicalSizeKib: 4096}
	})

	_, err := step(t, st, take.Plan{Frozen: idA, Next: "0c0c0c0c"})
	if !errors.Is(err, take.ErrInUse) {
		t.Errorf("another next top: %v", err)
	}

	_, err = step(t, st, take.Plan{Frozen: "0c0c0c0c", Next: "0d0d0d0d"})
	if !errors.Is(err, take.ErrFailed) {
		t.Errorf("the top moved: %v", err)
	}
}

// S31: a next top the coordinator failed to create, at the generation
// of the ask, fails the take and is cleared; one of an older ask is not
// read as this one's.
func TestTakeFailsWithTheNextTop(t *testing.T) {
	t.Parallel()

	plan := take.Plan{Frozen: idA, Next: idB}

	for name, tc := range map[string]struct {
		generation int64
		fails      bool
	}{
		"this ask":     {generation: 5, fails: true},
		"an older ask": {generation: 4},
	} {
		st := setup(t, func(v *crdv1alpha1.SharedVolume) {
			v.Generation = 5
			v.Spec.NextTop = &crdv1alpha1.SharedVolumeTop{ID: idB, LVName: layer.LVName(idB), PhysicalSizeKib: 4096}
			v.Status.Conditions = []metav1.Condition{{
				Type: crdv1alpha1.SharedVolumeConditionNextTopCreated, Status: metav1.ConditionFalse,
				Reason: "LVCreateFailed", Message: "no space", ObservedGeneration: tc.generation,
			}}
		})

		_, err := step(t, st, plan)
		if errors.Is(err, take.ErrFailed) != tc.fails {
			t.Errorf("%s: %v", name, err)
		}

		if cleared := volume(t, st).Spec.NextTop == nil; cleared != tc.fails {
			t.Errorf("%s: next top cleared %v", name, cleared)
		}
	}
}

// Abandon clears only the take's own next top.
func TestAbandon(t *testing.T) {
	t.Parallel()

	st := setup(t, func(v *crdv1alpha1.SharedVolume) {
		v.Spec.NextTop = &crdv1alpha1.SharedVolumeTop{ID: idB, LVName: layer.LVName(idB), PhysicalSizeKib: 4096}
	})

	err := take.Abandon(t.Context(), st, vname, take.Plan{Frozen: idA, Next: "0c0c0c0c"})
	if err != nil || volume(t, st).Spec.NextTop == nil {
		t.Fatalf("another take's next top was cleared: %v", err)
	}

	err = take.Abandon(t.Context(), st, vname, take.Plan{Frozen: idA, Next: idB})
	if err != nil || volume(t, st).Spec.NextTop != nil {
		t.Fatalf("the take's own next top stayed: %v", err)
	}

	err = take.Abandon(t.Context(), st, "gone", take.Plan{Frozen: idA, Next: idB})
	if err != nil {
		t.Fatalf("a gone volume: %v", err)
	}
}

func TestParsePlan(t *testing.T) {
	t.Parallel()

	for _, plan := range []take.Plan{{Frozen: idA, Next: idB}, {Frozen: idA}} {
		got, ok := take.ParsePlan(plan.String())
		if !ok || got != plan {
			t.Errorf("%+v: %+v, %v", plan, got, ok)
		}
	}

	for _, bad := range []string{"", idA, ":" + idB} {
		if _, ok := take.ParsePlan(bad); ok {
			t.Errorf("%q parsed", bad)
		}
	}
}

// A take that stopped after creating the layer finds it again; a layer
// object of that name that is not the volume's top fails the take.
func TestTakeFindsItsLayer(t *testing.T) {
	t.Parallel()

	plan := take.Plan{Frozen: idA, Next: idB}

	for name, tc := range map[string]struct {
		lvName string
		fails  bool
	}{
		"its own": {lvName: layer.LVName(idA)},
		"a stray": {lvName: "bsl_other", fails: true},
	} {
		st := setup(t, func(v *crdv1alpha1.SharedVolume) {
			v.Spec.NextTop = &crdv1alpha1.SharedVolumeTop{ID: idB, LVName: layer.LVName(idB), PhysicalSizeKib: 4096}
			v.Status.NextTop = &crdv1alpha1.SharedVolumeTopStatus{ID: idB, LVUUID: "u", PhysicalSizeKib: 4096}
		})

		err := st.SharedLayers().Create(t.Context(), &crdv1alpha1.SharedLayer{
			ObjectMeta: metav1.ObjectMeta{Name: layer.ObjectName(space, idA)},
			Spec:       crdv1alpha1.SharedLayerSpec{SharedSpaceID: space, ID: idA, LVName: tc.lvName, VirtualSizeKib: 1 << 20},
		})
		if err != nil {
			t.Fatal(err)
		}

		res, err := step(t, st, plan)
		if errors.Is(err, take.ErrFailed) != tc.fails || res.Done == tc.fails {
			t.Errorf("%s: %+v, %v", name, res, err)
		}

		if moved := volume(t, st).Spec.Top.ID == idB; moved == tc.fails {
			t.Errorf("%s: the top moved %v", name, moved)
		}
	}
}

// S22: the take's write stands only on a chain consistent with the
// layers' backing links.
func TestTakeChecksTheChain(t *testing.T) {
	t.Parallel()

	st := setup(t, func(v *crdv1alpha1.SharedVolume) {
		v.Spec.Chain = []crdv1alpha1.SharedChainEntry{{Layer: layer.ObjectName(space, idB), ID: idB, LVName: layer.LVName(idB)}}
		v.Spec.NextTop = &crdv1alpha1.SharedVolumeTop{ID: "0000000c", LVName: layer.LVName("0000000c"), PhysicalSizeKib: 4096}
		v.Status.NextTop = &crdv1alpha1.SharedVolumeTopStatus{ID: "0000000c", LVUUID: "u", PhysicalSizeKib: 4096}
	})

	// The chain's layer is being removed.
	err := st.SharedLayers().Create(t.Context(), &crdv1alpha1.SharedLayer{
		ObjectMeta: metav1.ObjectMeta{Name: layer.ObjectName(space, idB)},
		Spec: crdv1alpha1.SharedLayerSpec{
			SharedSpaceID: space, ID: idB, LVName: layer.LVName(idB), VirtualSizeKib: 1 << 20, Removing: true,
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	_, err = step(t, st, take.Plan{Frozen: idA, Next: "0000000c"})
	if !errors.Is(err, take.ErrFailed) || !errors.Is(err, layer.ErrReferenceRefused) {
		t.Fatalf("%v", err)
	}
}

// Only a pristine top over a chain names the layer below; a written top,
// or a pristine top over nothing, is frozen.
func TestPlanFreezesUnlessPristineOverAChain(t *testing.T) {
	t.Parallel()

	below := []crdv1alpha1.SharedChainEntry{{Layer: layer.ObjectName(space, idB), ID: idB, LVName: layer.LVName(idB)}}

	for name, mutate := range map[string]func(*crdv1alpha1.SharedVolume){
		"written over a chain":  func(v *crdv1alpha1.SharedVolume) { v.Spec.Chain = below },
		"pristine over nothing": func(v *crdv1alpha1.SharedVolume) { v.Spec.Top.Pristine = true },
	} {
		st := setup(t, mutate)
		vol := volume(t, st)

		plan, err := take.NewPlan(&vol, ids())
		if err != nil || plan.Frozen != idA || plan.Next == "" {
			t.Errorf("%s: %+v, %v", name, plan, err)
		}
	}
}

// A report of an older next top is not this one's; a pristine plan whose
// layer is no longer under the top fails.
func TestTakeWaitsForItsOwnNextTop(t *testing.T) {
	t.Parallel()

	st := setup(t, func(v *crdv1alpha1.SharedVolume) {
		v.Spec.NextTop = &crdv1alpha1.SharedVolumeTop{ID: idB, LVName: layer.LVName(idB), PhysicalSizeKib: 4096}
		v.Status.NextTop = &crdv1alpha1.SharedVolumeTopStatus{ID: "0000000c", LVUUID: "u", PhysicalSizeKib: 4096}
	})

	res, err := step(t, st, take.Plan{Frozen: idA, Next: idB})
	if err != nil || res.Done || volume(t, st).Spec.Top.ID != idA {
		t.Fatalf("an older report was taken: %+v, %v", res, err)
	}

	st = setup(t, func(v *crdv1alpha1.SharedVolume) {
		v.Spec.Chain = []crdv1alpha1.SharedChainEntry{{Layer: layer.ObjectName(space, idB), ID: idB, LVName: layer.LVName(idB)}}
	})

	_, err = step(t, st, take.Plan{Frozen: "0000000c"})
	if !errors.Is(err, take.ErrFailed) {
		t.Fatalf("a pristine plan without its layer: %v", err)
	}
}
