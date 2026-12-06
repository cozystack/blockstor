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

const cutID = "c0ffee00"

func newCut(node string) *take.Cut {
	return &take.Cut{
		ID: cutID, Node: node, Volumes: []string{vname, "pvc-2-00000"},
		Deadline: time.Now().Add(take.CutDeadline).UTC().Truncate(time.Second),
	}
}

// cutStep is the step of an online take in cut.
func cutStep(t *testing.T, st *store.InMemory, writer *writerReport, plan take.Plan, cut *take.Cut) (take.Result, error) {
	t.Helper()

	return take.Step(t.Context(), st, writer.reports, vname, plan, cut, time.Now()) //nolint:wrapcheck // the step's own answer
}

const other = "pvc-2-00000"

// otherOfTheCut is the cut's other volume, its next top created when
// ready.
func otherOfTheCut(t *testing.T, st *store.InMemory, ready bool) {
	t.Helper()

	vol := &crdv1alpha1.SharedVolume{ObjectMeta: metav1.ObjectMeta{Name: other}}
	vol.Spec = crdv1alpha1.SharedVolumeSpec{
		SharedSpaceID: space, ResourceDefinition: "pvc-2", Format: crdv1alpha1.SharedVolumeFormatQcow2,
		VirtualSizeKib: 1 << 20, PhysicalSizeKib: 4096, MaxPhysicalSizeKib: 1 << 21,
		Attach:  crdv1alpha1.SharedVolumeAttach{Epoch: 3},
		Top:     &crdv1alpha1.SharedVolumeTop{ID: "0e0e0e0e", LVName: layer.LVName("0e0e0e0e"), PhysicalSizeKib: 4096},
		NextTop: &crdv1alpha1.SharedVolumeTop{ID: "0f0f0f0f", LVName: layer.LVName("0f0f0f0f"), PhysicalSizeKib: 4096},
	}

	err := st.SharedVolumes().Create(t.Context(), vol)
	if err != nil {
		t.Fatal(err)
	}

	if ready {
		createdOn(t, st, other, "0f0f0f0f")
	}
}

// createdOn is the coordinator's report of the next top id of name.
func createdOn(t *testing.T, st *store.InMemory, name, id string) {
	t.Helper()

	err := st.SharedVolumes().PatchStatus(t.Context(), name, func(s *crdv1alpha1.SharedVolumeStatus) {
		s.NextTop = &crdv1alpha1.SharedVolumeTopStatus{ID: id, LVUUID: "uuid-" + id, PhysicalSizeKib: 4096}
	})
	if err != nil {
		t.Fatal(err)
	}
}

// switchedInCut runs an online take of the volume in cut up to its
// switch: the record holds the new top and the cut.
func switchedInCut(t *testing.T, cut *take.Cut) (*store.InMemory, *writerReport, take.Plan) {
	t.Helper()

	st := setup(t, attached)
	otherOfTheCut(t, st, true)
	vol := volume(t, st)
	writer := &writerReport{epoch: 3, top: idA}

	plan, err := take.NewPlan(&vol, ids())
	if err != nil {
		t.Fatal(err)
	}

	if _, err := cutStep(t, st, writer, plan, cut); err != nil {
		t.Fatal(err)
	}

	created(t, st, plan.Next)

	if res, err := cutStep(t, st, writer, plan, cut); err != nil || res.Done {
		t.Fatalf("the switch: %+v, %v", res, err)
	}

	return st, writer, plan
}

// S24: the switch of a volume of a cut records the cut with the new
// top, and the take is done only once the writer says the cut ran.
func TestATakeInACutWaitsForTheWritersWord(t *testing.T) {
	t.Parallel()

	cut := newCut("node-a")
	st, writer, plan := switchedInCut(t, cut)

	got := volume(t, st).Spec.Cut
	if got == nil || got.ID != cutID || got.Node != "node-a" || len(got.Volumes) != 2 || !got.Deadline.Time.Equal(cut.Deadline) {
		t.Fatalf("the cut on the record: %+v", got)
	}

	// The new top live is not enough while the cut has not ended, nor
	// is the end of another cut.
	writer.epoch, writer.top = 4, plan.Next

	for _, report := range []*crdv1alpha1.ResourceSharedCut{nil, {ID: "0bad0bad", Result: crdv1alpha1.ResourceSharedCutTaken}} {
		writer.cut = report

		if res, err := cutStep(t, st, writer, plan, cut); err != nil || res.Done {
			t.Fatalf("done on %+v: %+v, %v", report, res, err)
		}
	}

	writer.cut = &crdv1alpha1.ResourceSharedCut{ID: cutID, Result: crdv1alpha1.ResourceSharedCutTaken}

	res, err := cutStep(t, st, writer, plan, cut)
	if err != nil || !res.Done || res.Layer != layer.ObjectName(space, idA) {
		t.Fatalf("after the cut: %+v, %v", res, err)
	}

	err = take.ClearCut(t.Context(), st, vname, cutID)
	if err != nil {
		t.Fatal(err)
	}

	if after := volume(t, st); after.Spec.Cut != nil || after.Spec.Attach.Epoch != 4 {
		t.Fatalf("after the clear: %+v", after.Spec)
	}
}

// S24: a take in a cut never completes alone: a cut the writer reports
// failed, one cleared from the record, or a volume written elsewhere
// fails it.
func TestATakeInACutFailsWithItsCut(t *testing.T) {
	t.Parallel()

	for name, change := range map[string]func(*testing.T, *store.InMemory, *writerReport){
		"failed": func(_ *testing.T, _ *store.InMemory, w *writerReport) {
			w.cut = &crdv1alpha1.ResourceSharedCut{ID: cutID, Result: crdv1alpha1.ResourceSharedCutFailed, Message: "deadline"}
		},
		"cleared": func(t *testing.T, st *store.InMemory, _ *writerReport) {
			t.Helper()

			if err := take.ClearCut(t.Context(), st, vname, "0bad0bad"); err != nil {
				t.Fatal(err)
			}

			if volume(t, st).Spec.Cut == nil {
				t.Fatal("another cut's clear took this one")
			}

			if err := take.ClearCut(t.Context(), st, vname, cutID); err != nil {
				t.Fatal(err)
			}
		},
		"moved": func(t *testing.T, st *store.InMemory, _ *writerReport) {
			t.Helper()

			_, err := st.SharedVolumes().UpdateChain(t.Context(), vname,
				func(fresh *crdv1alpha1.SharedVolume) (store.ChainWrite, bool, error) {
					next := store.ChainOf(fresh)
					next.Attach.Epoch++
					next.Attach.WriterNode, next.Attach.Nodes = "", nil
					next.Attach.Releasing = []crdv1alpha1.SharedVolumeRelease{{Node: "node-a", SinceEpoch: next.Attach.Epoch}}

					return next, true, nil
				})
			if err != nil {
				t.Fatal(err)
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			cut := newCut("node-a")
			st, writer, plan := switchedInCut(t, cut)
			writer.epoch, writer.top = 4, plan.Next
			change(t, st, writer)

			if res, err := cutStep(t, st, writer, plan, cut); !errors.Is(err, take.ErrFailed) {
				t.Fatalf("%+v, %v", res, err)
			}
		})
	}
}

// S24: a volume written on another node than its cut's is not switched.
func TestATakeInACutOfAnotherNodeFails(t *testing.T) {
	t.Parallel()

	st := setup(t, attached)
	otherOfTheCut(t, st, true)
	vol := volume(t, st)
	cut := newCut("node-b")
	writer := &writerReport{epoch: 3, top: idA}

	plan, err := take.NewPlan(&vol, ids())
	if err != nil {
		t.Fatal(err)
	}

	if _, err := cutStep(t, st, writer, plan, cut); err != nil {
		t.Fatal(err)
	}

	created(t, st, plan.Next)

	if _, err := cutStep(t, st, writer, plan, cut); !errors.Is(err, take.ErrFailed) {
		t.Fatalf("err = %v", err)
	}

	if after := volume(t, st); after.Spec.Top.ID != idA || after.Spec.Cut != nil {
		t.Fatalf("switched: %+v", after.Spec)
	}
}

// S24, review r2 MINOR 8: a switch in a cut is not written once too
// little of the cut is left for its writer to run it in the cut.
func TestATakeInACutPastItsDeadlineFails(t *testing.T) {
	t.Parallel()

	st := setup(t, attached)
	otherOfTheCut(t, st, true)
	vol := volume(t, st)
	cut := newCut("node-a")
	cut.Deadline = time.Now().Add(take.CutSwitchMargin / 2)
	writer := &writerReport{epoch: 3, top: idA}

	plan, err := take.NewPlan(&vol, ids())
	if err != nil {
		t.Fatal(err)
	}

	if _, err := cutStep(t, st, writer, plan, cut); err != nil {
		t.Fatal(err)
	}

	created(t, st, plan.Next)

	if _, err := cutStep(t, st, writer, plan, cut); !errors.Is(err, take.ErrFailed) {
		t.Fatalf("err = %v", err)
	}

	if after := volume(t, st); after.Spec.Top.ID != idA || after.Spec.Cut != nil {
		t.Fatalf("switched: %+v", after.Spec)
	}
}

// S24, review r1 M4: a volume of a cut writes its switch only once every
// volume of the cut has its new top created, or switched in the cut: a
// volume staged on its old top does not wait for the creation of the
// others' tops. A volume of the cut that is gone fails the take.
func TestATakeInACutWaitsForEveryNewTop(t *testing.T) {
	t.Parallel()

	st := setup(t, attached)
	otherOfTheCut(t, st, false)
	vol := volume(t, st)
	cut := newCut("node-a")
	writer := &writerReport{epoch: 3, top: idA}

	plan, err := take.NewPlan(&vol, ids())
	if err != nil {
		t.Fatal(err)
	}

	if _, err := cutStep(t, st, writer, plan, cut); err != nil {
		t.Fatal(err)
	}

	created(t, st, plan.Next)

	if res, err := cutStep(t, st, writer, plan, cut); err != nil || res.Done {
		t.Fatalf("%+v, %v", res, err)
	}

	// An older next top's report, then one without its LV, are not the
	// new top created.
	for _, status := range []crdv1alpha1.SharedVolumeTopStatus{
		{ID: "0d0d0d0d", LVUUID: "uuid-0d0d0d0d"}, {ID: "0f0f0f0f"},
	} {
		err = st.SharedVolumes().PatchStatus(t.Context(), other, func(s *crdv1alpha1.SharedVolumeStatus) { s.NextTop = &status })
		if err != nil {
			t.Fatal(err)
		}

		if _, err := cutStep(t, st, writer, plan, cut); err != nil {
			t.Fatal(err)
		}

		if after := volume(t, st); after.Spec.Top.ID != idA || after.Spec.Cut != nil {
			t.Fatalf("switched before the other new top (%+v): %+v", status, after.Spec)
		}
	}

	createdOn(t, st, other, "0f0f0f0f")

	if _, err := cutStep(t, st, writer, plan, cut); err != nil {
		t.Fatal(err)
	}

	if after := volume(t, st); after.Spec.Top.ID != plan.Next || after.Spec.Cut == nil {
		t.Fatalf("not switched: %+v", after.Spec)
	}

	// The other volume switched first: in this cut, its next top is its
	// top now; in another cut, it is not this cut's.
	for otherCut, want := range map[string]bool{cutID: true, "0bad0bad": false} {
		st3 := setup(t, attached)
		otherOfTheCut(t, st3, false)
		_, err = st3.SharedVolumes().UpdateChain(t.Context(), other, func(fresh *crdv1alpha1.SharedVolume) (store.ChainWrite, bool, error) {
			next := store.ChainOf(fresh)
			next.Top, next.NextTop = fresh.Spec.NextTop, nil
			next.Chain = []crdv1alpha1.SharedChainEntry{{Layer: layer.ObjectName(space, "0e0e0e0e"), ID: "0e0e0e0e", LVName: layer.LVName("0e0e0e0e")}}
			next.Cut = &crdv1alpha1.SharedVolumeCut{ID: otherCut, Node: "node-a", Volumes: cut.Volumes, Deadline: metav1.NewTime(cut.Deadline)}
			next.Attach = *fresh.Spec.Attach.DeepCopy()
			next.Attach.Epoch++

			return next, true, nil
		})
		if err != nil {
			t.Fatal(err)
		}

		vol3 := volume(t, st3)

		plan3, err := take.NewPlan(&vol3, ids())
		if err != nil {
			t.Fatal(err)
		}

		if _, err := cutStep(t, st3, writer, plan3, cut); err != nil {
			t.Fatal(err)
		}

		created(t, st3, plan3.Next)

		if _, err := cutStep(t, st3, writer, plan3, cut); err != nil {
			t.Fatal(err)
		}

		if after := volume(t, st3); (after.Spec.Top.ID == plan3.Next) != want {
			t.Fatalf("the other in cut %s: %+v", otherCut, after.Spec)
		}
	}

	gone := newCut("node-a")
	gone.Volumes = []string{vname, "pvc-9-00000"}
	st2 := setup(t, attached)
	vol2 := volume(t, st2)

	plan2, err := take.NewPlan(&vol2, ids())
	if err != nil {
		t.Fatal(err)
	}

	if _, err := cutStep(t, st2, writer, plan2, gone); err != nil {
		t.Fatal(err)
	}

	created(t, st2, plan2.Next)

	if _, err := cutStep(t, st2, writer, plan2, gone); !errors.Is(err, take.ErrFailed) {
		t.Fatalf("a gone volume of the cut: %v", err)
	}
}

// S24: a volume the cut does not list switches alone.
func TestAVolumeOutsideTheCutSwitchesAlone(t *testing.T) {
	t.Parallel()

	cut := newCut("node-a")
	cut.Volumes = []string{"pvc-2-00000", "pvc-3-00000"}
	st, writer, plan := switchedInCut(t, cut)

	if got := volume(t, st).Spec.Cut; got != nil {
		t.Fatalf("cut = %+v", got)
	}

	writer.epoch, writer.top = 4, plan.Next

	if res, err := cutStep(t, st, writer, plan, cut); err != nil || !res.Done {
		t.Fatalf("%+v, %v", res, err)
	}
}

func TestParseCut(t *testing.T) {
	t.Parallel()

	cut := newCut("node-a")

	got, err := take.ParseCut(cut.String())
	if err != nil || got.ID != cut.ID || got.Node != cut.Node || len(got.Volumes) != 2 || !got.Deadline.Equal(cut.Deadline) {
		t.Fatalf("%+v, %v", got, err)
	}

	for _, bad := range []string{
		"", "{", `{"node":"n","volumes":["a","b"],"deadline":"2026-12-05T12:00:00Z"}`,
		`{"id":"c0ffee00","volumes":["a","b"],"deadline":"2026-12-05T12:00:00Z"}`,
		`{"id":"c0ffee00","node":"n","volumes":["a"],"deadline":"2026-12-05T12:00:00Z"}`,
		`{"id":"c0ffee00","node":"n","volumes":["a","b"]}`,
	} {
		if _, err := take.ParseCut(bad); !errors.Is(err, take.ErrFailed) {
			t.Fatalf("%q: %v", bad, err)
		}
	}
}
