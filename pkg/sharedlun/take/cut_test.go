// SPDX-License-Identifier: Apache-2.0

package take_test

import (
	"errors"
	"testing"
	"time"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/sharedlun/layer"
	"github.com/cozystack/blockstor/pkg/sharedlun/take"
	"github.com/cozystack/blockstor/pkg/store"
)

const cutID = "c0ffee00"

func newCut(node string) *take.Cut {
	return &take.Cut{
		ID: cutID, Node: node, Volumes: []string{vname, "pvc-2-00000"},
		Deadline: time.Date(2026, 12, 5, 12, 2, 0, 0, time.UTC),
	}
}

// cutStep is the step of an online take in cut.
func cutStep(t *testing.T, st *store.InMemory, writer *writerReport, plan take.Plan, cut *take.Cut) (take.Result, error) {
	t.Helper()

	return take.Step(t.Context(), st, writer.reports, vname, plan, cut) //nolint:wrapcheck // the step's own answer
}

// switchedInCut runs an online take of the volume in cut up to its
// switch: the record holds the new top and the cut.
func switchedInCut(t *testing.T, cut *take.Cut) (*store.InMemory, *writerReport, take.Plan) {
	t.Helper()

	st := setup(t, attached)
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
