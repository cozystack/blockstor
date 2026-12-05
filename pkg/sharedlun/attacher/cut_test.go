// SPDX-License-Identifier: Apache-2.0

package attacher_test

import (
	"slices"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/qsd/supervisor"
	"github.com/cozystack/blockstor/pkg/sharedlun/layer"
	"github.com/cozystack/blockstor/pkg/sharedlun/thin"
)

const (
	cutID    = "5e1f0a22"
	otherKey = "pvc-2-00001"
)

// cutNow is the writer's clock in the tests of cuts.
func cutNow() time.Time { return time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC) }

// cutSnapshot records an online snapshot of the thin env's volume in a
// cut with a volume of another definition, on node, until deadline.
func cutSnapshot(t *testing.T, e *env, node string, deadline time.Time, withOther bool) {
	t.Helper()

	snapshotOnline(t, e)

	if withOther {
		other := &crdv1alpha1.SharedVolume{
			ObjectMeta: metav1.ObjectMeta{Name: otherKey},
			Spec: crdv1alpha1.SharedVolumeSpec{
				SharedSpaceID: "san-a", ResourceDefinition: "pvc-2", VolumeNumber: 1,
				Format: crdv1alpha1.SharedVolumeFormatQcow2, VirtualSizeKib: 10 << 20,
			},
		}

		if err := e.cli.Create(t.Context(), other); err != nil {
			t.Fatal(err)
		}
	}

	var vol crdv1alpha1.SharedVolume

	if err := e.cli.Get(t.Context(), client.ObjectKey{Name: volKey}, &vol); err != nil {
		t.Fatal(err)
	}

	vol.Spec.Cut = &crdv1alpha1.SharedVolumeCut{
		ID: cutID, Node: node, Volumes: []string{volKey, otherKey}, Deadline: metav1.NewTime(deadline),
	}

	if err := e.cli.Update(t.Context(), &vol); err != nil {
		t.Fatal(err)
	}
}

// S24: the writer puts the switch of a volume in a cut of its node into
// the cut, naming the cut's volumes as the pod does, and reports how the
// cut ended once the daemon runs the new top.
func TestTheWriterPutsTheSwitchIntoItsCut(t *testing.T) {
	t.Parallel()

	e, fake := newThinEnv(t, crdv1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{self}, WriterNode: self})
	e.att.Now = cutNow
	oldTop, newTop := "/dev/"+vgName+"/"+lvName, "/dev/"+vgName+"/"+layer.LVName(topC)
	fake.graph = &supervisor.Graph{Top: oldTop, Live: true}

	if _, err := e.sync(t); err != nil {
		t.Fatal(err)
	}

	cutSnapshot(t, e, self, cutNow().Add(time.Minute), true)

	if _, err := e.sync(t); err != nil {
		t.Fatal(err)
	}

	got := fake.got.Cut
	want := []string{thin.VDUSEName(rdName, 0), thin.VDUSEName("pvc-2", 1)}

	if got == nil || got.ID != cutID || !slices.Equal(got.Volumes, want) || !got.Expires.Equal(cutNow().Add(time.Minute)) {
		t.Fatalf("cut = %+v", got)
	}

	if rep := sharedOf(e.replica(t, self)); rep.ObservedEpoch != 3 || rep.Cut != nil {
		t.Fatalf("reported while staged: %+v", rep)
	}

	fake.graph = &supervisor.Graph{Top: newTop, Live: true}

	// Neither another cut's end nor a cut still running is reported.
	for _, status := range []supervisor.CutStatus{
		{ID: "0a0a0a0a", Result: supervisor.CutTaken},
		{ID: cutID},
	} {
		fake.cut = &status

		if _, err := e.sync(t); err != nil {
			t.Fatal(err)
		}

		if rep := sharedOf(e.replica(t, self)); rep.Cut != nil {
			t.Fatalf("reported %+v: %+v", status, rep)
		}
	}

	fake.cut = &supervisor.CutStatus{ID: cutID, Result: supervisor.CutTaken}

	if _, err := e.sync(t); err != nil {
		t.Fatal(err)
	}

	rep := sharedOf(e.replica(t, self))
	if rep.ObservedEpoch != 4 || rep.Cut == nil || rep.Cut.ID != cutID || rep.Cut.Result != crdv1alpha1.ResourceSharedCutTaken {
		t.Fatalf("after the cut: %+v", rep)
	}

	fake.cut = &supervisor.CutStatus{ID: cutID, Result: supervisor.CutFailed, Message: "deadline"}

	if _, err := e.sync(t); err != nil {
		t.Fatal(err)
	}

	if rep := sharedOf(e.replica(t, self)); rep.Cut == nil || rep.Cut.Result != crdv1alpha1.ResourceSharedCutFailed ||
		rep.Cut.Message != "deadline" {
		t.Fatalf("a failed cut: %+v", rep)
	}
}

// S24: a cut of another node, one past its deadline, or one with a
// volume gone switches the volume alone.
func TestTheWriterSwitchesAloneOutsideItsCut(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		node      string
		deadline  time.Time
		withOther bool
	}{
		"other node":    {node: "n2", deadline: cutNow().Add(time.Minute), withOther: true},
		"past deadline": {node: self, deadline: cutNow(), withOther: true},
		"volume gone":   {node: self, deadline: cutNow().Add(time.Minute)},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			e, fake := newThinEnv(t, crdv1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{self}, WriterNode: self})
			e.att.Now = cutNow

			cutSnapshot(t, e, tc.node, tc.deadline, tc.withOther)

			if _, err := e.sync(t); err != nil {
				t.Fatal(err)
			}

			if fake.got == nil || fake.got.Cut != nil {
				t.Fatalf("got = %+v", fake.got)
			}
		})
	}
}
