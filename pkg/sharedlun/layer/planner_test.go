// SPDX-License-Identifier: Apache-2.0

package layer_test

import (
	"context"
	"errors"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/sharedlun/layer"
	"github.com/cozystack/blockstor/pkg/store"
)

// planWorld is volume vm-a-0001 over A and B, attached on n1 alone at
// epoch 3, in a space with room and an enforced fence.
func planWorld() *layer.World {
	vol := volume("vm-a-0001", "0000000a", "0000000b")
	vol.Spec.Attach = crdv1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{writer}, WriterNode: writer}

	return &layer.World{
		Volumes: []crdv1alpha1.SharedVolume{vol},
		Layers:  []crdv1alpha1.SharedLayer{frozen("0000000a", ""), frozen("0000000b", "0000000a")},
		Spaces: map[string]*crdv1alpha1.SharedSpace{space: {
			ObjectMeta: metav1.ObjectMeta{Name: space},
			Spec:       crdv1alpha1.SharedSpaceSpec{VGName: "san_a", ReservationsEnforced: true},
			Status:     crdv1alpha1.SharedSpaceStatus{TotalCapacity: 1 << 30, FreeCapacity: 1 << 29},
		}},
	}
}

func layerIn(w *layer.World, id string) *crdv1alpha1.SharedLayer {
	for i := range w.Layers {
		if w.Layers[i].Spec.ID == id {
			return &w.Layers[i]
		}
	}

	panic("no layer " + id)
}

func planNow() time.Time { return time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC) }

// capped gives the volume the cap limit, its current top the LV top,
// the hidden layer B the LV hidden and the space free KiB free with no
// reserve.
func capped(limit, top, hidden, free int64) func(w *layer.World) {
	return func(w *layer.World) {
		vol := &w.Volumes[0]
		vol.Spec.MaxPhysicalSizeKib = limit
		vol.Status.Top = &crdv1alpha1.SharedVolumeTopStatus{ID: vol.Spec.Top.ID, PhysicalSizeKib: top}
		layerIn(w, "0000000b").Status.PhysicalSizeKib = hidden
		w.Spaces[space].Status = crdv1alpha1.SharedSpaceStatus{TotalCapacity: 1 << 30, FreeCapacity: free}
	}
}

// baseCapped gives the volume the cap limit, the commit's base A the LV
// base, the committed layer B the LV committed and the space free KiB
// free with no reserve.
func baseCapped(limit, base, committed, free int64) func(w *layer.World) {
	return func(w *layer.World) {
		w.Volumes[0].Spec.MaxPhysicalSizeKib = limit
		layerIn(w, "0000000a").Status.PhysicalSizeKib = base
		layerIn(w, "0000000b").Status.PhysicalSizeKib = committed
		w.Spaces[space].Status = crdv1alpha1.SharedSpaceStatus{TotalCapacity: 1 << 30, FreeCapacity: free}
	}
}

func name(id string) string { return layer.ObjectName(space, id) }

// 8.2: a hidden layer with one direct dependant is merged: by a commit
// when it backs a frozen layer of a linear segment of one volume, by a
// stream when it backs a volume's top; a layer a snapshot names, or with
// no dependant, is not planned.
func TestThePlannerChoosesTheMerge(t *testing.T) {
	t.Parallel()

	commit := layer.Merge{
		Volume: "vm-a-0001", Node: writer, Epoch: 3, Kind: crdv1alpha1.SharedVolumeMergeCommit,
		Layer: name("0000000a"), Into: name("0000000b"),
	}
	stream := layer.Merge{
		Volume: "vm-a-0001", Node: writer, Epoch: 3, Kind: crdv1alpha1.SharedVolumeMergeStream, Layer: name("0000000b"),
	}

	for _, tc := range []struct {
		name  string
		world func(w *layer.World)
		layer string
		want  *layer.Merge
	}{
		{name: "a commit", layer: "0000000a", want: &commit},
		{name: "a commit under a frozen layer", world: func(w *layer.World) {
			w.Volumes[0].Spec.Chain = entries("0000000a", "0000000b", "0000000c")
			w.Layers = append(w.Layers, frozen("0000000c", "0000000b"))
		}, layer: "0000000a", want: &layer.Merge{
			Volume: "vm-a-0001", Node: writer, Epoch: 3, Kind: crdv1alpha1.SharedVolumeMergeCommit,
			Layer: name("0000000a"), Into: name("0000000b"), Above: name("0000000c"),
		}},
		{name: "a stream", layer: "0000000b", want: &stream},
		{name: "a stream on an unenforced fence", world: func(w *layer.World) {
			w.Spaces[space].Spec.ReservationsEnforced = false
		}, layer: "0000000b", want: &layer.Merge{
			Volume: "vm-a-0001", Node: writer, Epoch: 3, Kind: crdv1alpha1.SharedVolumeMergeStream, Layer: name("0000000b"),
		}},
		{name: "a snapshot names it", world: func(w *layer.World) {
			w.Snaps = []store.SnapshotLayerRef{{Definition: "vm-a", Snapshot: "s1", Layer: name("0000000a")}}
		}, layer: "0000000a"},
		{name: "no dependant", world: func(w *layer.World) {
			w.Layers = append(w.Layers, frozen("0000000c", ""))
		}, layer: "0000000c"},
		{name: "an unknown layer", layer: "0000000f"},
		{name: "an expired hold", world: func(w *layer.World) {
			layerIn(w, "0000000b").Spec.MergeHold = &crdv1alpha1.SharedLayerMergeHold{
				Reason: layer.MergeHoldHolderPending, Until: metav1.NewTime(planNow()),
			}
		}, layer: "0000000a", want: &commit},
		{name: "exactly enough room", world: func(w *layer.World) {
			layerIn(w, "0000000b").Status.PhysicalSizeKib = 1000
			w.Spaces[space].Status = crdv1alpha1.SharedSpaceStatus{TotalCapacity: 10000, FreeCapacity: 1001}
		}, layer: "0000000a", want: &commit},
		{name: "another volume's record elsewhere", world: func(w *layer.World) {
			w.Layers = append(w.Layers, frozen("0000000c", ""))
			layerIn(w, "0000000c").Spec.Merge = &crdv1alpha1.SharedLayerMerge{Volume: "vm-b-0002", Node: "n2", Epoch: 2}
		}, layer: "0000000a", want: &commit},
		{name: "room past the reserve", world: func(w *layer.World) {
			layerIn(w, "0000000b").Status.PhysicalSizeKib = 1000
			w.Spaces[space].Spec.Qcow2.GrowthReservePercent = 10
			w.Spaces[space].Status = crdv1alpha1.SharedSpaceStatus{TotalCapacity: 10000, FreeCapacity: 2001}
		}, layer: "0000000a", want: &commit},
		// A top at its cap takes nothing from a stream, however large H.
		{
			name: "a stream into a top at its cap", world: capped(1118208, 1118208, 1118208, 94208),
			layer: "0000000b", want: &stream,
		},
		// A top below its cap takes at most its room to the cap.
		{
			name: "a stream needs the top's room to its cap", world: capped(10000, 9000, 5000, 1001),
			layer: "0000000b", want: &stream,
		},
		// H's image's end bounds a stream's data below its LV.
		{name: "a stream needs H's allocation", world: func(w *layer.World) {
			capped(10000, 4096, 5000, 501)(w)
			layerIn(w, "0000000b").Status.AllocatedKib = 500
		}, layer: "0000000b", want: &stream},
		// A commit's base takes at most its room to the cap.
		{
			name: "a commit needs the base's room to its cap", world: baseCapped(10000, 9000, 5000, 1001),
			layer: "0000000a", want: &commit,
		},
		{
			name: "a commit into a base at its cap", world: baseCapped(10000, 10000, 5000, 1),
			layer: "0000000a", want: &commit,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			w := planWorld()
			if tc.world != nil {
				tc.world(w)
			}

			got, err := layer.PlanMerge(w, name(tc.layer), planNow())
			if err != nil {
				t.Fatal(err)
			}

			if (got == nil) != (tc.want == nil) || (got != nil && *got != *tc.want) {
				t.Fatalf("plan %+v, want %+v", got, tc.want)
			}
		})
	}
}

// 8.2, when a merge does not run: each skip answers its reason.
func TestThePlannerSaysWhyAMergeWaits(t *testing.T) {
	t.Parallel()

	other := func(chain ...string) crdv1alpha1.SharedVolume {
		vol := volume("vm-b-0002", chain...)
		vol.Spec.Attach = crdv1alpha1.SharedVolumeAttach{Epoch: 1, Nodes: []string{"n2"}, WriterNode: "n2"}

		return vol
	}
	room := func(free, pct int64) func(w *layer.World) {
		return func(w *layer.World) {
			layerIn(w, "0000000b").Status.PhysicalSizeKib = 1000
			w.Spaces[space].Spec.Qcow2.GrowthReservePercent = int32(pct)
			w.Spaces[space].Status = crdv1alpha1.SharedSpaceStatus{TotalCapacity: 10000, FreeCapacity: free}
		}
	}

	for _, tc := range []struct {
		name   string
		world  func(w *layer.World)
		layer  string
		reason string
	}{
		{name: "two dependants", world: func(w *layer.World) {
			w.Layers = append(w.Layers, frozen("0000000c", "0000000a"))
		}, reason: layer.WaitDependants},
		{name: "a top read by two volumes", world: func(w *layer.World) {
			w.Volumes = append(w.Volumes, other("0000000a", "0000000b"))
		}, reason: layer.WaitSegmentShared},
		{name: "a segment held by two volumes", world: func(w *layer.World) {
			layerIn(w, "0000000b").Spec.Releasing = []crdv1alpha1.SharedLayerRelease{{Volume: "vm-b-0002", SinceEpoch: 1}}
		}, reason: layer.WaitSegmentShared},
		{name: "C read by a layer beside the top", world: func(w *layer.World) {
			// A layer the volume dropped and still releases.
			w.Layers = append(w.Layers, frozen("0000000c", "0000000b"))
			layerIn(w, "0000000c").Spec.Releasing = []crdv1alpha1.SharedLayerRelease{{Volume: "vm-a-0001", SinceEpoch: 1}}
		}, reason: layer.WaitSegmentShared},
		{name: "the whole segment held by two volumes", world: func(w *layer.World) {
			for _, id := range []string{"0000000a", "0000000b"} {
				layerIn(w, id).Spec.Releasing = []crdv1alpha1.SharedLayerRelease{{Volume: "vm-b-0002", SinceEpoch: 1}}
			}
		}, reason: layer.WaitSegmentShared},
		{name: "a segment held by different volumes", world: func(w *layer.World) {
			w.Volumes[0].Spec.Chain = nil
			w.Volumes = append(w.Volumes, other())
			w.Layers = append(w.Layers, frozen("0000000c", "0000000b"))
			layerIn(w, "0000000a").Spec.Releasing = []crdv1alpha1.SharedLayerRelease{{Volume: "vm-a-0001", SinceEpoch: 1}}
			for _, id := range []string{"0000000b", "0000000c"} {
				layerIn(w, id).Spec.Releasing = []crdv1alpha1.SharedLayerRelease{{Volume: "vm-b-0002", SinceEpoch: 1}}
			}
		}, reason: layer.WaitSegmentShared},
		{name: "a frozen layer above held by two volumes", world: func(w *layer.World) {
			w.Volumes[0].Spec.Chain = entries("0000000a", "0000000b", "0000000c")
			w.Layers = append(w.Layers, frozen("0000000c", "0000000b"))
			layerIn(w, "0000000c").Spec.Releasing = []crdv1alpha1.SharedLayerRelease{{Volume: "vm-b-0002", SinceEpoch: 1}}
		}, reason: layer.WaitSegmentShared},
		{name: "a segment of a volume that is gone", world: func(w *layer.World) {
			w.Volumes = nil
			w.Layers = append(w.Layers, frozen("0000000c", "0000000b"))
			for _, id := range []string{"0000000a", "0000000b", "0000000c"} {
				layerIn(w, id).Spec.Releasing = []crdv1alpha1.SharedLayerRelease{{Volume: "vm-z-0009", SinceEpoch: 1}}
			}
		}, reason: layer.WaitSegmentShared},
		{name: "two nodes", world: func(w *layer.World) {
			w.Volumes[0].Spec.Attach.Nodes = []string{writer, "n2"}
		}, reason: layer.WaitTwoNodes},
		{name: "attached nowhere", world: func(w *layer.World) {
			w.Volumes[0].Spec.Attach = crdv1alpha1.SharedVolumeAttach{Epoch: 3}
		}, reason: layer.WaitNotAttached},
		{name: "a writer without nodes", world: func(w *layer.World) {
			w.Volumes[0].Spec.Attach.Nodes = nil
		}, reason: layer.WaitNotAttached},
		{name: "no writer", world: func(w *layer.World) {
			w.Volumes[0].Spec.Attach.WriterNode = ""
		}, reason: layer.WaitNotAttached},
		{name: "deleted", world: func(w *layer.World) {
			now := metav1.NewTime(planNow())
			w.Volumes[0].DeletionTimestamp = &now
		}, reason: layer.WaitNotAttached},
		{name: "a snapshot pending", world: func(w *layer.World) {
			w.Volumes[0].Spec.NextTop = &crdv1alpha1.SharedVolumeTop{ID: "0000000e", LVName: layer.LVName("0000000e")}
		}, reason: layer.WaitSnapshotPending},
		{name: "the volume merging", world: func(w *layer.World) {
			w.Volumes[0].Spec.Merge = &crdv1alpha1.SharedVolumeMerge{Kind: crdv1alpha1.SharedVolumeMergeStream}
		}, reason: layer.WaitMerging},
		{name: "a record of the volume elsewhere", world: func(w *layer.World) {
			w.Layers = append(w.Layers, frozen("0000000c", ""))
			layerIn(w, "0000000c").Spec.Merge = &crdv1alpha1.SharedLayerMerge{Volume: "vm-a-0001", Node: writer, Epoch: 2}
		}, reason: layer.WaitMerging},
		{name: "a record of another volume", world: func(w *layer.World) {
			layerIn(w, "0000000b").Spec.Merge = &crdv1alpha1.SharedLayerMerge{Volume: "vm-b-0002", Node: "n2", Epoch: 2}
		}, reason: layer.WaitMerging},
		{name: "freezing", world: func(w *layer.World) {
			layerIn(w, "0000000b").Status.Phase = crdv1alpha1.SharedLayerPhaseFreezing
		}, reason: layer.WaitFreezing},
		{name: "removing", world: func(w *layer.World) {
			layerIn(w, "0000000a").Spec.Removing = true
		}, reason: layer.WaitFreezing},
		{name: "a hold", world: func(w *layer.World) {
			layerIn(w, "0000000b").Spec.MergeHold = &crdv1alpha1.SharedLayerMergeHold{
				Reason: layer.MergeHoldHolderPending, Until: metav1.NewTime(planNow().Add(time.Second)),
			}
		}, reason: layer.MergeHoldHolderPending},
		{name: "an unenforced fence", world: func(w *layer.World) {
			w.Spaces[space].Spec.ReservationsEnforced = false
		}, reason: layer.WaitFenceNotEnforced},
		{name: "no room", world: room(1000, 0), reason: layer.WaitNoSpace},
		{name: "no room past the reserve", world: room(2000, 10), reason: layer.WaitNoSpace},
		{name: "an unknown space", world: func(w *layer.World) { w.Spaces = nil }, reason: layer.WaitNoSpace},
		{
			name: "a stream past the top's room to its cap", world: capped(10000, 9000, 5000, 1000),
			layer: "0000000b", reason: layer.WaitNoSpace,
		},
		{name: "a stream past H's allocation", world: func(w *layer.World) {
			capped(10000, 4096, 5000, 500)(w)
			layerIn(w, "0000000b").Status.AllocatedKib = 500
		}, layer: "0000000b", reason: layer.WaitNoSpace},
		{
			name: "a commit past the base's room to its cap", world: baseCapped(10000, 9000, 5000, 1000),
			reason: layer.WaitNoSpace,
		},
		{
			name: "a commit with nothing free", world: baseCapped(10000, 10000, 5000, 0),
			reason: layer.WaitNoSpace,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			w := planWorld()
			tc.world(w)

			id := tc.layer
			if id == "" {
				id = "0000000a"
			}

			got, err := layer.PlanMerge(w, name(id), planNow())

			var wait *layer.WaitError
			if !errors.As(err, &wait) || wait.Reason != tc.reason || !errors.Is(err, layer.ErrMergeWaits) || got != nil {
				t.Fatalf("plan %+v, err %v, want %s", got, err, tc.reason)
			}
		})
	}
}

// S25: the scheduler takes the records of the merge it planned; a layer
// another merge took since the plan makes it wait, with nothing left
// taken.
func TestTheSchedulerTakesTheRecords(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	mem := mergeStore(t)

	world := func() *layer.World {
		w := planWorld()

		layers, err := mem.SharedLayers().List(ctx)
		if err != nil {
			t.Fatal(err)
		}

		w.Layers = layers

		return w
	}

	stale := world()

	got, err := layer.ScheduleMerge(ctx, mem, world(), name("0000000a"), planNow())
	if err != nil || got == nil || *got != *commitAB() {
		t.Fatalf("scheduled %+v, %v", got, err)
	}

	if !got.Holds(recordOf(t, mem, "0000000a"), crdv1alpha1.SharedLayerMergeRoleBase) {
		t.Fatalf("record %+v", recordOf(t, mem, "0000000a"))
	}

	err = layer.ReleaseRecords(ctx, mem, got)
	if err != nil {
		t.Fatal(err)
	}

	// Another merge takes B after the plan was made.
	_, err = mem.SharedLayers().Update(ctx, name("0000000b"), func(l *crdv1alpha1.SharedLayer) (bool, error) {
		l.Spec.Merge = &crdv1alpha1.SharedLayerMerge{
			Volume: "vm-b-0002", Node: "n2", Epoch: 1, Role: crdv1alpha1.SharedLayerMergeRoleStreamed,
		}

		return true, nil
	})
	if err != nil {
		t.Fatal(err)
	}

	got, err = layer.ScheduleMerge(ctx, mem, stale, name("0000000a"), planNow())

	var wait *layer.WaitError
	if got != nil || !errors.As(err, &wait) || wait.Reason != layer.WaitMerging || recordOf(t, mem, "0000000a") != nil {
		t.Fatalf("scheduled %+v, %v, record %+v", got, err, recordOf(t, mem, "0000000a"))
	}
}
