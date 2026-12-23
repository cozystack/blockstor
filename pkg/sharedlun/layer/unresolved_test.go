// SPDX-License-Identifier: Apache-2.0

package layer_test

import (
	"context"
	"errors"
	"testing"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/sharedlun/layer"
	"github.com/cozystack/blockstor/pkg/store"
)

// prune makes the snapshot that names 7, the layer under the top, read
// as taken and naming nothing, as a Snapshot read through a schema
// without sharedLayers does (stand run Z5: a chart's older CRD applied
// over the current one for seven minutes).
func prune(t *testing.T, mem *store.InMemory) {
	t.Helper()

	ctx := context.Background()

	err := mem.Snapshots().Create(ctx, &apiv1.Snapshot{
		Name: "s-pruned", ResourceName: "vm-a-0001", Flags: []string{apiv1.SnapshotFlagSuccessful},
	})
	if err != nil {
		t.Fatal(err)
	}

	err = mem.SnapshotLayers().Set(ctx, "vm-a", "s-00000007", nil)
	if err != nil {
		t.Fatal(err)
	}
}

func deepWorldUnresolved(t *testing.T, mem *store.InMemory) *layer.World {
	t.Helper()

	w := deepWorld(t, mem)

	unresolved, err := mem.SnapshotLayers().Unresolved(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	w.Unresolved = unresolved

	return w
}

func streamOf7() *layer.Merge {
	return &layer.Merge{
		Volume: "vm-a-0001", Node: writer, Epoch: 3, Kind: crdv1alpha1.SharedVolumeMergeStream, Layer: name("00000007"),
	}
}

// Stand run Z5: with a taken snapshot that names no layer, the layer
// under the top looks hidden, but which layers are hidden is not known:
// the planner waits with SnapshotUnresolved instead of a stream.
func TestThePlannerWaitsWhileASnapshotNamesNoLayer(t *testing.T) {
	t.Parallel()

	mem := deepStore(t)
	prune(t, mem)

	got, err := layer.PlanMerge(deepWorldUnresolved(t, mem), name("00000007"), mergeNow())

	var wait *layer.WaitError
	if !errors.As(err, &wait) || wait.Reason != layer.WaitSnapshotUnresolved {
		t.Fatalf("plan %+v, %v", got, err)
	}
}

// S25: records taken before the snapshot's names went unreadable are
// not re-checked into a start: the direct re-check waits, and the
// records close.
func TestTheRecheckWaitsWhileASnapshotNamesNoLayer(t *testing.T) {
	t.Parallel()

	mem := deepStore(t)
	merge := streamOf7()

	err := layer.TakeRecords(context.Background(), mem, merge)
	if err != nil {
		t.Fatal(err)
	}

	prune(t, mem)

	state := step(t, mem, observed(3, 0), merge, layer.MergeCleared)
	if !errors.Is(state.Waits, layer.ErrMergeWaits) {
		t.Fatalf("waits %v", state.Waits)
	}

	if volumeOf(t, mem).Spec.Merge != nil {
		t.Fatal("a merge was started")
	}
}

// S25, 8.2: the last check before the volume's spec.merge reads the
// snapshots directly: a layer a snapshot came to name after the
// re-check, or a snapshot that names no layer, keeps the merge from
// starting.
func TestTheStartRereadsTheSnapshots(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name   string
		mutate func(t *testing.T, mem *store.InMemory)
	}{
		{name: "named since", mutate: func(t *testing.T, mem *store.InMemory) {
			t.Helper()
			snapshotOf(t, mem, "s-late", crdv1alpha1.SnapshotSharedLayer{Layer: name("00000004")})
		}},
		{name: "unresolved since", mutate: prune},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			mem := deepStore(t)
			merge := deepCommit("00000004", "00000005", "00000006")

			err := layer.TakeRecords(context.Background(), mem, merge)
			if err != nil {
				t.Fatal(err)
			}

			step(t, mem, observed(3, 0), merge, layer.MergeRechecked)

			for _, id := range []string{"00000004", "00000006"} {
				layerStatus(t, mem, id, func(s *crdv1alpha1.SharedLayerStatus) {
					s.Permission = crdv1alpha1.SharedLayerPermissionReadWrite
				})
			}

			tc.mutate(t, mem)

			state, err := layer.StepMerge(context.Background(), mem, estimated(3, "00000004", estimateKib), merge, mergeNow())
			if err != nil {
				t.Fatal(err)
			}

			if state.Step == layer.MergeStarted || volumeOf(t, mem).Spec.Merge != nil {
				t.Fatalf("started: %+v", state)
			}
		})
	}
}

// S22: a layer nothing seems to reference is not removed while a taken
// snapshot names no layer: it may be the one that names it.
func TestNoLayerIsRemovedWhileASnapshotNamesNoLayer(t *testing.T) {
	t.Parallel()

	mem := deepStore(t)
	prune(t, mem)

	// 7 is named by nothing that can be read, and is not under the top
	// once the chain stops at 6.
	_, err := mem.SharedVolumes().UpdateChain(context.Background(), "vm-a-0001",
		func(fresh *crdv1alpha1.SharedVolume) (store.ChainWrite, bool, error) {
			next := store.ChainOf(fresh)
			next.Chain = entries("00000001", "00000002", "00000003", "00000004", "00000005", "00000006")
			next.Attach = *fresh.Spec.Attach.DeepCopy()
			next.Attach.Epoch++

			return next, true, nil
		})
	if err != nil {
		t.Fatal(err)
	}

	removal, err := layer.TryRemove(context.Background(), mem, name("00000007"))
	if err != nil || removal != layer.Kept {
		t.Fatalf("removal %v, %v", removal, err)
	}
}
