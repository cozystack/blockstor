// SPDX-License-Identifier: Apache-2.0

package layer_test

import (
	"context"
	"errors"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/sharedlun/layer"
	"github.com/cozystack/blockstor/pkg/store"
)

const writer = "n1"

// mergeStore holds volume vm-a-0001 over A and B, attached on n1 alone
// at epoch 3, on a space whose fence is enforced.
func mergeStore(t *testing.T, mutate ...func(*crdv1alpha1.SharedVolume)) *store.InMemory {
	t.Helper()

	mem := store.NewInMemory()
	ctx := context.Background()

	err := mem.SharedSpaces().Create(ctx, &crdv1alpha1.SharedSpace{
		ObjectMeta: metav1.ObjectMeta{Name: space},
		Spec:       crdv1alpha1.SharedSpaceSpec{VGName: "san_a", ReservationsEnforced: true},
	})
	if err != nil {
		t.Fatal(err)
	}

	for _, l := range []crdv1alpha1.SharedLayer{frozen("0000000a", ""), frozen("0000000b", "0000000a")} {
		// Extended to the estimate observed() reports (8.2, before the
		// job).
		l.Status.PhysicalSizeKib = estimateKib

		err = mem.SharedLayers().Create(ctx, &l)
		if err != nil {
			t.Fatal(err)
		}
	}

	vol := volume("vm-a-0001", "0000000a", "0000000b")
	vol.Spec.Attach = crdv1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{writer}, WriterNode: writer}

	for _, m := range mutate {
		m(&vol)
	}

	err = mem.SharedVolumes().Create(ctx, &vol)
	if err != nil {
		t.Fatal(err)
	}

	err = mem.SharedSpaces().Create(ctx, &crdv1alpha1.SharedSpace{
		ObjectMeta: metav1.ObjectMeta{Name: "san-b"}, Spec: crdv1alpha1.SharedSpaceSpec{VGName: "san_b"},
	})
	if err != nil {
		t.Fatal(err)
	}

	return mem
}

func commitAB() *layer.Merge {
	return &layer.Merge{
		Volume: "vm-a-0001", Node: writer, Epoch: 3, Kind: crdv1alpha1.SharedVolumeMergeCommit,
		Layer: layer.ObjectName(space, "0000000a"), Into: layer.ObjectName(space, "0000000b"),
	}
}

func recordOf(t *testing.T, st store.SharedStore, id string) *crdv1alpha1.SharedLayerMerge {
	t.Helper()

	return spec(t, st, id).Merge
}

// S25: the records are taken on every touched layer and pass the
// re-check on a linear segment of one volume; taking them again changes
// nothing; releasing clears them.
func TestTakeRecheckAndReleaseACommit(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	mem := mergeStore(t)
	merge := commitAB()

	for range 2 {
		err := layer.TakeRecords(ctx, mem, merge)
		if err != nil {
			t.Fatal(err)
		}
	}

	if !merge.Holds(recordOf(t, mem, "0000000a"), crdv1alpha1.SharedLayerMergeRoleBase) ||
		!merge.Holds(recordOf(t, mem, "0000000b"), crdv1alpha1.SharedLayerMergeRoleTop) {
		t.Fatalf("records %+v %+v", recordOf(t, mem, "0000000a"), recordOf(t, mem, "0000000b"))
	}

	err := layer.Recheck(ctx, mem, merge, time.Now())
	if err != nil {
		t.Fatal(err)
	}

	err = layer.ReleaseRecords(ctx, mem, merge)
	if err != nil {
		t.Fatal(err)
	}

	if recordOf(t, mem, "0000000a") != nil || recordOf(t, mem, "0000000b") != nil {
		t.Fatal("records left")
	}
}

// S25: a layer that carries another merge's record makes the take undo
// what it wrote; releasing leaves another merge's record alone.
func TestATakenLayerMakesTheMergeWait(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	mem := mergeStore(t)
	other := &crdv1alpha1.SharedLayerMerge{Volume: "vm-b-0001", Node: "n2", Epoch: 1, Role: crdv1alpha1.SharedLayerMergeRoleStreamed}

	_, err := mem.SharedLayers().Update(ctx, layer.ObjectName(space, "0000000b"), func(l *crdv1alpha1.SharedLayer) (bool, error) {
		l.Spec.Merge = other

		return true, nil
	})
	if err != nil {
		t.Fatal(err)
	}

	merge := commitAB()

	err = layer.TakeRecords(ctx, mem, merge)
	if !errors.Is(err, layer.ErrMergeWaits) {
		t.Fatalf("take: %v", err)
	}

	if recordOf(t, mem, "0000000a") != nil {
		t.Fatal("the record on A was not undone")
	}

	err = layer.ReleaseRecords(ctx, mem, merge)
	if err != nil {
		t.Fatal(err)
	}

	if got := recordOf(t, mem, "0000000b"); got == nil || *got != *other {
		t.Fatalf("another merge's record released: %+v", got)
	}
}

// S25: the re-check reads the objects directly and refuses every
// precondition of 8.2 that no longer holds.
func TestTheRecheckRefusesABrokenSegment(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name   string
		vol    func(*crdv1alpha1.SharedVolume)
		before func(t *testing.T, mem *store.InMemory)
	}{
		{name: "a second node", vol: func(v *crdv1alpha1.SharedVolume) { v.Spec.Attach.Nodes = []string{writer, "n2"} }},
		{name: "another writer", vol: func(v *crdv1alpha1.SharedVolume) {
			v.Spec.Attach.Nodes, v.Spec.Attach.WriterNode = []string{"n2"}, "n2"
		}},
		{name: "a newer epoch", vol: func(v *crdv1alpha1.SharedVolume) { v.Spec.Attach.Epoch = 4 }},
		{name: "no writer", vol: func(v *crdv1alpha1.SharedVolume) { v.Spec.Attach.WriterNode = "" }},
		{name: "a layer being removed", before: func(t *testing.T, mem *store.InMemory) {
			t.Helper()
			update(t, mem, "0000000b", func(l *crdv1alpha1.SharedLayer) { l.Spec.Removing = true })
		}},
		{name: "another layer on the base", before: func(t *testing.T, mem *store.InMemory) {
			t.Helper()
			create(t, mem, frozen("0000000d", "0000000a"))
		}},
		{name: "another layer on the committed one", before: func(t *testing.T, mem *store.InMemory) {
			t.Helper()
			create(t, mem, frozen("0000000d", "0000000b"))
		}},
		{name: "another holder", before: func(t *testing.T, mem *store.InMemory) {
			t.Helper()

			other := volume("vm-b-0001", "0000000a")
			if err := mem.SharedVolumes().Create(context.Background(), &other); err != nil {
				t.Fatal(err)
			}
		}},
		{name: "a snapshot of the base", before: func(t *testing.T, mem *store.InMemory) {
			t.Helper()

			ctx := context.Background()

			snap := apiv1.Snapshot{Name: "s1", ResourceName: "vm-a"}
			if err := mem.Snapshots().Create(ctx, &snap); err != nil {
				t.Fatal(err)
			}

			err := mem.SnapshotLayers().Set(ctx, "vm-a", "s1",
				[]crdv1alpha1.SnapshotSharedLayer{{Layer: layer.ObjectName(space, "0000000a")}})
			if err != nil {
				t.Fatal(err)
			}
		}},
		{name: "an unenforced fence", vol: func(v *crdv1alpha1.SharedVolume) { v.Spec.SharedSpaceID = "san-b" }},
		{name: "a layer no longer Ready", before: func(t *testing.T, mem *store.InMemory) {
			t.Helper()

			err := mem.SharedLayers().PatchStatus(context.Background(), layer.ObjectName(space, "0000000b"),
				func(s *crdv1alpha1.SharedLayerStatus) { s.Phase = crdv1alpha1.SharedLayerPhaseFreezing })
			if err != nil {
				t.Fatal(err)
			}
		}},
		{name: "a take pending", before: func(t *testing.T, mem *store.InMemory) {
			t.Helper()

			_, err := mem.SharedVolumes().UpdateChain(context.Background(), "vm-a-0001",
				func(fresh *crdv1alpha1.SharedVolume) (store.ChainWrite, bool, error) {
					next := store.ChainOf(fresh)
					next.NextTop = &crdv1alpha1.SharedVolumeTop{ID: "0e0e0e0e", LVName: layer.LVName("0e0e0e0e")}

					return next, true, nil
				})
			if err != nil {
				t.Fatal(err)
			}
		}},
		{name: "a record taken away", before: func(t *testing.T, mem *store.InMemory) {
			t.Helper()

			_, err := mem.SharedLayers().Update(context.Background(), layer.ObjectName(space, "0000000b"),
				func(l *crdv1alpha1.SharedLayer) (bool, error) {
					l.Spec.Merge = nil

					return true, nil
				})
			if err != nil {
				t.Fatal(err)
			}
		}},
		// Review r1 MINOR 5: a hold a restore placed after the plan.
		{name: "a merge hold", before: func(t *testing.T, mem *store.InMemory) {
			t.Helper()

			_, err := mem.SharedLayers().Update(context.Background(), layer.ObjectName(space, "0000000a"),
				func(l *crdv1alpha1.SharedLayer) (bool, error) {
					l.Spec.MergeHold = &crdv1alpha1.SharedLayerMergeHold{
						Reason: layer.MergeHoldHolderPending, Until: metav1.NewTime(time.Now().Add(time.Hour)),
					}

					return true, nil
				})
			if err != nil {
				t.Fatal(err)
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			var mutate []func(*crdv1alpha1.SharedVolume)
			if tc.vol != nil {
				mutate = append(mutate, tc.vol)
			}

			mem := mergeStore(t, mutate...)
			merge := commitAB()

			err := layer.TakeRecords(context.Background(), mem, merge)
			if err != nil {
				t.Fatal(err)
			}

			// The cache does not see the change: the re-check reads
			// directly (S25).
			mem.LagSharedReads()

			if tc.before != nil {
				tc.before(t, mem)
			}

			err = layer.Recheck(context.Background(), mem, merge, time.Now())
			if !errors.Is(err, layer.ErrMergeWaits) {
				t.Fatalf("recheck: %v", err)
			}
		})
	}
}

// 8.2: a stream needs the layer right under the volume's top, with the
// top as its only direct dependant.
func TestTheRecheckOfAStream(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	for _, tc := range []struct {
		name string
		id   string
		ok   bool
	}{
		{name: "under the top", id: "0000000b", ok: true},
		{name: "deeper", id: "0000000a"},
	} {
		mem := mergeStore(t)
		merge := &layer.Merge{
			Volume: "vm-a-0001", Node: writer, Epoch: 3, Kind: crdv1alpha1.SharedVolumeMergeStream,
			Layer: layer.ObjectName(space, tc.id),
		}

		err := layer.TakeRecords(ctx, mem, merge)
		if err != nil {
			t.Fatal(err)
		}

		if err = layer.Recheck(ctx, mem, merge, time.Now()); (err == nil) != tc.ok {
			t.Fatalf("%s: %v", tc.name, err)
		}
	}
}

// 8.2: under a frozen O the commit takes a record on O as well, and O
// must read C and have the volume as its only holder.
func TestTheRecheckOfACommitUnderAFrozenLayer(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	for _, tc := range []struct {
		name  string
		chain []string
		ok    bool
	}{
		{name: "linear", ok: true},
		{name: "O held twice", chain: []string{"0000000a", "0000000b", "0000000c"}},
		{name: "O read by another top", chain: []string{"0000000c"}},
	} {
		mem := mergeStore(t, func(v *crdv1alpha1.SharedVolume) { v.Spec.Chain = entries("0000000a", "0000000b", "0000000c") })

		c := frozen("0000000c", "0000000b")
		if err := mem.SharedLayers().Create(ctx, &c); err != nil {
			t.Fatal(err)
		}

		if tc.chain != nil {
			other := volume("vm-b-0001", tc.chain...)
			if err := mem.SharedVolumes().Create(ctx, &other); err != nil {
				t.Fatal(err)
			}
		}

		merge := commitAB()
		merge.Above = layer.ObjectName(space, "0000000c")

		err := layer.TakeRecords(ctx, mem, merge)
		if err != nil {
			t.Fatal(err)
		}

		if !merge.Holds(recordOf(t, mem, "0000000c"), crdv1alpha1.SharedLayerMergeRoleAbove) {
			t.Fatalf("%s: no record on O", tc.name)
		}

		if err = layer.Recheck(ctx, mem, merge, time.Now()); (err == nil) != tc.ok {
			t.Fatalf("%s: %v", tc.name, err)
		}
	}
}

// S25: a layer being removed is not taken.
func TestALayerBeingRemovedIsNotTaken(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	mem := mergeStore(t)

	_, err := mem.SharedLayers().Update(ctx, layer.ObjectName(space, "0000000b"), func(l *crdv1alpha1.SharedLayer) (bool, error) {
		l.Spec.Removing = true

		return true, nil
	})
	if err != nil {
		t.Fatal(err)
	}

	err = layer.TakeRecords(ctx, mem, commitAB())
	if !errors.Is(err, layer.ErrMergeWaits) || recordOf(t, mem, "0000000a") != nil {
		t.Fatalf("take: %v, A %+v", err, recordOf(t, mem, "0000000a"))
	}
}

func update(t *testing.T, mem *store.InMemory, id string, mutate func(*crdv1alpha1.SharedLayer)) {
	t.Helper()

	_, err := mem.SharedLayers().Update(context.Background(), layer.ObjectName(space, id),
		func(l *crdv1alpha1.SharedLayer) (bool, error) {
			mutate(l)

			return true, nil
		})
	if err != nil {
		t.Fatal(err)
	}
}

func create(t *testing.T, mem *store.InMemory, l crdv1alpha1.SharedLayer) {
	t.Helper()

	err := mem.SharedLayers().Create(context.Background(), &l)
	if err != nil {
		t.Fatal(err)
	}
}

// S25: a record of the same volume at another node, epoch or role is
// another merge's, and the take waits.
func TestAStaleRecordOfTheVolumeIsAnotherMerges(t *testing.T) {
	t.Parallel()

	base := crdv1alpha1.SharedLayerMergeRoleBase

	for _, rec := range []crdv1alpha1.SharedLayerMerge{
		{Volume: "vm-a-0001", Node: "n2", Epoch: 3, Role: base},
		{Volume: "vm-a-0001", Node: writer, Epoch: 2, Role: base},
		{Volume: "vm-a-0001", Node: writer, Epoch: 3, Role: crdv1alpha1.SharedLayerMergeRoleTop},
	} {
		mem := mergeStore(t)
		update(t, mem, "0000000a", func(l *crdv1alpha1.SharedLayer) { l.Spec.Merge = &rec })

		err := layer.TakeRecords(context.Background(), mem, commitAB())
		if !errors.Is(err, layer.ErrMergeWaits) {
			t.Fatalf("%+v: %v", rec, err)
		}
	}
}

// 8.2: the re-check refuses a plan whose layers are not the segment it
// claims, each caught by its own rule.
func TestTheRecheckRefusesAWrongPlan(t *testing.T) {
	t.Parallel()

	name := func(id string) string { return layer.ObjectName(space, id) }

	for _, tc := range []struct {
		name  string
		chain []string
		extra []crdv1alpha1.SharedLayer
		other bool
		merge layer.Merge
	}{
		{
			name:  "a stream of another volume's layer",
			other: true,
			merge: layer.Merge{Volume: "vm-c-0001", Kind: crdv1alpha1.SharedVolumeMergeStream, Layer: name("0000000b")},
		},
		{
			name:  "a stream of a layer another layer reads",
			extra: []crdv1alpha1.SharedLayer{frozen("0000000d", "0000000b")},
			merge: layer.Merge{Volume: "vm-a-0001", Kind: crdv1alpha1.SharedVolumeMergeStream, Layer: name("0000000b")},
		},
		{
			name:  "a commit into a layer not over the base",
			chain: []string{"0000000a", "0000000b", "0000000c"},
			extra: []crdv1alpha1.SharedLayer{frozen("0000000c", "0000000b")},
			merge: layer.Merge{
				Volume: "vm-a-0001", Kind: crdv1alpha1.SharedVolumeMergeCommit, Layer: name("0000000a"), Into: name("0000000c"),
			},
		},
		{
			name:  "a frozen layer above not named",
			chain: []string{"0000000a", "0000000b", "0000000c"},
			extra: []crdv1alpha1.SharedLayer{frozen("0000000c", "0000000b")},
			merge: layer.Merge{
				Volume: "vm-a-0001", Kind: crdv1alpha1.SharedVolumeMergeCommit, Layer: name("0000000a"), Into: name("0000000b"),
			},
		},
		{
			name:  "the wrong layer above",
			chain: []string{"0000000a", "0000000b", "0000000c", "0000000d"},
			extra: []crdv1alpha1.SharedLayer{frozen("0000000c", "0000000b"), frozen("0000000d", "0000000c")},
			merge: layer.Merge{
				Volume: "vm-a-0001", Kind: crdv1alpha1.SharedVolumeMergeCommit,
				Layer: name("0000000a"), Into: name("0000000b"), Above: name("0000000d"),
			},
		},
	} {
		mem := mergeStore(t, func(v *crdv1alpha1.SharedVolume) {
			if tc.chain != nil {
				v.Spec.Chain = entries(tc.chain...)
			}
		})

		for _, l := range tc.extra {
			create(t, mem, l)
		}

		if tc.other {
			other := volume("vm-c-0001", "0000000a")
			other.Spec.Attach = crdv1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{writer}, WriterNode: writer}

			err := mem.SharedVolumes().Create(context.Background(), &other)
			if err != nil {
				t.Fatal(err)
			}
		}

		merge := tc.merge
		merge.Node, merge.Epoch = writer, 3

		err := layer.TakeRecords(context.Background(), mem, &merge)
		if err != nil {
			t.Fatalf("%s: take: %v", tc.name, err)
		}

		err = layer.Recheck(context.Background(), mem, &merge, time.Now())
		if !errors.Is(err, layer.ErrMergeWaits) {
			t.Fatalf("%s: %v", tc.name, err)
		}
	}
}
