// SPDX-License-Identifier: Apache-2.0

package controller_test

import (
	"bytes"
	"slices"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	controllerpkg "github.com/cozystack/blockstor/internal/controller"
	"github.com/cozystack/blockstor/pkg/sharedlun/layer"
	"github.com/cozystack/blockstor/pkg/sharedlun/take"
	"github.com/cozystack/blockstor/pkg/store"
	storek8s "github.com/cozystack/blockstor/pkg/store/k8s"
)

// batchTops are the tops of the two volumes of batchFixture.
var batchTops = map[string]string{"pvc-1": "0000000a", "pvc-2": "0000000b"}

// batchFixture is two detached qcow2 volumes, pvc-1 and pvc-2, with one
// shared snapshot each, snap1, taken in one multi-snapshot request.
func batchFixture(t *testing.T) client.Client {
	t.Helper()

	objs := make([]client.Object, 0, 1+2*len(batchTops))
	objs = append(objs, &blockstoriov1alpha1.SharedSpace{
		ObjectMeta: metav1.ObjectMeta{Name: "san-a"},
		Status:     blockstoriov1alpha1.SharedSpaceStatus{ExtentSizeKib: 4096},
	})

	for _, rd := range []string{"pvc-1", "pvc-2"} {
		top := batchTops[rd]
		objs = append(objs, &blockstoriov1alpha1.SharedVolume{
			ObjectMeta: metav1.ObjectMeta{Name: store.SharedVolumeName(rd, 0)},
			Spec: blockstoriov1alpha1.SharedVolumeSpec{
				SharedSpaceID: "san-a", ResourceDefinition: rd, Format: blockstoriov1alpha1.SharedVolumeFormatQcow2,
				VirtualSizeKib: 1 << 20, PhysicalSizeKib: 4096, MaxPhysicalSizeKib: 1 << 21,
				Attach: blockstoriov1alpha1.SharedVolumeAttach{Epoch: 3},
				Top:    &blockstoriov1alpha1.SharedVolumeTop{ID: top, LVName: layer.LVName(top), PhysicalSizeKib: 4096},
			},
		}, &blockstoriov1alpha1.Snapshot{
			ObjectMeta: metav1.ObjectMeta{
				Name: rd + ".snap1", CreationTimestamp: metav1.NewTime(takeStart),
				Labels:      map[string]string{blockstoriov1alpha1.SnapshotLabelSharedSpace: "san-a"},
				Annotations: map[string]string{blockstoriov1alpha1.SnapshotAnnotationSharedBatch: "b1:2"},
			},
			Spec: blockstoriov1alpha1.SnapshotSpec{
				ResourceDefinitionName: rd, SnapshotName: "snap1",
				VolumeDefinitions: []blockstoriov1alpha1.SnapshotVolumeRef{{VolumeNumber: 0, SizeKib: 1 << 20}},
			},
		})
	}

	return fake.NewClientBuilder().WithScheme(newScheme(t)).
		WithStatusSubresource(&blockstoriov1alpha1.SharedVolume{}, &blockstoriov1alpha1.SharedSpace{},
			&blockstoriov1alpha1.SharedLayer{}, &blockstoriov1alpha1.Snapshot{}).
		WithObjects(objs...).Build()
}

func batchReconcile(t *testing.T, cli client.Client, rd string, next byte, now time.Time) {
	t.Helper()

	r := &controllerpkg.SharedSnapshotReconciler{
		SnapshotReconciler: controllerpkg.SnapshotReconciler{Client: cli},
		Shared:             storek8s.New(cli),
		Random:             bytes.NewReader([]byte{next, next, next, next}),
		Now:                func() time.Time { return now },
	}

	_, err := r.Reconcile(t.Context(), reconcile.Request{NamespacedName: client.ObjectKey{Name: rd + ".snap1"}})
	if err != nil {
		t.Fatal(err)
	}
}

// batchStart runs the first passes of the batch's takes: each records
// its plan, the first by name decides the group's cut once both did,
// the other copies it, and each asks for its next top (S47).
func batchStart(t *testing.T, cli client.Client) {
	t.Helper()

	for range 2 {
		batchReconcile(t, cli, "pvc-1", 0x1a, takeStart)
		batchReconcile(t, cli, "pvc-2", 0x2a, takeStart)
	}

	for _, rd := range []string{"pvc-1", "pvc-2"} {
		snap := batchSnapshot(t, cli, rd)
		if value, ok := snap.Annotations[blockstoriov1alpha1.SnapshotAnnotationSharedCut]; !ok || value != "" {
			t.Fatalf("%s: the group's cut is %q (decided %v), want none decided", rd, value, ok)
		}
	}
}

// batchCreated is the coordinator's report of the next top of rd's
// volume, which the take asked for under next.
func batchCreated(t *testing.T, cli client.Client, rd string) {
	t.Helper()

	var vol blockstoriov1alpha1.SharedVolume
	if err := cli.Get(t.Context(), client.ObjectKey{Name: store.SharedVolumeName(rd, 0)}, &vol); err != nil {
		t.Fatal(err)
	}

	vol.Status.NextTop = &blockstoriov1alpha1.SharedVolumeTopStatus{ID: vol.Spec.NextTop.ID, LVUUID: "u", PhysicalSizeKib: 4096}
	if err := cli.Status().Update(t.Context(), &vol); err != nil {
		t.Fatal(err)
	}
}

func batchSnapshot(t *testing.T, cli client.Client, rd string) blockstoriov1alpha1.Snapshot {
	t.Helper()

	var snap blockstoriov1alpha1.Snapshot
	if err := cli.Get(t.Context(), client.ObjectKey{Name: rd + ".snap1"}, &snap); err != nil {
		t.Fatal(err)
	}

	return snap
}

func successful(snap *blockstoriov1alpha1.Snapshot) bool {
	return slices.Contains(snap.Status.Flags, blockstoriov1alpha1.SnapshotStatusFlagSuccessful)
}

func failed(snap *blockstoriov1alpha1.Snapshot) bool {
	return slices.Contains(snap.Status.Flags, blockstoriov1alpha1.SnapshotStatusFlagFailed)
}

// S46: the snapshots of one multi-snapshot request are SUCCESSFUL
// together: one whose take is done waits, its layers named, until every
// other one names its own.
func TestASharedBatchSucceedsTogether(t *testing.T) {
	t.Parallel()

	cli := batchFixture(t)

	batchStart(t, cli)
	batchCreated(t, cli, "pvc-1")
	batchReconcile(t, cli, "pvc-1", 0x1a, takeStart.Add(time.Second))

	if snap := batchSnapshot(t, cli, "pvc-1"); successful(&snap) || len(snap.Spec.SharedLayers) != 1 {
		t.Fatalf("a snapshot of the batch went ahead alone: %+v, %+v", snap.Spec.SharedLayers, snap.Status.Flags)
	}

	batchCreated(t, cli, "pvc-2")
	batchReconcile(t, cli, "pvc-2", 0x2a, takeStart.Add(2*time.Second))
	batchReconcile(t, cli, "pvc-1", 0x1a, takeStart.Add(3*time.Second))

	for _, rd := range []string{"pvc-1", "pvc-2"} {
		if snap := batchSnapshot(t, cli, rd); !successful(&snap) {
			t.Fatalf("%s: %+v", rd, snap.Status.Flags)
		}
	}
}

// S46, stand run Z3: a snapshot of the batch that fails takes the
// others down, one that named its layers included; it names them no
// more, and its layer is released to the merges.
func TestASharedBatchFailsTogether(t *testing.T) {
	t.Parallel()

	cli := batchFixture(t)

	batchStart(t, cli)
	batchCreated(t, cli, "pvc-1")
	batchReconcile(t, cli, "pvc-1", 0x1a, takeStart.Add(time.Second))

	// The coordinator never creates pvc-2's next top: its take fails at
	// the deadline.
	batchReconcile(t, cli, "pvc-2", 0x2a, takeStart.Add(time.Hour))

	if snap := batchSnapshot(t, cli, "pvc-2"); !failed(&snap) {
		t.Fatalf("pvc-2: %+v", snap.Status.Flags)
	}

	batchReconcile(t, cli, "pvc-1", 0x1a, takeStart.Add(time.Hour+time.Second))

	snap := batchSnapshot(t, cli, "pvc-1")
	if !failed(&snap) || successful(&snap) || len(snap.Spec.SharedLayers) != 0 {
		t.Fatalf("pvc-1 after its sibling failed: %+v, %+v", snap.Spec.SharedLayers, snap.Status.Flags)
	}

	if item, _ := getLayer(t, cli, batchTops["pvc-1"]); item.Spec.MergeHold != nil {
		t.Fatalf("the layer of the failed snapshot is still held: %+v", item.Spec.MergeHold)
	}
}

// S46: a snapshot of the batch deleted mid-take fails the others as a
// failed one does, without waiting for the take's deadline: one being
// deleted at once, one gone once the batch had the time to be written.
func TestASharedBatchFailsWhenASnapshotOfItIsDeleted(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name string
		// finalizer keeps the deleted snapshot, being deleted.
		finalizer bool
		// failsAt is when pvc-1 fails after pvc-2's delete.
		failsAt time.Duration
	}{
		{"being deleted", true, time.Second},
		{"gone", false, 11 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			cli := batchFixture(t)

			batchStart(t, cli)

			gone := batchSnapshot(t, cli, "pvc-2")
			if tc.finalizer {
				gone.Finalizers = []string{"test"}
				if err := cli.Update(t.Context(), &gone); err != nil {
					t.Fatal(err)
				}
			}

			if err := cli.Delete(t.Context(), &gone); err != nil {
				t.Fatal(err)
			}

			batchCreated(t, cli, "pvc-1")

			if !tc.finalizer {
				// Within the time the batch has to be written, a missing
				// snapshot may be one REST has not written yet.
				batchReconcile(t, cli, "pvc-1", 0x1a, takeStart.Add(time.Second))

				if snap := batchSnapshot(t, cli, "pvc-1"); failed(&snap) || successful(&snap) {
					t.Fatalf("pvc-1 failed while its batch was being written: %+v", snap.Status.Flags)
				}
			}

			batchReconcile(t, cli, "pvc-1", 0x1a, takeStart.Add(tc.failsAt))

			snap := batchSnapshot(t, cli, "pvc-1")
			if !failed(&snap) || successful(&snap) || len(snap.Spec.SharedLayers) != 0 {
				t.Fatalf("pvc-1 after its sibling was deleted: %+v, %+v", snap.Spec.SharedLayers, snap.Status.Flags)
			}

			if item, _ := getLayer(t, cli, batchTops["pvc-1"]); item.Spec.MergeHold != nil {
				t.Fatalf("the layer of the failed snapshot is still held: %+v", item.Spec.MergeHold)
			}
		})
	}
}

// attachVolume sets the attach of rd's volume.
func attachVolume(t *testing.T, cli client.Client, rd string, nodes ...string) {
	t.Helper()

	var vol blockstoriov1alpha1.SharedVolume
	if err := cli.Get(t.Context(), client.ObjectKey{Name: store.SharedVolumeName(rd, 0)}, &vol); err != nil {
		t.Fatal(err)
	}

	vol.Spec.Attach = blockstoriov1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: nodes, WriterNode: nodes[0]}
	if err := cli.Update(t.Context(), &vol); err != nil {
		t.Fatal(err)
	}
}

// S24, S47: the cut of a group's running volumes is decided once, by
// its first member, and copied by the others: every member switches in
// the same cut.
func TestASharedGroupsCutIsDecidedOnce(t *testing.T) {
	t.Parallel()

	cli := batchFixture(t)
	attachVolume(t, cli, "pvc-1", "n1")
	attachVolume(t, cli, "pvc-2", "n1")

	// The follower waits while the leader has not decided.
	batchReconcile(t, cli, "pvc-2", 0x2a, takeStart)

	if snap := batchSnapshot(t, cli, "pvc-2"); snap.Annotations[blockstoriov1alpha1.SnapshotAnnotationSharedCut] != "" {
		t.Fatalf("a follower decided the cut: %v", snap.Annotations)
	}

	for range 2 {
		batchReconcile(t, cli, "pvc-1", 0x1a, takeStart)
		batchReconcile(t, cli, "pvc-2", 0x2a, takeStart)
	}

	first, second := batchSnapshot(t, cli, "pvc-1"), batchSnapshot(t, cli, "pvc-2")

	value := first.Annotations[blockstoriov1alpha1.SnapshotAnnotationSharedCut]
	if value == "" || second.Annotations[blockstoriov1alpha1.SnapshotAnnotationSharedCut] != value {
		t.Fatalf("the members' cuts differ: %q and %q", value, second.Annotations[blockstoriov1alpha1.SnapshotAnnotationSharedCut])
	}

	cut, err := take.ParseCut(value)
	if err != nil || cut.Node != "n1" || len(cut.Volumes) != 2 {
		t.Fatalf("the group's cut: %+v, %v", cut, err)
	}
}

// S46, S47: a member of a group refused by its checks fails the group
// before any take writes a volume.
func TestARefusedMemberFailsTheGroup(t *testing.T) {
	t.Parallel()

	cli := batchFixture(t)
	attachVolume(t, cli, "pvc-2", "n1", "n2")

	for range 2 {
		batchReconcile(t, cli, "pvc-1", 0x1a, takeStart)
		batchReconcile(t, cli, "pvc-2", 0x2a, takeStart)
	}

	refused := batchSnapshot(t, cli, "pvc-2")
	if cond := completeCondition(&refused); !failed(&refused) || cond == nil || cond.Reason != blockstoriov1alpha1.SnapshotReasonInUse {
		t.Fatalf("pvc-2 not refused: %+v, %+v", refused.Status.Flags, refused.Status.Conditions)
	}

	snap := batchSnapshot(t, cli, "pvc-1")
	if !failed(&snap) {
		t.Fatalf("pvc-1 went on beside a refused member: %+v", snap.Status.Flags)
	}

	var vol blockstoriov1alpha1.SharedVolume
	if err := cli.Get(t.Context(), client.ObjectKey{Name: store.SharedVolumeName("pvc-1", 0)}, &vol); err != nil {
		t.Fatal(err)
	}

	if vol.Spec.NextTop != nil {
		t.Fatalf("the group's take wrote pvc-1's volume: %+v", vol.Spec.NextTop)
	}
}
