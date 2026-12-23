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

package controller_test

import (
	"bytes"
	"slices"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	controllerpkg "github.com/cozystack/blockstor/internal/controller"
	"github.com/cozystack/blockstor/pkg/sharedlun/layer"
	"github.com/cozystack/blockstor/pkg/store"
	storek8s "github.com/cozystack/blockstor/pkg/store/k8s"
)

const (
	takeTop  = "0000000a"
	takeNext = "0a0a0a0a"
)

var takeStart = time.Date(2026, 12, 5, 10, 0, 0, 0, time.UTC)

func takeFixture(t *testing.T, mutate func(*blockstoriov1alpha1.SharedVolume)) client.Client {
	t.Helper()

	vol := &blockstoriov1alpha1.SharedVolume{
		ObjectMeta: metav1.ObjectMeta{Name: store.SharedVolumeName("pvc-1", 0)},
		Spec: blockstoriov1alpha1.SharedVolumeSpec{
			SharedSpaceID: "san-a", ResourceDefinition: "pvc-1", Format: blockstoriov1alpha1.SharedVolumeFormatQcow2,
			VirtualSizeKib: 1 << 20, PhysicalSizeKib: 4096, MaxPhysicalSizeKib: 1 << 21,
			Attach: blockstoriov1alpha1.SharedVolumeAttach{Epoch: 3},
			Top:    &blockstoriov1alpha1.SharedVolumeTop{ID: takeTop, LVName: layer.LVName(takeTop), PhysicalSizeKib: 4096},
		},
	}
	if mutate != nil {
		mutate(vol)
	}

	snap := &blockstoriov1alpha1.Snapshot{
		ObjectMeta: metav1.ObjectMeta{
			Name: "pvc-1.snap1", CreationTimestamp: metav1.NewTime(takeStart),
			Labels: map[string]string{blockstoriov1alpha1.SnapshotLabelSharedSpace: "san-a"},
		},
		Spec: blockstoriov1alpha1.SnapshotSpec{
			ResourceDefinitionName: "pvc-1", SnapshotName: "snap1",
			VolumeDefinitions: []blockstoriov1alpha1.SnapshotVolumeRef{{VolumeNumber: 0, SizeKib: 1 << 20}},
		},
	}

	space := &blockstoriov1alpha1.SharedSpace{
		ObjectMeta: metav1.ObjectMeta{Name: "san-a"},
		Status:     blockstoriov1alpha1.SharedSpaceStatus{ExtentSizeKib: 4096},
	}

	return fake.NewClientBuilder().WithScheme(newScheme(t)).
		WithStatusSubresource(&blockstoriov1alpha1.SharedVolume{}, &blockstoriov1alpha1.SharedSpace{},
			&blockstoriov1alpha1.SharedLayer{}, &blockstoriov1alpha1.Snapshot{}).
		WithObjects(vol, snap, space).Build()
}

func takeReconcile(t *testing.T, cli client.Client, now time.Time) reconcile.Result {
	t.Helper()

	r := &controllerpkg.SharedSnapshotReconciler{
		SnapshotReconciler: controllerpkg.SnapshotReconciler{Client: cli},
		Shared:             storek8s.New(cli),
		Random:             bytes.NewReader([]byte{10, 10, 10, 10, 11, 11, 11, 11}),
		Now:                func() time.Time { return now },
	}

	res, err := r.Reconcile(t.Context(), reconcile.Request{NamespacedName: client.ObjectKey{Name: "pvc-1.snap1"}})
	if err != nil {
		t.Fatal(err)
	}

	return res
}

func takeSnapshot(t *testing.T, cli client.Client) blockstoriov1alpha1.Snapshot {
	t.Helper()

	var snap blockstoriov1alpha1.Snapshot

	err := cli.Get(t.Context(), client.ObjectKey{Name: "pvc-1.snap1"}, &snap)
	if err != nil {
		t.Fatal(err)
	}

	return snap
}

func takeVolume(t *testing.T, cli client.Client) blockstoriov1alpha1.SharedVolume {
	t.Helper()

	var vol blockstoriov1alpha1.SharedVolume

	err := cli.Get(t.Context(), client.ObjectKey{Name: store.SharedVolumeName("pvc-1", 0)}, &vol)
	if err != nil {
		t.Fatal(err)
	}

	return vol
}

// 5.1 end to end over the controller: the plan is recorded, the next top
// asked for, and once the coordinator reports it the snapshot names the
// frozen layer and is SUCCESSFUL.
func TestSharedSnapshotTake(t *testing.T) {
	t.Parallel()

	cli := takeFixture(t, nil)

	if res := takeReconcile(t, cli, takeStart); res.RequeueAfter == 0 {
		t.Fatalf("the take did not wait for the coordinator: %+v", res)
	}

	snap := takeSnapshot(t, cli)
	if snap.Annotations[blockstoriov1alpha1.SnapshotAnnotationSharedTakePrefix+"0"] != takeTop+":"+takeNext {
		t.Fatalf("plan %v", snap.Annotations)
	}

	vol := takeVolume(t, cli)
	if vol.Spec.NextTop == nil || vol.Spec.NextTop.ID != takeNext {
		t.Fatalf("next top %+v", vol.Spec.NextTop)
	}

	vol.Status.NextTop = &blockstoriov1alpha1.SharedVolumeTopStatus{ID: takeNext, LVUUID: "u", PhysicalSizeKib: 4096}
	if err := cli.Status().Update(t.Context(), &vol); err != nil {
		t.Fatal(err)
	}

	takeReconcile(t, cli, takeStart.Add(time.Second))

	snap = takeSnapshot(t, cli)
	if !slices.Contains(snap.Status.Flags, blockstoriov1alpha1.SnapshotStatusFlagSuccessful) ||
		len(snap.Spec.SharedLayers) != 1 || snap.Spec.SharedLayers[0].Layer != layer.ObjectName("san-a", takeTop) {
		t.Fatalf("snapshot %+v / %+v", snap.Spec.SharedLayers, snap.Status.Flags)
	}

	if vol = takeVolume(t, cli); vol.Spec.Top.ID != takeNext || len(vol.Spec.Chain) != 1 {
		t.Fatalf("volume %+v", vol.Spec)
	}
}

// A volume attached on two nodes (a live migration) fails the snapshot
// at once and nothing is asked of the coordinator; one running on a
// single node is taken online (5.2).
func TestSharedSnapshotOfAnAttachedVolumeFails(t *testing.T) {
	t.Parallel()

	cli := takeFixture(t, func(v *blockstoriov1alpha1.SharedVolume) {
		v.Spec.Attach = blockstoriov1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{"n1", "n2"}, WriterNode: "n1"}
	})

	takeReconcile(t, cli, takeStart)

	snap := takeSnapshot(t, cli)
	if !slices.Contains(snap.Status.Flags, blockstoriov1alpha1.SnapshotStatusFlagFailed) {
		t.Fatalf("flags %v", snap.Status.Flags)
	}

	if vol := takeVolume(t, cli); vol.Spec.NextTop != nil {
		t.Fatalf("a next top was asked for: %+v", vol.Spec.NextTop)
	}
}

// S31: a take whose next top is not created in time fails and clears the
// next top it asked for.
func TestSharedSnapshotTimesOut(t *testing.T) {
	t.Parallel()

	cli := takeFixture(t, nil)

	takeReconcile(t, cli, takeStart)
	takeReconcile(t, cli, takeStart.Add(time.Hour))

	snap := takeSnapshot(t, cli)
	if !slices.Contains(snap.Status.Flags, blockstoriov1alpha1.SnapshotStatusFlagFailed) {
		t.Fatalf("flags %v", snap.Status.Flags)
	}

	if !strings.Contains(conditionMessages(snap.Status.Conditions), "did not complete") {
		t.Fatalf("the reason is not on record: %+v", snap.Status.Conditions)
	}

	if vol := takeVolume(t, cli); vol.Spec.NextTop != nil || vol.Spec.Top.ID != takeTop {
		t.Fatalf("volume %+v", vol.Spec)
	}
}

func conditionMessages(conds []metav1.Condition) string {
	var out strings.Builder
	for _, c := range conds {
		out.WriteString(c.Message)
	}

	return out.String()
}

// C15: the per-node orchestration leaves a shared snapshot alone.
func TestSnapshotReconcilerSkipsSharedSnapshots(t *testing.T) {
	t.Parallel()

	cli := takeFixture(t, nil)
	r := &controllerpkg.SnapshotReconciler{Client: cli}

	// An auto-snapshot without nodes is failed by the per-node path; a
	// shared one has no nodes by design.
	snap := takeSnapshot(t, cli)
	snap.Labels[controllerpkg.LabelAutoSnapshot] = "true"

	if err := cli.Update(t.Context(), &snap); err != nil {
		t.Fatal(err)
	}

	_, err := r.ReconcilePass(t.Context(), reconcile.Request{NamespacedName: client.ObjectKey{Name: "pvc-1.snap1"}})
	if err != nil {
		t.Fatal(err)
	}

	snap = takeSnapshot(t, cli)
	if len(snap.Status.Flags) != 0 || snap.Spec.SuspendIO || len(snap.Status.Conditions) != 0 {
		t.Fatalf("the per-node path touched a shared snapshot: %+v", snap.Status)
	}
}

// The shared take leaves a snapshot without the shared label alone.
func TestSharedSnapshotSkipsOtherSnapshots(t *testing.T) {
	t.Parallel()

	cli := takeFixture(t, nil)

	snap := takeSnapshot(t, cli)
	delete(snap.Labels, blockstoriov1alpha1.SnapshotLabelSharedSpace)

	if err := cli.Update(t.Context(), &snap); err != nil {
		t.Fatal(err)
	}

	takeReconcile(t, cli, takeStart)

	if vol := takeVolume(t, cli); vol.Spec.NextTop != nil {
		t.Fatalf("a next top was asked for: %+v", vol.Spec.NextTop)
	}
}

// A shared snapshot written with its layers already named, before its
// status says SUCCESSFUL (an import, or a store writing the spec before
// the status), was not taken here: no take starts over it, which would
// fail it for a volume that is gone and drop the layers it names.
func TestASnapshotThatNamesItsLayersIsNotTakenAgain(t *testing.T) {
	t.Parallel()

	cli := takeFixture(t, nil)

	vol := takeVolume(t, cli)
	if err := cli.Delete(t.Context(), &vol); err != nil {
		t.Fatal(err)
	}

	snap := takeSnapshot(t, cli)
	named := []blockstoriov1alpha1.SnapshotSharedLayer{{VolumeNumber: 0, Layer: layer.ObjectName("san-a", "0000000a")}}
	snap.Spec.SharedLayers = named

	if err := cli.Update(t.Context(), &snap); err != nil {
		t.Fatal(err)
	}

	takeReconcile(t, cli, takeStart)

	after := takeSnapshot(t, cli)
	if len(after.Status.Flags) != 0 || len(after.Status.Conditions) != 0 || !slices.Equal(after.Spec.SharedLayers, named) {
		t.Fatalf("a snapshot that names its layers was taken again: spec %+v, status %+v", after.Spec, after.Status)
	}
}
