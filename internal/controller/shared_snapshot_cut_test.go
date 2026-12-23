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
	"slices"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	controllerpkg "github.com/cozystack/blockstor/internal/controller"
	"github.com/cozystack/blockstor/pkg/sharedlun/take"
	"github.com/cozystack/blockstor/pkg/store"
)

const takeCutID = "c0ffee00"

// cutTakeFixture is the online take fixture with the snapshot in a cut
// of the volume and one of another definition, switched: the record
// holds the new top and the cut, the writer still runs the old top.
func cutTakeFixture(t *testing.T) client.Client {
	t.Helper()

	cli := takeFixture(t, func(v *blockstoriov1alpha1.SharedVolume) {
		v.Spec.Attach = blockstoriov1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{"n1"}, WriterNode: "n1"}
	})

	cut := &take.Cut{
		ID: takeCutID, Node: "n1", Volumes: []string{store.SharedVolumeName("pvc-1", 0), store.SharedVolumeName("pvc-2", 0)},
		Deadline: takeStart.Add(2 * time.Minute),
	}

	snap := takeSnapshot(t, cli)
	snap.Annotations = decidedCut(cut.String())

	node := &blockstoriov1alpha1.Node{ObjectMeta: metav1.ObjectMeta{Name: "n1"}}
	res := &blockstoriov1alpha1.Resource{
		ObjectMeta: metav1.ObjectMeta{Name: "pvc-1.n1"},
		Spec:       blockstoriov1alpha1.ResourceSpec{ResourceDefinitionName: "pvc-1", NodeName: "n1", StoragePool: "san"},
	}

	if err := cli.Update(t.Context(), &snap); err != nil {
		t.Fatal(err)
	}

	// The cut's other volume, its new top created (S24).
	other := &blockstoriov1alpha1.SharedVolume{
		ObjectMeta: metav1.ObjectMeta{Name: store.SharedVolumeName("pvc-2", 0)},
		Spec: blockstoriov1alpha1.SharedVolumeSpec{
			SharedSpaceID: "san-a", ResourceDefinition: "pvc-2", Format: blockstoriov1alpha1.SharedVolumeFormatQcow2,
			VirtualSizeKib: 1 << 20, PhysicalSizeKib: 4096, MaxPhysicalSizeKib: 1 << 21,
			Attach:  blockstoriov1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{"n1"}, WriterNode: "n1"},
			Top:     &blockstoriov1alpha1.SharedVolumeTop{ID: "0e0e0e0e", LVName: "bsl_0e0e0e0e", PhysicalSizeKib: 4096},
			NextTop: &blockstoriov1alpha1.SharedVolumeTop{ID: "0f0f0f0f", LVName: "bsl_0f0f0f0f", PhysicalSizeKib: 4096},
		},
	}

	for _, obj := range []client.Object{node, res, other} {
		if err := cli.Create(t.Context(), obj); err != nil {
			t.Fatal(err)
		}
	}

	other.Status.NextTop = &blockstoriov1alpha1.SharedVolumeTopStatus{ID: "0f0f0f0f", LVUUID: "u2", PhysicalSizeKib: 4096}
	if err := cli.Status().Update(t.Context(), other); err != nil {
		t.Fatal(err)
	}

	cutReports(t, cli, 3, takeTop, nil)
	onlineTakeReconcile(t, cli, takeStart)

	vol := takeVolume(t, cli)
	vol.Status.NextTop = &blockstoriov1alpha1.SharedVolumeTopStatus{ID: takeNext, LVUUID: "u", PhysicalSizeKib: 4096}

	if err := cli.Status().Update(t.Context(), &vol); err != nil {
		t.Fatal(err)
	}

	onlineTakeReconcile(t, cli, takeStart.Add(time.Second))

	vol = takeVolume(t, cli)
	if vol.Spec.Top.ID != takeNext || vol.Spec.Cut == nil || vol.Spec.Cut.ID != takeCutID {
		t.Fatalf("the switch in the cut: %+v", vol.Spec)
	}

	return cli
}

// decidedCut are the annotations of a snapshot whose take recorded its
// plan and the cut value: the controller decided the cut, and keeps it
// (S47).
func decidedCut(value string) map[string]string {
	return map[string]string{
		blockstoriov1alpha1.SnapshotAnnotationSharedCut:              value,
		blockstoriov1alpha1.SnapshotAnnotationSharedTakePrefix + "0": takeTop + ":" + takeNext,
	}
}

// cutReports writes the writer replica's report, with how the cut ended.
func cutReports(t *testing.T, cli client.Client, epoch int64, top string, cut *blockstoriov1alpha1.ResourceSharedCut) {
	t.Helper()

	var res blockstoriov1alpha1.Resource
	if err := cli.Get(t.Context(), client.ObjectKey{Name: "pvc-1.n1"}, &res); err != nil {
		t.Fatal(err)
	}

	res.Status.Shared = []blockstoriov1alpha1.ResourceSharedStatus{{
		VolumeNumber: 0, ObservedEpoch: epoch, State: blockstoriov1alpha1.ResourceSharedStateActive,
		ImageOpenEpoch: &epoch, TopID: top, Cut: cut,
	}}
	// The fixture has no status subresource for replicas.
	if err := cli.Update(t.Context(), &res); err != nil {
		t.Fatal(err)
	}
}

// S24 over the controller: a take in a cut is SUCCESSFUL only once the
// writer says the cut ran, and the cut then leaves the record.
func TestSharedSnapshotInACutWaitsForTheCut(t *testing.T) {
	t.Parallel()

	cli := cutTakeFixture(t)

	cutReports(t, cli, 4, takeNext, nil)
	onlineTakeReconcile(t, cli, takeStart.Add(2*time.Second))

	if snap := takeSnapshot(t, cli); len(snap.Status.Flags) != 0 {
		t.Fatalf("ended before the cut did: %+v", snap.Status)
	}

	cutReports(t, cli, 4, takeNext, &blockstoriov1alpha1.ResourceSharedCut{ID: takeCutID, Result: blockstoriov1alpha1.ResourceSharedCutTaken})
	onlineTakeReconcile(t, cli, takeStart.Add(3*time.Second))

	if snap := takeSnapshot(t, cli); !slices.Contains(snap.Status.Flags, blockstoriov1alpha1.SnapshotStatusFlagSuccessful) {
		t.Fatalf("not taken after the cut: %+v", snap.Status)
	}

	if vol := takeVolume(t, cli); vol.Spec.Cut != nil || vol.Spec.Attach.Epoch != 4 {
		t.Fatalf("the cut stayed: %+v", vol.Spec)
	}
}

// S24: a cut the writer reports failed fails the snapshot and leaves
// the record; so does a cut that does not end by the take's deadline.
func TestSharedSnapshotFailsWithItsCut(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		report *blockstoriov1alpha1.ResourceSharedCut
		at     time.Duration
	}{
		"failed":  {report: &blockstoriov1alpha1.ResourceSharedCut{ID: takeCutID, Result: blockstoriov1alpha1.ResourceSharedCutFailed}, at: 2 * time.Second},
		"expired": {at: 3 * time.Minute},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			cli := cutTakeFixture(t)

			cutReports(t, cli, 3, takeTop, tc.report)
			onlineTakeReconcile(t, cli, takeStart.Add(tc.at))

			if snap := takeSnapshot(t, cli); !slices.Contains(snap.Status.Flags, blockstoriov1alpha1.SnapshotStatusFlagFailed) {
				t.Fatalf("not failed: %+v", snap.Status)
			}

			if vol := takeVolume(t, cli); vol.Spec.Cut != nil {
				t.Fatalf("the cut stayed: %+v", vol.Spec.Cut)
			}
		})
	}
}

// S24: a cut recorded on a snapshot that is not one fails the take
// before any volume switches.
func TestSharedSnapshotRefusesAMalformedCut(t *testing.T) {
	t.Parallel()

	cli := takeFixture(t, nil)

	snap := takeSnapshot(t, cli)
	snap.Annotations = decidedCut("{")

	if err := cli.Update(t.Context(), &snap); err != nil {
		t.Fatal(err)
	}

	takeReconcile(t, cli, takeStart)

	if snap := takeSnapshot(t, cli); !slices.Contains(snap.Status.Flags, blockstoriov1alpha1.SnapshotStatusFlagFailed) {
		t.Fatalf("not failed: %+v", snap.Status)
	}

	if vol := takeVolume(t, cli); vol.Spec.NextTop != nil || vol.Spec.Top.ID != takeTop {
		t.Fatalf("the volume moved: %+v", vol.Spec)
	}
}

// S24: a cut no take clears, as one of a snapshot deleted mid-take,
// leaves the record past its deadline and the grace, not before.
func TestTheSweepClearsACutPastItsDeadline(t *testing.T) {
	t.Parallel()

	cli := cutTakeFixture(t)
	now := takeStart.Add(2 * time.Minute)
	r := &controllerpkg.SharedVolumeReconciler{Client: cli, Now: func() time.Time { return now }}
	req := reconcile.Request{NamespacedName: client.ObjectKey{Name: store.SharedVolumeName("pvc-1", 0)}}

	res, err := r.ReconcileSharedVolume(t.Context(), req)
	if err != nil || res.RequeueAfter != time.Minute {
		t.Fatalf("before the grace: %+v, %v", res, err)
	}

	if vol := takeVolume(t, cli); vol.Spec.Cut == nil {
		t.Fatal("swept before the grace")
	}

	now = now.Add(time.Minute)

	if _, err := r.ReconcileSharedVolume(t.Context(), req); err != nil {
		t.Fatal(err)
	}

	if vol := takeVolume(t, cli); vol.Spec.Cut != nil || vol.Spec.Top.ID != takeNext || vol.Spec.Attach.Epoch != 4 {
		t.Fatalf("after the sweep: %+v", vol.Spec)
	}
}

// Review r2 MINOR 8: a take that waits on a cut another snapshot of
// which already failed fails at once, not at its deadline: that
// snapshot took its next top back, so the cut is never ready.
func TestSharedSnapshotFailsWithAFailedSnapshotOfItsCut(t *testing.T) {
	t.Parallel()

	cli := takeFixture(t, func(v *blockstoriov1alpha1.SharedVolume) {
		v.Spec.Attach = blockstoriov1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{"n1"}, WriterNode: "n1"}
	})

	cut := &take.Cut{
		ID: takeCutID, Node: "n1", Volumes: []string{store.SharedVolumeName("pvc-1", 0), store.SharedVolumeName("pvc-2", 0)},
		Deadline: takeStart.Add(2 * time.Minute),
	}
	annotations := map[string]string{blockstoriov1alpha1.SnapshotAnnotationSharedCut: cut.String()}

	snap := takeSnapshot(t, cli)
	snap.Annotations = decidedCut(cut.String())

	if err := cli.Update(t.Context(), &snap); err != nil {
		t.Fatal(err)
	}

	// The cut's other volume, its next top taken back by the failed
	// snapshot.
	other := &blockstoriov1alpha1.SharedVolume{
		ObjectMeta: metav1.ObjectMeta{Name: store.SharedVolumeName("pvc-2", 0)},
		Spec: blockstoriov1alpha1.SharedVolumeSpec{
			SharedSpaceID: "san-a", ResourceDefinition: "pvc-2", Format: blockstoriov1alpha1.SharedVolumeFormatQcow2,
			VirtualSizeKib: 1 << 20, PhysicalSizeKib: 4096, MaxPhysicalSizeKib: 1 << 21,
			Attach: blockstoriov1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{"n1"}, WriterNode: "n1"},
			Top:    &blockstoriov1alpha1.SharedVolumeTop{ID: "0e0e0e0e", LVName: "bsl_0e0e0e0e", PhysicalSizeKib: 4096},
		},
	}
	failed := &blockstoriov1alpha1.Snapshot{
		ObjectMeta: metav1.ObjectMeta{
			Name: "pvc-2.snap1", Annotations: annotations,
			Labels: map[string]string{blockstoriov1alpha1.SnapshotLabelSharedSpace: "san-a"},
		},
		Spec: blockstoriov1alpha1.SnapshotSpec{
			ResourceDefinitionName: "pvc-2", SnapshotName: "snap1",
			VolumeDefinitions: []blockstoriov1alpha1.SnapshotVolumeRef{{VolumeNumber: 0, SizeKib: 1 << 20}},
		},
	}
	node := &blockstoriov1alpha1.Node{ObjectMeta: metav1.ObjectMeta{Name: "n1"}}
	res := &blockstoriov1alpha1.Resource{
		ObjectMeta: metav1.ObjectMeta{Name: "pvc-1.n1"},
		Spec:       blockstoriov1alpha1.ResourceSpec{ResourceDefinitionName: "pvc-1", NodeName: "n1", StoragePool: "san"},
	}

	// Failed snapshots of another cut, of none, and of the cut's batch
	// with no volume in the cut, as one taken offline (review r3 MINOR 3).
	anotherCut := *cut
	anotherCut.ID = "0ddba11"
	unrelated := []*blockstoriov1alpha1.Snapshot{
		{
			ObjectMeta: metav1.ObjectMeta{
				Name: "pvc-3.snap1", Annotations: map[string]string{blockstoriov1alpha1.SnapshotAnnotationSharedCut: anotherCut.String()},
			},
			Spec: blockstoriov1alpha1.SnapshotSpec{ResourceDefinitionName: "pvc-3", SnapshotName: "snap1"},
		},
		{
			ObjectMeta: metav1.ObjectMeta{Name: "pvc-4.snap1"},
			Spec:       blockstoriov1alpha1.SnapshotSpec{ResourceDefinitionName: "pvc-4", SnapshotName: "snap1"},
		},
		{
			ObjectMeta: metav1.ObjectMeta{Name: "pvc-5.snap1", Annotations: annotations},
			Spec: blockstoriov1alpha1.SnapshotSpec{
				ResourceDefinitionName: "pvc-5", SnapshotName: "snap1",
				VolumeDefinitions: []blockstoriov1alpha1.SnapshotVolumeRef{{VolumeNumber: 0, SizeKib: 1 << 20}},
			},
		},
	}

	for _, obj := range []client.Object{node, res, other, failed, unrelated[0], unrelated[1], unrelated[2]} {
		if err := cli.Create(t.Context(), obj); err != nil {
			t.Fatal(err)
		}
	}

	for _, snap := range unrelated {
		snap.Status.Flags = []string{blockstoriov1alpha1.SnapshotStatusFlagFailed}
		if err := cli.Status().Update(t.Context(), snap); err != nil {
			t.Fatal(err)
		}
	}

	cutReports(t, cli, 3, takeTop, nil)
	onlineTakeReconcile(t, cli, takeStart)

	vol := takeVolume(t, cli)
	vol.Status.NextTop = &blockstoriov1alpha1.SharedVolumeTopStatus{ID: takeNext, LVUUID: "u", PhysicalSizeKib: 4096}

	if err := cli.Status().Update(t.Context(), &vol); err != nil {
		t.Fatal(err)
	}

	onlineTakeReconcile(t, cli, takeStart.Add(time.Second))

	if snap := takeSnapshot(t, cli); len(snap.Status.Flags) != 0 {
		t.Fatalf("ended while the cut was alive: %+v", snap.Status)
	}

	failed.Status.Flags = []string{blockstoriov1alpha1.SnapshotStatusFlagFailed}
	if err := cli.Status().Update(t.Context(), failed); err != nil {
		t.Fatal(err)
	}

	onlineTakeReconcile(t, cli, takeStart.Add(2*time.Second))

	if snap := takeSnapshot(t, cli); !slices.Contains(snap.Status.Flags, blockstoriov1alpha1.SnapshotStatusFlagFailed) {
		t.Fatalf("not failed with its cut: %+v", snap.Status)
	}

	if vol := takeVolume(t, cli); vol.Spec.NextTop != nil || vol.Spec.Top.ID != takeTop {
		t.Fatalf("the volume moved: %+v", vol.Spec)
	}
}
