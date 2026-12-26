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

package k8s

import (
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
)

// TestCrdToWireSnapshotStatusNodeStatus pins the per-node status
// flatten: each Status.NodeStatus row surfaces as one
// apiv1.SnapshotPerNode entry on the wire so /v1/view/snapshots
// shows linstor-csi which nodes have completed the snapshot.
//
// Internal test (package k8s) so we can construct a CRD with the
// Status subresource populated directly — there's no public Set
// path for snapshot status today (the Snapshot reconciler writes
// it via the ctrl-runtime Status() client).
func TestCrdToWireSnapshotStatusNodeStatus(t *testing.T) {
	t.Parallel()

	crd := &crdv1alpha1.Snapshot{
		ObjectMeta: metav1.ObjectMeta{
			Name: "pvc-1.snap-1",
		},
		Spec: crdv1alpha1.SnapshotSpec{
			ResourceDefinitionName: "pvc-1",
			SnapshotName:           "snap-1",
		},
		Status: crdv1alpha1.SnapshotStatus{
			NodeStatus: []crdv1alpha1.SnapshotPerNodeStatus{
				{NodeName: "n1", CreateTimestamp: 1714000000, Ready: true},
				{NodeName: "n2", CreateTimestamp: 1714000050, Ready: true},
			},
		},
	}

	got := crdToWireSnapshot(crd, nil)

	if len(got.Snapshots) != 2 {
		t.Fatalf("Snapshots: got %d, want 2", len(got.Snapshots))
	}

	for i, want := range []struct {
		node string
		ts   int64
	}{
		{"n1", 1714000000},
		{"n2", 1714000050},
	} {
		if got.Snapshots[i].NodeName != want.node {
			t.Errorf("[%d] NodeName: got %q, want %q",
				i, got.Snapshots[i].NodeName, want.node)
		}

		if got.Snapshots[i].CreateTimestamp != want.ts {
			t.Errorf("[%d] CreateTimestamp: got %d, want %d",
				i, got.Snapshots[i].CreateTimestamp, want.ts)
		}

		// Every per-node row must carry the parent SnapshotName so
		// linstor-csi's CreateSnapshot poll loop can correlate.
		if got.Snapshots[i].SnapshotName != "snap-1" {
			t.Errorf("[%d] SnapshotName: got %q, want snap-1",
				i, got.Snapshots[i].SnapshotName)
		}
	}
}

// TestWireToCRDSnapshotSuspendIOByGroup pins the Bug-046 / Bug-353
// suspend-deferral contract at the store boundary:
//
//   - A SINGLE snapshot (empty GroupID) keeps the Bug-351 behaviour —
//     SuspendIO=true stamped at Create time so its lone satellite begins
//     the suspend immediately.
//   - A GROUPED snapshot (non-empty GroupID) must NOT be stamped
//     SuspendIO=true at Create time. The controller-side suspend barrier
//     owns that flip and only opens it once the whole group is assembled,
//     so the siblings enter suspend together rather than ~15s apart. The
//     GroupSize denominator the barrier gates on must carry through.
func TestWireToCRDSnapshotSuspendIOByGroup(t *testing.T) {
	t.Parallel()

	single := wireToCRDSnapshot(&apiv1.Snapshot{
		ResourceName: "pvc-a",
		Name:         "snap-1",
		Nodes:        []string{"n1"},
	})
	if !single.Spec.SuspendIO {
		t.Errorf("single snapshot: SuspendIO=false at Create, want true (Bug-351 path)")
	}

	if single.Spec.GroupID != "" {
		t.Errorf("single snapshot: GroupID=%q, want empty", single.Spec.GroupID)
	}

	grouped := wireToCRDSnapshot(&apiv1.Snapshot{
		ResourceName: "pvc-a",
		Name:         "snap-1",
		Nodes:        []string{"n1"},
		GroupID:      "g-batch-1",
		GroupSize:    3,
	})
	if grouped.Spec.SuspendIO {
		t.Errorf("grouped snapshot: SuspendIO=true at Create — early freeze, " +
			"the Bug-046 hazard; the controller barrier must own the flip")
	}

	if grouped.Spec.GroupID != "g-batch-1" {
		t.Errorf("grouped snapshot: GroupID=%q, want g-batch-1", grouped.Spec.GroupID)
	}

	if grouped.Spec.GroupSize != 3 {
		t.Errorf("grouped snapshot: GroupSize=%d, want 3", grouped.Spec.GroupSize)
	}

	// The GroupID label must be mirrored so the controller can List
	// siblings by selector.
	if grouped.Labels[LabelSnapshotGroupID] != "g-batch-1" {
		t.Errorf("grouped snapshot: group-id label=%q, want g-batch-1",
			grouped.Labels[LabelSnapshotGroupID])
	}
}

// TestSnapshotRecordsVolumeDefinitionProps pins that a snapshot keeps
// its volume definitions' props as they were when it was taken, the
// block size among them, and serves those rather than what the
// definition carries later. A restore copies them, so the restored
// volume comes up at the sector size its data was written at.
func TestSnapshotRecordsVolumeDefinitionProps(t *testing.T) {
	t.Parallel()

	in := &apiv1.Snapshot{
		Name:         "snap-1",
		ResourceName: "pvc-1",
		VolumeDefinitions: []apiv1.SnapshotVolumeDef{{
			VolumeNumber: 0,
			SizeKib:      1024,
			VolumeDefinitionProps: map[string]string{
				"DrbdOptions/Disk/block-size":    "4096",
				"Linstor/Drbd/freeze-block-size": "True",
				"LuksPassphrase":                 "never-recorded",
			},
		}},
	}

	spec := wireToCRDSnapshotSpec(in)

	recorded := spec.VolumeDefinitions[0].Props
	if recorded["DrbdOptions/Disk/block-size"] != "4096" || recorded["Linstor/Drbd/freeze-block-size"] != "True" {
		t.Fatalf("recorded props %v, want the block size and its freeze", recorded)
	}

	if _, ok := recorded["LuksPassphrase"]; ok {
		t.Fatalf("a passphrase prop was recorded on the snapshot: %v", recorded)
	}

	// The definition has changed since.
	parent := &crdv1alpha1.ResourceDefinition{
		Spec: crdv1alpha1.ResourceDefinitionSpec{
			VolumeDefinitions: []crdv1alpha1.ResourceDefinitionVolume{{
				VolumeNumber: 0,
				Props:        map[string]string{"DrbdOptions/Disk/block-size": "512"},
			}},
		},
	}

	got := crdToWireSnapshot(&crdv1alpha1.Snapshot{Spec: spec}, parent)
	if v := got.VolumeDefinitions[0].VolumeDefinitionProps["DrbdOptions/Disk/block-size"]; v != "4096" {
		t.Fatalf("snapshot serves block-size %q, want the recorded 4096", v)
	}
}

// TestSnapshotWithoutRecordFallsBackToDefinition: a snapshot recorded
// before the props were kept, an adopted LINSTOR one among them, serves
// its definition's current props, and one recorded with none serves none.
func TestSnapshotWithoutRecordFallsBackToDefinition(t *testing.T) {
	t.Parallel()

	parent := &crdv1alpha1.ResourceDefinition{
		Spec: crdv1alpha1.ResourceDefinitionSpec{
			VolumeDefinitions: []crdv1alpha1.ResourceDefinitionVolume{{
				VolumeNumber: 0,
				Props:        map[string]string{"DrbdOptions/Disk/block-size": "4096"},
			}},
		},
	}

	old := &crdv1alpha1.Snapshot{Spec: crdv1alpha1.SnapshotSpec{
		VolumeDefinitions: []crdv1alpha1.SnapshotVolumeRef{{VolumeNumber: 0, SizeKib: 1024}},
	}}

	if v := crdToWireSnapshot(old, parent).VolumeDefinitions[0].VolumeDefinitionProps["DrbdOptions/Disk/block-size"]; v != "4096" {
		t.Fatalf("unrecorded snapshot serves block-size %q, want the definition's 4096", v)
	}

	empty := &crdv1alpha1.Snapshot{Spec: crdv1alpha1.SnapshotSpec{
		VolumeDefinitions: []crdv1alpha1.SnapshotVolumeRef{{VolumeNumber: 0, SizeKib: 1024, Props: map[string]string{}}},
	}}

	if props := crdToWireSnapshot(empty, parent).VolumeDefinitions[0].VolumeDefinitionProps; len(props) != 0 {
		t.Fatalf("a snapshot recorded with no props serves %v", props)
	}
}

// TestCrdToWireSnapshotCarriesTheAbortReason: the snapshot create answers
// a failed take with the abort the controller recorded, so the wire DTO
// carries it, from Spec or, for a writer that predates the field, from the
// annotation written beside it, or from the condition a satellite records
// its own refusal in.
func TestCrdToWireSnapshotCarriesTheAbortReason(t *testing.T) {
	t.Parallel()

	const reason = "snapshot aborted: the take did not start in time"

	fromSpec := &crdv1alpha1.Snapshot{
		Spec: crdv1alpha1.SnapshotSpec{ResourceDefinitionName: "src", SnapshotName: "snap", AbortReason: reason},
	}

	if got := crdToWireSnapshot(fromSpec, nil).AbortReason; got != reason {
		t.Errorf("from Spec: AbortReason %q, want %q", got, reason)
	}

	fromAnnotation := &crdv1alpha1.Snapshot{
		ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{
			crdv1alpha1.AnnotationSnapshotAbortReason: reason,
		}},
		Spec: crdv1alpha1.SnapshotSpec{ResourceDefinitionName: "src", SnapshotName: "snap"},
	}

	if got := crdToWireSnapshot(fromAnnotation, nil).AbortReason; got != reason {
		t.Errorf("from the annotation: AbortReason %q, want %q", got, reason)
	}

	fromCondition := &crdv1alpha1.Snapshot{
		Spec: crdv1alpha1.SnapshotSpec{ResourceDefinitionName: "src", SnapshotName: "snap"},
		Status: crdv1alpha1.SnapshotStatus{Conditions: []metav1.Condition{{
			Type: crdv1alpha1.SnapshotStatusConditionType, Status: metav1.ConditionFalse, Message: reason,
		}}},
	}

	if got := crdToWireSnapshot(fromCondition, nil).AbortReason; got != reason {
		t.Errorf("from the condition: AbortReason %q, want %q", got, reason)
	}
}

// TestCRDToWireSnapshotCarriesDeleteFailures: the satellite records why
// deleting its copy failed on the CRD status; the REST delete reads the
// snapshot through this conversion and answers with that error, so the
// conversion must not drop it.
func TestCRDToWireSnapshotCarriesDeleteFailures(t *testing.T) {
	t.Parallel()

	crd := &crdv1alpha1.Snapshot{
		Spec: crdv1alpha1.SnapshotSpec{ResourceDefinitionName: "rd1", SnapshotName: "snap1", Nodes: []string{"n1"}},
		Status: crdv1alpha1.SnapshotStatus{
			DeleteFailures: []crdv1alpha1.SnapshotDeleteFailure{{NodeName: "n1", Message: "pool in error"}},
		},
	}

	got := crdToWireSnapshot(crd, nil).DeleteFailures

	want := []apiv1.SnapshotDeleteFailure{{NodeName: "n1", Message: "pool in error"}}
	if len(got) != 1 || got[0] != want[0] {
		t.Errorf("DeleteFailures: got %+v, want %+v", got, want)
	}
}

// TestNodeThatOnlySuspendedIsNotListed: a node whose application was held
// for the take reports in the status, but has no copy to list, and its
// report alone does not leave the list empty.
func TestNodeThatOnlySuspendedIsNotListed(t *testing.T) {
	t.Parallel()

	crd := &crdv1alpha1.Snapshot{
		Spec:   crdv1alpha1.SnapshotSpec{SnapshotName: "snap", Nodes: []string{"n1"}},
		Status: crdv1alpha1.SnapshotStatus{NodeStatus: []crdv1alpha1.SnapshotPerNodeStatus{{NodeName: "n3", SuspendIOAcked: true}}},
	}

	for range 2 {
		got := crdToWireSnapshot(crd, nil).Snapshots
		if len(got) != 1 || got[0].NodeName != "n1" {
			t.Errorf("per-node snapshots = %+v, want n1 alone", got)
		}

		crd.Status.NodeStatus = append(crd.Status.NodeStatus, crdv1alpha1.SnapshotPerNodeStatus{NodeName: "n1", Ready: true})
	}
}
