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
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/internal/controller"
)

// TestTakeWaitsForAWriterWithoutACopy: the application runs on n3, which
// has no replica. Until n3 suspended it, it writes into the replicas on n1
// and n2 while they are copied.
func TestTakeWaitsForAWriterWithoutACopy(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		inUse, acked, offline bool
		taken                 bool
	}{
		"in use, not suspended": {inUse: true},
		"in use, suspended":     {inUse: true, acked: true, taken: true},
		"not in use":            {taken: true},
		"node offline":          {inUse: true, offline: true, taken: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			acks := []blockstoriov1alpha1.SnapshotPerNodeStatus{
				{NodeName: "n1", SuspendIOAcked: true},
				{NodeName: "n2", SuspendIOAcked: true},
			}
			if tc.acked {
				acks = append(acks, blockstoriov1alpha1.SnapshotPerNodeStatus{NodeName: "n3", SuspendIOAcked: true})
			}

			writer := resourceWithDiskState("pvc-1", "n3", "Diskless")
			writer.Spec.Flags = []string{"DISKLESS"}
			writer.Status.InUse = tc.inUse

			node := &blockstoriov1alpha1.Node{ObjectMeta: metav1.ObjectMeta{Name: "n3"}}
			if tc.offline {
				node.Status.ConnectionStatus = blockstoriov1alpha1.NodeConnectionStatusOffline
			}

			scheme := newSnapshotControllerScheme(t)
			cli := fake.NewClientBuilder().
				WithScheme(scheme).
				WithStatusSubresource(&blockstoriov1alpha1.Snapshot{}).
				WithObjects(
					suspendedSnapshot("pvc-1.snap-1", "pvc-1", "snap-1", time.Second, []string{"n1", "n2"}, false, acks),
					resourceWithDiskState("pvc-1", "n1", "UpToDate"),
					resourceWithDiskState("pvc-1", "n2", "UpToDate"),
					writer, node).
				Build()

			reconcileSnap(t, &controller.SnapshotReconciler{Client: cli, Scheme: scheme}, "pvc-1.snap-1")

			if got := getSnap(t, cli, "pvc-1.snap-1"); got.Spec.TakeSnapshot != tc.taken || !got.Spec.SuspendIO {
				t.Errorf("TakeSnapshot = %t, SuspendIO = %t, want %t, true",
					got.Spec.TakeSnapshot, got.Spec.SuspendIO, tc.taken)
			}
		})
	}
}

// TestSnapshotNotSuccessfulWhileAWriterIsSuspended: the outcome is recorded
// once I/O runs again everywhere, the writer's node included.
func TestSnapshotNotSuccessfulWhileAWriterIsSuspended(t *testing.T) {
	t.Parallel()

	snap := suspendedSnapshot("pvc-1.snap-1", "pvc-1", "snap-1", time.Second, []string{"n1"}, false,
		[]blockstoriov1alpha1.SnapshotPerNodeStatus{
			{NodeName: "n1", Ready: true},
			{NodeName: "n3", SuspendIOAcked: true},
		})
	snap.Spec.SuspendIO = false

	scheme := newSnapshotControllerScheme(t)
	cli := fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(&blockstoriov1alpha1.Snapshot{}).WithObjects(snap).Build()
	r := &controller.SnapshotReconciler{Client: cli, Scheme: scheme}

	successful := func() bool {
		reconcileSnap(t, r, snap.Name)

		return slices.Contains(getSnap(t, cli, snap.Name).Status.Flags, blockstoriov1alpha1.SnapshotStatusFlagSuccessful)
	}

	if successful() {
		t.Error("marked successful while the writer's I/O is suspended")
	}

	got := getSnap(t, cli, snap.Name)
	got.Status.NodeStatus[1].SuspendIOAcked = false

	err := cli.Status().Update(t.Context(), got)
	if err != nil {
		t.Fatal(err)
	}

	if !successful() {
		t.Error("not marked successful once every node resumed")
	}
}

// TestSnapshotSuccessfulWithoutADeadBystander: the node had the volume
// attached without a replica, suspended, and died before it resumed. The
// copies do not depend on it.
func TestSnapshotSuccessfulWithoutADeadBystander(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		held, status string
		want, again  bool
	}{
		"bystander offline": {held: "n3", status: blockstoriov1alpha1.NodeConnectionStatusOffline, want: true},
		"bystander online":  {held: "n3", again: true},
		"replica offline":   {held: "n1", status: blockstoriov1alpha1.NodeConnectionStatusOffline},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			acks := []blockstoriov1alpha1.SnapshotPerNodeStatus{{NodeName: "n1", Ready: true, SuspendIOAcked: tc.held == "n1"}}
			if tc.held != "n1" {
				acks = append(acks, blockstoriov1alpha1.SnapshotPerNodeStatus{NodeName: tc.held, SuspendIOAcked: true})
			}

			snap := suspendedSnapshot("pvc-1.snap-1", "pvc-1", "snap-1", time.Second, []string{"n1"}, false, acks)
			snap.Spec.SuspendIO = false

			node := &blockstoriov1alpha1.Node{ObjectMeta: metav1.ObjectMeta{Name: tc.held}}
			node.Status.ConnectionStatus = tc.status

			scheme := newSnapshotControllerScheme(t)
			cli := fake.NewClientBuilder().WithScheme(scheme).
				WithStatusSubresource(&blockstoriov1alpha1.Snapshot{}).WithObjects(snap, node).Build()
			r := &controller.SnapshotReconciler{Client: cli, Scheme: scheme}

			res, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: types.NamespacedName{Name: snap.Name}})
			if err != nil {
				t.Fatal(err)
			}

			got := slices.Contains(getSnap(t, cli, snap.Name).Status.Flags, blockstoriov1alpha1.SnapshotStatusFlagSuccessful)
			if got != tc.want || (res.RequeueAfter > 0) != tc.again {
				t.Errorf("successful = %t, requeue after %s; want %t, %t", got, res.RequeueAfter, tc.want, tc.again)
			}
		})
	}
}
