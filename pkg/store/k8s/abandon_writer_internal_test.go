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
	"k8s.io/apimachinery/pkg/runtime"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
)

// TestLostNodeWithoutACopyIsForgotten: a node lost while its application's
// I/O was held for a take leaves the snapshot, which keeps its copies.
func TestLostNodeWithoutACopyIsForgotten(t *testing.T) {
	t.Parallel()

	scheme := runtime.NewScheme()

	err := crdv1alpha1.AddToScheme(scheme)
	if err != nil {
		t.Fatal(err)
	}

	snap := &crdv1alpha1.Snapshot{
		ObjectMeta: metav1.ObjectMeta{Name: "pvc-1.snap"},
		Spec:       crdv1alpha1.SnapshotSpec{ResourceDefinitionName: "pvc-1", SnapshotName: "snap", Nodes: []string{"n1"}},
		Status: crdv1alpha1.SnapshotStatus{NodeStatus: []crdv1alpha1.SnapshotPerNodeStatus{
			{NodeName: "n1", Ready: true}, {NodeName: "n3", SuspendIOAcked: true},
		}},
	}
	cli := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(snap).WithObjects(snap).Build()

	err = (&snapshots{c: cli}).ReleaseSnapshotsOnNode(t.Context(), "n3")
	if err != nil {
		t.Fatal(err)
	}

	var got crdv1alpha1.Snapshot

	err = cli.Get(t.Context(), ctrlclient.ObjectKeyFromObject(snap), &got)
	if err != nil {
		t.Fatal(err)
	}

	if len(got.Status.NodeStatus) != 1 || got.Status.NodeStatus[0].NodeName != "n1" || len(got.Spec.Nodes) != 1 {
		t.Errorf("nodes = %v, status = %+v, want n1 alone", got.Spec.Nodes, got.Status.NodeStatus)
	}
}
