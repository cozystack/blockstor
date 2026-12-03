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

package store_test

import (
	"errors"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/store"
)

func sharedVolume(rd string, vol int32) *crdv1alpha1.SharedVolume {
	return &crdv1alpha1.SharedVolume{
		ObjectMeta: metav1.ObjectMeta{Name: store.SharedVolumeName(rd, vol)},
		Spec:       crdv1alpha1.SharedVolumeSpec{SharedSpaceID: "san-a", ResourceDefinition: rd, VolumeNumber: vol},
	}
}

// D12: the deletes that mean "the data goes" take the definition's
// volumes, or the one volume, and nothing else.
func TestDeleteSharedVolumes(t *testing.T) {
	t.Parallel()

	st := store.NewInMemory()
	for _, vol := range []*crdv1alpha1.SharedVolume{sharedVolume("PVC_1", 0), sharedVolume("PVC_1", 1), sharedVolume("pvc-2", 0)} {
		if err := st.SharedVolumes().Create(t.Context(), vol); err != nil {
			t.Fatal(err)
		}
	}

	if err := store.DeleteSharedVolumes(t.Context(), st, "PVC_1", 1); err != nil {
		t.Fatal(err)
	}

	vols, _ := st.SharedVolumes().List(t.Context())
	if len(vols) != 2 {
		t.Fatalf("%d volumes left, want 2", len(vols))
	}

	if err := store.DeleteSharedVolumes(t.Context(), st, "PVC_1", -1); err != nil {
		t.Fatal(err)
	}

	vols, _ = st.SharedVolumes().List(t.Context())
	if len(vols) != 1 || vols[0].Spec.ResourceDefinition != "pvc-2" {
		t.Fatalf("left %+v", vols)
	}
}

// 9.2: acting on fence evidence clears the node from coordinator.node and
// creatingNode, and leaves other nodes' entries alone.
func TestForgetSharedNode(t *testing.T) {
	t.Parallel()

	st := store.NewInMemory()

	for name, node := range map[string]string{"san-a": "node-a", "san-b": "node-b"} {
		space := &crdv1alpha1.SharedSpace{ObjectMeta: metav1.ObjectMeta{Name: name}}
		space.Status.Coordinator.Node = node

		if err := st.SharedSpaces().Create(t.Context(), space); err != nil {
			t.Fatal(err)
		}
	}

	vol := sharedVolume("pvc-1", 0)
	vol.Status.CreatingNode = "Node-A"

	if err := st.SharedVolumes().Create(t.Context(), vol); err != nil {
		t.Fatal(err)
	}

	if err := store.ForgetSharedNode(t.Context(), st, "node-a"); err != nil {
		t.Fatal(err)
	}

	a, _ := st.SharedSpaces().Get(t.Context(), "san-a")
	b, _ := st.SharedSpaces().Get(t.Context(), "san-b")
	got, _ := st.SharedVolumes().Get(t.Context(), vol.Name)

	if a.Status.Coordinator.Node != "" || b.Status.Coordinator.Node != "node-b" || got.Status.CreatingNode != "" {
		t.Fatalf("a %q, b %q, creating %q", a.Status.Coordinator.Node, b.Status.Coordinator.Node, got.Status.CreatingNode)
	}
}

func TestSharedSpaceCreateIsAClaim(t *testing.T) {
	t.Parallel()

	st := store.NewInMemory()
	space := &crdv1alpha1.SharedSpace{ObjectMeta: metav1.ObjectMeta{Name: "san-a"}}

	if err := st.SharedSpaces().Create(t.Context(), space); err != nil {
		t.Fatal(err)
	}

	if err := st.SharedSpaces().Create(t.Context(), space); !errors.Is(err, store.ErrAlreadyExists) {
		t.Fatalf("second create: %v", err)
	}
}
