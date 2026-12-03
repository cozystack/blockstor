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
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/store"
)

// The node property of D26 is the topology key linstor-csi sees. Under
// piraeus-operator, which Cozystack deploys, the driver runs with
// --property-namespace=Aux/topology and exports only the properties
// below it, so the property lives there; the key is the rest of it.
// Nodes registered with the earlier Aux/shared-space.blockstor.org/<id>
// stay in their space, and both spellings go with the last pool.
func TestSharedSpaceNodePropertyIsATopologyKey(t *testing.T) {
	t.Parallel()

	const topologyNamespace = "Aux/topology/"

	key, ok := strings.CutPrefix(apiv1.SharedSpaceNodeProp("san-a"), topologyNamespace)
	if !ok || key != "shared-space.blockstor.org/san-a" {
		t.Fatalf("property %q is not the topology key shared-space.blockstor.org/san-a under %s",
			apiv1.SharedSpaceNodeProp("san-a"), topologyNamespace)
	}

	mem := store.NewInMemory()
	legacy := apiv1.LegacySharedSpaceNodeProp("san-a")
	node := &apiv1.Node{
		Name: "node-a", ServedProviders: []string{apiv1.StoragePoolKindSharedLVM},
		Props: map[string]string{legacy: "true"},
	}

	if !apiv1.NodeInSharedSpace(node.Props, "san-a") {
		t.Fatal("a node registered with the earlier property left its space")
	}

	err := mem.Nodes().Create(t.Context(), node)
	if err != nil {
		t.Fatal(err)
	}

	err = mem.SharedSpaces().Create(t.Context(), &crdv1alpha1.SharedSpace{
		ObjectMeta: metav1.ObjectMeta{Name: "san-a"}, Spec: crdv1alpha1.SharedSpaceSpec{VGName: "san_a"},
	})
	if err != nil {
		t.Fatal(err)
	}

	pool := &apiv1.StoragePool{
		NodeName: "node-a", StoragePoolName: "san", ProviderKind: apiv1.StoragePoolKindSharedLVM,
		SharedSpaceID: "san-a", Props: map[string]string{"StorDriver/LvmVg": "san_a"},
	}

	err = store.RegisterSharedPool(t.Context(), mem, node, pool, nil)
	if err != nil {
		t.Fatal(err)
	}

	got, _ := mem.Nodes().Get(t.Context(), "node-a")
	if got.Props[apiv1.SharedSpaceNodeProp("san-a")] != "true" {
		t.Fatalf("props %v lack %s", got.Props, apiv1.SharedSpaceNodeProp("san-a"))
	}

	err = mem.StoragePools().Delete(t.Context(), "node-a", "san")
	if err != nil {
		t.Fatal(err)
	}

	err = mem.Nodes().PatchProps(t.Context(), "node-a", func(props map[string]string) error {
		props[legacy] = "true"

		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	err = store.UnregisterSharedPool(t.Context(), mem, "node-a", "san-a")
	if err != nil {
		t.Fatal(err)
	}

	got, _ = mem.Nodes().Get(t.Context(), "node-a")
	if apiv1.NodeInSharedSpace(got.Props, "san-a") {
		t.Fatalf("props %v keep the node in the space after its last pool", got.Props)
	}
}
