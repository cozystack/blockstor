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
// below it, so by default the property lives there; the key is the rest
// of it. Nodes registered with the earlier Aux/shared-space.blockstor.org/<id>
// stay in their space, and every spelling goes with the last pool.
func TestSharedSpaceNodePropertyIsATopologyKey(t *testing.T) {
	t.Parallel()

	const topologyNamespace = "Aux/topology/"

	key, ok := strings.CutPrefix(apiv1.SharedSpaceNodeProp("san-a"), topologyNamespace)
	if !ok || key != "shared-space.blockstor.org/san-a" {
		t.Fatalf("property %q is not the topology key shared-space.blockstor.org/san-a under %s",
			apiv1.SharedSpaceNodeProp("san-a"), topologyNamespace)
	}

	mem := sharedSpaceStore(t, map[string]string{legacyProp: "true"})

	got, _ := mem.Nodes().Get(t.Context(), "node-a")
	if !apiv1.NodeInSharedSpace(got.Props, "san-a") {
		t.Fatal("a node registered with the earlier property left its space")
	}

	registerSan(t, mem)

	got, _ = mem.Nodes().Get(t.Context(), "node-a")
	if got.Props[apiv1.SharedSpaceNodeProp("san-a")] != "true" || got.Props[legacyProp] != "" {
		t.Fatalf("props %v: want only %s", got.Props, apiv1.SharedSpaceNodeProp("san-a"))
	}

	err := mem.StoragePools().Delete(t.Context(), "node-a", "san")
	if err != nil {
		t.Fatal(err)
	}

	err = mem.Nodes().PatchProps(t.Context(), "node-a", func(props map[string]string) error {
		props[legacyProp] = "true"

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

// legacyProp is the property as builds before D51 wrote it.
const legacyProp = "Aux/shared-space.blockstor.org/san-a"

// With linstor-csi on its own default namespace, Aux, the operator sets
// the same namespace on blockstor: the property is written under it, so
// the driver's key is again shared-space.blockstor.org/<id>, and the one
// under the default namespace, which the driver would read as the invalid
// key topology/shared-space.blockstor.org/<id>, is removed.
// It sets the process-wide namespace, so it does not run in parallel.
func TestSharedSpaceNodePropertyFollowsTheTopologyNamespace(t *testing.T) {
	err := apiv1.SetSharedSpaceTopologyNamespace("Aux")
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() { _ = apiv1.SetSharedSpaceTopologyNamespace(apiv1.DefaultSharedSpaceTopologyNamespace) })

	const defaultProp = "Aux/topology/shared-space.blockstor.org/san-a"

	mem := sharedSpaceStore(t, map[string]string{defaultProp: "true"})
	registerSan(t, mem)

	got, _ := mem.Nodes().Get(t.Context(), "node-a")
	if got.Props["Aux/shared-space.blockstor.org/san-a"] != "true" || got.Props[defaultProp] != "" {
		t.Fatalf("props %v: want only Aux/shared-space.blockstor.org/san-a", got.Props)
	}
}

// A node registered before D51, or before the namespace changed, gets the
// property under the namespace in use when the REST server starts,
// without its pool being created again.
func TestSyncSharedSpaceNodeProps(t *testing.T) {
	t.Parallel()

	mem := sharedSpaceStore(t, map[string]string{legacyProp: "true"})

	err := mem.StoragePools().Create(t.Context(), sanPool())
	if err != nil {
		t.Fatal(err)
	}

	err = store.SyncSharedSpaceNodeProps(t.Context(), mem)
	if err != nil {
		t.Fatal(err)
	}

	got, _ := mem.Nodes().Get(t.Context(), "node-a")
	if got.Props[apiv1.SharedSpaceNodeProp("san-a")] != "true" || got.Props[legacyProp] != "" {
		t.Fatalf("props %v: want only %s", got.Props, apiv1.SharedSpaceNodeProp("san-a"))
	}
}

func sharedSpaceStore(t *testing.T, props map[string]string) store.Store {
	t.Helper()

	mem := store.NewInMemory()

	err := mem.Nodes().Create(t.Context(), &apiv1.Node{
		Name: "node-a", ServedProviders: []string{apiv1.StoragePoolKindSharedLVM}, Props: props,
	})
	if err != nil {
		t.Fatal(err)
	}

	err = mem.SharedSpaces().Create(t.Context(), &crdv1alpha1.SharedSpace{
		ObjectMeta: metav1.ObjectMeta{Name: "san-a"}, Spec: crdv1alpha1.SharedSpaceSpec{VGName: "san_a"},
	})
	if err != nil {
		t.Fatal(err)
	}

	return mem
}

func sanPool() *apiv1.StoragePool {
	return &apiv1.StoragePool{
		NodeName: "node-a", StoragePoolName: "san", ProviderKind: apiv1.StoragePoolKindSharedLVM,
		SharedSpaceID: "san-a", Props: map[string]string{"StorDriver/LvmVg": "san_a"},
	}
}

func registerSan(t *testing.T, mem store.Store) {
	t.Helper()

	node, err := mem.Nodes().Get(t.Context(), "node-a")
	if err != nil {
		t.Fatal(err)
	}

	err = store.RegisterSharedPool(t.Context(), mem, &node, sanPool(), nil)
	if err != nil {
		t.Fatal(err)
	}
}
