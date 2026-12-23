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
	"context"
	"errors"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/store"
)

var errPatch = errors.New("patch refused")

type refusingProps struct{ store.NodeStore }

func (refusingProps) PatchProps(context.Context, string, func(map[string]string) error) error {
	return errPatch
}

type propsFail struct{ *store.InMemory }

func (p propsFail) Nodes() store.NodeStore { return refusingProps{p.InMemory.Nodes()} }

// D26: a shared pool is never left without its node's property, which is
// what keeps the placer off it: when the property cannot be written, the
// pool is removed again.
func TestRegisterSharedPoolRollsBack(t *testing.T) {
	t.Parallel()

	mem := store.NewInMemory()
	node := &apiv1.Node{Name: "node-a", ServedProviders: []string{apiv1.StoragePoolKindSharedLVM}}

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

	err = store.RegisterSharedPool(t.Context(), propsFail{mem}, node, pool, nil)
	if !errors.Is(err, errPatch) {
		t.Fatalf("got %v", err)
	}

	_, err = mem.StoragePools().Get(t.Context(), "node-a", "san")
	if !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("the pool stayed without the node property: %v", err)
	}
}

// docs/storage-pool-lost.md 4.2: a space declared lost takes no pool
// again; a new LUN is a new space.
func TestRegisterSharedPoolRefusesALostSpace(t *testing.T) {
	t.Parallel()

	mem := store.NewInMemory()
	node := &apiv1.Node{Name: "node-a", ServedProviders: []string{apiv1.StoragePoolKindSharedLVM}}

	err := mem.Nodes().Create(t.Context(), node)
	if err != nil {
		t.Fatal(err)
	}

	err = mem.SharedSpaces().Create(t.Context(), &crdv1alpha1.SharedSpace{
		ObjectMeta: metav1.ObjectMeta{Name: "san-a"},
		Spec: crdv1alpha1.SharedSpaceSpec{VGName: "san_a", Lost: &crdv1alpha1.StorageLost{
			At: metav1.Now(), Requester: "admin", Pool: "node-b/san",
		}},
	})
	if err != nil {
		t.Fatal(err)
	}

	pool := &apiv1.StoragePool{
		NodeName: "node-a", StoragePoolName: "san", ProviderKind: apiv1.StoragePoolKindSharedLVM,
		SharedSpaceID: "san-a", Props: map[string]string{"StorDriver/LvmVg": "san_a"},
	}

	err = store.RegisterSharedPool(t.Context(), mem, node, pool, nil)
	if !errors.Is(err, store.ErrSharedSpaceLost) {
		t.Fatalf("got %v", err)
	}

	_, err = mem.StoragePools().Get(t.Context(), "node-a", "san")
	if !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("a pool of the lost space was created: %v", err)
	}
}
