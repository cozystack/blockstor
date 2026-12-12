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

package placer_test

import (
	"testing"
	"time"

	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/placer"
	"github.com/cozystack/blockstor/pkg/store"
)

// docs/storage-pool-lost.md 4.1: a pool declared lost takes no replica,
// also before its satellite reported it missing.
func TestPlaceSkipsALostPool(t *testing.T) {
	t.Parallel()

	st := store.NewInMemory()
	ctx := t.Context()

	for _, name := range []string{"n1", "n2", "n3"} {
		if err := st.Nodes().Create(ctx, &apiv1.Node{Name: name, Type: apiv1.NodeTypeSatellite}); err != nil {
			t.Fatal(err)
		}

		pool := &apiv1.StoragePool{
			NodeName: name, StoragePoolName: "pool", ProviderKind: apiv1.StoragePoolKindLVMThin,
			FreeCapacity: 1000, TotalCapacity: 1000,
		}
		if name == "n3" {
			pool.FreeCapacity, pool.TotalCapacity = 100000, 100000
			pool.Lost = &apiv1.StorageLost{At: time.Now(), Requester: "admin", Pool: "n3/pool"}
		}

		if err := st.StoragePools().Create(ctx, pool); err != nil {
			t.Fatal(err)
		}
	}

	// Three replicas: only the lost pool can give the third.
	placed, _, _ := placer.New(st).Place(ctx, "pvc-1", &apiv1.AutoSelectFilter{PlaceCount: 3})
	if placed > 2 {
		t.Fatalf("placed %d replicas over two usable pools", placed)
	}

	got, _ := st.Resources().ListByDefinition(ctx, "pvc-1")
	for i := range got {
		if got[i].NodeName == "n3" {
			t.Fatalf("the lost pool received a replica: %+v", got[i])
		}
	}
}
