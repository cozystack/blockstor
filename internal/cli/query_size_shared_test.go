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

package cli_test

import (
	"context"
	"encoding/json"
	"testing"

	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/store"
)

// querySizeKib runs query-size-info over pools, each node a member of the
// spaces it has a shared pool of.
func querySizeKib(t *testing.T, pools []apiv1.StoragePool, filter apiv1.AutoSelectFilter) int64 {
	t.Helper()

	members := map[string][]string{}
	for i := range pools {
		members[pools[i].NodeName] = append(members[pools[i].NodeName], pools[i].SharedSpaceID)
	}

	return querySizeKibMembers(t, pools, filter, members)
}

func querySizeKibMembers(t *testing.T, pools []apiv1.StoragePool, filter apiv1.AutoSelectFilter, members map[string][]string) int64 {
	t.Helper()

	app, out, errBuf := newApp(t, func(ctx context.Context, backend store.Store) {
		for i := range pools {
			props := map[string]string{}
			for _, space := range members[pools[i].NodeName] {
				props[apiv1.SharedSpaceNodeProp(space)] = "true"
			}

			_ = backend.Nodes().Create(ctx, &apiv1.Node{Name: pools[i].NodeName, Type: apiv1.NodeTypeSatellite, Props: props})
			_ = backend.StoragePools().Create(ctx, &pools[i])
		}

		_ = backend.ResourceGroups().Create(ctx, &apiv1.ResourceGroup{Name: "rg", SelectFilter: filter})
	})

	if got := app.Run(t.Context(), []string{"resource-group", "query-size-info", "rg", "-m"}); got != 0 {
		t.Fatalf("query-size-info exit %d: %s", got, errBuf.String())
	}

	// The machine envelope is LINSTOR's: a list of replies, each a list.
	var info [][]struct {
		MaxVolumeSizeKib int64 `json:"max_volume_size_kib"` //nolint:tagliatelle // the CLI's machine envelope
	}

	err := json.Unmarshal(out.Bytes(), &info)
	if err != nil || len(info) != 1 || len(info[0]) != 1 {
		t.Fatalf("decode %q: %v", out.String(), err)
	}

	return info[0][0].MaxVolumeSizeKib
}

// Pools of a local kind sharing a space id are one disk and hold one
// replica, so two replicas need a second, independent pool.
func TestQuerySizeInfoDedupsSharedSpaceLabel(t *testing.T) {
	t.Parallel()

	got := querySizeKib(t, []apiv1.StoragePool{
		{NodeName: "n1", StoragePoolName: "thin", ProviderKind: apiv1.StoragePoolKindLVMThin, SharedSpaceID: "lun-1", FreeCapacity: 1000},
		{NodeName: "n2", StoragePoolName: "thin", ProviderKind: apiv1.StoragePoolKindLVMThin, SharedSpaceID: "lun-1", FreeCapacity: 1000},
		{NodeName: "n3", StoragePoolName: "thin", ProviderKind: apiv1.StoragePoolKindLVMThin, FreeCapacity: 100},
	}, apiv1.AutoSelectFilter{PlaceCount: 2, StoragePool: "thin"})

	if got != 100 {
		t.Fatalf("max volume size %d KiB; the two pools of lun-1 hold one replica, so the bound is n3's 100", got)
	}
}

// On a shared kind all replicas attach one copy: the bound is the free
// space of a space with enough nodes, and an unnamed shared pool is no
// candidate.
func TestQuerySizeInfoSharedKind(t *testing.T) {
	t.Parallel()

	pools := []apiv1.StoragePool{
		{NodeName: "n1", StoragePoolName: "san", ProviderKind: apiv1.StoragePoolKindSharedLVM, SharedSpaceID: "san-a", FreeCapacity: 500},
		{NodeName: "n2", StoragePoolName: "san", ProviderKind: apiv1.StoragePoolKindSharedLVM, SharedSpaceID: "san-a", FreeCapacity: 500},
		{NodeName: "n3", StoragePoolName: "san", ProviderKind: apiv1.StoragePoolKindSharedLVM, SharedSpaceID: "san-b", FreeCapacity: 900},
	}

	if got := querySizeKib(t, pools, apiv1.AutoSelectFilter{PlaceCount: 2, StoragePool: "san"}); got != 500 {
		t.Errorf("two replicas in shared pools: %d KiB, want san-a's 500 (san-b has one node)", got)
	}

	if got := querySizeKib(t, pools[:2], apiv1.AutoSelectFilter{PlaceCount: 2, StoragePool: "san"}); got != 500 {
		t.Errorf("two replicas in one two-node space: %d KiB, want 500", got)
	}

	// 4.4: a pool on a node without the space's property counts for
	// nothing, so san-a is a node short.
	if got := querySizeKibMembers(t, pools[:2], apiv1.AutoSelectFilter{PlaceCount: 2, StoragePool: "san"},
		map[string][]string{"n1": {"san-a"}}); got != 0 {
		t.Errorf("two replicas with one member node: %d KiB, want 0", got)
	}

	if got := querySizeKib(t, pools, apiv1.AutoSelectFilter{PlaceCount: 3, StoragePool: "san"}); got != 0 {
		t.Errorf("three replicas in shared pools: %d KiB, want 0 (no space has three nodes)", got)
	}

	if got := querySizeKib(t, pools, apiv1.AutoSelectFilter{PlaceCount: 1}); got != 0 {
		t.Errorf("a group naming no pool: %d KiB, want 0 (shared pools are picked only when named)", got)
	}
}
