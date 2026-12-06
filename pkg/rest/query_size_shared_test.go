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

package rest

import (
	"testing"

	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
)

// The size query, and so the autoplace capacity gate, counts the pools
// of one shared space as places for all the replicas, and leaves out
// shared pools the filter does not name.
func TestComputeSizeInfoSharedKind(t *testing.T) {
	st := seedSharedDefinition(t)
	srv := &Server{Store: st}

	cases := map[string]struct {
		filter apiv1.AutoSelectFilter
		fits   bool
	}{
		"two replicas in a two-node space":   {apiv1.AutoSelectFilter{PlaceCount: 2, StoragePool: "san"}, true},
		"three replicas in a two-node space": {apiv1.AutoSelectFilter{PlaceCount: 3, StoragePool: "san"}, false},
	}

	for name, tc := range cases {
		info, err := srv.computeSizeInfo(t.Context(), &tc.filter)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}

		// The thin oversubscription ratio scales the bound; what matters
		// is whether the space can hold the replicas at all.
		if fits := info.SpaceInfo.MaxVlmSizeInKib >= 1<<30; fits != tc.fits {
			t.Errorf("%s: max volume size %d, want fits=%v", name, info.SpaceInfo.MaxVlmSizeInKib, tc.fits)
		}
	}

	candidates, _, _ := collectCandidates([]apiv1.StoragePool{{
		NodeName: "n1", StoragePoolName: "san", ProviderKind: apiv1.StoragePoolKindSharedLVM, SharedSpaceID: "san-a",
	}}, nil, &apiv1.AutoSelectFilter{PlaceCount: 1})
	if len(candidates) != 0 {
		t.Errorf("an unnamed shared pool is a size candidate: %v", candidates)
	}
}
