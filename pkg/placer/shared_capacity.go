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

package placer

import (
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/naming"
)

// DedupSpaces turns the candidate pools of a size query into the pools a
// set of `replicas` replicas could occupy, the way the placer treats a
// shared space id:
//
//   - on the local kinds the id is an anti-affinity label, so pools
//     sharing it collapse to the first one: they are one disk and hold
//     one replica;
//   - on the shared kinds every replica attaches the space's one copy,
//     so a space keeps all its pools when it reaches replicas nodes and
//     drops out when it does not. The pools of a space report the same
//     VG, so the replicas-th largest is the free space of the best space
//     that can hold them all.
func DedupSpaces(pools []apiv1.StoragePool, replicas int) []apiv1.StoragePool {
	nodes := map[string]map[string]struct{}{}

	for i := range pools {
		if !apiv1.IsSharedPoolKind(pools[i].ProviderKind) {
			continue
		}

		key := pools[i].ProviderKind + "/" + pools[i].SharedSpaceID
		if nodes[key] == nil {
			nodes[key] = map[string]struct{}{}
		}

		nodes[key][naming.Key(pools[i].NodeName)] = struct{}{}
	}

	out := make([]apiv1.StoragePool, 0, len(pools))
	seen := map[string]struct{}{}

	for i := range pools {
		pool := &pools[i]

		switch {
		case apiv1.IsSharedPoolKind(pool.ProviderKind):
			if len(nodes[pool.ProviderKind+"/"+pool.SharedSpaceID]) < replicas {
				continue
			}
		case pool.SharedSpaceID != "":
			if _, dup := seen[pool.SharedSpaceID]; dup {
				continue
			}

			seen[pool.SharedSpaceID] = struct{}{}
		}

		out = append(out, *pool)
	}

	return out
}
