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
	"errors"
	"fmt"
	"slices"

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

// ErrNoSharedSpaceFits is the placement error when the candidate pools
// are of a shared kind and no space has enough nodes for the replicas.
var ErrNoSharedSpaceFits = errors.New("no shared space has enough nodes for the replicas")

// chooseSpace pins the space of a definition that has none yet when the
// candidates are pools of a shared kind (docs/shared-lun.md 10.2). The
// first pool by free capacity is not good enough: its space may have
// fewer nodes than replicas are needed, while another space holds them
// all. Among the spaces with at least need nodes that pass the per-node
// constraints it takes the one with the most free capacity (the smallest
// a node of it reports), and the name to break ties. When shared pools
// are candidates but no space qualifies, the placement is refused before
// anything is written.
func (s *state) chooseSpace(need int, sets ...[]apiv1.StoragePool) error {
	if s.space != "" || need <= 0 {
		return nil
	}

	spaces := s.spaceFits(sets...)
	if len(spaces) == 0 {
		return nil
	}

	names := make([]string, 0, len(spaces))
	for name := range spaces {
		names = append(names, name)
	}

	slices.Sort(names)

	best := ""

	for _, name := range names {
		fit := spaces[name]
		if len(fit.nodes) < need {
			continue
		}

		if best == "" || fit.free > spaces[best].free {
			best = name
		}
	}

	if best == "" {
		return fmt.Errorf("%w: %d needed, candidate spaces %v", ErrNoSharedSpaceFits, need, names)
	}

	s.space = best

	return nil
}

// spaceFit is what a shared space offers a placement: the nodes that
// may take a replica in it and the smallest free capacity among them.
type spaceFit struct {
	nodes map[string]struct{}
	free  int64
}

// spaceFits groups the candidate pools of a shared kind by space, keeping
// the pools whose node passes the per-candidate constraints.
func (s *state) spaceFits(sets ...[]apiv1.StoragePool) map[string]*spaceFit {
	spaces := map[string]*spaceFit{}

	for _, set := range sets {
		for i := range set {
			pool := &set[i]
			if !apiv1.IsSharedPoolKind(pool.ProviderKind) {
				continue
			}

			if _, ok := s.candidateNodeProps(pool); !ok {
				continue
			}

			fit := spaces[pool.SharedSpaceID]
			if fit == nil {
				fit = &spaceFit{nodes: map[string]struct{}{}, free: pool.FreeCapacity}
				spaces[pool.SharedSpaceID] = fit
			}

			fit.nodes[naming.Key(pool.NodeName)] = struct{}{}
			fit.free = min(fit.free, pool.FreeCapacity)
		}
	}

	return spaces
}
