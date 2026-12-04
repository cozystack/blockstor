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
	"context"
	"errors"
	"fmt"
	"slices"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/naming"
	"github.com/cozystack/blockstor/pkg/sharedlun/thin"
	"github.com/cozystack/blockstor/pkg/store"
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
//
// A pool of a shared kind counts only on a member node, one whose props
// in nodeProps (by naming.Key) carry the space's property of D26: the
// placer places on no other, so the size it reports is what autoplace
// can use.
func DedupSpaces(pools []apiv1.StoragePool, replicas int, nodeProps map[string]map[string]string) []apiv1.StoragePool {
	pools = slices.DeleteFunc(slices.Clone(pools), func(pool apiv1.StoragePool) bool {
		return apiv1.IsSharedPoolKind(pool.ProviderKind) &&
			!apiv1.NodeInSharedSpace(nodeProps[naming.Key(pool.NodeName)], pool.SharedSpaceID)
	})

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

// NodeProps returns every node's props by naming.Key of its name, the
// argument DedupSpaces takes.
func NodeProps(ctx context.Context, st store.Store) (map[string]map[string]string, error) {
	list, err := st.Nodes().List(ctx)
	if err != nil {
		return nil, fmt.Errorf("list nodes: %w", err)
	}

	out := make(map[string]map[string]string, len(list))
	for i := range list {
		out[naming.Key(list[i].Name)] = list[i].Props
	}

	return out, nil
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

// SharedSpaceCapacity puts, on the rows of the shared kinds, the capacity
// of their space as its coordinator last wrote it (docs/shared-lun.md
// 4.4), which is fresher than a node's probe. Volumes the space has been
// asked for and has not created yet are reserved from it, so placements
// that run before the coordinator's next pass do not count the same free
// extents twice. The volumes of definition, the one being placed, are not
// reserved: they are the ones this placement asks for. A space that has
// reported no capacity yet leaves the rows as they are.
func SharedSpaceCapacity(ctx context.Context, st store.Store, pools []apiv1.StoragePool, definition string) ([]apiv1.StoragePool, error) {
	shared, ok := st.(store.SharedStore)
	if !ok || !slices.ContainsFunc(pools, func(p apiv1.StoragePool) bool { return apiv1.IsSharedPoolKind(p.ProviderKind) }) {
		return pools, nil
	}

	spaces, err := shared.SharedSpaces().List(ctx)
	if err != nil {
		return nil, fmt.Errorf("list shared spaces: %w", err)
	}

	vols, err := shared.SharedVolumes().List(ctx)
	if err != nil {
		return nil, fmt.Errorf("list shared volumes: %w", err)
	}

	pending, growing := spaceDemand(vols, definition)

	byID := make(map[string]*crdv1alpha1.SharedSpace, len(spaces))
	for i := range spaces {
		byID[spaces[i].Name] = &spaces[i]
	}

	out := slices.Clone(pools)

	for i := range out {
		space, found := byID[out[i].SharedSpaceID]
		if !apiv1.IsSharedPoolKind(out[i].ProviderKind) || !found || space.Status.TotalCapacity == 0 {
			continue
		}

		out[i].TotalCapacity = space.Status.TotalCapacity
		out[i].FreeCapacity = max(space.Status.FreeCapacity-pending[space.Name]-growthReserve(space, growing[space.Name]), 0)
	}

	return out, nil
}

// spaceDemand returns, by space, the size of the volumes asked for and
// not created yet, except those of definition, and whether a qcow2
// volume below its cap may still grow.
func spaceDemand(vols []crdv1alpha1.SharedVolume, definition string) (map[string]int64, map[string]bool) {
	pending := map[string]int64{}
	growing := map[string]bool{}

	for i := range vols {
		vol := &vols[i]
		if !vol.DeletionTimestamp.IsZero() {
			continue
		}

		if !naming.Same(vol.Spec.ResourceDefinition, definition) &&
			(vol.Status.Phase == "" || vol.Status.Phase == crdv1alpha1.SharedVolumePhaseCreating) {
			pending[vol.Spec.SharedSpaceID] += vol.Spec.PhysicalSizeKib
		}

		if vol.Spec.Format == crdv1alpha1.SharedVolumeFormatQcow2 && vol.Status.PhysicalSizeKib < vol.Spec.MaxPhysicalSizeKib {
			growing[vol.Spec.SharedSpaceID] = true
		}
	}

	return pending, growing
}

// growthReserve is the share of the space's volume group that new
// volumes of either kind may not take while qcow2 volumes below their
// cap exist (docs/shared-lun-qcow2.md 10, QN5). Off, 0, by default: like
// LVM_THIN, the pool is governed by the oversubscription ratios alone.
func growthReserve(space *crdv1alpha1.SharedSpace, growing bool) int64 {
	pct := int64(space.Spec.Qcow2.GrowthReservePercent)
	if !growing || pct <= 0 {
		return 0
	}

	return space.Status.TotalCapacity * pct / percent
}

const percent = 100

// PhysicalFloor is the free capacity pool needs to host a volume of
// virtualKib: the volume's initial allocation for a qcow2 pool of a
// known space, the virtual size otherwise (see physicalFloors).
func PhysicalFloor(ctx context.Context, st store.Store, pool *apiv1.StoragePool, virtualKib int64) (int64, error) {
	floors, err := physicalFloors(ctx, st, []apiv1.StoragePool{*pool}, virtualKib)
	if err != nil {
		return 0, err
	}

	if floor, ok := floors[pool.SharedSpaceID]; ok && pool.ProviderKind == apiv1.StoragePoolKindSharedLVMQcow2 {
		return floor, nil
	}

	return virtualKib, nil
}

// physicalFloors returns, by shared space, the free capacity a qcow2
// pool of the space needs for a volume of virtualKib: the LV size the
// volume starts with (docs/shared-lun-qcow2.md 4.2, QN5), which is all
// it takes from the volume group when it is created. A space that is
// not listed keeps the virtual size as its floor.
func physicalFloors(ctx context.Context, st store.Store, pools []apiv1.StoragePool, virtualKib int64) (map[string]int64, error) {
	shared, ok := st.(store.SharedStore)
	if !ok || virtualKib <= 0 || !slices.ContainsFunc(pools, func(p apiv1.StoragePool) bool {
		return p.ProviderKind == apiv1.StoragePoolKindSharedLVMQcow2
	}) {
		return map[string]int64{}, nil
	}

	spaces, err := shared.SharedSpaces().List(ctx)
	if err != nil {
		return nil, fmt.Errorf("list shared spaces: %w", err)
	}

	out := make(map[string]int64, len(spaces))

	for i := range spaces {
		initialKib, _ := thin.Sizes(&spaces[i].Spec.Qcow2, spaces[i].Status.ExtentSizeKib, virtualKib)
		out[spaces[i].Name] = initialKib
	}

	return out, nil
}
