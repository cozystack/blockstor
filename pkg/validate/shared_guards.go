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

package validate

import (
	"errors"
	"fmt"
	"slices"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/naming"
)

// The refusals of docs/shared-lun.md 10.3 and 6.5 that hold without a
// running coordinator. On a shared pool a replica is an attachment of
// the space's single copy of the data: it has no disk of its own, so
// every path that treats a replica's volume as the node's own is closed
// here. The REST handlers and the native CLI fetch the replicas and pools
// and ask these functions, so both doors answer the same.
var (
	// ErrSharedToggleDisk refuses toggle-disk and migrate-disk.
	ErrSharedToggleDisk = errors.New(
		"toggle-disk is refused on shared pools: a replica there is an attachment of the space's single copy " +
			"and has no disk of its own to add or drop")

	// ErrSharedSnapshot refuses snapshots and clones (D16).
	ErrSharedSnapshot = errors.New("shared pools have no snapshots")

	// ErrSharedLayerStack refuses DRBD and LUKS over a shared pool.
	ErrSharedLayerStack = errors.New(
		"a shared pool takes the layer list STORAGE only: DRBD over one copy of the data replicates nothing, " +
			"and LUKS on shared pools is not supported yet")

	// ErrSharedDiskless refuses a diskless replica of a definition in a
	// shared pool.
	ErrSharedDiskless = errors.New(
		"a definition in a shared pool has no diskless replicas: every replica names the node's pool of the space")

	// ErrSharedPoolMix refuses a definition whose replicas would sit in
	// pools of different shared spaces or kinds, or in shared and local
	// pools at once.
	ErrSharedPoolMix = errors.New("all replicas of a definition in a shared pool must be in pools of one shared space and kind")

	// ErrSharedNodeNotInSpace refuses a replica in a shared pool on a node
	// that does not carry the space's node property yet (D26).
	ErrSharedNodeNotInSpace = errors.New("the node does not belong to the shared space yet")

	// ErrSharedDevicePool refuses a `ps cdp` that would make a shared
	// pool (docs/shared-lun.md 4.3, D55): a shared pool creates nothing
	// on its node, it only registers one, so `sp create` is its only
	// door, after the operator created the volume group on the LUN.
	ErrSharedDevicePool = errors.New("a shared pool is registered with storage-pool create --shared-space")
)

// SharedDevicePoolRefusal is ErrSharedDevicePool with the commands that
// replace the refused `ps cdp`: the volume group made once on the LUN, then
// one `storage-pool create` per node. Empty arguments are shown as
// placeholders.
func SharedDevicePoolRefusal(vgName, device, spaceID string) error {
	vgName = orPlaceholder(vgName, "<vg>")
	device = orPlaceholder(device, "<device>")
	spaceID = orPlaceholder(spaceID, "<id>")

	return fmt.Errorf("%w; create the volume group on the LUN first, once, from any node: "+
		"pvcreate --metadatasize 64m --pvmetadatacopies 2 %s && "+
		"vgcreate --setautoactivation n --physicalextentsize 4m %s %s; "+
		"then on each node: blockstor storage-pool create shared-lvm <node> <pool> %s --shared-space %s",
		ErrSharedDevicePool, device, vgName, device, vgName, spaceID)
}

func orPlaceholder(value, placeholder string) string {
	if value == "" {
		return placeholder
	}

	return value
}

// PoolNamed returns the pool called name on node from pools.
func PoolNamed(pools []apiv1.StoragePool, node, name string) (apiv1.StoragePool, bool) {
	if name == "" {
		return apiv1.StoragePool{}, false
	}

	for i := range pools {
		if naming.Same(pools[i].NodeName, node) && naming.Same(pools[i].StoragePoolName, name) {
			return pools[i], true
		}
	}

	return apiv1.StoragePool{}, false
}

// ReplicaPool returns the pool replica names, when it names one that is
// in pools.
func ReplicaPool(replica *apiv1.Resource, pools []apiv1.StoragePool) (apiv1.StoragePool, bool) {
	return PoolNamed(pools, replica.NodeName, replica.Props[apiv1.KeyStorPoolName])
}

// DefinitionSharedPool returns the shared pool of the first replica that
// sits in one.
func DefinitionSharedPool(replicas []apiv1.Resource, pools []apiv1.StoragePool) (apiv1.StoragePool, bool) {
	for i := range replicas {
		pool, ok := ReplicaPool(&replicas[i], pools)
		if ok && apiv1.IsSharedPoolKind(pool.ProviderKind) {
			return pool, true
		}
	}

	return apiv1.StoragePool{}, false
}

// SharedToggleDisk refuses a toggle-disk or migrate-disk on a definition
// with a replica in a shared pool, or into a shared pool (target, when
// the call names one).
func SharedToggleDisk(replicas []apiv1.Resource, pools []apiv1.StoragePool, target *apiv1.StoragePool) error {
	if pool, ok := DefinitionSharedPool(replicas, pools); ok {
		return fmt.Errorf("%w (pool %s of shared space %s)", ErrSharedToggleDisk, pool.StoragePoolName, pool.SharedSpaceID)
	}

	if target != nil && apiv1.IsSharedPoolKind(target.ProviderKind) {
		return fmt.Errorf("%w (pool %s of shared space %s)", ErrSharedToggleDisk, target.StoragePoolName, target.SharedSpaceID)
	}

	return nil
}

// SharedSnapshot refuses a snapshot or clone of a definition with a
// replica in a shared pool, whatever the replica's flags: an attachment
// is born inactive, and a capability gate that skips inactive replicas
// would let a shared definition through.
func SharedSnapshot(replicas []apiv1.Resource, pools []apiv1.StoragePool) error {
	if pool, ok := DefinitionSharedPool(replicas, pools); ok {
		return fmt.Errorf("%w (shared space %s)", ErrSharedSnapshot, pool.SharedSpaceID)
	}

	return nil
}

// SharedEffectiveLayerStack is the layer stack of a definition in a
// shared pool: the explicit one (the definition's, else its group's),
// else STORAGE. DRBD over one copy replicates nothing, so the default
// stack of the local kinds does not apply (docs/shared-lun.md 6.5).
func SharedEffectiveLayerStack(explicit []string) []string {
	if len(explicit) > 0 {
		return explicit
	}

	return []string{apiv1.LayerKindStorage}
}

// SharedLayerStack refuses DRBD and LUKS in the layer stack of a
// definition placed in a shared pool.
func SharedLayerStack(stack []string) error {
	if apiv1.LayerInStack(stack, apiv1.LayerKindDRBD) || apiv1.LayerInStack(stack, apiv1.LayerKindLUKS) {
		return fmt.Errorf("%w; got %v", ErrSharedLayerStack, stack)
	}

	return nil
}

// SharedNodeInSpace refuses a replica in pool, a pool of a shared kind,
// on a node whose properties (nodeProps) lack the space's node property:
// the node cannot contribute the space's topology key yet, so no volume
// may get a row there (docs/shared-lun.md 10.4, D26). A pool of a local
// kind passes.
func SharedNodeInSpace(pool *apiv1.StoragePool, nodeProps map[string]string) error {
	if pool == nil || !apiv1.IsSharedPoolKind(pool.ProviderKind) {
		return nil
	}

	if apiv1.NodeInSharedSpace(nodeProps, pool.SharedSpaceID) {
		return nil
	}

	return fmt.Errorf("%w: node %s has no property %s=true for pool %s", ErrSharedNodeNotInSpace,
		pool.NodeName, apiv1.SharedSpaceNodeProp(pool.SharedSpaceID), pool.StoragePoolName)
}

// SharedReplicaCreate checks a replica about to be created (6.5): pool is
// the pool it names, nil when it names none; stack is the definition's
// effective layer stack; siblings are the definition's other replicas.
//
//   - in a shared pool: no DRBD or LUKS, no DISKLESS flag, and every
//     sibling in a pool of the same space and kind;
//   - outside one: refused when a sibling is in a shared pool.
func SharedReplicaCreate(replica *apiv1.Resource, pool *apiv1.StoragePool, stack []string,
	siblings []apiv1.Resource, pools []apiv1.StoragePool,
) error {
	others := slices.DeleteFunc(slices.Clone(siblings), func(sibling apiv1.Resource) bool {
		return naming.Same(sibling.NodeName, replica.NodeName)
	})

	sharedSibling, siblingShared := DefinitionSharedPool(others, pools)

	if pool == nil || !apiv1.IsSharedPoolKind(pool.ProviderKind) {
		if !siblingShared {
			return nil
		}

		if slices.Contains(replica.Flags, apiv1.ResourceFlagDiskless) {
			return fmt.Errorf("%w (shared space %s)", ErrSharedDiskless, sharedSibling.SharedSpaceID)
		}

		return fmt.Errorf("%w: the definition is in shared space %s", ErrSharedPoolMix, sharedSibling.SharedSpaceID)
	}

	if slices.Contains(replica.Flags, apiv1.ResourceFlagDiskless) {
		return fmt.Errorf("%w (shared space %s)", ErrSharedDiskless, pool.SharedSpaceID)
	}

	err := SharedLayerStack(stack)
	if err != nil {
		return err
	}

	for i := range others {
		other, ok := ReplicaPool(&others[i], pools)
		if !ok {
			if slices.Contains(others[i].Flags, apiv1.ResourceFlagDiskless) {
				return fmt.Errorf("%w: diskless replica on %s", ErrSharedPoolMix, others[i].NodeName)
			}

			continue
		}

		if other.ProviderKind != pool.ProviderKind || other.SharedSpaceID != pool.SharedSpaceID {
			return fmt.Errorf("%w: %s is %s in %q, the new replica %s in %q", ErrSharedPoolMix,
				others[i].NodeName, other.ProviderKind, other.SharedSpaceID, pool.ProviderKind, pool.SharedSpaceID)
		}
	}

	return nil
}

// SharedVolumesInPool refuses a replica in pool, nil when it names none,
// of a definition whose shared volumes already exist in another space or
// format: a restore creates them before any replica (S10), so there is
// no sibling to compare with. A definition without shared volumes passes.
// A live volume elsewhere is named before one being deleted: waiting for
// the deletion would not let the replica in (review r4 MINOR 9).
func SharedVolumesInPool(pool *apiv1.StoragePool, vols []crdv1alpha1.SharedVolume) error {
	var deleting *crdv1alpha1.SharedVolume

	for i := range vols {
		vol := &vols[i]

		switch {
		case volumeInPool(vol, pool):
		case vol.DeletionTimestamp != nil:
			if deleting == nil {
				deleting = vol
			}
		case pool == nil:
			return fmt.Errorf("%w: shared volume %s is in shared space %s, the new replica names no pool",
				ErrSharedPoolMix, vol.Name, vol.Spec.SharedSpaceID)
		default:
			return fmt.Errorf("%w: shared volume %s is %s in %q, the new replica %s in %q", ErrSharedPoolMix,
				vol.Name, vol.Spec.Format, vol.Spec.SharedSpaceID, pool.ProviderKind, pool.SharedSpaceID)
		}
	}

	if deleting != nil {
		return deletingVolume(deleting)
	}

	return nil
}

// AutoplaceShared reports whether an autoplace with filter places into
// shared pools. Shared pools are picked only when the filter names them,
// by pool name or by kind (the placer skips them otherwise), so only the
// named pools count. Naming shared pools together with local ones is
// refused; pools of several spaces are fine, the placer keeps the
// definition in one of them.
func AutoplaceShared(filter *apiv1.AutoSelectFilter, pools []apiv1.StoragePool) (bool, error) {
	shared, local := autoplacePools(filter, pools)

	if len(shared) == 0 {
		return false, nil
	}

	if len(local) > 0 {
		return false, fmt.Errorf("%w: the filter names shared pools %v and local pools %v",
			ErrSharedPoolMix, poolNames(shared), poolNames(local))
	}

	return true, nil
}

// AutoplaceIntoVolumes refuses an autoplace of a definition whose shared
// volumes already exist, a restore's (S10), when no pool the filter
// reaches can hold them: only a pool of their space and format can. The
// placer then keeps to those pools. A definition without shared volumes
// passes.
func AutoplaceIntoVolumes(filter *apiv1.AutoSelectFilter, pools []apiv1.StoragePool,
	vols []crdv1alpha1.SharedVolume,
) error {
	if len(vols) == 0 {
		return nil
	}

	shared, local := autoplacePools(filter, pools)

	for i := range shared {
		if SharedVolumesInPool(&shared[i], vols) == nil {
			return nil
		}
	}

	for i := range vols {
		if vols[i].DeletionTimestamp != nil {
			return deletingVolume(&vols[i])
		}
	}

	return fmt.Errorf("%w: shared volume %s is %s in shared space %q; the autoplace reaches pools %v of none of them",
		ErrSharedPoolMix, vols[0].Name, vols[0].Spec.Format, vols[0].Spec.SharedSpaceID,
		poolNames(append(shared, local...)))
}

// volumeInPool reports whether pool is of vol's space and format.
func volumeInPool(vol *crdv1alpha1.SharedVolume, pool *apiv1.StoragePool) bool {
	return pool != nil && vol.Spec.SharedSpaceID == pool.SharedSpaceID &&
		(vol.Spec.Format == crdv1alpha1.SharedVolumeFormatQcow2) == (pool.ProviderKind == apiv1.StoragePoolKindSharedLVMQcow2)
}

// deletingVolume refuses a replica outside the space or format of a
// shared volume of its definition that is being deleted: the volume
// holds the definition there until its LV is removed (review r3
// MINOR 6).
func deletingVolume(vol *crdv1alpha1.SharedVolume) error {
	return fmt.Errorf("%w: shared volume %s is being deleted from shared space %q; retry once it is gone",
		ErrSharedPoolMix, vol.Name, vol.Spec.SharedSpaceID)
}

// autoplacePools splits the pools an autoplace with filter reaches into
// shared and local ones. Shared pools are reached only when the filter
// names them, by pool name or by kind (the placer skips them otherwise).
func autoplacePools(filter *apiv1.AutoSelectFilter, pools []apiv1.StoragePool) ([]apiv1.StoragePool, []apiv1.StoragePool) {
	named := slices.Clone(filter.StoragePoolList)
	if filter.StoragePool != "" {
		named = append(named, filter.StoragePool)
	}

	var shared, local []apiv1.StoragePool

	for i := range pools {
		pool := &pools[i]

		byName := slices.ContainsFunc(named, func(n string) bool { return naming.Same(n, pool.StoragePoolName) })
		byKind := slices.Contains(filter.ProviderList, pool.ProviderKind)

		switch {
		case pool.ProviderKind == apiv1.StoragePoolKindDiskless:
		case apiv1.IsSharedPoolKind(pool.ProviderKind) && (byName || byKind):
			shared = append(shared, *pool)
		case byName || (len(named) == 0 && (len(filter.ProviderList) == 0 || byKind)):
			local = append(local, *pool)
		}
	}

	return shared, local
}

func poolNames(pools []apiv1.StoragePool) []string {
	names := make([]string, 0, len(pools))
	for i := range pools {
		names = append(names, pools[i].StoragePoolName)
	}

	return compactSorted(names)
}

func compactSorted(names []string) []string {
	out := slices.Clone(names)
	slices.Sort(out)

	return slices.Compact(out)
}
