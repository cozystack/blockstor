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

package cli

import (
	"context"
	"errors"
	"fmt"
	"time"

	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/sharedlun/attach"
	"github.com/cozystack/blockstor/pkg/sharedlun/door"
	"github.com/cozystack/blockstor/pkg/store"
	"github.com/cozystack/blockstor/pkg/validate"
)

// The native door's side of the shared-pool refusals (docs/shared-lun.md
// 10.3 and 6.5). The rules live in pkg/validate, which the REST door asks
// too; these load the facts they need from the store.

// sharedFacts returns the replicas of rdName and every storage pool.
func sharedFacts(ctx context.Context, run *runContext, rdName string) ([]apiv1.Resource, []apiv1.StoragePool, error) {
	replicas, err := run.Store.Resources().ListByDefinition(ctx, rdName)
	if err != nil && !isNotFound(err) {
		return nil, nil, fmt.Errorf("list resources of %s: %w", rdName, err)
	}

	pools, err := run.Store.StoragePools().List(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("list storage pools: %w", err)
	}

	return replicas, pools, nil
}

// refuseSharedToggleDisk refuses toggle-disk and migrate-disk on a
// definition in a shared pool, or into a shared pool on node.
func refuseSharedToggleDisk(ctx context.Context, run *runContext, rdName, node, pool string) error {
	replicas, pools, err := sharedFacts(ctx, run, rdName)
	if err != nil {
		return err
	}

	var target *apiv1.StoragePool
	if named, ok := validate.PoolNamed(pools, node, pool); ok {
		target = &named
	}

	return validate.SharedToggleDisk(replicas, pools, target) //nolint:wrapcheck // the refusal is the message
}

// sharedActivate runs resource activate (inactive false) or deactivate on
// a definition in a shared pool through the attach gate, and reports
// whether the definition is in one.
func sharedActivate(ctx context.Context, run *runContext, rdName, node string, inactive bool) (bool, error) {
	var err error
	if inactive {
		err = door.Deactivate(ctx, run.Store, rdName, node)
	} else {
		_, _, err = door.Activate(ctx, run.Store, rdName, node, attach.Options{}, time.Time{})
	}

	if errors.Is(err, door.ErrNotShared) {
		return false, nil
	}

	if err != nil {
		return true, fmt.Errorf("resource %s on %s: %w", rdName, node, err)
	}

	return true, nil
}

// sharedSnapshotDoor refuses a snapshot or clone of a definition in a
// raw shared pool, and reports whether rdName is in a qcow2 shared pool,
// whose snapshots the REST door takes (sharedSnapshotQcow2).
func sharedSnapshotDoor(ctx context.Context, run *runContext, rdName string) (bool, error) {
	replicas, pools, err := sharedFacts(ctx, run, rdName)
	if err != nil {
		return false, err
	}

	qcow2, err := sharedSnapshotQcow2(replicas, pools)
	if err != nil {
		return false, fmt.Errorf("snapshot of %s refused: %w", rdName, err)
	}

	return qcow2, nil
}

// sharedSnapshotQcow2 is the REST door's rule: a definition in a raw
// shared pool has no snapshots or clones (S20); one in a qcow2 shared
// pool, reported true, takes them as layers on the LUN, which only the
// REST door writes and restores (docs/shared-lun-snapshots.md 13.1), so
// the native verbs send it there (rest_shared.go).
func sharedSnapshotQcow2(replicas []apiv1.Resource, pools []apiv1.StoragePool) (bool, error) {
	pool, ok := validate.DefinitionSharedPool(replicas, pools)
	if ok && pool.ProviderKind == apiv1.StoragePoolKindSharedLVMQcow2 {
		return true, nil
	}

	err := validate.SharedSnapshot(replicas, pools)
	if err != nil {
		return false, fmt.Errorf("shared pool: %w", err)
	}

	return false, nil
}

// definitionStack returns the layer stack a replica of rdName is asked
// to get: the definition's, else the one the caller asked for, else its
// group's; nil when none names one.
func definitionStack(ctx context.Context, run *runContext, rdName string, asked []string) []string {
	def, err := run.Store.ResourceDefinitions().Get(ctx, rdName)
	if err == nil && len(def.LayerStack) > 0 {
		return def.LayerStack
	}

	if len(asked) > 0 {
		return asked
	}

	group, err := groupOf(ctx, run, rdName)
	if err == nil && group != nil && len(group.SelectFilter.LayerStack) > 0 {
		return group.SelectFilter.LayerStack
	}

	return nil
}

// pinSharedLayerStack writes the stack of a definition placed in a shared
// pool onto it when it has none: the one the caller asked for, else
// STORAGE (docs/shared-lun.md 6.5). The dispatcher falls back to DRBD.
func pinSharedLayerStack(ctx context.Context, run *runContext, rdName string, asked []string) error {
	err := run.Store.ResourceDefinitions().PatchResourceDefinitionSpec(ctx, rdName,
		func(def *apiv1.ResourceDefinition) error {
			if len(def.LayerStack) == 0 {
				def.LayerStack = validate.SharedEffectiveLayerStack(asked)
			}

			return nil
		})
	if err != nil {
		return fmt.Errorf("set the layer stack of %s: %w", rdName, err)
	}

	return nil
}

// refuseSharedReplicaCreate checks a replica about to be created (6.5).
func refuseSharedReplicaCreate(ctx context.Context, run *runContext, res *apiv1.Resource) error {
	replicas, pools, err := sharedFacts(ctx, run, res.Name)
	if err != nil {
		return err
	}

	var pool *apiv1.StoragePool
	if named, ok := validate.ReplicaPool(res, pools); ok {
		pool = &named
	}

	shared := pool != nil && apiv1.IsSharedPoolKind(pool.ProviderKind)

	stack := definitionStack(ctx, run, res.Name, nil)
	if !shared && len(stack) == 0 {
		stack = apiv1.DefaultLayerStack()
	}

	err = validate.SharedReplicaCreate(res, pool, stack, replicas, pools)
	if err == nil {
		vols, volErr := store.DefinitionSharedVolumes(ctx, run.Store, res.Name)
		if volErr != nil {
			return fmt.Errorf("read the shared volumes of %s: %w", res.Name, volErr)
		}

		err = validate.SharedVolumesInPool(pool, vols)
	}

	if err == nil && shared {
		node, nodeErr := run.Store.Nodes().Get(ctx, res.NodeName)
		if nodeErr != nil {
			return fmt.Errorf("get node %s: %w", res.NodeName, nodeErr)
		}

		err = validate.SharedNodeInSpace(pool, node.Props)
	}

	if err != nil {
		return fmt.Errorf("create resource %s on %s: %w", res.Name, res.NodeName, err)
	}

	if shared {
		return pinSharedLayerStack(ctx, run, res.Name, nil)
	}

	return nil
}

// refuseSharedAutoplace checks an autoplace into shared pools: the layer
// list is STORAGE only and no local pool is named beside a shared one.
// A definition without a stack gets STORAGE.
func refuseSharedAutoplace(ctx context.Context, run *runContext, rdName string, filter *apiv1.AutoSelectFilter) error {
	pools, err := run.Store.StoragePools().List(ctx)
	if err != nil {
		return fmt.Errorf("list storage pools: %w", err)
	}

	shared, err := validate.AutoplaceShared(filter, pools)
	if err == nil && shared {
		err = validate.SharedLayerStack(definitionStack(ctx, run, rdName, filter.LayerStack))
	}

	if err != nil {
		return fmt.Errorf("autoplace %s: %w", rdName, err)
	}

	if shared {
		return pinSharedLayerStack(ctx, run, rdName, filter.LayerStack)
	}

	return nil
}
