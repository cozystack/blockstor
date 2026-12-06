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
	"context"
	"errors"
	"fmt"
	"net/http"

	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/store"
	"github.com/cozystack/blockstor/pkg/validate"
)

// The REST side of the shared-pool refusals (docs/shared-lun.md 10.3 and
// 6.5). Each gate loads the definition's replicas and the pools and asks
// pkg/validate, which the native CLI asks too. True means the caller may
// go on; false means the error has been written.

// sharedFacts returns the replicas of rdName and every storage pool. A
// definition that does not exist has no replicas: the handler's own
// lookup answers for it.
func (s *Server) sharedFacts(ctx context.Context, rdName string) ([]apiv1.Resource, []apiv1.StoragePool, error) {
	replicas, err := s.Store.Resources().ListByDefinition(ctx, rdName)
	if err != nil && !errors.Is(err, store.ErrNotFound) {
		return nil, nil, fmt.Errorf("list resources of %s: %w", rdName, err)
	}

	pools, err := s.Store.StoragePools().List(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("list storage pools: %w", err)
	}

	return replicas, pools, nil
}

// writeSharedRefusal answers a guard's error, or the store error that
// kept the guard from deciding.
func writeSharedRefusal(w http.ResponseWriter, err, storeErr error) bool {
	if storeErr != nil {
		writeStoreError(w, storeErr)

		return false
	}

	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())

		return false
	}

	return true
}

// writePoolRefusal writes the refusal of a replica, or an autoplace,
// that would put a definition's shared volumes into another space or
// format (S10), as FAIL_INVLD_STOR_POOL_NAME, and returns false.
func writePoolRefusal(w http.ResponseWriter, err error) bool {
	writeJSON(w, http.StatusBadRequest, []apiv1.APICallRc{{
		RetCode: apiCallRcError | apiCallRcFailInvldStorPoolName,
		Message: err.Error(),
		Cause:   "A restored definition's shared volumes live in one shared space and format; its replicas go only into pools of them.",
	}})

	return false
}

// refuseSharedToggleDisk refuses toggle-disk and migrate-disk on a
// definition in a shared pool, or into a shared pool on node.
func (s *Server) refuseSharedToggleDisk(w http.ResponseWriter, r *http.Request, rdName, node, pool string) bool {
	replicas, pools, err := s.sharedFacts(r.Context(), rdName)
	if err != nil {
		return writeSharedRefusal(w, nil, err)
	}

	var target *apiv1.StoragePool
	if named, ok := validate.PoolNamed(pools, node, pool); ok {
		target = &named
	}

	return writeSharedRefusal(w, validate.SharedToggleDisk(replicas, pools, target), nil)
}

// sharedSnapshotRefusal returns the refusal of a snapshot or clone of
// rdName, nil when the definition is not in a shared pool. A refusal
// wraps validate.ErrSharedSnapshot; any other error is the store's.
func (s *Server) sharedSnapshotRefusal(ctx context.Context, rdName string) error {
	replicas, pools, err := s.sharedFacts(ctx, rdName)
	if err != nil {
		return err
	}

	err = validate.SharedSnapshot(replicas, pools)
	if err != nil {
		return fmt.Errorf("resource definition %s: %w", rdName, err)
	}

	return nil
}

// refuseSharedReplicaCreate checks a replica about to be created against
// 6.5: its pool, the definition's layer stack and its siblings.
func (s *Server) refuseSharedReplicaCreate(w http.ResponseWriter, r *http.Request, rdName string, res *apiv1.Resource) bool {
	replicas, pools, err := s.sharedFacts(r.Context(), rdName)
	if err != nil {
		return writeSharedRefusal(w, nil, err)
	}

	var pool *apiv1.StoragePool
	if named, ok := validate.ReplicaPool(res, pools); ok {
		pool = &named
	}

	shared := pool != nil && apiv1.IsSharedPoolKind(pool.ProviderKind)

	var stack []string

	rd, rdErr := s.Store.ResourceDefinitions().Get(r.Context(), rdName)
	if rdErr == nil {
		stack = s.explicitLayerStack(r.Context(), &rd)
		if !shared && len(stack) == 0 {
			stack = apiv1.DefaultLayerStack()
		}
	}

	err = validate.SharedReplicaCreate(res, pool, stack, replicas, pools)
	if err == nil && !s.replicaFitsSharedVolumes(r.Context(), w, rdName, pool) {
		return false
	}

	if err == nil && shared {
		node, nodeErr := s.Store.Nodes().Get(r.Context(), res.NodeName)
		if nodeErr != nil {
			return writeSharedRefusal(w, nil, fmt.Errorf("get node %s: %w", res.NodeName, nodeErr))
		}

		err = validate.SharedNodeInSpace(pool, node.Props)
	}

	if err == nil && shared && len(stack) == 0 {
		return writeSharedRefusal(w, nil, s.pinSharedLayerStack(r.Context(), rdName))
	}

	return writeSharedRefusal(w, err, nil)
}

// replicaFitsSharedVolumes refuses a replica in pool, nil when it names
// none, of a definition whose shared volumes stand in another space or
// format (S10); false when the refusal has been written.
func (s *Server) replicaFitsSharedVolumes(ctx context.Context, w http.ResponseWriter, rdName string,
	pool *apiv1.StoragePool,
) bool {
	vols, err := store.DefinitionSharedVolumes(ctx, s.Store, rdName)
	if err != nil {
		return writeSharedRefusal(w, nil, err)
	}

	err = validate.SharedVolumesInPool(pool, vols)
	if err != nil {
		return writePoolRefusal(w, err)
	}

	return true
}

// explicitLayerStack is the layer stack rd asks for, its own or its
// group's; nil when neither names one.
func (s *Server) explicitLayerStack(ctx context.Context, rd *apiv1.ResourceDefinition) []string {
	if len(rd.LayerStack) > 0 {
		return rd.LayerStack
	}

	if rd.ResourceGroupName != "" {
		rg, err := getRGWithCacheRetry(ctx, s.Store, rd.ResourceGroupName)
		if err == nil && len(rg.SelectFilter.LayerStack) > 0 {
			return rg.SelectFilter.LayerStack
		}
	}

	return nil
}

// pinSharedLayerStack writes the shared default stack (STORAGE) onto a
// definition that names none, so the dispatcher, which falls back to
// DRBD, renders what the shared pool takes (docs/shared-lun.md 6.5).
func (s *Server) pinSharedLayerStack(ctx context.Context, rdName string) error {
	err := s.Store.ResourceDefinitions().PatchResourceDefinitionSpec(ctx, rdName,
		func(rd *apiv1.ResourceDefinition) error {
			if len(rd.LayerStack) == 0 {
				rd.LayerStack = validate.SharedEffectiveLayerStack(nil)
			}

			return nil
		})
	if err != nil {
		return fmt.Errorf("set the layer stack of %s: %w", rdName, err)
	}

	return nil
}

// refuseSharedAutoplace checks an autoplace into shared pools: its
// layer stack is STORAGE only, and it does not name local pools beside
// the shared ones. The first result reports whether the autoplace goes
// into shared pools; the second is false when the error has been written.
func (s *Server) refuseSharedAutoplace(ctx context.Context, w http.ResponseWriter, rd *apiv1.ResourceDefinition,
	filter *apiv1.AutoSelectFilter,
) (bool, bool) {
	pools, err := s.Store.StoragePools().List(ctx)
	if err != nil {
		return false, writeSharedRefusal(w, nil, err)
	}

	shared, err := validate.AutoplaceShared(filter, pools)
	if err != nil {
		return shared, writeSharedRefusal(w, err, nil)
	}

	// A restore's shared volumes stand before any replica (S10): no
	// replica pins their space, so the filter must reach a pool of it.
	vols, err := store.DefinitionSharedVolumes(ctx, s.Store, rd.Name)
	if err != nil {
		return shared, writeSharedRefusal(w, nil, err)
	}

	err = validate.AutoplaceIntoVolumes(filter, pools, vols)
	if err != nil {
		return shared, writePoolRefusal(w, err)
	}

	if !shared {
		return false, true
	}

	stack := s.explicitLayerStack(ctx, rd)

	err = validate.SharedLayerStack(stack)
	if err != nil {
		return shared, writeSharedRefusal(w, err, nil)
	}

	if len(stack) == 0 {
		err = s.pinSharedLayerStack(ctx, rd.Name)
		if err != nil {
			return shared, writeSharedRefusal(w, nil, err)
		}

		rd.LayerStack = validate.SharedEffectiveLayerStack(nil)
	}

	return shared, true
}
