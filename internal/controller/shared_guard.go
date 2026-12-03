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

package controller

import (
	"context"
	"fmt"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/naming"
	"github.com/cozystack/blockstor/pkg/store"
	"github.com/cozystack/blockstor/pkg/validate"
)

// definitionInSharedPool reports whether a replica of rdName sits in a
// pool of a shared kind. Auto-diskful leaves such a definition alone
// (docs/shared-lun.md 10.3): its replicas attach one copy and have no
// disk of their own to add.
func definitionInSharedPool(ctx context.Context, st store.Store, rdName string) (bool, error) {
	replicas, err := st.Resources().ListByDefinition(ctx, rdName)
	if err != nil {
		return false, fmt.Errorf("list resources of %s: %w", rdName, err)
	}

	pools, err := st.StoragePools().List(ctx)
	if err != nil {
		return false, fmt.Errorf("list storage pools: %w", err)
	}

	_, shared := validate.DefinitionSharedPool(replicas, pools)

	return shared, nil
}

// peersInSharedPool reports whether one of replicas, the Resource CRDs of
// a definition, names a pool of a shared kind.
func peersInSharedPool(ctx context.Context, st store.Store, replicas []blockstoriov1alpha1.Resource) (bool, error) {
	pools, err := st.StoragePools().List(ctx)
	if err != nil {
		return false, fmt.Errorf("list storage pools: %w", err)
	}

	for i := range replicas {
		spec := &replicas[i].Spec

		name := spec.StoragePool
		if name == "" {
			name = spec.Props[apiv1.KeyStorPoolName]
		}

		pool, ok := validate.PoolNamed(pools, spec.NodeName, name)
		if ok && apiv1.IsSharedPoolKind(pool.ProviderKind) {
			return true, nil
		}
	}

	return false, nil
}

// promotionPool returns the first pool on nodeName that auto-diskful may
// put a disk in: never a diskless pool, and never a pool of a shared
// kind, whose volumes are created by the space's coordinator only.
func promotionPool(ctx context.Context, st store.Store, nodeName string) (string, error) {
	pools, err := st.StoragePools().List(ctx)
	if err != nil {
		return "", fmt.Errorf("list storage pools: %w", err)
	}

	for i := range pools {
		if !naming.Same(pools[i].NodeName, nodeName) {
			continue
		}

		if pools[i].ProviderKind == apiv1.StoragePoolKindDiskless || apiv1.IsSharedPoolKind(pools[i].ProviderKind) {
			continue
		}

		return pools[i].StoragePoolName, nil
	}

	return "", nil
}
