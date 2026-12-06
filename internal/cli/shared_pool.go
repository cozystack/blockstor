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
	"fmt"

	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/store"
)

// createSharedPool is `storage-pool create shared-lvm|shared-lvm-qcow2`
// (docs/shared-lun.md 4.3): the same door as REST `sp create`. The volume
// group is checked against what the node reports only when the space is
// new and the node is to adopt it.
func createSharedPool(ctx context.Context, run *runContext, pool *apiv1.StoragePool, provider storageProvider, backing string) error {
	node, err := run.Store.Nodes().Get(ctx, pool.NodeName)
	if err != nil {
		if isNotFound(err) {
			return fmt.Errorf("%w: %s", errNoSuchNode, pool.NodeName)
		}

		return fmt.Errorf("get node %s: %w", pool.NodeName, err)
	}

	err = store.RegisterSharedPool(ctx, run.Store, &node, pool, func() error {
		return checkPoolTarget(ctx, run, pool.NodeName, provider, backing)
	})
	if err != nil {
		return fmt.Errorf("create storage pool %s on %s: %w", pool.StoragePoolName, pool.NodeName, err)
	}

	return nil
}
