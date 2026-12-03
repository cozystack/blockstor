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

	"github.com/cozystack/blockstor/internal/cli/command"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/store"
	"github.com/cozystack/blockstor/pkg/validate"
)

// createSharedPool is `storage-pool create shared-lvm|shared-lvm-thin`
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

// sharedDeviceKinds are the providers a shared device pool is created
// with, and the kind its pool gets.
//
//nolint:gochecknoglobals // a fixed table
var sharedDeviceKinds = map[string]string{
	apiv1.StoragePoolKindLVM:     apiv1.StoragePoolKindSharedLVM,
	apiv1.StoragePoolKindLVMThin: apiv1.StoragePoolKindSharedLVMThin,
}

// createSharedDevicePool is `physical-storage create-device-pool lvm|lvmthin
// --shared-space`, the one door that writes to the LUN (4.3): it claims the
// space for this node and device, and the node's satellite initialises the
// LUN under the space's Lease. The device is not stamped for the local
// attach, which would wipe it. When the space exists, only the pool is
// registered.
func createSharedDevicePool(ctx context.Context, run *runContext, provider storageProvider, node string, devices []string, vgName string) error {
	kind, ok := sharedDeviceKinds[provider.kind]
	if !ok || len(devices) != 1 {
		return fmt.Errorf("%w: %w", command.ErrUsage, validate.ErrSharedDevicePool)
	}

	err := validate.SharedPoolKindServed(kind)
	if err != nil {
		return fmt.Errorf("%w: %w", command.ErrUsage, err)
	}

	nodeObj, err := run.Store.Nodes().Get(ctx, node)
	if err != nil {
		return fmt.Errorf("get node %s: %w", node, err)
	}

	if !nodeObj.SatelliteServes(kind) {
		return fmt.Errorf("%w: %s on %s", store.ErrSharedKindNotServed, kind, node)
	}

	known, err := run.Store.PhysicalDevices().ListForNode(ctx, node)
	if err != nil {
		return fmt.Errorf("list devices on %s: %w", node, err)
	}

	name, err := resolveDevice(known, devices[0], node)
	if err != nil {
		return err
	}

	dev, err := run.Store.PhysicalDevices().Get(ctx, name)
	if err != nil {
		return fmt.Errorf("get device %s: %w", name, err)
	}

	// --pool-name names the volume group and --storage-pool the pool, as
	// on the REST door (with_storage_pool.name); the pool takes the
	// volume group's name only when no pool name is given.
	poolName := run.Flags.Values["storage-pool"]
	if poolName == "" {
		poolName = vgName
	}

	pool := &apiv1.StoragePool{
		NodeName: node, StoragePoolName: poolName, ProviderKind: kind,
		SharedSpaceID: run.Flags.Values["shared-space"], Props: map[string]string{propLvmVG: vgName},
	}

	err = store.CreateSharedDevicePool(ctx, run.Store, store.SharedClaim{
		SpaceID: pool.SharedSpaceID, VGName: vgName, Node: node, Device: dev.DevicePath,
	}, &nodeObj, pool)
	if err != nil {
		return fmt.Errorf("register storage pool %s on %s: %w", poolName, node, err)
	}

	return nil
}
