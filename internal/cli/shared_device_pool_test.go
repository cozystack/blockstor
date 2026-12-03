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

package cli_test

import (
	"context"
	"errors"
	"testing"

	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/store"
)

// seedSharedDevice is a node n4 whose satellite serves the shared kinds,
// with a blank device sdc, and a local pool "taken" on it.
func seedSharedDevice(ctx context.Context, backend store.Store) {
	_ = backend.Nodes().Create(ctx, &apiv1.Node{
		Name: "n4", Type: apiv1.NodeTypeSatellite, ServedProviders: []string{apiv1.StoragePoolKindSharedLVM},
	})
	_ = backend.PhysicalDevices().Create(ctx, &apiv1.PhysicalDevice{
		Name: "n4-sdc", NodeName: "n4", DevicePath: "/dev/disk/by-id/wwn-0x2", CurrentDevPath: "/dev/sdc", SizeBytes: 1 << 40,
	})
	_ = backend.StoragePools().Create(ctx, &apiv1.StoragePool{
		StoragePoolName: "taken", NodeName: "n4", ProviderKind: apiv1.StoragePoolKindLVMThin,
	})
}

// docs/usage.md: `ps cdp lvm ... --pool-name <vg> --storage-pool <pool>
// --shared-space <id>` names the volume group with --pool-name and the
// pool with --storage-pool, as the REST door's with_storage_pool.name.
func TestSharedDevicePoolTakesTheStoragePoolName(t *testing.T) {
	t.Parallel()

	app, _, errBuf := newApp(t, seedSharedDevice)

	argv := []string{
		"physical-storage", "create-device-pool", "lvm", "n4", "/dev/sdc",
		"--pool-name", "san_a", "--storage-pool", "san", "--shared-space", "san-a",
	}
	if got := app.Run(t.Context(), argv); got != 0 {
		t.Fatalf("exit %d: %s", got, errBuf.String())
	}

	backend := appStore(t, app)

	pool, err := backend.StoragePools().Get(t.Context(), "n4", "san")
	if err != nil {
		t.Fatalf("pool san on n4: %v", err)
	}

	if pool.Props["StorDriver/LvmVg"] != "san_a" || pool.SharedSpaceID != "san-a" {
		t.Fatalf("pool %+v", pool)
	}

	_, err = backend.StoragePools().Get(t.Context(), "n4", "san_a")
	if err == nil {
		t.Fatal("a pool was registered under the volume group's name")
	}
}

// A refused `ps cdp --shared-space` leaves no claimed space behind: the
// claim names a node and a device for an initialisation nothing would
// ever ask for.
func TestSharedDevicePoolRefusalWithdrawsTheClaim(t *testing.T) {
	t.Parallel()

	app, _, _ := newApp(t, seedSharedDevice)

	argv := []string{
		"physical-storage", "create-device-pool", "lvm", "n4", "/dev/sdc",
		"--pool-name", "san_a", "--storage-pool", "taken", "--shared-space", "san-a",
	}
	if got := app.Run(t.Context(), argv); got == 0 {
		t.Fatal("a pool name that is taken was accepted")
	}

	shared, ok := appStore(t, app).(store.SharedStore)
	if !ok {
		t.Fatal("the in-memory store keeps no shared spaces")
	}

	_, err := shared.SharedSpaces().Get(t.Context(), "san-a")
	if !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("the space stayed claimed after the refusal: %v", err)
	}
}
