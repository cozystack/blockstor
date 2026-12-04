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
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/store"
)

// The native door creates the shared kinds (docs/shared-lun.md 4.3):
// the real kind is stored, the space id comes from --shared-space, and
// both name the bare VG.
func TestStoragePoolCreateSharedKinds(t *testing.T) {
	t.Parallel()

	for token, kind := range map[string]string{
		"shared-lvm": apiv1.StoragePoolKindSharedLVM,
	} {
		t.Run(token, func(t *testing.T) {
			t.Parallel()

			app, _, errBuf := newApp(t, func(ctx context.Context, backend store.Store) {
				_ = backend.Nodes().Create(ctx, &apiv1.Node{Name: "node-1", ServedProviders: []string{kind}})
			})

			argv := []string{"sp", "c", token, "node-1", "san", "san_a", "--shared-space", "san-a"}
			if got := app.Run(t.Context(), argv); got != 0 {
				t.Fatalf("create exit = %d (stderr: %s)", got, errBuf.String())
			}

			pool, err := appStore(t, app).StoragePools().Get(t.Context(), "node-1", "san")
			if err != nil {
				t.Fatalf("get pool: %v", err)
			}

			if pool.ProviderKind != kind || pool.SharedSpaceID != "san-a" || pool.Props["StorDriver/LvmVg"] != "san_a" {
				t.Fatalf("stored kind %q space %q props %v", pool.ProviderKind, pool.SharedSpaceID, pool.Props)
			}
		})
	}
}

func TestStoragePoolCreateSharedNeedsSpace(t *testing.T) {
	t.Parallel()

	app, _, errBuf := newApp(t, func(ctx context.Context, backend store.Store) {
		_ = backend.Nodes().Create(ctx, &apiv1.Node{Name: "node-1"})
	})

	if got := app.Run(t.Context(), []string{"sp", "c", "shared-lvm", "node-1", "san", "san_a"}); got == 0 {
		t.Fatal("a shared pool without --shared-space was created")
	}

	if !strings.Contains(errBuf.String(), "requires a shared space") {
		t.Fatalf("stderr %q does not name the missing shared space", errBuf.String())
	}

	_, err := appStore(t, app).StoragePools().Get(t.Context(), "node-1", "san")
	if err == nil {
		t.Fatal("the refused pool is in the store")
	}
}

// docs/shared-lun-qcow2.md 4: the native door creates a pool of the
// qcow2 kind with `sp c shared-lvm-qcow2`.
func TestSharedQcow2PoolNativeDoor(t *testing.T) {
	t.Parallel()

	for name, argv := range map[string][]string{
		"sp create": {"sp", "c", "shared-lvm-qcow2", "node-1", "san", "san_a", "--shared-space", "san-a"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			app, _, errBuf := newApp(t, func(ctx context.Context, backend store.Store) {
				_ = backend.Nodes().Create(ctx, &apiv1.Node{
					Name: "node-1", ServedProviders: []string{apiv1.StoragePoolKindSharedLVM, apiv1.StoragePoolKindSharedLVMQcow2},
				})
				_ = backend.PhysicalDevices().Create(ctx, &apiv1.PhysicalDevice{
					Name: "node-1.sdb", NodeName: "node-1", StableID: "sdb", DevicePath: "/dev/sdb", Phase: "Available",
				})
			})

			if got := app.Run(t.Context(), argv); got != 0 {
				t.Fatalf("exit %d, stderr %q", got, errBuf.String())
			}

			pools, _ := appStore(t, app).StoragePools().List(t.Context())
			if len(pools) != 1 || pools[0].ProviderKind != apiv1.StoragePoolKindSharedLVMQcow2 || pools[0].SharedSpaceID != "san-a" {
				t.Fatalf("pools %+v", pools)
			}
		})
	}
}

// docs/shared-lun.md 4.3 through the native door (D55): create-device-pool
// with a shared space is refused with the commands to use instead and
// creates nothing; sp create registers each node with the property of
// D26; sp delete of the node's last pool of the space drops the property.
func TestSharedDoorsNativeCLI(t *testing.T) {
	t.Parallel()

	served := []string{apiv1.StoragePoolKindSharedLVM, apiv1.StoragePoolKindSharedLVMQcow2}

	app, _, errBuf := newApp(t, func(ctx context.Context, backend store.Store) {
		for _, node := range []string{"node-1", "node-2"} {
			_ = backend.Nodes().Create(ctx, &apiv1.Node{Name: node, ServedProviders: served})
		}

		_ = backend.PhysicalDevices().Create(ctx, &apiv1.PhysicalDevice{
			Name: "node-1.sdb", NodeName: "node-1", StableID: "sdb", DevicePath: "/dev/sdb", Phase: "Available",
		})
	})
	backend := appStore(t, app)
	shared, _ := backend.(store.SharedStore)

	argv := []string{"physical-storage", "create-device-pool", "lvm", "node-1", "/dev/sdb", "--pool-name", "san_a", "--shared-space", "san-a"}
	// The hint names only the native door: `linstor sp c lvm ...
	// --shared-space` makes a local LVM pool with a label (D56). The
	// metadata area is D7's, which cannot be grown later.
	if got := app.Run(t.Context(), argv); got == 0 ||
		!strings.Contains(errBuf.String(), "pvcreate --metadatasize 64m --pvmetadatacopies 2 /dev/sdb") ||
		!strings.Contains(errBuf.String(), "vgcreate --setautoactivation n --physicalextentsize 4m san_a /dev/sdb") ||
		!strings.HasSuffix(strings.TrimSpace(errBuf.String()), "blockstor storage-pool create shared-lvm <node> <pool> san_a --shared-space san-a") {
		t.Fatalf("ps cdp --shared-space: exit %d, stderr %q; want the refusal with the commands to use", got, errBuf.String())
	}

	errBuf.Reset()

	if spaces, _ := shared.SharedSpaces().List(t.Context()); len(spaces) != 0 {
		t.Fatalf("the refused ps cdp created %+v", spaces)
	}

	if dev, _ := backend.PhysicalDevices().Get(t.Context(), "node-1.sdb"); dev.AttachTo != nil {
		t.Fatalf("the refused ps cdp stamped the device: %+v", dev.AttachTo)
	}

	err := shared.SharedSpaces().Create(t.Context(), &crdv1alpha1.SharedSpace{
		ObjectMeta: metav1.ObjectMeta{Name: "san-a"}, Spec: crdv1alpha1.SharedSpaceSpec{VGName: "san_a"},
	})
	if err != nil {
		t.Fatal(err)
	}

	run := func(argv ...string) {
		t.Helper()

		if got := app.Run(t.Context(), argv); got != 0 {
			t.Fatalf("%v: exit %d (%s)", argv, got, errBuf.String())
		}
	}

	member := func(node string) bool {
		t.Helper()

		n, err := backend.Nodes().Get(t.Context(), node)
		if err != nil {
			t.Fatal(err)
		}

		return apiv1.NodeInSharedSpace(n.Props, "san-a")
	}

	run("sp", "c", "shared-lvm", "node-1", "san_a", "san_a", "--shared-space", "san-a")
	run("sp", "c", "shared-lvm", "node-2", "san_a", "san_a", "--shared-space", "san-a")

	if !member("node-1") {
		t.Fatal("node-1 is not a member after sp create")
	}

	if !member("node-2") {
		t.Fatal("node-2 is not a member after sp create")
	}

	run("sp", "d", "node-2", "san_a")

	if member("node-2") {
		t.Fatal("node-2 kept the property after its last pool of the space was deleted")
	}
}

// D12 through the native door: `r d` of the last replica and `rd d` remove
// the definition's SharedVolume; `r d` of another replica and `n lost`
// keep it, and `n lost` takes the node out of the coordinator field.
func TestSharedVolumeLifetimeNativeCLI(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		argv [][]string
		want bool
	}{
		"r d, not the last": {[][]string{{"r", "d", "n1", "pvc-s"}}, true},
		"r d, the last":     {[][]string{{"r", "d", "n1", "n2", "pvc-s"}}, false},
		"rd d":              {[][]string{{"rd", "d", "pvc-s"}}, false},
		"n lost":            {[][]string{{"n", "lost", "n1"}, {"n", "lost", "n2"}}, true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			app, _, errBuf := newApp(t, func(ctx context.Context, backend store.Store) {
				seedSharedCluster(ctx, backend)

				shared, _ := backend.(store.SharedStore)
				_ = shared.SharedSpaces().Create(ctx, &crdv1alpha1.SharedSpace{
					ObjectMeta: metav1.ObjectMeta{Name: "san-a"}, Spec: crdv1alpha1.SharedSpaceSpec{VGName: "san_a"},
					Status: crdv1alpha1.SharedSpaceStatus{Coordinator: crdv1alpha1.SharedSpaceCoordinator{Node: "n1"}},
				})
				_ = shared.SharedVolumes().Create(ctx, &crdv1alpha1.SharedVolume{
					ObjectMeta: metav1.ObjectMeta{Name: store.SharedVolumeName("pvc-s", 0)},
					Spec: crdv1alpha1.SharedVolumeSpec{
						SharedSpaceID: "san-a", ResourceDefinition: "pvc-s", Format: crdv1alpha1.SharedVolumeFormatRaw,
						VirtualSizeKib: 1024, PhysicalSizeKib: 1024,
					},
				})
			})

			for _, argv := range tc.argv {
				if got := app.Run(t.Context(), append(argv, "--force")); got != 0 {
					t.Fatalf("%v: exit %d (%s)", argv, got, errBuf.String())
				}
			}

			shared, _ := appStore(t, app).(store.SharedStore)

			_, err := shared.SharedVolumes().Get(t.Context(), store.SharedVolumeName("pvc-s", 0))
			if exists := err == nil; exists != tc.want {
				t.Fatalf("shared volume exists %v, want %v", exists, tc.want)
			}

			if name == "n lost" {
				space, _ := shared.SharedSpaces().Get(t.Context(), "san-a")
				if space.Status.Coordinator.Node != "" {
					t.Fatalf("n lost kept coordinator.node %q", space.Status.Coordinator.Node)
				}
			}
		})
	}
}

// D48: the native `sp l` shows Warning in State for the pools of a shared
// space whose LUN serves no working reservation, as `linstor sp l` does.
func TestStoragePoolListWarnsAboutReservations(t *testing.T) {
	t.Parallel()

	app, out, errBuf := newApp(t, func(ctx context.Context, backend store.Store) {
		_ = backend.Nodes().Create(ctx, &apiv1.Node{Name: "node-1"})
		_ = backend.StoragePools().Create(ctx, &apiv1.StoragePool{
			StoragePoolName: "san", NodeName: "node-1", ProviderKind: apiv1.StoragePoolKindSharedLVM, SharedSpaceID: "san-a",
		})
		_ = backend.StoragePools().Create(ctx, &apiv1.StoragePool{
			StoragePoolName: "local", NodeName: "node-1", ProviderKind: apiv1.StoragePoolKindLVM,
		})

		shared, _ := backend.(store.SharedStore)
		space := &crdv1alpha1.SharedSpace{ObjectMeta: metav1.ObjectMeta{Name: "san-a"}}
		space.Status.Reservations.State = crdv1alpha1.SharedSpaceReservationsUnsupported
		_ = shared.SharedSpaces().Create(ctx, space)
	})

	if got := app.Run(t.Context(), []string{"sp", "l"}); got != 0 {
		t.Fatalf("exit = %d (stderr: %s)", got, errBuf.String())
	}

	for _, line := range strings.Split(out.String(), "\n") {
		switch {
		case strings.Contains(line, "san ") && !strings.Contains(line, "Warning"):
			t.Errorf("the shared pool's row does not warn: %q", line)
		case strings.Contains(line, "local") && !strings.Contains(line, "Ok"):
			t.Errorf("the local pool's row changed: %q", line)
		}
	}
}
