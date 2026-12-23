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
	"slices"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/store"
)

// seedSharedCluster mirrors the REST door's fixture: a SHARED_LVM
// pool "san" of space san-a on n1 and n2, an LVM_THIN pool "thin" on
// n1..n3, the STORAGE-only definition pvc-s with replicas on n1 and n2 in
// "san", and pvc-l with a replica on n1 in "thin".
func seedSharedCluster(ctx context.Context, backend store.Store) {
	for _, n := range []string{"n1", "n2", "n3"} {
		props := map[string]string{}
		if n != "n3" {
			props[apiv1.SharedSpaceNodeProp("san-a")] = "true"
		}

		_ = backend.Nodes().Create(ctx, &apiv1.Node{Name: n, Type: apiv1.NodeTypeSatellite, Props: props})
		_ = backend.StoragePools().Create(ctx, &apiv1.StoragePool{
			StoragePoolName: "thin", NodeName: n, ProviderKind: apiv1.StoragePoolKindLVMThin,
			FreeCapacity: 1 << 30, TotalCapacity: 1 << 30, SupportsSnapshot: true,
		})
	}

	for _, n := range []string{"n1", "n2"} {
		_ = backend.StoragePools().Create(ctx, &apiv1.StoragePool{
			StoragePoolName: "san", NodeName: n, ProviderKind: apiv1.StoragePoolKindSharedLVM,
			SharedSpaceID: "san-a", FreeCapacity: 1 << 30, TotalCapacity: 1 << 30,
		})
	}

	// A pool of space san-a on n3, which lacks the space's node property.
	_ = backend.StoragePools().Create(ctx, &apiv1.StoragePool{
		StoragePoolName: "san-out", NodeName: "n3", ProviderKind: apiv1.StoragePoolKindSharedLVM,
		SharedSpaceID: "san-a", FreeCapacity: 1 << 30, TotalCapacity: 1 << 30,
	})

	for rd, replicas := range map[string]map[string]string{
		"pvc-s": {"n1": "san", "n2": "san"},
		"pvc-l": {"n1": "thin"},
	} {
		_ = backend.ResourceDefinitions().Create(ctx, &apiv1.ResourceDefinition{
			Name: rd, LayerStack: []string{apiv1.LayerKindStorage},
		})

		for node, pool := range replicas {
			_ = backend.Resources().Create(ctx, &apiv1.Resource{
				Name: rd, NodeName: node, Props: map[string]string{apiv1.KeyStorPoolName: pool},
			})
		}
	}
}

func cliReplicaFlags(t *testing.T, backend store.Store, rd string) map[string][]string {
	t.Helper()

	list, err := backend.Resources().ListByDefinition(t.Context(), rd)
	if err != nil {
		t.Fatalf("list: %v", err)
	}

	out := map[string][]string{}
	for i := range list {
		out[list[i].NodeName] = slices.Clone(list[i].Flags)
	}

	return out
}

func sameReplicaFlags(left, right map[string][]string) bool {
	if len(left) != len(right) {
		return false
	}

	for node, flags := range left {
		other, ok := right[node]
		if !ok || !slices.Equal(flags, other) {
			return false
		}
	}

	return true
}

// The native door refuses what the REST door refuses on shared pools
// (docs/shared-lun.md 10.3, 6.5), and leaves the replicas as they were.
func TestSharedPoolRefusalsNativeDoor(t *testing.T) {
	t.Parallel()

	cases := map[string]struct {
		argv []string
		want string
	}{
		"toggle-disk to diskless": {
			[]string{"resource", "toggle-disk", "n1", "pvc-s", "--diskless"}, "toggle-disk is refused on shared pools",
		},
		"toggle-disk to diskful": {
			[]string{"resource", "toggle-disk", "n1", "pvc-s", "--storage-pool", "san"}, "toggle-disk is refused on shared pools",
		},
		"migrate-disk": {
			[]string{"resource", "toggle-disk", "n3", "pvc-s", "--migrate-from", "n1", "--storage-pool", "thin"},
			"toggle-disk is refused on shared pools",
		},
		"toggle-disk of a local definition into a shared pool": {
			[]string{"resource", "toggle-disk", "n2", "pvc-l", "--storage-pool", "san"}, "toggle-disk is refused on shared pools",
		},
		"activate before the volume exists": {[]string{"resource", "activate", "n1", "pvc-s"}, "not created yet"},
		"snapshot":                          {[]string{"snapshot", "create", "pvc-s", "s1"}, "shared pools have no snapshots"},
		"clone":                             {[]string{"resource-definition", "clone", "pvc-s", "pvc-c"}, "shared pools have no snapshots"},
		"diskless replica": {
			[]string{"resource", "create", "n3", "pvc-s", "--diskless"}, "no diskless replicas",
		},
		"local replica of a shared definition": {
			[]string{"resource", "create", "n3", "pvc-s", "--storage-pool", "thin"}, "one shared space and kind",
		},
		"autoplace with DRBD into a shared pool": {
			[]string{"resource", "create", "pvc-new", "--auto-place", "2", "--storage-pool", "san", "--layer-list", "drbd,storage"},
			"STORAGE only",
		},
		"shared replica on a node outside the space": {
			[]string{"resource", "create", "n3", "pvc-s", "--storage-pool", "san-out"},
			"does not belong to the shared space",
		},
		"device pool with a shared space on two devices": {
			[]string{
				"physical-storage", "create-device-pool", "lvmthin", "n3", "/dev/sdb", "/dev/sdc",
				"--pool-name", "san", "--shared-space", "san-a",
			},
			"registered with storage-pool create --shared-space",
		},
		"device pool with a shared space": {
			[]string{"physical-storage", "create-device-pool", "lvm", "n3", "/dev/sdb", "--pool-name", "san", "--shared-space", "san-a"},
			"registered with storage-pool create --shared-space",
		},
		"device pool of a shared kind": {
			[]string{"physical-storage", "create-device-pool", "shared-lvm", "n3", "/dev/sdb", "--pool-name", "san"},
			"registered with storage-pool create --shared-space",
		},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			app, _, errBuf := newApp(t, func(ctx context.Context, backend store.Store) {
				seedSharedCluster(ctx, backend)
				_ = backend.ResourceDefinitions().Create(ctx, &apiv1.ResourceDefinition{Name: "pvc-new"})
			})
			backend := appStore(t, app)
			before := map[string]map[string][]string{
				"pvc-s": cliReplicaFlags(t, backend, "pvc-s"), "pvc-l": cliReplicaFlags(t, backend, "pvc-l"),
				"pvc-new": cliReplicaFlags(t, backend, "pvc-new"),
			}

			if got := app.Run(t.Context(), tc.argv); got == 0 {
				t.Fatalf("%v succeeded", tc.argv)
			}

			if !strings.Contains(errBuf.String(), tc.want) {
				t.Fatalf("stderr %q does not name %q", errBuf.String(), tc.want)
			}

			for rd, flags := range before {
				if after := cliReplicaFlags(t, backend, rd); !sameReplicaFlags(after, flags) {
					t.Fatalf("%s changed: %v -> %v", rd, flags, after)
				}
			}

			snaps, err := backend.Snapshots().List(t.Context())
			if err != nil || len(snaps) != 0 {
				t.Fatalf("snapshots after a refusal: %v %v", snaps, err)
			}
		})
	}
}

// S10, review r1 M11: a replica of a restored definition, whose shared
// volume is in another space, is refused before anything is written.
func TestSharedReplicaOfARestoredDefinitionNativeDoor(t *testing.T) {
	t.Parallel()

	app, _, errBuf := newApp(t, func(ctx context.Context, backend store.Store) {
		seedSharedCluster(ctx, backend)
		_ = backend.ResourceDefinitions().Create(ctx, &apiv1.ResourceDefinition{
			Name: "pvc-r", LayerStack: []string{apiv1.LayerKindStorage},
		})

		shared, _ := backend.(store.SharedStore)
		_ = shared.SharedVolumes().Create(ctx, &crdv1alpha1.SharedVolume{
			ObjectMeta: metav1.ObjectMeta{Name: store.SharedVolumeName("pvc-r", 0)},
			Spec: crdv1alpha1.SharedVolumeSpec{
				SharedSpaceID: "san-b", ResourceDefinition: "pvc-r", Format: crdv1alpha1.SharedVolumeFormatRaw,
			},
		})
	})

	if got := app.Run(t.Context(), []string{"resource", "create", "n1", "pvc-r", "--storage-pool", "san"}); got == 0 {
		t.Fatal("a replica in another space than its volume succeeded")
	}

	if !strings.Contains(errBuf.String(), "one shared space and kind") {
		t.Fatalf("stderr %q", errBuf.String())
	}

	if flags := cliReplicaFlags(t, appStore(t, app), "pvc-r"); len(flags) != 0 {
		t.Fatalf("replicas %v", flags)
	}
}

// An autoplace into a shared pool places several replicas without DRBD,
// all in the one space.
func TestSharedAutoplaceNativeDoor(t *testing.T) {
	t.Parallel()

	app, _, errBuf := newApp(t, func(ctx context.Context, backend store.Store) {
		seedSharedCluster(ctx, backend)
		_ = backend.ResourceDefinitions().Create(ctx, &apiv1.ResourceDefinition{
			Name: "pvc-new", LayerStack: []string{apiv1.LayerKindStorage},
		})
	})

	argv := []string{"resource", "create", "pvc-new", "--auto-place", "2", "--storage-pool", "san"}
	if got := app.Run(t.Context(), argv); got != 0 {
		t.Fatalf("autoplace exit %d: %s", got, errBuf.String())
	}

	flags := cliReplicaFlags(t, appStore(t, app), "pvc-new")
	if _, n1 := flags["n1"]; !n1 || len(flags) != 2 {
		t.Fatalf("replicas %v; want n1 and n2 in san", flags)
	}
}

// docs/shared-lun.md 6.5: a definition with no layer list placed in a
// shared pool gets STORAGE, not the DRBD default.
func TestSharedReplicaCreateDefaultsToStorageNativeDoor(t *testing.T) {
	t.Parallel()

	app, _, errBuf := newApp(t, func(ctx context.Context, backend store.Store) {
		seedSharedCluster(ctx, backend)
		_ = backend.ResourceDefinitions().Create(ctx, &apiv1.ResourceDefinition{Name: "pvc-new"})
	})

	if got := app.Run(t.Context(), []string{"resource", "create", "n1", "pvc-new", "--storage-pool", "san"}); got != 0 {
		t.Fatalf("create exit %d: %s", got, errBuf.String())
	}

	rd, err := appStore(t, app).ResourceDefinitions().Get(t.Context(), "pvc-new")
	if err != nil || !slices.Equal(rd.LayerStack, []string{apiv1.LayerKindStorage}) {
		t.Fatalf("stack %v (%v); want [STORAGE]", rd.LayerStack, err)
	}
}

// docs/shared-lun.md 6.1: activate and deactivate on a shared definition
// are make-available and unmake-available: they write the volume's attach
// value through the gate, and never toggle the INACTIVE flag by hand.
func TestSharedActivateNativeDoor(t *testing.T) {
	t.Parallel()

	app, _, errBuf := newApp(t, func(ctx context.Context, backend store.Store) {
		seedSharedCluster(ctx, backend)

		shared, _ := backend.(store.SharedStore)
		_ = shared.SharedVolumes().Create(ctx, &crdv1alpha1.SharedVolume{
			ObjectMeta: metav1.ObjectMeta{Name: store.SharedVolumeName("pvc-s", 0)},
			Spec: crdv1alpha1.SharedVolumeSpec{
				SharedSpaceID: "san-a", ResourceDefinition: "pvc-s", Format: crdv1alpha1.SharedVolumeFormatRaw,
				VirtualSizeKib: 4096, PhysicalSizeKib: 4096,
			},
			Status: crdv1alpha1.SharedVolumeStatus{Phase: crdv1alpha1.SharedVolumePhaseReady},
		})
	})

	backend := appStore(t, app)
	shared, _ := backend.(store.SharedStore)
	before := cliReplicaFlags(t, backend, "pvc-s")

	if got := app.Run(t.Context(), []string{"resource", "activate", "n1", "pvc-s"}); got != 0 {
		t.Fatalf("activate exit %d: %s", got, errBuf.String())
	}

	vol, err := shared.SharedVolumes().Get(t.Context(), store.SharedVolumeName("pvc-s", 0))
	if err != nil || !slices.Equal(vol.Spec.Attach.Nodes, []string{"n1"}) || vol.Spec.Attach.WriterNode != "" {
		t.Fatalf("attach %+v (%v)", vol.Spec.Attach, err)
	}

	if got := app.Run(t.Context(), []string{"resource", "deactivate", "n1", "pvc-s"}); got != 0 {
		t.Fatalf("deactivate exit %d: %s", got, errBuf.String())
	}

	vol, _ = shared.SharedVolumes().Get(t.Context(), store.SharedVolumeName("pvc-s", 0))
	if len(vol.Spec.Attach.Nodes) != 0 || len(vol.Spec.Attach.Releasing) != 1 {
		t.Fatalf("attach %+v", vol.Spec.Attach)
	}

	if after := cliReplicaFlags(t, backend, "pvc-s"); !sameReplicaFlags(after, before) {
		t.Fatalf("flags toggled by hand: %v -> %v", before, after)
	}
}
