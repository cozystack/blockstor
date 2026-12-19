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

package satellite_test

import (
	"strings"
	"testing"

	"github.com/cozystack/blockstor/pkg/drbd"
	"github.com/cozystack/blockstor/pkg/satellite"
	intent "github.com/cozystack/blockstor/pkg/satellite/intent"
	"github.com/cozystack/blockstor/pkg/storage"
)

// docs/shared-lun.md 10.3 rows 1 and 2: on a shared VG the LV is the only
// copy of the data, owned by the space. Deleting a replica, toggling it
// to diskless, or deleting one of its volumes must never run an LVM
// command on the satellite of that replica; the LV goes only with its
// SharedVolume, through the coordinator.
//
// The guard is the factory: a shared kind gets a provider whose delete is
// a deactivation. Each test drives one of the satellite's delete paths
// with a provider built by the factory and asserts that no LVM command
// ran. Mapping a shared kind to the local LVM providers makes every one
// of them probe for the LV and remove it.

func sharedKinds() []string {
	return []string{satellite.ProviderKindSharedLVM, satellite.ProviderKindSharedLVMQcow2}
}

// lvCommands returns the LVM commands the fake saw. The local LVM
// providers look the LV up before they remove it, so a delete through
// one of them shows here even when the fake answers "not found".
func lvCommands(fx *storage.FakeExec) []string {
	var out []string

	for _, cmd := range fx.CommandLines() {
		if strings.HasPrefix(cmd, "lv") || strings.HasPrefix(cmd, "vg") || strings.HasPrefix(cmd, "wipefs") {
			out = append(out, cmd)
		}
	}

	return out
}

func sharedProvider(t *testing.T, kind string, fx *storage.FakeExec) storage.Provider {
	t.Helper()

	provider, err := satellite.NewProviderFromKind(kind, map[string]string{"StorDriver/LvmVg": "san_a"}, fx)
	if err != nil {
		t.Fatalf("NewProviderFromKind(%s): %v", kind, err)
	}

	if provider == nil {
		t.Fatalf("NewProviderFromKind(%s) registered no provider", kind)
	}

	return provider
}

func TestSharedPoolReplicaDeleteRemovesNoLV(t *testing.T) {
	t.Parallel()

	for _, kind := range sharedKinds() {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()

			fx := storage.NewFakeExec()

			rec := satellite.NewReconciler(satellite.ReconcilerConfig{
				Providers: map[string]storage.Provider{"san": sharedProvider(t, kind, fx)},
				StateDir:  t.TempDir(),
				NodeName:  "n1",
			})

			_, err := rec.DeleteResource(t.Context(), &intent.DeleteResourceRequest{
				Name:          "pvc-shared",
				StoragePool:   "san",
				VolumeNumbers: []int32{0},
			})
			if err != nil {
				t.Fatalf("DeleteResource: %v", err)
			}

			if cmds := lvCommands(fx); len(cmds) != 0 {
				t.Fatalf("replica delete on a shared pool ran LVM commands: %v", cmds)
			}
		})
	}
}

func TestSharedPoolVolumeDeleteRemovesNoLV(t *testing.T) {
	t.Parallel()

	for _, kind := range sharedKinds() {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()

			fx := storage.NewFakeExec()

			rec := satellite.NewReconciler(satellite.ReconcilerConfig{
				Providers: map[string]storage.Provider{"san": sharedProvider(t, kind, fx)},
				StateDir:  t.TempDir(),
				NodeName:  "n1",
			})

			err := rec.DeleteVolumes(t.Context(), &intent.DeleteVolumesRequest{
				Name:    "pvc-shared",
				Volumes: []intent.VolumeToDelete{{VolumeNumber: 0, StoragePool: "san"}},
			})
			if err != nil {
				t.Fatalf("DeleteVolumes: %v", err)
			}

			if cmds := lvCommands(fx); len(cmds) != 0 {
				t.Fatalf("volume delete on a shared pool ran LVM commands: %v", cmds)
			}
		})
	}
}

// The diskless toggle: the dispatcher stamps the historical pool on the
// volume, and the satellite reclaims the volume through that pool.
func TestSharedPoolDisklessToggleRemovesNoLV(t *testing.T) {
	t.Parallel()

	for _, kind := range sharedKinds() {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()

			fx := storage.NewFakeExec()

			rec := satellite.NewReconciler(satellite.ReconcilerConfig{
				Providers: map[string]storage.Provider{"san": sharedProvider(t, kind, fx)},
				Adm:       drbd.NewAdm(fx),
				StateDir:  t.TempDir(),
				NodeName:  "n1",
			})

			dr := &intent.DesiredResource{
				Name:     "pvc-shared",
				NodeName: "n1",
				Flags:    []string{"DISKLESS"},
				Volumes: []*intent.DesiredVolume{
					{VolumeNumber: 0, SizeKib: 1024 * 1024, StoragePool: "san"},
				},
				DrbdOptions: map[string]string{
					"port": "7000", "node-id": "0", "address": "10.0.0.1", "minor": "1000",
				},
			}

			_, err := rec.Apply(t.Context(), []*intent.DesiredResource{dr})
			if err != nil {
				t.Fatalf("Apply: %v", err)
			}

			if cmds := lvCommands(fx); len(cmds) != 0 {
				t.Fatalf("diskless toggle on a shared pool ran LVM commands: %v", cmds)
			}
		})
	}
}

// Until the coordinator reports capacity, a shared pool reads as missing,
// so the placer never puts anything on it.
func TestSharedPoolNotServedYet(t *testing.T) {
	t.Parallel()

	for _, kind := range sharedKinds() {
		fx := storage.NewFakeExec()
		provider := sharedProvider(t, kind, fx)
		if provider.Kind() != kind {
			t.Errorf("%s: provider reports kind %q", kind, provider.Kind())
		}

		_, err := provider.PoolStatus(t.Context())
		if err == nil {
			t.Errorf("%s: PoolStatus succeeded before the coordinator exists", kind)
		}

		err = provider.CreateVolume(t.Context(), storage.Volume{ResourceName: "pvc-shared"})
		if err == nil {
			t.Errorf("%s: CreateVolume succeeded on a satellite", kind)
		}

		if cmds := fx.CommandLines(); len(cmds) != 0 {
			t.Errorf("%s: the provider ran commands: %v", kind, cmds)
		}
	}
}
