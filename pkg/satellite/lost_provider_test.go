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
	"errors"
	"testing"

	"github.com/cozystack/blockstor/pkg/satellite"
	"github.com/cozystack/blockstor/pkg/satellite/intent"
	"github.com/cozystack/blockstor/pkg/storage"
)

// docs/storage-pool-lost.md 4.1: the volumes of a lost pool are absent.
// Deleting a replica and a snapshot in it completes without any storage
// command; nothing is created, resized or read on it.
func TestALostPoolDeletesWithoutTheStorage(t *testing.T) {
	t.Parallel()

	rec := satellite.NewReconciler(satellite.ReconcilerConfig{
		Providers: map[string]storage.Provider{"lvm": satellite.NewLostProvider("LVM")},
		StateDir:  t.TempDir(),
		NodeName:  "n1",
	})

	resp, err := rec.DeleteResource(t.Context(), &intent.DeleteResourceRequest{
		Name: "pvc-a", StoragePool: "lvm", VolumeNumbers: []int32{0, 1},
	})
	if err != nil || !resp.GetOk() {
		t.Fatalf("delete of a replica in a lost pool: %v %+v", err, resp)
	}

	snap, err := rec.DeleteSnapshot(t.Context(), &intent.DeleteSnapshotRequest{
		ResourceName: "pvc-a", SnapshotName: "snap1", StoragePools: []string{"lvm"},
	})
	if err != nil || !snap.GetOk() {
		t.Fatalf("delete of a snapshot in a lost pool: %v %+v", err, snap)
	}

	lost := satellite.NewLostProvider("LVM")
	vol := storage.Volume{PoolName: "lvm", ResourceName: "pvc-a", VolumeNumber: 0, SizeKib: 1024}

	for name, err := range map[string]error{
		"create":  lost.CreateVolume(t.Context(), vol),
		"resize":  lost.ResizeVolume(t.Context(), vol),
		"snap":    lost.CreateSnapshot(t.Context(), storage.Snapshot{ResourceName: "pvc-a", SnapshotName: "s"}),
		"restore": lost.RestoreVolumeFromSnapshot(t.Context(), vol, storage.Snapshot{ResourceName: "pvc-b", SnapshotName: "s"}),
	} {
		if !errors.Is(err, satellite.ErrPoolLost) {
			t.Errorf("%s on a lost pool: %v", name, err)
		}
	}

	if _, err := lost.VolumeStatus(t.Context(), vol); !errors.Is(err, satellite.ErrPoolLost) {
		t.Errorf("status of a volume in a lost pool: %v", err)
	}

	if _, err := lost.PoolStatus(t.Context()); !errors.Is(err, satellite.ErrPoolLost) {
		t.Errorf("status of a lost pool: %v", err)
	}
}
