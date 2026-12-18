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
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cozystack/blockstor/pkg/drbd"
	"github.com/cozystack/blockstor/pkg/satellite"
	"github.com/cozystack/blockstor/pkg/satellite/intent"
	"github.com/cozystack/blockstor/pkg/storage"
)

var (
	errDownHeldOpen        = errors.New("drbdadm: Device is held open")
	errSetupDownFail       = errors.New("drbdsetup: down failed")
	errStatusNotConfigured = errors.New("exit status 10: No currently configured DRBD found")
)

// deleteSpyProvider counts DeleteVolume calls so a teardown regression can
// prove the backing storage was not reclaimed while the kernel slot survived.
type deleteSpyProvider struct {
	deletes int
}

func (*deleteSpyProvider) Kind() string { return "SPY" }

func (*deleteSpyProvider) PoolStatus(context.Context) (storage.PoolStatus, error) {
	return storage.PoolStatus{}, nil
}

func (*deleteSpyProvider) CreateVolume(context.Context, storage.Volume) error { return nil }

func (p *deleteSpyProvider) DeleteVolume(context.Context, storage.Volume) error {
	p.deletes++

	return nil
}

func (*deleteSpyProvider) ResizeVolume(context.Context, storage.Volume) error { return nil }

func (*deleteSpyProvider) VolumeStatus(context.Context, storage.Volume) (storage.VolumeStatus, error) {
	return storage.VolumeStatus{}, nil
}

func (*deleteSpyProvider) CreateSnapshot(context.Context, storage.Snapshot) error { return nil }

func (*deleteSpyProvider) DeleteSnapshot(context.Context, storage.Snapshot) error { return nil }

func (*deleteSpyProvider) RestoreVolumeFromSnapshot(context.Context, storage.Volume, storage.Snapshot) error {
	return nil
}

// TestDeleteResourceKeepsFinalizerWhileKernelSlotLoaded is the #235
// regression: when both drbdadm down and drbdsetup down fail and the kernel
// still reports the resource loaded, DeleteResource must not answer Ok.
// Ok releases the satellite finalizer and removes the .res/ownership markers;
// doing that over a live kernel slot leaks the slot and its minor/port.
func TestDeleteResourceKeepsFinalizerWhileKernelSlotLoaded(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	resPath := filepath.Join(dir, "pvc-leak.res")
	if err := os.WriteFile(resPath, []byte("resource pvc-leak {}\n"), 0o600); err != nil {
		t.Fatalf("write .res: %v", err)
	}

	fx := storage.NewFakeExec()
	fx.Expect("drbdadm down pvc-leak", storage.FakeResponse{Err: errDownHeldOpen})
	fx.Expect("drbdsetup down pvc-leak", storage.FakeResponse{Err: errSetupDownFail})
	fx.Expect("drbdsetup status pvc-leak", storage.FakeResponse{
		Stdout: []byte("pvc-leak role:Secondary\n"),
	})

	prov := &deleteSpyProvider{}
	rec := satellite.NewReconciler(satellite.ReconcilerConfig{
		Adm:       drbd.NewAdm(fx),
		Providers: map[string]storage.Provider{"thin1": prov},
		StateDir:  dir,
		NodeName:  "n1",
	})

	resp, err := rec.DeleteResource(t.Context(), &intent.DeleteResourceRequest{
		Name:          "pvc-leak",
		StoragePool:   "thin1",
		VolumeNumbers: []int32{0},
	})
	if err != nil {
		t.Fatalf("DeleteResource: %v", err)
	}

	if resp.GetOk() {
		t.Fatal("DeleteResource Ok=true while the kernel slot is still loaded")
	}

	if !strings.Contains(resp.GetMessage(), "kernel slot still loaded") {
		t.Fatalf("message %q does not explain the loaded kernel slot", resp.GetMessage())
	}

	if prov.deletes != 0 {
		t.Fatalf("DeleteVolume ran %d times while the kernel slot survived", prov.deletes)
	}

	if _, err := os.Stat(resPath); err != nil {
		t.Fatalf(".res was removed while the kernel slot survived: %v", err)
	}
}

// TestDeleteResourceKeepsFinalizerOnInconclusiveKernelProbe covers the
// fail-closed branch: if the kernel probe itself cannot answer, the teardown
// has not been proven complete, so the finalizer and markers must stay.
func TestDeleteResourceKeepsFinalizerOnInconclusiveKernelProbe(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	resPath := filepath.Join(dir, "pvc-leak.res")
	if err := os.WriteFile(resPath, []byte("resource pvc-leak {}\n"), 0o600); err != nil {
		t.Fatalf("write .res: %v", err)
	}

	fx := storage.NewFakeExec()
	fx.Expect("drbdadm down pvc-leak", storage.FakeResponse{Err: errDownHeldOpen})
	fx.Expect("drbdsetup down pvc-leak", storage.FakeResponse{Err: errSetupDownFail})
	fx.Expect("drbdsetup status pvc-leak", storage.FakeResponse{Err: drbd.ErrStatusTimeout})

	prov := &deleteSpyProvider{}
	rec := satellite.NewReconciler(satellite.ReconcilerConfig{
		Adm:       drbd.NewAdm(fx),
		Providers: map[string]storage.Provider{"thin1": prov},
		StateDir:  dir,
		NodeName:  "n1",
	})

	resp, err := rec.DeleteResource(t.Context(), &intent.DeleteResourceRequest{
		Name:          "pvc-leak",
		StoragePool:   "thin1",
		VolumeNumbers: []int32{0},
	})
	if err != nil {
		t.Fatalf("DeleteResource: %v", err)
	}

	if resp.GetOk() {
		t.Fatal("DeleteResource Ok=true on an inconclusive kernel probe")
	}

	if prov.deletes != 0 {
		t.Fatalf("DeleteVolume ran %d times on an inconclusive kernel probe", prov.deletes)
	}

	if _, err := os.Stat(resPath); err != nil {
		t.Fatalf(".res was removed on an inconclusive kernel probe: %v", err)
	}
}

// TestDeleteResourceProceedsWhenKernelSlotAbsent proves the guard does not
// wedge a legitimate teardown: both down commands may fail, but if the kernel
// probe shows the slot is gone, the storage and markers are still cleaned up.
func TestDeleteResourceProceedsWhenKernelSlotAbsent(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	resPath := filepath.Join(dir, "pvc-leak.res")
	if err := os.WriteFile(resPath, []byte("resource pvc-leak {}\n"), 0o600); err != nil {
		t.Fatalf("write .res: %v", err)
	}

	fx := storage.NewFakeExec()
	fx.Expect("drbdadm down pvc-leak", storage.FakeResponse{Err: errDownHeldOpen})
	fx.Expect("drbdsetup down pvc-leak", storage.FakeResponse{Err: errSetupDownFail})
	fx.Expect("drbdsetup status pvc-leak", storage.FakeResponse{Stdout: []byte("")})

	prov := &deleteSpyProvider{}
	rec := satellite.NewReconciler(satellite.ReconcilerConfig{
		Adm:       drbd.NewAdm(fx),
		Providers: map[string]storage.Provider{"thin1": prov},
		StateDir:  dir,
		NodeName:  "n1",
	})

	resp, err := rec.DeleteResource(t.Context(), &intent.DeleteResourceRequest{
		Name:          "pvc-leak",
		StoragePool:   "thin1",
		VolumeNumbers: []int32{0},
	})
	if err != nil {
		t.Fatalf("DeleteResource: %v", err)
	}

	if !resp.GetOk() {
		t.Fatalf("DeleteResource Ok=false although the kernel slot is absent: %s", resp.GetMessage())
	}

	if prov.deletes != 1 {
		t.Fatalf("expected one DeleteVolume after a proven-absent kernel slot, got %d", prov.deletes)
	}

	if _, err := os.Stat(resPath); !os.IsNotExist(err) {
		t.Fatalf(".res still present after a proven-absent kernel slot: %v", err)
	}
}

// TestDeleteResourceProceedsWhenStatusExitsNotConfigured pins the practical
// absent case: drbdsetup status exits 10 with "No currently configured DRBD
// found". IsLoaded reads that as absent, so the guard must not wedge when the
// module/resource is gone.
func TestDeleteResourceProceedsWhenStatusExitsNotConfigured(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	resPath := filepath.Join(dir, "pvc-leak.res")
	if err := os.WriteFile(resPath, []byte("resource pvc-leak {}\n"), 0o600); err != nil {
		t.Fatalf("write .res: %v", err)
	}

	fx := storage.NewFakeExec()
	fx.Expect("drbdadm down pvc-leak", storage.FakeResponse{Err: errDownHeldOpen})
	fx.Expect("drbdsetup down pvc-leak", storage.FakeResponse{Err: errSetupDownFail})
	fx.Expect("drbdsetup status pvc-leak", storage.FakeResponse{
		Err: errStatusNotConfigured,
	})

	prov := &deleteSpyProvider{}
	rec := satellite.NewReconciler(satellite.ReconcilerConfig{
		Adm:       drbd.NewAdm(fx),
		Providers: map[string]storage.Provider{"thin1": prov},
		StateDir:  dir,
		NodeName:  "n1",
	})

	resp, err := rec.DeleteResource(t.Context(), &intent.DeleteResourceRequest{
		Name:          "pvc-leak",
		StoragePool:   "thin1",
		VolumeNumbers: []int32{0},
	})
	if err != nil {
		t.Fatalf("DeleteResource: %v", err)
	}

	if !resp.GetOk() {
		t.Fatalf("DeleteResource Ok=false on exit-10 not-configured status: %s", resp.GetMessage())
	}

	if prov.deletes != 1 {
		t.Fatalf("expected one DeleteVolume after exit-10 absent status, got %d", prov.deletes)
	}

	if _, err := os.Stat(resPath); !os.IsNotExist(err) {
		t.Fatalf(".res still present after exit-10 absent status: %v", err)
	}
}
