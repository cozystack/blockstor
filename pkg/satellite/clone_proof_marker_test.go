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

package satellite

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cozystack/blockstor/pkg/drbd"
	intent "github.com/cozystack/blockstor/pkg/satellite/intent"
	"github.com/cozystack/blockstor/pkg/storage"
	"github.com/cozystack/blockstor/pkg/storage/lvm"
)

var (
	errLVNotFound = errors.New(`exit status 5: Failed to find logical volume "vg/pvc-clone_00000"`)
	errVGBusy     = errors.New("exit status 5: Volume group vg is locked by another process")
)

// TestCloneProofMarkerSurvivesRestart proves a genuine local clone keeps
// its restore fast path after a satellite restart: the positive proof is a
// StateDir marker, not only an in-memory map entry.
func TestCloneProofMarkerSurvivesRestart(t *testing.T) {
	dir := t.TempDir()
	prov := &restoreSeedFakeProvider{kind: ProviderKindZFSThin, absent: true}
	vol := &intent.DesiredVolume{
		VolumeNumber:   0,
		SizeKib:        1024 * 1024,
		StoragePool:    "zfsthin1",
		SourceSnapshot: "pvc-src:snap-1",
	}

	first := NewReconciler(ReconcilerConfig{
		Providers: map[string]storage.Provider{"zfsthin1": prov},
		StateDir:  dir,
		NodeName:  "n1",
	})
	if err := first.materializeVolume(t.Context(), prov, "pvc-clone", vol, vol.GetSizeKib()); err != nil {
		t.Fatalf("materializeVolume: %v", err)
	}

	marker := filepath.Join(dir, "pvc-clone_00000.cloned")
	if _, err := os.Stat(marker); err != nil {
		t.Fatalf("clone proof marker missing: %v", err)
	}

	fx := storage.NewFakeExec()
	fx.Expect("drbdsetup status pvc-clone --json",
		storage.FakeResponse{Stdout: []byte(`[{"node-id":0,"connections":[]}]`)})

	// The volume now exists; a new Reconciler models a satellite restart.
	prov.absent = false
	restarted := NewReconciler(ReconcilerConfig{
		Providers: map[string]storage.Provider{"zfsthin1": prov},
		Adm:       drbd.NewAdm(fx),
		StateDir:  dir,
		NodeName:  "n1",
	})

	if !restarted.isRestoredFromSnapshot("pvc-clone", 0) {
		t.Fatal("restart lost the genuine clone proof")
	}

	skip := true
	seed, ok := restarted.resolveVolumeSeed(t.Context(), "pvc-clone", vol, false, false, &skip)
	if !ok || !seed.UpToDate || !seed.Consistent {
		t.Fatalf("genuine clone after restart should keep the restore seed, got %+v ok=%v", seed, ok)
	}
}

// TestCloneProofOnLVM runs a local clone through the real LVM providers: lvs
// fails for a target LV that is not there yet, and the clone must still count
// as made here, or every replica comes up Inconsistent. A probe that fails for
// another reason proves nothing: the pass ends there and asks again later.
func TestCloneProofOnLVM(t *testing.T) {
	for _, tc := range []struct {
		name  string
		thin  bool
		probe error
		want  bool
	}{
		{name: "thin", thin: true, probe: errLVNotFound, want: true},
		{name: "thick", probe: errLVNotFound, want: true},
		{name: "thin, probe failed", thin: true, probe: errVGBusy},
		{name: "thick, probe failed", probe: errVGBusy},
	} {
		t.Run(tc.name, func(t *testing.T) {
			name := func(lv string) string {
				return "lvs " + strings.Join(lvm.Args("--noheadings", "-o", "lv_name", "vg/"+lv), " ")
			}
			status := func(lv string) string {
				return "lvs " + strings.Join(lvm.Args("--noheadings", "--separator", "|",
					"-o", "lv_path,lv_size", "--units", "k", "--nosuffix", "vg/"+lv), " ")
			}

			fx := storage.NewFakeExec()
			fx.Expect(status("pvc-clone_00000"), storage.FakeResponse{Err: tc.probe})
			fx.Expect(name("pvc-clone_00000"), storage.FakeResponse{Err: errLVNotFound})
			fx.Expect(name("pvc-src_snap-1_00000"), storage.FakeResponse{Stdout: []byte("pvc-src_snap-1_00000\n")})
			fx.Expect(status("pvc-src_snap-1_00000"),
				storage.FakeResponse{Stdout: []byte("/dev/vg/pvc-src_snap-1_00000|1048576.00\n")})

			var prov storage.Provider = lvm.NewThick(lvm.ThickConfig{VolumeGroup: "vg"}, fx)
			if tc.thin {
				prov = lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "thin"}, fx)
			}

			rec := NewReconciler(ReconcilerConfig{
				Providers: map[string]storage.Provider{"pool": prov},
				StateDir:  t.TempDir(),
				NodeName:  "n1",
			})
			vol := &intent.DesiredVolume{SizeKib: 1024 * 1024, StoragePool: "pool", SourceSnapshot: "pvc-src:snap-1"}

			err := rec.materializeVolume(t.Context(), prov, "pvc-clone", vol, vol.GetSizeKib())
			if (err == nil) != tc.want {
				t.Fatalf("materializeVolume: %v", err)
			}

			if got := rec.isRestoredFromSnapshot("pvc-clone", 0); got != tc.want {
				t.Fatalf("clone proof = %v, want %v", got, tc.want)
			}
		})
	}
}

// TestBlankFallbackDoesNotWriteCloneProof proves a blank fallback leaves no
// positive clone proof behind.
func TestBlankFallbackDoesNotWriteCloneProof(t *testing.T) {
	dir := t.TempDir()
	prov := &restoreSeedFakeProvider{kind: ProviderKindZFSThin, restoreErr: storage.ErrNotFound}
	vol := &intent.DesiredVolume{
		VolumeNumber:   0,
		SizeKib:        1024 * 1024,
		StoragePool:    "zfsthin1",
		SourceSnapshot: "pvc-src:snap-1",
	}

	rec := NewReconciler(ReconcilerConfig{
		Providers: map[string]storage.Provider{"zfsthin1": prov},
		StateDir:  dir,
		NodeName:  "n1",
	})

	for i := 0; i <= restoreSnapshotMissingBudget; i++ {
		_ = rec.materializeVolume(t.Context(), prov, "pvc-blank", vol, vol.GetSizeKib())
	}

	marker := filepath.Join(dir, "pvc-blank_00000.cloned")
	if _, err := os.Stat(marker); !os.IsNotExist(err) {
		t.Fatalf("blank fallback wrote a clone proof marker: %v", err)
	}

	if rec.isRestoredFromSnapshot("pvc-blank", 0) {
		t.Fatal("blank fallback must not read as restored from the snapshot")
	}
}

// TestForgetRestoreRecordRemovesCloneProof proves deleting the replica
// removes the durable proof so a re-created definition starts clean.
func TestForgetRestoreRecordRemovesCloneProof(t *testing.T) {
	dir := t.TempDir()
	rec := NewReconciler(ReconcilerConfig{StateDir: dir, NodeName: "n1"})

	_ = rec.recordRestoreClonedHere("pvc-clone", 0, true)

	marker := filepath.Join(dir, "pvc-clone_00000.cloned")
	if _, err := os.Stat(marker); err != nil {
		t.Fatalf("clone proof marker missing: %v", err)
	}

	_ = rec.forgetRestoreRecord("pvc-clone", 0)

	if _, err := os.Stat(marker); !os.IsNotExist(err) {
		t.Fatalf("clone proof marker survived forgetRestoreRecord: %v", err)
	}
}

func TestDeleteVolumesClearsCloneProofWithoutStoragePool(t *testing.T) {
	dir := t.TempDir()
	cfg := ReconcilerConfig{StateDir: dir, NodeName: "n1"}
	rec := NewReconciler(cfg)

	for _, number := range []int32{0, 1} {
		err := rec.recordRestoreClonedHere("pvc-clone", number, true)
		if err != nil {
			t.Fatalf("record clone proof for volume %d: %v", number, err)
		}
	}

	err := rec.DeleteVolumes(t.Context(), &intent.DeleteVolumesRequest{
		Name:    "pvc-clone",
		Volumes: []intent.VolumeToDelete{{VolumeNumber: 0}},
	})
	if err != nil {
		t.Fatalf("delete volume: %v", err)
	}

	restarted := NewReconciler(cfg)
	if restarted.isRestoredFromSnapshot("pvc-clone", 0) {
		t.Fatal("the deleted volume's clone proof survived a restart")
	}
	if !restarted.isRestoredFromSnapshot("pvc-clone", 1) {
		t.Fatal("deleting volume 0 cleared the proof for volume 1")
	}
}

func TestCloneProofPersistenceRetriesAfterWriteFailure(t *testing.T) {
	stateDir := filepath.Join(t.TempDir(), "state")
	cfg := ReconcilerConfig{StateDir: stateDir, NodeName: "n1"}
	rec := NewReconciler(cfg)
	provider := &restoreSeedFakeProvider{kind: ProviderKindZFSThin, absent: true}
	vol := &intent.DesiredVolume{SourceSnapshot: "source:snapshot"}

	err := rec.materializeVolume(t.Context(), provider, "pvc-clone", vol, vol.GetSizeKib())
	if err == nil {
		t.Fatal("materialization accepted a failed marker write")
	}

	err = os.Mkdir(stateDir, 0o700)
	if err != nil {
		t.Fatalf("create state directory: %v", err)
	}

	err = rec.materializeVolume(t.Context(), provider, "pvc-clone", vol, vol.GetSizeKib())
	if err != nil {
		t.Fatalf("retry materialization: %v", err)
	}
	if !NewReconciler(cfg).isRestoredFromSnapshot("pvc-clone", 0) {
		t.Fatal("retry did not persist the genuine clone proof")
	}
}

func TestDisklessReclaimRetainsVolumeWhenCloneProofCannotBeRemoved(t *testing.T) {
	provider := &restoreSeedFakeProvider{kind: ProviderKindZFSThin}
	rec := NewReconciler(ReconcilerConfig{
		StateDir:  t.TempDir(),
		Providers: map[string]storage.Provider{"zfsthin1": provider},
		NodeName:  "n1",
	})
	marker := rec.cloneProofPath("pvc-restored", 0)
	if err := os.Mkdir(marker, 0o700); err != nil {
		t.Fatal(err)
	}
	obstruction := filepath.Join(marker, "entry")
	if err := os.WriteFile(obstruction, nil, resFilePerm); err != nil {
		t.Fatal(err)
	}

	desired := &intent.DesiredResource{
		Name:    "pvc-restored",
		Volumes: []*intent.DesiredVolume{restoredVolume()},
	}
	if err := rec.reclaimVolumesForDiskless(t.Context(), desired); err == nil {
		t.Fatal("expected reclamation to fail when clone proof removal fails")
	}
	if provider.deleteCalls != 0 {
		t.Fatal("backing volume was deleted with clone proof still present")
	}

	if err := os.Remove(obstruction); err != nil {
		t.Fatal(err)
	}
	if err := rec.reclaimVolumesForDiskless(t.Context(), desired); err != nil {
		t.Fatalf("reclaim after clearing the obstruction: %v", err)
	}
	if provider.deleteCalls != 1 {
		t.Fatalf("backing volume deleted %d times, want 1", provider.deleteCalls)
	}
}

// TestDeleteResourceClearsCloneProofBeforePoolCheck proves a delete that
// cannot reach storage deletion yet still removes the durable clone proof,
// so a later restore under the same name cannot inherit a false positive.
func TestDeleteResourceClearsCloneProofBeforePoolCheck(t *testing.T) {
	dir := t.TempDir()
	rec := NewReconciler(ReconcilerConfig{
		Providers: map[string]storage.Provider{},
		StateDir:  dir,
		NodeName:  "n1",
	})

	_ = rec.recordRestoreClonedHere("pvc-del", 0, true)

	marker := filepath.Join(dir, "pvc-del_00000.cloned")
	if _, err := os.Stat(marker); err != nil {
		t.Fatalf("clone proof marker missing: %v", err)
	}

	resp, err := rec.DeleteResource(t.Context(), &intent.DeleteResourceRequest{
		Name:          "pvc-del",
		StoragePool:   "missing-pool",
		VolumeNumbers: []int32{0},
	})
	if err != nil {
		t.Fatalf("DeleteResource: %v", err)
	}

	if resp.GetOk() {
		t.Fatal("DeleteResource Ok=true with an unregistered pool")
	}

	if _, err := os.Stat(marker); !os.IsNotExist(err) {
		t.Fatalf("clone proof marker survived a pending delete: %v", err)
	}
}

type notFoundFetcher struct{}

func (notFoundFetcher) Fetch(context.Context, string, string, int32) (io.ReadCloser, string, error) {
	return nil, "", storage.ErrNotFound
}

type shipperFakeProvider struct {
	*restoreSeedFakeProvider
}

func (*shipperFakeProvider) SendSnapshot(context.Context, storage.Snapshot) (io.ReadCloser, error) {
	return io.NopCloser(strings.NewReader("")), nil
}

func (*shipperFakeProvider) RecvSnapshot(context.Context, storage.Volume, storage.Snapshot, io.Reader) error {
	return nil
}

// TestCrossNodeBlankFallbackDoesNotWriteCloneProof is the production blank
// path: the fetcher is wired but answers ErrNotFound (including
// ErrStreamDisabled). crossNodeClone then blank-creates the volume. That
// must not leave a .cloned marker, and after a restart the winner must
// refuse the day0 skip.
func TestCrossNodeBlankFallbackDoesNotWriteCloneProof(t *testing.T) {
	dir := t.TempDir()
	prov := &shipperFakeProvider{
		restoreSeedFakeProvider: &restoreSeedFakeProvider{
			kind:       ProviderKindZFSThin,
			restoreErr: storage.ErrNotFound,
			absent:     true,
		},
	}
	vol := &intent.DesiredVolume{
		VolumeNumber:   0,
		SizeKib:        1024 * 1024,
		StoragePool:    "zfsthin1",
		SourceSnapshot: "pvc-src:snap-1",
	}

	rec := NewReconciler(ReconcilerConfig{
		Providers:        map[string]storage.Provider{"zfsthin1": prov},
		CrossNodeFetcher: notFoundFetcher{},
		StateDir:         dir,
		NodeName:         "n1",
	})
	if err := rec.materializeVolume(t.Context(), prov, "pvc-blank", vol, vol.GetSizeKib()); err != nil {
		t.Fatalf("materializeVolume: %v", err)
	}

	marker := filepath.Join(dir, "pvc-blank_00000.cloned")
	if _, err := os.Stat(marker); !os.IsNotExist(err) {
		t.Fatalf("cross-node blank fallback wrote a clone proof marker: %v", err)
	}

	fx := storage.NewFakeExec()
	fx.Expect("drbdsetup status pvc-blank --json",
		storage.FakeResponse{Stdout: []byte(`[{"node-id":0,"connections":[]}]`)})

	prov.absent = false
	restarted := NewReconciler(ReconcilerConfig{
		Providers: map[string]storage.Provider{"zfsthin1": prov},
		Adm:       drbd.NewAdm(fx),
		StateDir:  dir,
		NodeName:  "n1",
	})

	skip := true
	_, ok := restarted.resolveVolumeSeed(t.Context(), "pvc-blank", vol, false, true, &skip)
	if ok {
		t.Fatal("cross-node blank fallback must not seed the winner UpToDate after restart")
	}
}
