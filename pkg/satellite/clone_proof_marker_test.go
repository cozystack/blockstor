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
	"os"
	"path/filepath"
	"testing"

	"github.com/cozystack/blockstor/pkg/drbd"
	intent "github.com/cozystack/blockstor/pkg/satellite/intent"
	"github.com/cozystack/blockstor/pkg/storage"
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

	rec.recordRestoreClonedHere("pvc-clone", 0, true)

	marker := filepath.Join(dir, "pvc-clone_00000.cloned")
	if _, err := os.Stat(marker); err != nil {
		t.Fatalf("clone proof marker missing: %v", err)
	}

	rec.forgetRestoreRecord("pvc-clone", 0)

	if _, err := os.Stat(marker); !os.IsNotExist(err) {
		t.Fatalf("clone proof marker survived forgetRestoreRecord: %v", err)
	}
}
