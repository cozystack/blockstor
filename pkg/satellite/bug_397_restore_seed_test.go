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
	"testing"

	"github.com/cozystack/blockstor/pkg/drbd"
	intent "github.com/cozystack/blockstor/pkg/satellite/intent"
	"github.com/cozystack/blockstor/pkg/storage"
)

// restoreSeedFakeProvider is a minimal storage.Provider for the Bug 397
// seed-gate tests. RestoreVolumeFromSnapshot returns restoreErr (set to
// storage.ErrNotFound to force the blank-fallback branch), CreateVolume is
// counted. It does NOT implement storage.SnapshotShipper, so without a
// CrossNodeFetcher materializeVolume falls straight through to the blank
// CreateVolume fallback — exactly the Bug 397 data-loss path.
type restoreSeedFakeProvider struct {
	kind        string
	restoreErr  error
	createCalls int
	// absent reports the volume as not on disk until a create or a
	// successful restore puts it there. False (the default) reports every
	// volume as on disk, as the tests written before the probe expect.
	absent bool
}

func (p *restoreSeedFakeProvider) Kind() string { return p.kind }

func (*restoreSeedFakeProvider) PoolStatus(_ context.Context) (storage.PoolStatus, error) {
	return storage.PoolStatus{SupportsSnapshots: true}, nil
}

func (p *restoreSeedFakeProvider) CreateVolume(_ context.Context, _ storage.Volume) error {
	p.createCalls++
	p.absent = false

	return nil
}

func (*restoreSeedFakeProvider) DeleteVolume(_ context.Context, _ storage.Volume) error { return nil }
func (*restoreSeedFakeProvider) ResizeVolume(_ context.Context, _ storage.Volume) error { return nil }

func (p *restoreSeedFakeProvider) VolumeStatus(_ context.Context, vol storage.Volume) (storage.VolumeStatus, error) {
	if p.absent {
		return storage.VolumeStatus{State: storage.StateNotProvisioned}, nil
	}

	return storage.VolumeStatus{
		DevicePath: "/dev/fake/" + vol.ResourceName,
		UsableKib:  vol.SizeKib,
		State:      "PROVISIONED",
	}, nil
}

func (*restoreSeedFakeProvider) CreateSnapshot(_ context.Context, _ storage.Snapshot) error {
	return nil
}

func (*restoreSeedFakeProvider) DeleteSnapshot(_ context.Context, _ storage.Snapshot) error {
	return nil
}

func (p *restoreSeedFakeProvider) RestoreVolumeFromSnapshot(_ context.Context,
	_ storage.Volume, _ storage.Snapshot,
) error {
	if p.restoreErr == nil {
		p.absent = false
	}

	return p.restoreErr
}

// TestResolveVolumeSeedBug397BlankFallbackRefusesSkip is the Bug 397 (P0
// DATA INTEGRITY) satellite-seed regression. A snapshot-restore-backed
// volume that fell back to a BLANK CreateVolume on this node (no local
// snapshot, no cross-node fetch) holds NONE of the snapshot's data — it
// MUST NOT take the day0 skip-init-sync seed, or it would latch UpToDate
// while empty. The gate forces SkipInitialSync=false for the blank-fallback
// replica so it comes up Inconsistent and SyncTargets the real restored
// peer.
//
// The companion case proves the LEGITIMATE all-clone restore fast-path is
// preserved: a replica that genuinely received the clone (recorded as NOT a
// blank fallback) keeps its skip, because every diskful replica is
// byte-identical to the snapshot.
func TestResolveVolumeSeedBug397BlankFallbackRefusesSkip(t *testing.T) {
	bptr := func(b bool) *bool { return &b }

	cases := []struct {
		name          string
		sourceSnap    string
		blankFallback bool // marker as recorded by materializeVolume
		isWinner      bool
		wantOK        bool // whether a skip seed is produced
	}{
		{
			name:          "blank_fallback_restore_refuses_day0_skip",
			sourceSnap:    "pvc-src:snap-1",
			blankFallback: true,
			wantOK:        false,
		},
		{
			name:          "blank_fallback_restore_refuses_winner_uptodate_seed",
			sourceSnap:    "pvc-src:snap-1",
			blankFallback: true,
			isWinner:      true,
			wantOK:        false,
		},
		{
			name:          "genuine_clone_restore_keeps_day0_skip_fastpath",
			sourceSnap:    "pvc-src:snap-1",
			blankFallback: false,
			wantOK:        true,
		},
		{
			name:          "genuine_clone_restore_winner_keeps_uptodate_seed",
			sourceSnap:    "pvc-src:snap-1",
			blankFallback: false,
			isWinner:      true,
			wantOK:        true,
		},
		{
			name:       "non_restore_volume_unaffected_keeps_skip",
			sourceSnap: "",
			wantOK:     true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			// AnyConnectedPeerHasData secondary kernel veto: report no
			// connected peer (fresh replica) so the backstop never fires
			// and the Bug 397 / Spec-flag decision is isolated.
			fx := storage.NewFakeExec()
			fx.Expect("drbdsetup status pvc-rseed --json",
				storage.FakeResponse{Stdout: []byte(`[{"node-id":0,"connections":[]}]`)})

			prov := &restoreSeedFakeProvider{kind: ProviderKindZFSThin}
			rec := NewReconciler(ReconcilerConfig{
				Providers: map[string]storage.Provider{"zfsthin1": prov},
				Adm:       drbd.NewAdm(fx),
				NodeName:  "n1",
			})

			// Reproduce what materializeVolume records for this replica.
			if tc.sourceSnap != "" {
				rec.recordRestoreBlankFallback("pvc-rseed", 0, tc.blankFallback)
				if !tc.blankFallback {
					// A genuine local clone / cross-node receive into a volume
					// that was not on disk before is the positive proof the
					// restart-safe seed gate requires.
					rec.recordRestoreClonedHere("pvc-rseed", 0, true)
				}
			}

			vol := &intent.DesiredVolume{
				VolumeNumber:   0,
				SizeKib:        1024 * 1024,
				StoragePool:    "zfsthin1",
				SourceSnapshot: tc.sourceSnap,
			}

			// peerHasData=false reproduces the day0 ambiguity: the blank
			// replica and the restored peer both sit at day0 with clean
			// bitmaps, so the kernel/CRD probe cannot tell them apart — the
			// exact window in which the bad skip used to fire.
			seed, ok := rec.resolveVolumeSeed(
				t.Context(), "pvc-rseed", vol, false, tc.isWinner, bptr(true))

			if ok != tc.wantOK {
				t.Fatalf("resolveVolumeSeed ok=%v, want %v (seed=%+v)", ok, tc.wantOK, seed)
			}
		})
	}
}

// TestMaterializeVolumeBug397RecordsBlankFallback proves the end-to-end
// wiring: materializeVolume records the blank-fallback marker when the
// local clone misses and no cross-node fetcher is configured, and clears it
// when the clone genuinely succeeds. This is what feeds the seed gate above
// in a real reconcile pass.
func TestMaterializeVolumeBug397RecordsBlankFallback(t *testing.T) {
	t.Run("local_clone_miss_no_fetcher_requeues_then_marks_blank", func(t *testing.T) {
		// Bug 038 defense-in-depth: a node-local restore whose `@snap`
		// is not yet materialised must REQUEUE (return ErrNotFound) for
		// the bounded budget BEFORE conceding to a TERMINAL blank create
		// — the async SnapshotReconciler may still be taking it. Only
		// once the budget is exhausted (the snapshot is genuinely never
		// local, no fetcher) do we fall through to the blank fallback +
		// Bug 397 marker so DRBD SyncTargets the real restored peer.
		prov := &restoreSeedFakeProvider{kind: ProviderKindZFSThin, restoreErr: storage.ErrNotFound}
		rec := NewReconciler(ReconcilerConfig{
			Providers: map[string]storage.Provider{"zfsthin1": prov},
			NodeName:  "n1",
		})

		vol := &intent.DesiredVolume{
			VolumeNumber:   0,
			SizeKib:        1024 * 1024,
			StoragePool:    "zfsthin1",
			SourceSnapshot: "pvc-src:snap-1",
		}

		// Every call within the budget requeues, never blank-creates.
		for i := range restoreSnapshotMissingBudget {
			err := rec.materializeVolume(t.Context(), prov, "pvc-bf", vol, vol.GetSizeKib())
			if !errors.Is(err, storage.ErrNotFound) {
				t.Fatalf("attempt %d: expected ErrNotFound requeue, got %v", i+1, err)
			}

			if prov.createCalls != 0 {
				t.Fatalf("attempt %d: must NOT blank-create while within the "+
					"requeue budget, got %d create calls", i+1, prov.createCalls)
			}

			if rec.isRestoreBlankFallback("pvc-bf", 0) {
				t.Fatalf("attempt %d: must NOT mark blank-fallback while requeueing", i+1)
			}
		}

		// Budget exhausted: now it concedes to the blank fallback.
		if err := rec.materializeVolume(t.Context(), prov, "pvc-bf", vol, vol.GetSizeKib()); err != nil {
			t.Fatalf("materializeVolume (budget exhausted): %v", err)
		}

		if prov.createCalls != 1 {
			t.Fatalf("expected blank CreateVolume fallback after budget, got %d create calls", prov.createCalls)
		}

		if !rec.isRestoreBlankFallback("pvc-bf", 0) {
			t.Errorf("blank-fallback marker must be set once the requeue budget is exhausted")
		}
	})

	t.Run("local_clone_success_keeps_fastpath", func(t *testing.T) {
		// restoreErr nil → RestoreVolumeFromSnapshot succeeds locally.
		prov := &restoreSeedFakeProvider{kind: ProviderKindZFSThin}
		rec := NewReconciler(ReconcilerConfig{
			Providers: map[string]storage.Provider{"zfsthin1": prov},
			NodeName:  "n1",
		})

		vol := &intent.DesiredVolume{
			VolumeNumber:   0,
			SizeKib:        1024 * 1024,
			StoragePool:    "zfsthin1",
			SourceSnapshot: "pvc-src:snap-1",
		}

		if err := rec.materializeVolume(t.Context(), prov, "pvc-clone", vol, vol.GetSizeKib()); err != nil {
			t.Fatalf("materializeVolume: %v", err)
		}

		if prov.createCalls != 0 {
			t.Errorf("genuine clone must not fall back to CreateVolume, got %d", prov.createCalls)
		}

		if rec.isRestoreBlankFallback("pvc-clone", 0) {
			t.Errorf("genuine clone must NOT be marked blank-fallback (would break the fast-path skip)")
		}
	})
}

// TestRestoreRemoteNodeControllerFalseSurvivesSatelliteRestart pins the
// restart-safe half of the restore-source regression: the controller has
// persisted SkipInitialSync=false because the source snapshot is ready only
// on other nodes. After a satellite restart the process-local blank-fallback
// marker is gone and the provider reports the existing blank volume as a
// resumed restore, but the persisted controller decision must still refuse
// the day0 skip seed.
func TestRestoreRemoteNodeControllerFalseSurvivesSatelliteRestart(t *testing.T) {
	bptr := func(b bool) *bool { return &b }

	prov := &restoreSeedFakeProvider{kind: ProviderKindZFSThin, absent: false}
	vol := &intent.DesiredVolume{
		VolumeNumber:   0,
		SizeKib:        1024 * 1024,
		StoragePool:    "zfsthin1",
		SourceSnapshot: "pvc-src:snap-1",
	}

	first := NewReconciler(ReconcilerConfig{
		Providers: map[string]storage.Provider{"zfsthin1": prov},
		NodeName:  "n3",
	})
	if err := first.materializeVolume(t.Context(), prov, "pvc-clone", vol, vol.GetSizeKib()); err != nil {
		t.Fatalf("first materializeVolume: %v", err)
	}

	// A new Reconciler over the same provider models a satellite restart:
	// restoreBlankFallback / restoreClonedHere are empty again.
	restarted := NewReconciler(ReconcilerConfig{
		Providers: map[string]storage.Provider{"zfsthin1": prov},
		NodeName:  "n3",
	})
	if err := restarted.materializeVolume(t.Context(), prov, "pvc-clone", vol, vol.GetSizeKib()); err != nil {
		t.Fatalf("restarted materializeVolume: %v", err)
	}

	_, ok := restarted.resolveVolumeSeed(t.Context(), "pvc-clone", vol, false, false, bptr(false))
	if ok {
		t.Fatal("controller-persisted SkipInitialSync=false must refuse the day0 skip after satellite restart")
	}
}

// TestRestoreRestartWithoutCloneProofRefusesSkip is the satellite-side
// backstop: even if a stale or raced controller decision says skip=true, a
// restart that lost the positive "cloned here" record must not seed an
// existing restore-backed volume as day0 UpToDate.
func TestRestoreRestartWithoutCloneProofRefusesSkip(t *testing.T) {
	bptr := func(b bool) *bool { return &b }

	fx := storage.NewFakeExec()
	fx.Expect("drbdsetup status pvc-clone --json",
		storage.FakeResponse{Stdout: []byte(`[{"node-id":0,"connections":[]}]`)})

	prov := &restoreSeedFakeProvider{kind: ProviderKindZFSThin, absent: false}
	vol := &intent.DesiredVolume{
		VolumeNumber:   0,
		SizeKib:        1024 * 1024,
		StoragePool:    "zfsthin1",
		SourceSnapshot: "pvc-src:snap-1",
	}

	restarted := NewReconciler(ReconcilerConfig{
		Providers: map[string]storage.Provider{"zfsthin1": prov},
		Adm:       drbd.NewAdm(fx),
		NodeName:  "n3",
	})
	if err := restarted.materializeVolume(t.Context(), prov, "pvc-clone", vol, vol.GetSizeKib()); err != nil {
		t.Fatalf("restarted materializeVolume: %v", err)
	}

	_, ok := restarted.resolveVolumeSeed(t.Context(), "pvc-clone", vol, false, false, bptr(true))
	if ok {
		t.Fatal("a restart without positive clone proof must refuse the day0 skip for a restore-backed volume")
	}
}
