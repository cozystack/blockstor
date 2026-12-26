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
	"testing"

	"github.com/cozystack/blockstor/pkg/drbd"
	intent "github.com/cozystack/blockstor/pkg/satellite/intent"
	"github.com/cozystack/blockstor/pkg/storage"
)

// The restore marker goes with the snapshot as soon as one replica is
// UpToDate. A replica that was behind then creates its volume blank, and has
// to come up Inconsistent: with a seed it shares the generation of the
// restored peers and DRBD copies nothing.
func TestBlankReplicaOfARestoredVolumeTakesNoSeed(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		restored, cloned, winner bool
		seedFromGI               string
		wantSeed                 bool
	}{
		"behind":                         {restored: true},
		"behind, elected":                {restored: true, winner: true},
		"behind, a peer's generation":    {restored: true, seedFromGI: "AB301263B05D9C40"},
		"cloned here, then marker gone":  {restored: true, cloned: true, wantSeed: true},
		"cloned here, elected":           {restored: true, cloned: true, winner: true, wantSeed: true},
		"never restored":                 {wantSeed: true},
		"never restored, a peer's GI":    {seedFromGI: "AB301263B05D9C40", wantSeed: true},
		"never restored, elected source": {winner: true, wantSeed: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			fx := storage.NewFakeExec()
			fx.Expect("drbdsetup status pvc-clone --json",
				storage.FakeResponse{Stdout: []byte(`[{"node-id":0,"connections":[]}]`)})

			prov := &restoreSeedFakeProvider{kind: ProviderKindLVMThin, absent: true}
			rec := NewReconciler(ReconcilerConfig{
				Providers: map[string]storage.Provider{"thin": prov},
				Adm:       drbd.NewAdm(fx),
				NodeName:  "n1",
				StateDir:  t.TempDir(),
			})
			vol := &intent.DesiredVolume{SizeKib: 1024, StoragePool: "thin", Restored: tc.restored, SeedFromGI: tc.seedFromGI}

			if tc.cloned {
				vol.SourceSnapshot = "pvc-src:snap-1"
			}

			err := rec.materializeVolume(t.Context(), prov, "pvc-clone", vol, vol.GetSizeKib())
			if err != nil {
				t.Fatalf("materializeVolume: %v", err)
			}

			vol.SourceSnapshot = ""
			skip := true

			_, ok := rec.resolveVolumeSeed(t.Context(), "pvc-clone", vol, false, tc.winner, &skip)
			if ok != tc.wantSeed {
				t.Errorf("seed = %v, want %v", ok, tc.wantSeed)
			}
		})
	}
}
