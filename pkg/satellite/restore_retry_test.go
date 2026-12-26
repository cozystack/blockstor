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
	"testing"

	"github.com/cockroachdb/errors"

	"github.com/cozystack/blockstor/pkg/drbd"
	intent "github.com/cozystack/blockstor/pkg/satellite/intent"
	"github.com/cozystack/blockstor/pkg/storage"
)

var errCopyStopped = errors.New("dd: write error: I/O error")

// stoppingRestoreProvider creates the volume and then fails the first `stops`
// restores, the way a thick copy that is cut short does.
type stoppingRestoreProvider struct {
	restoreSeedFakeProvider

	stops      int
	unfinished bool
}

func (p *stoppingRestoreProvider) RestoreVolumeFromSnapshot(context.Context, storage.Volume, storage.Snapshot) error {
	if p.absent {
		p.absent, p.unfinished = false, true
	}

	if p.stops > 0 {
		p.stops--

		return errCopyStopped
	}

	p.unfinished = false

	return nil
}

func (p *stoppingRestoreProvider) RestoreUnfinished(context.Context, storage.Volume, storage.Snapshot) (bool, error) {
	return p.unfinished, nil
}

// A restore that created the volume and then failed is finished by a later
// pass, or by the satellite that starts next. The copy is as good as one made
// in a single pass: if it did not count, a restore whose first pass failed on
// every node would leave no replica to sync from.
func TestRestoreFinishedByALaterPassCountsAsAClone(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		absent, restart bool
		stops           int
		want            bool
	}{
		"one pass":                       {absent: true, want: true},
		"second pass":                    {absent: true, stops: 1, want: true},
		"third pass":                     {absent: true, stops: 2, want: true},
		"satellite restarted in between": {absent: true, stops: 1, restart: true, want: true},
		"volume was there before":        {want: false},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			prov := &stoppingRestoreProvider{stops: tc.stops}
			prov.kind, prov.absent = ProviderKindLVM, tc.absent
			cfg := ReconcilerConfig{
				Providers: map[string]storage.Provider{"thick": prov},
				Adm:       drbd.NewAdm(storage.NewFakeExec()),
				NodeName:  "n1",
				StateDir:  t.TempDir(),
			}
			rec := NewReconciler(cfg)
			vol := &intent.DesiredVolume{SizeKib: 1024, StoragePool: "thick", SourceSnapshot: "pvc-src:snap-1", Restored: true}

			for range tc.stops {
				err := rec.materializeVolume(t.Context(), prov, "pvc-clone", vol, vol.GetSizeKib())
				if !errors.Is(err, errCopyStopped) {
					t.Fatalf("materializeVolume = %v, want the copy to stop", err)
				}

				if rec.isRestoredFromSnapshot("pvc-clone", 0) {
					t.Fatal("an unfinished copy counts as a clone")
				}

				if tc.restart {
					rec = NewReconciler(cfg)
				}
			}

			// Every pass after the one that finishes the copy keeps the answer.
			for range 2 {
				err := rec.materializeVolume(t.Context(), prov, "pvc-clone", vol, vol.GetSizeKib())
				if err != nil {
					t.Fatalf("materializeVolume: %v", err)
				}

				if got := rec.isRestoredFromSnapshot("pvc-clone", 0); got != tc.want {
					t.Errorf("counts as a clone = %v, want %v", got, tc.want)
				}
			}
		})
	}
}
