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
	"strings"
	"testing"

	"github.com/cockroachdb/errors"

	"github.com/cozystack/blockstor/pkg/drbd"
	intent "github.com/cozystack/blockstor/pkg/satellite/intent"
	"github.com/cozystack/blockstor/pkg/storage"
)

// No path that makes the local disk the source may run on a restored volume
// that is blank here: the empty disk would come up UpToDate and the peer with
// the data would take it over.
func TestBlankRestoredReplicaIsNeverPromoted(t *testing.T) {
	t.Parallel()

	const (
		peerDown  = `[{"node-id":0,"role":"Secondary","devices":[{"volume":0,"disk-state":"Inconsistent"}],"connections":[{"peer-node-id":1,"connection-state":"Connecting","peer-role":"Unknown","peer_devices":[{"volume":0,"peer-disk-state":"DUnknown"}]}]}]`
		peerData  = `[{"node-id":0,"role":"Secondary","devices":[{"volume":0,"disk-state":"Inconsistent"}],"connections":[{"peer-node-id":1,"connection-state":"Connected","peer-role":"Secondary","peer_devices":[{"volume":0,"peer-disk-state":"UpToDate"}]}]}]`
		peerBlank = `[{"node-id":0,"role":"Secondary","devices":[{"volume":0,"disk-state":"Inconsistent"}],"connections":[{"peer-node-id":1,"connection-state":"Connected","peer-role":"Secondary","peer_devices":[{"volume":0,"peer-disk-state":"Inconsistent"}]}]}]`
		peerLost  = `[{"node-id":0,"role":"Secondary","devices":[{"volume":0,"disk-state":"Inconsistent"}],"connections":[{"peer-node-id":1,"connection-state":"Connected","peer-role":"Secondary","peer_devices":[{"volume":0,"peer-disk-state":"Diskless","peer-client":false}]}]}]`
		peerNone  = `[{"node-id":0,"role":"Secondary","devices":[{"volume":0,"disk-state":"Inconsistent"}],"connections":[{"peer-node-id":1,"connection-state":"Connected","peer-role":"Secondary","peer_devices":[{"volume":0,"peer-disk-state":"Diskless","peer-client":true}]}]}]`
		alone     = `[{"node-id":0,"role":"Secondary","devices":[{"volume":0,"disk-state":"Inconsistent"}],"connections":[]}]`
		synced    = `[{"node-id":0,"role":"Secondary","devices":[{"volume":0,"disk-state":"UpToDate"}],"connections":[{"peer-node-id":1,"connection-state":"Connecting","peer-role":"Unknown","peer_devices":[{"volume":0,"peer-disk-state":"DUnknown"}]}]}]`
	)

	for name, tc := range map[string]struct {
		status                                     string
		restored, cloned, elected, first, bornSolo bool
		wantPromote, wantErr                       bool
	}{
		"elected, the peer with the data is down": {status: peerDown, restored: true, elected: true, first: true},
		"retry, the peer with the data is down":   {status: peerDown, restored: true, elected: true},
		"elected, the peer has the data":          {status: peerData, restored: true, elected: true, first: true},
		"nobody has the data":                     {status: peerBlank, restored: true, elected: true, first: true, wantErr: true},
		"nobody has the data, not elected":        {status: peerBlank, restored: true, wantErr: true},
		"the peer lost its disk":                  {status: peerLost, restored: true, elected: true},
		"the peer has no disk by design":          {status: peerNone, restored: true, elected: true, wantErr: true},
		"alone":                                   {status: alone, restored: true, bornSolo: true, wantErr: true},
		"alone, cloned":                           {status: alone, restored: true, cloned: true, bornSolo: true, wantPromote: true},
		"alone, never restored":                   {status: alone, bornSolo: true, wantPromote: true},
		"cloned":                                  {status: peerDown, restored: true, cloned: true, elected: true, first: true, wantPromote: true},
		"never restored":                          {status: peerDown, elected: true, first: true, wantPromote: true},
		"synced from a peer since":                {status: synced, restored: true, elected: true, wantPromote: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			fx := storage.NewFakeExec()
			fx.Expect("drbdsetup status pvc-clone --json", storage.FakeResponse{Stdout: []byte(tc.status)})

			rec := NewReconciler(ReconcilerConfig{Adm: drbd.NewAdm(fx), Exec: fx, NodeName: "n1", StateDir: t.TempDir()})
			dr := &intent.DesiredResource{
				Name:        "pvc-clone",
				Volumes:     []*intent.DesiredVolume{{SizeKib: 1024, StoragePool: "thin", Restored: tc.restored}},
				DrbdOptions: map[string]string{},
				Props:       map[string]string{fsTypeProp: "ext4"},
			}

			if tc.elected {
				dr.DrbdOptions["auto-primary"] = drbdBoolPropTrue
			}

			if !tc.bornSolo {
				dr.Peers = []intent.DesiredPeer{{Name: "n2"}}
			}

			err := rec.recordSoloBirth(dr)
			if err != nil {
				t.Fatalf("recordSoloBirth: %v", err)
			}

			if tc.cloned {
				err = rec.recordRestoreClonedHere("pvc-clone", 0, true)
				if err != nil {
					t.Fatalf("recordRestoreClonedHere: %v", err)
				}
			}

			err = rec.finishDRBDApply(t.Context(), dr, false, tc.first, false, false, nil)
			if errors.Is(err, ErrNoRestoredCopy) != tc.wantErr {
				t.Errorf("finishDRBDApply = %v, want ErrNoRestoredCopy: %v", err, tc.wantErr)
			}

			lines := strings.Join(fx.CommandLines(), "\n")
			if got := strings.Contains(lines, "primary --force"); got != tc.wantPromote {
				t.Errorf("promoted = %v, want %v; commands:\n%s", got, tc.wantPromote, lines)
			}
		})
	}
}

// A volume added to a running resource is minted a source when every replica
// is Inconsistent. A restored one that is blank everywhere is not.
func TestBlankRestoredVolumeIsNotMinted(t *testing.T) {
	t.Parallel()

	const status = `[{"node-id":0,"role":"Secondary",` +
		`"devices":[{"volume":0,"minor":1000,"disk-state":"UpToDate"},{"volume":1,"minor":1001,"disk-state":"Inconsistent"}],` +
		`"connections":[{"peer-node-id":1,"connection-state":"Connected","peer-role":"Secondary","peer_devices":[` +
		`{"volume":0,"peer-disk-state":"UpToDate"},{"volume":1,"peer-disk-state":"Inconsistent"}]}]}]`

	for name, restored := range map[string]bool{"restored": true, "new": false} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			fx := storage.NewFakeExec()
			fx.Expect("drbdsetup status pvc-clone --json", storage.FakeResponse{Stdout: []byte(status)})

			rec := NewReconciler(ReconcilerConfig{Adm: drbd.NewAdm(fx), Exec: fx, NodeName: "n1", StateDir: t.TempDir()})
			dr := &intent.DesiredResource{
				Name:  "pvc-clone",
				Peers: []intent.DesiredPeer{{Name: "n2"}},
				Volumes: []*intent.DesiredVolume{
					{VolumeNumber: 0, SizeKib: 1024, Restored: restored},
					{VolumeNumber: 1, SizeKib: 1024, Restored: restored},
				},
			}

			err := rec.finishDRBDApply(t.Context(), dr, false, false, false, false, nil)
			if errors.Is(err, ErrNoRestoredCopy) != restored {
				t.Errorf("finishDRBDApply = %v, want ErrNoRestoredCopy: %v", err, restored)
			}

			lines := strings.Join(fx.CommandLines(), "\n")
			if got := strings.Contains(lines, "new-current-uuid"); got == restored {
				t.Errorf("minted = %v on a restored=%v volume; commands:\n%s", got, restored, lines)
			}
		})
	}
}
