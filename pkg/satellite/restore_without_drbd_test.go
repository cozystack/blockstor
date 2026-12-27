// SPDX-License-Identifier: Apache-2.0

package satellite_test

import (
	"strings"
	"testing"

	"github.com/cozystack/blockstor/pkg/satellite"
	"github.com/cozystack/blockstor/pkg/satellite/intent"
	"github.com/cozystack/blockstor/pkg/storage"
)

// restorePasses applies a restore of a snapshot this node does not have,
// passes times, and returns the last result.
func restorePasses(t *testing.T, prov storage.Provider, fetcher *fakeFetcher, layers []string, source string, passes int) *intent.ResourceApplyResult {
	t.Helper()

	rec := satellite.NewReconciler(satellite.ReconcilerConfig{
		Providers: map[string]storage.Provider{"pool": prov},
	})
	if fetcher != nil {
		rec.SetCrossNodeFetcher(fetcher)
	}

	var last *intent.ResourceApplyResult

	for range passes {
		results, err := rec.Apply(t.Context(), []*intent.DesiredResource{{
			Name: "pvc-restored", NodeName: "n1", LayerStack: layers,
			Volumes: []*intent.DesiredVolume{{
				SizeKib: 1024 * 1024, StoragePool: "pool", SourceSnapshot: source,
			}},
		}})
		if err != nil || len(results) != 1 {
			t.Fatalf("Apply: %v, %d results", err, len(results))
		}

		last = results[0]
	}

	return last
}

// A volume without DRBD has no peer to sync from. With the snapshot on no
// node, an empty volume in its place would be handed out as the restored one.
func TestRestoreWithoutDRBDRefusesBlankVolume(t *testing.T) {
	const pastBudget = 10

	for _, layers := range [][]string{{"STORAGE"}, {"LUKS", "STORAGE"}} {
		shipper := &fakeShipperProvider{kind: "LVM_THIN", restoreErr: storage.ErrNotFound}

		res := restorePasses(t, shipper, &fakeFetcher{err: storage.ErrNotFound}, layers, "pvc-src:snap-gone", 1)
		if res.GetOk() || !strings.Contains(res.GetMessage(), "no node has snapshot pvc-src:snap-gone") {
			t.Errorf("%v, no peer has the snapshot: ok=%v %q", layers, res.GetOk(), res.GetMessage())
		}

		if len(shipper.createCalls) != 0 {
			t.Errorf("%v: %d empty volumes created", layers, len(shipper.createCalls))
		}

		local := &fakeShipperProvider{kind: "LVM_THIN", restoreErr: storage.ErrNotFound}

		res = restorePasses(t, local, nil, layers, "pvc-src:snap-gone", pastBudget)
		if res.GetOk() || len(local.createCalls) != 0 {
			t.Errorf("%v, no fetcher: ok=%v %q, %d empty volumes", layers, res.GetOk(), res.GetMessage(), len(local.createCalls))
		}
	}
}

// What must keep working without DRBD: a new volume, a restore from a snapshot
// on this node (or onto a volume already on disk, which providers answer the
// same way), and one fetched from a peer.
func TestVolumesWithoutDRBDStillCreated(t *testing.T) {
	storageOnly := []string{"STORAGE"}

	fresh := &fakeShipperProvider{kind: "LVM_THIN"}
	if res := restorePasses(t, fresh, nil, storageOnly, "", 1); !res.GetOk() || len(fresh.createCalls) != 1 {
		t.Errorf("new volume: ok=%v %q, %d created", res.GetOk(), res.GetMessage(), len(fresh.createCalls))
	}

	local := &fakeShipperProvider{kind: "LVM_THIN"}
	if res := restorePasses(t, local, nil, storageOnly, "pvc-src:snap", 1); !res.GetOk() || len(local.createCalls) != 0 {
		t.Errorf("snapshot on this node: ok=%v %q, %d created", res.GetOk(), res.GetMessage(), len(local.createCalls))
	}

	remote := &fakeShipperProvider{kind: "LVM_THIN", restoreErr: storage.ErrNotFound}
	if res := restorePasses(t, remote, &fakeFetcher{body: "data"}, storageOnly, "pvc-src:snap", 1); !res.GetOk() || len(remote.recvCalls) != 1 {
		t.Errorf("snapshot on a peer: ok=%v %q, %d received", res.GetOk(), res.GetMessage(), len(remote.recvCalls))
	}
}
