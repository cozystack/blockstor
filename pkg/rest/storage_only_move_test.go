// SPDX-License-Identifier: Apache-2.0

package rest

import (
	"encoding/json"
	"errors"
	"net/http"
	"testing"

	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/store"
)

// seedStorageOnly is a definition without DRBD, by its own layer stack or by
// its group's, with one replica on node-a.
func seedStorageOnly(t *testing.T, byGroup bool) (store.Store, string) {
	t.Helper()

	st := store.NewInMemory()
	ctx := t.Context()

	rd := &apiv1.ResourceDefinition{Name: "pvc-1", LayerStack: []string{"STORAGE"}}

	if byGroup {
		rd = &apiv1.ResourceDefinition{Name: "pvc-1", ResourceGroupName: "rg"}

		err := st.ResourceGroups().Create(ctx, &apiv1.ResourceGroup{
			Name: "rg", SelectFilter: apiv1.AutoSelectFilter{LayerStack: []string{"STORAGE"}},
		})
		if err != nil {
			t.Fatal(err)
		}
	}

	if err := st.ResourceDefinitions().Create(ctx, rd); err != nil {
		t.Fatal(err)
	}

	if err := st.Resources().Create(ctx, &apiv1.Resource{Name: "pvc-1", NodeName: "node-a"}); err != nil {
		t.Fatal(err)
	}

	base, stop := startServerWithStore(t, st)
	t.Cleanup(stop)

	return st, base
}

func wantOnlyNodeA(t *testing.T, st store.Store) {
	t.Helper()

	if _, err := st.Resources().Get(t.Context(), "pvc-1", "node-b"); !errors.Is(err, store.ErrNotFound) {
		t.Errorf("replica on node-b: %v, want none", err)
	}

	if _, err := st.Resources().Get(t.Context(), "pvc-1", "node-a"); err != nil {
		t.Errorf("the replica with the data is gone: %v", err)
	}
}

// Moving a volume without DRBD left a second one beside it for good: nothing
// copies the data over, and nothing ever says the copy is done.
func TestMigrateDiskNeedsDRBD(t *testing.T) {
	const (
		byPath = "/v1/resource-definitions/pvc-1/resources/node-b/migrate-disk/node-a/pool"
		byBody = "/v1/resource-definitions/pvc-1/resources/node-b/toggle-disk"
	)

	for _, byGroup := range []bool{false, true} {
		for path, body := range map[string]string{
			byPath: "", byBody: `{"operation":"INTO_DRBD_DISKFUL","storage_pool":"pool","migrate_from":"node-a"}`,
		} {
			st, base := seedStorageOnly(t, byGroup)

			resp := httpPut(t, base+path, []byte(body))

			var rcs []apiv1.APICallRc

			err := json.NewDecoder(resp.Body).Decode(&rcs)
			_ = resp.Body.Close()

			if err != nil || resp.StatusCode != http.StatusBadRequest || len(rcs) != 1 ||
				rcs[0].RetCode != apiCallRcError|apiCallRcFailInvldLayerStack {
				t.Errorf("group=%v %s: %d %+v (%v), want FAIL_INVLD_LAYER_STACK", byGroup, path, resp.StatusCode, rcs, err)
			}

			wantOnlyNodeA(t, st)
		}
	}
}

// linstor-csi asks for a diskless replica on the new node before it moves the
// disk there.
func TestMakeAvailableDisklessNeedsDRBD(t *testing.T) {
	for _, byGroup := range []bool{false, true} {
		st, base := seedStorageOnly(t, byGroup)

		status, rcs := postRcs(t, base+"/v1/resource-definitions/pvc-1/resources/node-b/make-available", `{"diskful":false}`)
		if status != http.StatusBadRequest || len(rcs) != 1 || rcs[0].RetCode != apiCallRcError|apiCallRcFailInvldLayerStack {
			t.Errorf("group=%v: %d %+v, want FAIL_INVLD_LAYER_STACK", byGroup, status, rcs)
		}

		wantOnlyNodeA(t, st)

		// An attach on the node that has the volume is still fine.
		status, rcs = postRcs(t, base+"/v1/resource-definitions/pvc-1/resources/node-a/make-available", `{"diskful":false}`)
		if status != http.StatusOK {
			t.Errorf("group=%v, node with the volume: %d %+v", byGroup, status, rcs)
		}
	}
}
