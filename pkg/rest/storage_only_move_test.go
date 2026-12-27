// SPDX-License-Identifier: Apache-2.0

package rest

import (
	"encoding/json"
	"errors"
	"net/http"
	"strings"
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

// Giving a diskless replica a disk is the same as moving one there: nothing
// fills it. A replica that has its disk may still change its pool.
func TestToggleDiskfulNeedsDRBD(t *testing.T) {
	const path = "/v1/resource-definitions/pvc-1/resources/"

	for _, byGroup := range []bool{false, true} {
		for suffix, body := range map[string]string{
			"/toggle-disk": "", "/toggle-disk/diskful/pool": "", "/toggle-disk/storage-pool/pool": "",
			"/toggle-disk ": `{"operation":"INTO_DRBD_DISKFUL","storage_pool":"pool"}`,
		} {
			st, base := seedStorageOnly(t, byGroup)
			suffix = strings.TrimSpace(suffix)

			err := st.Resources().Create(t.Context(), &apiv1.Resource{
				Name: "pvc-1", NodeName: "node-b", Flags: []string{apiv1.ResourceFlagDiskless},
			})
			if err != nil {
				t.Fatal(err)
			}

			resp := httpPut(t, base+path+"node-b"+suffix, []byte(body))
			_ = resp.Body.Close()

			res, err := st.Resources().Get(t.Context(), "pvc-1", "node-b")
			if err != nil || resp.StatusCode != http.StatusBadRequest || !isDisklessReplica(&res) {
				t.Errorf("group=%v %s %s: %d %v (%v), want a refusal", byGroup, suffix, body, resp.StatusCode, res.Flags, err)
			}

			resp = httpPut(t, base+path+"node-a/toggle-disk/diskful/other", nil)
			_ = resp.Body.Close()

			res, err = st.Resources().Get(t.Context(), "pvc-1", "node-a")
			if err != nil || resp.StatusCode != http.StatusOK || res.Props["StorPoolName"] != "other" {
				t.Errorf("group=%v, pool change: %d %v (%v)", byGroup, resp.StatusCode, res.Props, err)
			}
		}
	}
}

// The first disk of a resource has nothing to copy, a second one does.
func TestMakeAvailableDiskfulWithoutDRBD(t *testing.T) {
	const path = "/v1/resource-definitions/pvc-1/resources/node-b/make-available"

	for _, byGroup := range []bool{false, true} {
		st, base := seedStorageOnly(t, byGroup)

		status, rcs := postRcs(t, base+path, `{"diskful":true}`)
		if status != http.StatusBadRequest || len(rcs) != 1 || rcs[0].RetCode != apiCallRcError|apiCallRcFailInvldLayerStack {
			t.Errorf("group=%v, second disk: %d %+v, want FAIL_INVLD_LAYER_STACK", byGroup, status, rcs)
		}

		wantOnlyNodeA(t, st)

		if err := st.Resources().Delete(t.Context(), "pvc-1", "node-a"); err != nil {
			t.Fatal(err)
		}

		status, rcs = postRcs(t, base+path, `{"diskful":true}`)

		res, err := st.Resources().Get(t.Context(), "pvc-1", "node-b")
		if status >= http.StatusBadRequest || err != nil || isDisklessReplica(&res) {
			t.Errorf("group=%v, first disk: %d %+v (%v)", byGroup, status, rcs, err)
		}
	}
}

// A group that can not be read is not a group with DRBD.
func TestMoveWithoutDRBDGroupUnreadable(t *testing.T) {
	st, _ := seedStorageOnly(t, true)

	base, stop := startServerWithStore(t, failingRGReadStore{Store: st})
	t.Cleanup(stop)

	resp := httpPut(t, base+"/v1/resource-definitions/pvc-1/resources/node-b/migrate-disk/node-a/pool", nil)
	_ = resp.Body.Close()

	if resp.StatusCode < http.StatusInternalServerError {
		t.Errorf("migrate-disk: %d, want an error", resp.StatusCode)
	}

	status, _ := postRcs(t, base+"/v1/resource-definitions/pvc-1/resources/node-b/make-available", `{"diskful":false}`)
	if status < http.StatusInternalServerError {
		t.Errorf("make-available: %d, want an error", status)
	}

	wantOnlyNodeA(t, st)
}
