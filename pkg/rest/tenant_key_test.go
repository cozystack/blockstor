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

package rest

import (
	"encoding/json"
	"errors"
	"net/http"
	"testing"

	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/store"
	"github.com/cozystack/blockstor/pkg/tenantkey"
)

// A definition's tenant key is chosen when it is created, from the property
// tenantkey.PropKey on the definition or else on its group: the one
// linstor-csi puts on the group it makes for a StorageClass.

func tenantAKey() *apiv1.TenantKeyRef {
	return &apiv1.TenantKeyRef{Namespace: "tenant-a", Name: "volume-key"}
}

func seedKeyedRG(t *testing.T, st store.Store, name, ref string) {
	t.Helper()

	rg := &apiv1.ResourceGroup{Name: name}
	if ref != "" {
		rg.Props = map[string]string{tenantkey.PropKey: ref}
	}

	if err := st.ResourceGroups().Create(t.Context(), rg); err != nil {
		t.Fatalf("seed RG %q: %v", name, err)
	}
}

func postRD(t *testing.T, base string, rd map[string]any) (int, []apiv1.APICallRc) {
	t.Helper()

	body, _ := json.Marshal(map[string]any{"resource_definition": rd})

	resp := httpPost(t, base+"/v1/resource-definitions", body)
	defer func() { _ = resp.Body.Close() }()

	var rcs []apiv1.APICallRc
	_ = json.NewDecoder(resp.Body).Decode(&rcs)

	return resp.StatusCode, rcs
}

func keyOf(t *testing.T, st store.Store, name string) *apiv1.TenantKeyRef {
	t.Helper()

	rd, err := st.ResourceDefinitions().Get(t.Context(), name)
	if err != nil {
		t.Fatalf("get %s: %v", name, err)
	}

	return rd.EncryptionKey
}

func TestRDCreateTakesTheTenantKeyOfItsGroup(t *testing.T) {
	t.Parallel()

	st := store.NewInMemory()
	seedKeyedRG(t, st, "sc-tenant-a", "tenant-a/volume-key")
	seedKeyedRG(t, st, "plain", "")

	base, stop := startServerWithStore(t, st)
	defer stop()

	for name, tc := range map[string]struct {
		rd   map[string]any
		want *apiv1.TenantKeyRef
	}{
		"from the group": {map[string]any{"name": "pvc-a", "resource_group_name": "sc-tenant-a"}, tenantAKey()},
		"its own property": {map[string]any{
			"name": "pvc-b", "resource_group_name": "plain",
			"props": map[string]string{tenantkey.PropKey: "tenant-a/volume-key"},
		}, tenantAKey()},
		"none": {map[string]any{"name": "pvc-c", "resource_group_name": "plain"}, nil},
	} {
		status, rcs := postRD(t, base, tc.rd)
		if status != http.StatusCreated {
			t.Fatalf("%s: create %d %+v", name, status, rcs)
		}

		if got := keyOf(t, st, tc.rd["name"].(string)); !got.Equal(tc.want) {
			t.Errorf("%s: key %v, want %v", name, got, tc.want)
		}
	}
}

// A property that names no Secret is refused before the definition exists.
func TestRDCreateRefusesABadTenantKeyProperty(t *testing.T) {
	t.Parallel()

	st := store.NewInMemory()
	seedKeyedRG(t, st, "plain", "")

	base, stop := startServerWithStore(t, st)
	defer stop()

	status, rcs := postRD(t, base, map[string]any{
		"name": "pvc-bad", "resource_group_name": "plain", "props": map[string]string{tenantkey.PropKey: "no-namespace"},
	})
	if status != http.StatusBadRequest || len(rcs) == 0 || rcs[0].RetCode != apiCallRcError|apiCallRcFailInvldProp {
		t.Fatalf("got %d %+v, want 400 FAIL_INVLD_PROP", status, rcs)
	}

	if _, err := st.ResourceDefinitions().Get(t.Context(), "pvc-bad"); err == nil {
		t.Error("the refused definition was created")
	}
}

func TestSpawnTakesTheTenantKeyOfItsGroup(t *testing.T) {
	t.Parallel()

	st := store.NewInMemory()
	seedKeyedRG(t, st, "sc-tenant-a", "tenant-a/volume-key")

	base, stop := startServerWithStore(t, st)
	defer stop()

	body, _ := json.Marshal(map[string]any{
		"resource_definition_name": "pvc-s", "volume_sizes": []int64{1048576}, "definitions_only": true,
	})

	resp := httpPost(t, base+"/v1/resource-groups/sc-tenant-a/spawn", body)
	_ = resp.Body.Close()

	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("spawn: %d", resp.StatusCode)
	}

	if got := keyOf(t, st, "pvc-s"); !got.Equal(tenantAKey()) {
		t.Errorf("key %v, want %v", got, tenantAKey())
	}
}

// seedKeyedCloneSource is seedDeployedCloneSource under the tenant key.
func seedKeyedCloneSource(t *testing.T, st store.Store, name string) {
	t.Helper()

	seedDeployedCloneSource(t, st, name)

	rd, err := st.ResourceDefinitions().Get(t.Context(), name)
	if err != nil {
		t.Fatalf("get: %v", err)
	}

	if err := st.ResourceDefinitions().Delete(t.Context(), name); err != nil {
		t.Fatalf("delete: %v", err)
	}

	rd.EncryptionKey = tenantAKey()

	if err := st.ResourceDefinitions().Create(t.Context(), &rd); err != nil {
		t.Fatalf("recreate: %v", err)
	}
}

// A clone stays under its source's key; one whose group names another key
// is refused before anything is written.
func TestCloneStaysUnderTheSourcesTenantKey(t *testing.T) {
	t.Parallel()

	st := store.NewInMemory()
	seedKeyedCloneSource(t, st, "src-k")
	seedKeyedRG(t, st, "sc-tenant-b", "tenant-b/volume-key")

	base, stop := startServerWithStore(t, st)
	defer stop()

	resp := postClone(t, base, "src-k", map[string]any{"name": "dst-k", "use_zfs_clone": true})
	_ = resp.Body.Close()

	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("clone: %d", resp.StatusCode)
	}

	if got := keyOf(t, st, "dst-k"); !got.Equal(tenantAKey()) {
		t.Errorf("clone key %v, want the source's %v", got, tenantAKey())
	}

	resp = postClone(t, base, "src-k", map[string]any{"name": "dst-b", "use_zfs_clone": true, "resource_group": "sc-tenant-b"})
	_ = resp.Body.Close()

	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("clone into another tenant's group: %d, want 409", resp.StatusCode)
	}

	if _, err := st.ResourceDefinitions().Get(t.Context(), "dst-b"); err == nil {
		t.Error("the refused clone was created")
	}
}

// Store-level: the choice and the refusals, whatever door calls it.
func TestStampTenantKey(t *testing.T) {
	t.Parallel()

	st := store.NewInMemory()
	seedKeyedRG(t, st, "sc-tenant-a", "tenant-a/volume-key")
	seedKeyedRG(t, st, "plain", "")

	tenantB := &apiv1.TenantKeyRef{Namespace: "tenant-b", Name: "volume-key"}

	for name, tc := range map[string]struct {
		group   string
		source  *store.TenantKeySource
		want    *apiv1.TenantKeyRef
		refused bool
	}{
		"group, no source":                {"sc-tenant-a", nil, tenantAKey(), false},
		"plain group, tenant source":      {"plain", &store.TenantKeySource{Key: tenantB}, tenantB, false},
		"same key":                        {"sc-tenant-a", &store.TenantKeySource{Key: tenantAKey()}, tenantAKey(), false},
		"another tenant's source":         {"sc-tenant-a", &store.TenantKeySource{Key: tenantB}, nil, true},
		"master key source, tenant group": {"sc-tenant-a", &store.TenantKeySource{}, nil, true},
		"plain group, master key source":  {"plain", &store.TenantKeySource{}, nil, false},
		"missing group":                   {"gone", nil, nil, false},
	} {
		rd := &apiv1.ResourceDefinition{Name: "x", ResourceGroupName: tc.group}

		err := store.StampTenantKey(t.Context(), st, rd, tc.source)

		switch {
		case tc.refused && !errors.Is(err, store.ErrTenantKeyConflict):
			t.Errorf("%s: %v, want ErrTenantKeyConflict", name, err)
		case !tc.refused && (err != nil || !rd.EncryptionKey.Equal(tc.want)):
			t.Errorf("%s: key %v, %v; want %v", name, rd.EncryptionKey, err, tc.want)
		}
	}
}
