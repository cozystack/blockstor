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
	"strings"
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

// The property is a reference, not key material: REST must serve it as
// written, or linstor-csi refuses the group it made (B1 below).
func TestTenantKeyPropertyIsNotRedacted(t *testing.T) {
	t.Parallel()

	if isSensitivePropKey(tenantkey.PropKey) {
		t.Fatalf("%s matches the redaction deny list", tenantkey.PropKey)
	}
}

// getRGProps reads a group back the way linstor-csi does before it reuses
// the group for another volume.
func getRGProps(t *testing.T, base, name string) map[string]string {
	t.Helper()

	resp := httpGet(t, base+"/v1/resource-groups/"+name)
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("get RG %s: %d", name, resp.StatusCode)
	}

	var rg apiv1.ResourceGroup
	if err := json.NewDecoder(resp.Body).Decode(&rg); err != nil {
		t.Fatalf("decode RG %s: %v", name, err)
	}

	return rg.Props
}

// csiEnsureRG is what linstor-csi v1.13.2 does on every CreateVolume for a
// StorageClass (pkg/client/linstor.go, pkg/volume/parameter.go): read the
// class's group, refuse when a property it wants is already set to another
// value, then set the properties. It fails with "cannot change existing
// property value" when a value it wrote reads back as something else.
func csiEnsureRG(t *testing.T, base, name string, want map[string]string) {
	t.Helper()

	existing := getRGProps(t, base, name)
	for key, value := range want {
		if got, ok := existing[key]; ok && got != value {
			t.Fatalf("cannot change existing property value: existing = %s, expected = %s (%s)", got, value, key)
		}
	}

	body, _ := json.Marshal(map[string]any{"override_props": want})

	resp := httpPut(t, base+"/v1/resource-groups/"+name, body)
	_ = resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("modify RG %s: %d", name, resp.StatusCode)
	}
}

func spawnDefinition(t *testing.T, base, group, name string) int {
	t.Helper()

	body, _ := json.Marshal(map[string]any{
		"resource_definition_name": name, "volume_sizes": []int64{1048576}, "definitions_only": true,
	})

	resp := httpPost(t, base+"/v1/resource-groups/"+group+"/spawn", body)
	_ = resp.Body.Close()

	return resp.StatusCode
}

// Regression for the stand defect: a StorageClass with a tenant key made
// its first volume, and every later CreateVolume on it (restores too)
// failed because the property read back as `<redacted>`.
func TestCSICreatesSeveralVolumesOnOneTenantKeyClass(t *testing.T) {
	t.Parallel()

	st := store.NewInMemory()

	base, stop := startServerWithStore(t, st)
	defer stop()

	body, _ := json.Marshal(map[string]any{"name": "sc-tenant-a"})

	resp := httpPost(t, base+"/v1/resource-groups", body)
	_ = resp.Body.Close()

	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("create RG: %d", resp.StatusCode)
	}

	want := map[string]string{tenantkey.PropKey: "tenant-a/volume-key", "Aux/csi-class": "tenant-a"}

	for _, pvc := range []string{"pvc-1", "pvc-2", "pvc-3"} {
		csiEnsureRG(t, base, "sc-tenant-a", want)

		if got := getRGProps(t, base, "sc-tenant-a"); got[tenantkey.PropKey] != want[tenantkey.PropKey] {
			t.Fatalf("%s: read back %q, wrote %q", pvc, got[tenantkey.PropKey], want[tenantkey.PropKey])
		}

		if status := spawnDefinition(t, base, "sc-tenant-a", pvc); status != http.StatusCreated {
			t.Fatalf("%s: spawn %d", pvc, status)
		}

		if got := keyOf(t, st, pvc); !got.Equal(tenantAKey()) {
			t.Errorf("%s: key %v, want %v", pvc, got, tenantAKey())
		}
	}
}

// The name the property had before any release is refused, on the
// definition and on its group, instead of being ignored: ignoring it would
// put a volume the tenant meant to own under the cluster master key.
func TestRetiredTenantKeyPropertyIsRefused(t *testing.T) {
	t.Parallel()

	st := store.NewInMemory()

	if err := st.ResourceGroups().Create(t.Context(), &apiv1.ResourceGroup{
		Name: "sc-old", Props: map[string]string{tenantkey.RetiredPropKey: "tenant-a/volume-key"},
	}); err != nil {
		t.Fatalf("seed RG: %v", err)
	}

	seedKeyedRG(t, st, "plain", "")

	base, stop := startServerWithStore(t, st)
	defer stop()

	if status := spawnDefinition(t, base, "sc-old", "pvc-old"); status != http.StatusBadRequest {
		t.Errorf("spawn under a group with the retired property: %d, want 400", status)
	}

	status, rcs := postRD(t, base, map[string]any{
		"name": "pvc-own", "resource_group_name": "plain",
		"props": map[string]string{tenantkey.RetiredPropKey: "tenant-a/volume-key"},
	})
	if status != http.StatusBadRequest || len(rcs) == 0 || rcs[0].RetCode != apiCallRcError|apiCallRcFailInvldProp {
		t.Errorf("rd create with the retired property: %d %+v, want 400 FAIL_INVLD_PROP", status, rcs)
	}

	for _, name := range []string{"pvc-old", "pvc-own"} {
		if _, err := st.ResourceDefinitions().Get(t.Context(), name); err == nil {
			t.Errorf("refused definition %s was created", name)
		}
	}
}

// seedKeyedSnapshot is a snapshot of a definition under the tenant key.
func seedKeyedSnapshot(t *testing.T, st store.Store) {
	t.Helper()

	ctx := t.Context()

	if err := st.ResourceDefinitions().Create(ctx, &apiv1.ResourceDefinition{
		Name: "src-k", EncryptionKey: tenantAKey(),
	}); err != nil {
		t.Fatalf("seed the source: %v", err)
	}

	if err := st.Snapshots().Create(ctx, &apiv1.Snapshot{
		Name: "snap-k", ResourceName: "src-k", Nodes: []string{"n1"}, EncryptionKey: tenantAKey(),
		VolumeDefinitions: []apiv1.SnapshotVolumeDef{{VolumeNumber: 0, SizeKib: 64 * 1024}},
	}); err != nil {
		t.Fatalf("seed the snapshot: %v", err)
	}
}

// Both restore doors refuse a target under another key before anything is
// written. linstor-csi calls snapshot-restore-volume-definition first, so a
// 409 that only snapshot-restore-resource gives comes after volumes were
// already hydrated into the target.
func TestRestoreDoorsRefuseAnotherKeyBeforeWriting(t *testing.T) {
	t.Parallel()

	st := store.NewInMemory()
	ctx := t.Context()
	seedKeyedSnapshot(t, st)
	seedKeyedRG(t, st, "sc-tenant-b", "tenant-b/volume-key")

	for name, key := range map[string]*apiv1.TenantKeyRef{
		"dst-master": nil,
		"dst-b":      {Namespace: "tenant-b", Name: "volume-key"},
		"dst-a":      tenantAKey(),
	} {
		if err := st.ResourceDefinitions().Create(ctx, &apiv1.ResourceDefinition{Name: name, EncryptionKey: key}); err != nil {
			t.Fatalf("seed %s: %v", name, err)
		}
	}

	base, stop := startServerWithStore(t, st)
	defer stop()

	vdRestore := func(target string) int {
		body, _ := json.Marshal(map[string]string{"to_resource": target})

		resp := httpPost(t, base+"/v1/resource-definitions/src-k/snapshot-restore-volume-definition/snap-k", body)
		_ = resp.Body.Close()

		return resp.StatusCode
	}

	for _, target := range []string{"dst-master", "dst-b"} {
		if status := vdRestore(target); status != http.StatusConflict {
			t.Errorf("volume-definition restore into %s: %d, want 409", target, status)
		}

		vds, err := st.VolumeDefinitions().List(ctx, target)
		if err != nil {
			t.Fatalf("list %s volumes: %v", target, err)
		}

		if len(vds) != 0 {
			t.Errorf("refused volume-definition restore wrote %d volume(s) into %s", len(vds), target)
		}
	}

	if status := vdRestore("dst-a"); status != http.StatusOK {
		t.Errorf("volume-definition restore under the same key: %d, want 200", status)
	}

	rscRestore := func(target string) int {
		body, _ := json.Marshal(map[string]any{"to_resource": target, "snapshot_name": "snap-k"})

		resp := httpPost(t, base+"/v1/resource-definitions/src-k/snapshot-restore-resource", body)
		_ = resp.Body.Close()

		return resp.StatusCode
	}

	for _, target := range []string{"dst-master", "dst-b"} {
		if status := rscRestore(target); status != http.StatusConflict {
			t.Errorf("resource restore into %s: %d, want 409", target, status)
		}
	}

	for _, target := range []string{"dst-master", "dst-b"} {
		vds, err := st.VolumeDefinitions().List(ctx, target)
		if err != nil {
			t.Fatalf("list %s volumes: %v", target, err)
		}

		if len(vds) != 0 {
			t.Errorf("refused resource restore wrote %d volume(s) into %s", len(vds), target)
		}
	}
}

// A StorageClass still naming its key with the retired property: linstor-csi
// creates the group, then sets the class's properties on it before every
// CreateVolume. Each attempt gets the same refusal naming the new property,
// and the property never lands on the group, where REST would serve it
// redacted and linstor-csi would fail on "cannot change existing property
// value" from the second attempt on.
func TestCSIGetsTheSameRefusalForTheRetiredPropertyOnEveryAttempt(t *testing.T) {
	t.Parallel()

	st := store.NewInMemory()

	base, stop := startServerWithStore(t, st)
	defer stop()

	body, _ := json.Marshal(map[string]any{"name": "sc-old"})

	resp := httpPost(t, base+"/v1/resource-groups", body)
	_ = resp.Body.Close()

	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("create RG: %d", resp.StatusCode)
	}

	for attempt := range 3 {
		if got := getRGProps(t, base, "sc-old"); got[tenantkey.RetiredPropKey] != "" {
			t.Fatalf("attempt %d: the retired property landed on the group: %v", attempt, got)
		}

		body, _ := json.Marshal(map[string]any{"override_props": map[string]string{tenantkey.RetiredPropKey: "tenant-a/volume-key"}})

		resp := httpPut(t, base+"/v1/resource-groups/sc-old", body)

		var rcs []apiv1.APICallRc
		_ = json.NewDecoder(resp.Body).Decode(&rcs)
		_ = resp.Body.Close()

		if resp.StatusCode != http.StatusBadRequest || len(rcs) == 0 || rcs[0].RetCode != apiCallRcError|apiCallRcFailInvldProp ||
			!strings.Contains(rcs[0].Correc, tenantkey.PropKey) {
			t.Fatalf("attempt %d: %d %+v, want 400 FAIL_INVLD_PROP naming %s", attempt, resp.StatusCode, rcs, tenantkey.PropKey)
		}
	}

	if status := spawnDefinition(t, base, "sc-old", "pvc-old"); status != http.StatusCreated {
		t.Errorf("a spawn on the group without the property: %d", status)
	}

	if got := keyOf(t, st, "pvc-old"); got != nil {
		t.Errorf("key %v; the group names none", got)
	}

	// The same on the group's create body and on a definition's modify.
	body, _ = json.Marshal(map[string]any{"name": "sc-old-2", "props": map[string]string{tenantkey.RetiredPropKey: "tenant-a/volume-key"}})

	resp = httpPost(t, base+"/v1/resource-groups", body)
	_ = resp.Body.Close()

	if resp.StatusCode != http.StatusBadRequest {
		t.Errorf("create RG with the retired property: %d, want 400", resp.StatusCode)
	}

	body, _ = json.Marshal(map[string]any{"override_props": map[string]string{tenantkey.RetiredPropKey: "tenant-a/volume-key"}})

	resp = httpPut(t, base+"/v1/resource-definitions/pvc-old", body)
	_ = resp.Body.Close()

	if resp.StatusCode != http.StatusBadRequest {
		t.Errorf("modify RD with the retired property: %d, want 400", resp.StatusCode)
	}
}
