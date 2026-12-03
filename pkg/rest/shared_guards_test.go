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
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/store"
)

// seedSharedDefinition seeds nodes n1..n3, a SHARED_LVM_THIN pool "san" of
// space san-a on n1 and n2, an LVM_THIN pool "thin" on every node, the
// definition pvc-s (STORAGE only) with replicas on n1 and n2 in "san",
// and the definition pvc-l with a replica on n1 in "thin".
func seedSharedDefinition(t *testing.T) store.Store {
	t.Helper()

	st := store.NewInMemory()
	ctx := t.Context()

	for _, n := range []string{"n1", "n2", "n3"} {
		props := map[string]string{}
		if n != "n3" {
			props[apiv1.SharedSpaceNodeProp("san-a")] = "true"
		}

		err := st.Nodes().Create(ctx, &apiv1.Node{Name: n, Type: apiv1.NodeTypeSatellite, Props: props})
		if err != nil {
			t.Fatalf("seed node: %v", err)
		}

		err = st.StoragePools().Create(ctx, &apiv1.StoragePool{
			StoragePoolName: "thin", NodeName: n, ProviderKind: apiv1.StoragePoolKindLVMThin,
			FreeCapacity: 1 << 30, TotalCapacity: 1 << 30, SupportsSnapshot: true,
		})
		if err != nil {
			t.Fatalf("seed thin: %v", err)
		}
	}

	for _, n := range []string{"n1", "n2"} {
		err := st.StoragePools().Create(ctx, &apiv1.StoragePool{
			StoragePoolName: "san", NodeName: n, ProviderKind: apiv1.StoragePoolKindSharedLVMThin,
			SharedSpaceID: "san-a", FreeCapacity: 1 << 30, TotalCapacity: 1 << 30,
		})
		if err != nil {
			t.Fatalf("seed san: %v", err)
		}
	}

	// A pool of space san-a on n3, which lacks the space's node property.
	err := st.StoragePools().Create(ctx, &apiv1.StoragePool{
		StoragePoolName: "san-out", NodeName: "n3", ProviderKind: apiv1.StoragePoolKindSharedLVMThin,
		SharedSpaceID: "san-a", FreeCapacity: 1 << 30, TotalCapacity: 1 << 30,
	})
	if err != nil {
		t.Fatalf("seed san-out: %v", err)
	}

	for rd, replicas := range map[string]map[string]string{
		"pvc-s": {"n1": "san", "n2": "san"},
		"pvc-l": {"n1": "thin"},
	} {
		err := st.ResourceDefinitions().Create(ctx, &apiv1.ResourceDefinition{
			Name: rd, LayerStack: []string{apiv1.LayerKindStorage},
		})
		if err != nil {
			t.Fatalf("seed rd: %v", err)
		}

		for node, pool := range replicas {
			err = st.Resources().Create(ctx, &apiv1.Resource{
				Name: rd, NodeName: node, Props: map[string]string{apiv1.KeyStorPoolName: pool},
			})
			if err != nil {
				t.Fatalf("seed replica: %v", err)
			}
		}
	}

	return st
}

func sharedCall(t *testing.T, method, url, body string) (int, string) {
	t.Helper()

	var resp *http.Response

	switch method {
	case http.MethodPut:
		resp = httpPut(t, url, []byte(body))
	default:
		resp = httpPost(t, url, []byte(body))
	}

	defer func() { _ = resp.Body.Close() }()

	return resp.StatusCode, readSharedBody(t, resp)
}

func replicaState(t *testing.T, st store.Store, rd string) map[string][]string {
	t.Helper()

	list, err := st.Resources().ListByDefinition(t.Context(), rd)
	if err != nil {
		t.Fatalf("list: %v", err)
	}

	out := map[string][]string{}
	for i := range list {
		out[list[i].NodeName] = slices.Clone(list[i].Flags)
	}

	return out
}

// docs/shared-lun.md 10.3 row 3: toggle-disk and migrate-disk are refused
// on a definition in a shared pool and into a shared pool, on every route,
// and change nothing.
func TestSharedToggleDiskRefused(t *testing.T) {
	routes := map[string]struct{ method, path, body string }{
		"bare toggle":          {http.MethodPut, "/v1/resource-definitions/pvc-s/resources/n1/toggle-disk", ""},
		"into diskless":        {http.MethodPut, "/v1/resource-definitions/pvc-s/resources/n1/toggle-disk/diskless", ""},
		"into diskful":         {http.MethodPut, "/v1/resource-definitions/pvc-s/resources/n1/toggle-disk/diskful/san", ""},
		"body into diskless":   {http.MethodPut, "/v1/resource-definitions/pvc-s/resources/n1/toggle-disk", `{"operation":"INTO_DRBD_DISKLESS"}`},
		"migrate-disk":         {http.MethodPut, "/v1/resource-definitions/pvc-s/resources/n3/migrate-disk/n1/thin", ""},
		"local into shared":    {http.MethodPut, "/v1/resource-definitions/pvc-l/resources/n2/toggle-disk/diskful/san", ""},
		"local migrate shared": {http.MethodPut, "/v1/resource-definitions/pvc-l/resources/n2/migrate-disk/n1/san", ""},
	}

	for name, route := range routes {
		t.Run(name, func(t *testing.T) {
			st := seedSharedDefinition(t)
			before := map[string]map[string][]string{"pvc-s": replicaState(t, st, "pvc-s"), "pvc-l": replicaState(t, st, "pvc-l")}

			base, stop := startServerWithStore(t, st)
			defer stop()

			code, body := sharedCall(t, route.method, base+route.path, route.body)
			if code != http.StatusBadRequest || !strings.Contains(body, "toggle-disk is refused on shared pools") {
				t.Fatalf("got %d %s; want 400 refusing toggle-disk on a shared pool", code, body)
			}

			for rd, state := range before {
				if got := replicaState(t, st, rd); !mapsEqualFlags(got, state) {
					t.Fatalf("%s changed: %v -> %v", rd, state, got)
				}
			}
		})
	}
}

func mapsEqualFlags(left, right map[string][]string) bool {
	if len(left) != len(right) {
		return false
	}

	for k, v := range left {
		other, ok := right[k]
		if !ok || !slices.Equal(v, other) {
			return false
		}
	}

	return true
}

// A toggle-disk on a local definition between local pools still works.
func TestSharedToggleDiskLeavesLocalAlone(t *testing.T) {
	st := seedSharedDefinition(t)

	base, stop := startServerWithStore(t, st)
	defer stop()

	code, body := sharedCall(t, http.MethodPut, base+"/v1/resource-definitions/pvc-l/resources/n1/toggle-disk/diskless", "")
	if code != http.StatusOK {
		t.Fatalf("local toggle-disk: %d %s", code, body)
	}
}

// docs/shared-lun.md 10.3: make-available, activate and deactivate on a
// definition in a shared pool are not served until the attach stage, and
// no DISKLESS replica is created.
func TestSharedAttachNotServed(t *testing.T) {
	routes := map[string]string{
		"make-available on a new node":   "/v1/resource-definitions/pvc-s/resources/n3/make-available",
		"make-available on a replica":    "/v1/resource-definitions/pvc-s/resources/n1/make-available",
		"activate":                       "/v1/resource-definitions/pvc-s/resources/n1/activate",
		"deactivate":                     "/v1/resource-definitions/pvc-s/resources/n1/deactivate",
		"make-available diskful request": "/v1/resource-definitions/pvc-s/resources/n3/make-available",
	}

	for name, path := range routes {
		t.Run(name, func(t *testing.T) {
			st := seedSharedDefinition(t)
			before := replicaState(t, st, "pvc-s")

			base, stop := startServerWithStore(t, st)
			defer stop()

			body := ""
			if strings.Contains(name, "diskful") {
				body = `{"diskful":true}`
			}

			code, got := sharedCall(t, http.MethodPost, base+path, body)
			if code != http.StatusBadRequest || !strings.Contains(got, "not served yet") {
				t.Fatalf("got %d %s; want 400 not served yet", code, got)
			}

			if after := replicaState(t, st, "pvc-s"); !mapsEqualFlags(after, before) {
				t.Fatalf("replicas changed: %v -> %v", before, after)
			}
		})
	}
}

// docs/shared-lun.md 10.3 / D16: a snapshot, a multi-snapshot or a clone
// of a definition in a shared pool is refused, even when the replicas are
// inactive and the pool's stored SupportsSnapshot says true.
func TestSharedSnapshotRefused(t *testing.T) {
	st := seedSharedDefinition(t)

	pool, err := st.StoragePools().Get(t.Context(), "n1", "san")
	if err != nil {
		t.Fatalf("get: %v", err)
	}

	pool.SupportsSnapshot = true

	err = st.StoragePools().Update(t.Context(), &pool)
	if err != nil {
		t.Fatalf("update: %v", err)
	}

	srv := &Server{Store: st}

	rec := httptest.NewRecorder()
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", nil)

	if srv.refuseSnapshotOnNonSnapshotPool(rec, req, "pvc-s", nil) {
		t.Fatal("snapshot of a definition in a shared pool was let through")
	}

	if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "shared pools have no snapshots") {
		t.Fatalf("got %d %s", rec.Code, rec.Body.String())
	}

	rc := srv.createOneFromMulti(t.Context(), &multiSnapshotCreateEntry{ResourceName: "pvc-s", Name: "s1"}, "g", 1)
	if rc.RetCode&apiCallRcError == 0 || !strings.Contains(rc.Message, "shared pools have no snapshots") {
		t.Fatalf("multi-snapshot entry: %+v", rc)
	}

	src, err := st.ResourceDefinitions().Get(t.Context(), "pvc-s")
	if err != nil {
		t.Fatalf("get rd: %v", err)
	}

	rec = httptest.NewRecorder()
	if srv.clonePoolsSupportSnapshots(t.Context(), rec, &src, &apiv1.Snapshot{}, "pvc-c") {
		t.Fatal("clone of a definition in a shared pool was let through")
	}

	if !strings.Contains(rec.Body.String(), "shared pools have no snapshots") {
		t.Fatalf("clone refusal: %d %s", rec.Code, rec.Body.String())
	}

	if !srv.refuseSnapshotOnNonSnapshotPool(httptest.NewRecorder(), req, "pvc-l", nil) {
		t.Fatal("a local thin definition was refused")
	}
}

// docs/shared-lun.md 6.5: a replica in a shared pool takes no DRBD, LUKS
// or DISKLESS flag, and a definition does not mix a shared space with
// local pools.
func TestSharedReplicaCreateRefusals(t *testing.T) {
	cases := map[string]struct {
		rd, stack, body, want string
	}{
		"DRBD over a shared pool": {
			"pvc-new", "DRBD,STORAGE", `{"resource":{"node_name":"n1","props":{"StorPoolName":"san"}}}`,
			"STORAGE only",
		},
		"LUKS over a shared pool": {
			"pvc-new", "LUKS,STORAGE", `{"resource":{"node_name":"n1","props":{"StorPoolName":"san"}}}`,
			"STORAGE only",
		},
		"diskless replica of a shared definition": {
			"pvc-s", "", `{"resource":{"node_name":"n3","flags":["DISKLESS"]}}`,
			"no diskless replicas",
		},
		"local replica of a shared definition": {
			"pvc-s", "", `{"resource":{"node_name":"n3","props":{"StorPoolName":"thin"}}}`,
			"one shared space and kind",
		},
		"shared replica on a node outside the space": {
			"pvc-new", "STORAGE", `{"resource":{"node_name":"n3","props":{"StorPoolName":"san-out"}}}`,
			"does not belong to the shared space",
		},
		"shared replica of a local definition": {
			"pvc-l", "", `{"resource":{"node_name":"n2","props":{"StorPoolName":"san"}}}`,
			"one shared space and kind",
		},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			st := seedSharedDefinition(t)

			if tc.stack != "" {
				err := st.ResourceDefinitions().Create(t.Context(), &apiv1.ResourceDefinition{
					Name: tc.rd, LayerStack: strings.Split(tc.stack, ","),
				})
				if err != nil {
					t.Fatalf("seed rd: %v", err)
				}
			}

			before := replicaState(t, st, tc.rd)

			base, stop := startServerWithStore(t, st)
			defer stop()

			code, body := sharedCall(t, http.MethodPost, base+"/v1/resource-definitions/"+tc.rd+"/resources", tc.body)
			if code != http.StatusBadRequest || !strings.Contains(body, tc.want) {
				t.Fatalf("got %d %s; want 400 naming %q", code, body, tc.want)
			}

			if after := replicaState(t, st, tc.rd); !mapsEqualFlags(after, before) {
				t.Fatalf("replicas changed: %v -> %v", before, after)
			}
		})
	}
}

// docs/shared-lun.md 10.2: place_count > 1 without DRBD is refused on
// local pools and allowed into shared pools, where the replicas share
// one copy; DRBD into shared pools and shared pools named beside local
// ones are refused.
func TestSharedAutoplaceGate(t *testing.T) {
	cases := map[string]struct {
		stack  []string
		filter apiv1.AutoSelectFilter
		allow  bool
		want   string
	}{
		"local pools without DRBD": {
			[]string{apiv1.LayerKindStorage}, apiv1.AutoSelectFilter{PlaceCount: 2, StoragePool: "thin"}, false, "no replication layer",
		},
		"shared pool without DRBD": {
			[]string{apiv1.LayerKindStorage}, apiv1.AutoSelectFilter{PlaceCount: 2, StoragePool: "san"}, true, "",
		},
		"shared kind by provider list": {
			[]string{apiv1.LayerKindStorage},
			apiv1.AutoSelectFilter{PlaceCount: 2, ProviderList: []string{apiv1.StoragePoolKindSharedLVMThin}},
			true, "",
		},
		"shared pool with DRBD": {
			[]string{apiv1.LayerKindDRBD, apiv1.LayerKindStorage},
			apiv1.AutoSelectFilter{PlaceCount: 1, StoragePool: "san"},
			false, "STORAGE only",
		},
		"shared pool with the default stack": {
			nil, apiv1.AutoSelectFilter{PlaceCount: 2, StoragePool: "san"}, true, "",
		},
		"shared and local pools named": {
			[]string{apiv1.LayerKindStorage},
			apiv1.AutoSelectFilter{PlaceCount: 2, StoragePoolList: []string{"san", "thin"}},
			false, "one shared space and kind",
		},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			st := seedSharedDefinition(t)
			srv := &Server{Store: st}
			rd := apiv1.ResourceDefinition{Name: "pvc-new", LayerStack: tc.stack}
			rec := httptest.NewRecorder()

			err := st.ResourceDefinitions().Create(t.Context(), &rd)
			if err != nil {
				t.Fatalf("seed rd: %v", err)
			}

			got := srv.refuseAutoplaceMultiPlaceWithoutReplication(t.Context(), rec, &rd, &tc.filter)
			if got != tc.allow {
				t.Fatalf("allowed %v, want %v: %d %s", got, tc.allow, rec.Code, rec.Body.String())
			}

			if !tc.allow && (rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), tc.want)) {
				t.Fatalf("got %d %s; want 400 naming %q", rec.Code, rec.Body.String(), tc.want)
			}

			// A definition without a stack placed in a shared pool gets
			// STORAGE, not the DRBD default (docs/shared-lun.md 6.5).
			if tc.allow && tc.stack == nil {
				stored, getErr := st.ResourceDefinitions().Get(t.Context(), "pvc-new")
				if getErr != nil || !slices.Equal(stored.LayerStack, []string{apiv1.LayerKindStorage}) {
					t.Fatalf("stored stack %v (%v); want [STORAGE]", stored.LayerStack, getErr)
				}
			}
		})
	}
}

// docs/shared-lun.md 4.3: `ps cdp` makes a shared pool only as the door
// that initialises one LUN: lvm or lvmthin, one device, a volume group.
func TestSharedDevicePoolRefused(t *testing.T) {
	cases := map[string]string{
		"shared space, no VG": `{"provider_kind":"LVM_THIN","device_paths":["/dev/sdb"],"with_storage_pool":{"name":"san","shared_space":"san-a"}}`,
		"shared space, two devices": `{"provider_kind":"LVM","pool_name":"san_a","device_paths":["/dev/sdb","/dev/sdc"],` +
			`"with_storage_pool":{"name":"san","shared_space":"san-a"}}`,
		"shared space, ZFS": `{"provider_kind":"ZFS","pool_name":"san_a","device_paths":["/dev/sdb"],` +
			`"with_storage_pool":{"name":"san","shared_space":"san-a"}}`,
		"external locking": `{"provider_kind":"LVM","device_paths":["/dev/sdb"],` +
			`"with_storage_pool":{"name":"san","external_locking":true}}`,
		"shared kind": `{"provider_kind":"SHARED_LVM","device_paths":["/dev/sdb"],"with_storage_pool":{"name":"san"}}`,
	}

	for name, body := range cases {
		t.Run(name, func(t *testing.T) {
			st := seedSharedDefinition(t)

			base, stop := startServerWithStore(t, st)
			defer stop()

			code, got := sharedCall(t, http.MethodPost, base+"/v1/physical-storage/n3", body)
			refused := strings.Contains(got, "a shared pool is created by") || strings.Contains(got, "external_locking is not supported")
			if code != http.StatusBadRequest || !refused {
				t.Fatalf("got %d %s; want 400", code, got)
			}
		})
	}
}

// docs/shared-lun.md 6.5: a definition with no layer list whose first
// replica lands in a shared pool gets STORAGE, not the DRBD default.
func TestSharedReplicaCreateDefaultsToStorage(t *testing.T) {
	st := seedSharedDefinition(t)

	err := st.ResourceDefinitions().Create(t.Context(), &apiv1.ResourceDefinition{Name: "pvc-new"})
	if err != nil {
		t.Fatalf("seed rd: %v", err)
	}

	base, stop := startServerWithStore(t, st)
	defer stop()

	code, body := sharedCall(t, http.MethodPost, base+"/v1/resource-definitions/pvc-new/resources",
		`{"resource":{"node_name":"n1","props":{"StorPoolName":"san"}}}`)
	if code >= http.StatusMultipleChoices {
		t.Fatalf("create: %d %s", code, body)
	}

	rd, err := st.ResourceDefinitions().Get(t.Context(), "pvc-new")
	if err != nil || !slices.Equal(rd.LayerStack, []string{apiv1.LayerKindStorage}) {
		t.Fatalf("stack %v (%v); want [STORAGE]", rd.LayerStack, err)
	}
}

// A placement no shared space can hold is a 409, not a 500.
func TestSharedAutoplaceNoSpaceFitsIsConflict(t *testing.T) {
	st := seedSharedDefinition(t)

	err := st.ResourceDefinitions().Create(t.Context(), &apiv1.ResourceDefinition{
		Name: "pvc-new", LayerStack: []string{apiv1.LayerKindStorage},
	})
	if err != nil {
		t.Fatalf("seed rd: %v", err)
	}

	srv := &Server{Store: st}
	rec := httptest.NewRecorder()
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", nil)

	_, ok := srv.runPlaceAndReport(rec, req, "pvc-new", &apiv1.AutoSelectFilter{PlaceCount: 3, StoragePool: "san"}, "")
	if ok || rec.Code != http.StatusConflict || !strings.Contains(rec.Body.String(), "no shared space has enough nodes") {
		t.Fatalf("got ok=%v %d %s; want 409", ok, rec.Code, rec.Body.String())
	}
}
