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
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/store"
)

// seedSharedDefinition seeds nodes n1..n3, a SHARED_LVM pool "san" of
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
			StoragePoolName: "san", NodeName: n, ProviderKind: apiv1.StoragePoolKindSharedLVM,
			SharedSpaceID: "san-a", FreeCapacity: 1 << 30, TotalCapacity: 1 << 30,
		})
		if err != nil {
			t.Fatalf("seed san: %v", err)
		}
	}

	// A pool of space san-a on n3, which lacks the space's node property.
	err := st.StoragePools().Create(ctx, &apiv1.StoragePool{
		StoragePoolName: "san-out", NodeName: "n3", ProviderKind: apiv1.StoragePoolKindSharedLVM,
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

	_, rc := srv.prepareOneFromMulti(t.Context(), &multiSnapshotCreateEntry{ResourceName: "pvc-s", Name: "s1"}, "g", 1, nil)
	if rc == nil || rc.RetCode&apiCallRcError == 0 || !strings.Contains(rc.Message, "shared pools have no snapshots") {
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

// S10, review r1 M11: a replica of a restored definition, whose shared
// volume exists before any replica, is refused in a pool of another
// space or format, or in a local pool, and accepted in its own.
func TestSharedReplicaOfARestoredDefinition(t *testing.T) {
	for name, tc := range map[string]struct {
		space  string
		format crdv1alpha1.SharedVolumeFormat
		body   string
		want   int
	}{
		"its pool":       {"san-a", crdv1alpha1.SharedVolumeFormatRaw, `{"resource":{"node_name":"n1","props":{"StorPoolName":"san"}}}`, http.StatusCreated},
		"another space":  {"san-b", crdv1alpha1.SharedVolumeFormatRaw, `{"resource":{"node_name":"n1","props":{"StorPoolName":"san"}}}`, http.StatusBadRequest},
		"another format": {"san-a", crdv1alpha1.SharedVolumeFormatQcow2, `{"resource":{"node_name":"n1","props":{"StorPoolName":"san"}}}`, http.StatusBadRequest},
		"a local pool":   {"san-a", crdv1alpha1.SharedVolumeFormatRaw, `{"resource":{"node_name":"n1","props":{"StorPoolName":"thin"}}}`, http.StatusBadRequest},
	} {
		t.Run(name, func(t *testing.T) {
			st := seedSharedDefinition(t)
			ctx := t.Context()

			err := st.ResourceDefinitions().Create(ctx, &apiv1.ResourceDefinition{Name: "pvc-r", LayerStack: []string{apiv1.LayerKindStorage}})
			if err != nil {
				t.Fatal(err)
			}

			shared, _ := st.(store.SharedStore)

			err = shared.SharedVolumes().Create(ctx, &crdv1alpha1.SharedVolume{
				ObjectMeta: metav1.ObjectMeta{Name: store.SharedVolumeName("pvc-r", 0)},
				Spec: crdv1alpha1.SharedVolumeSpec{
					SharedSpaceID: tc.space, ResourceDefinition: "pvc-r", Format: tc.format, VirtualSizeKib: 1 << 20,
				},
			})
			if err != nil {
				t.Fatal(err)
			}

			base, stop := startServerWithStore(t, st)
			defer stop()

			code, body := sharedCall(t, http.MethodPost, base+"/v1/resource-definitions/pvc-r/resources", tc.body)
			if code != tc.want || (tc.want != http.StatusCreated && !strings.Contains(body, "one shared space and kind")) {
				t.Fatalf("got %d %s; want %d", code, body, tc.want)
			}

			// S10, review r2 M11: the refusal is FAIL_INVLD_STOR_POOL_NAME.
			if tc.want != http.StatusCreated {
				wantPoolRefusal(t, body)
			}

			// Another definition does not answer for pvc-r's volume.
			err = st.ResourceDefinitions().Create(ctx, &apiv1.ResourceDefinition{Name: "pvc-o", LayerStack: []string{apiv1.LayerKindStorage}})
			if err != nil {
				t.Fatal(err)
			}

			code, body = sharedCall(t, http.MethodPost, base+"/v1/resource-definitions/pvc-o/resources",
				`{"resource":{"node_name":"n1","props":{"StorPoolName":"san"}}}`)
			if code != http.StatusCreated {
				t.Fatalf("another definition: %d %s", code, body)
			}
		})
	}
}

// wantPoolRefusal fails unless body is one FAIL_INVLD_STOR_POOL_NAME
// error.
func wantPoolRefusal(t *testing.T, body string) {
	t.Helper()

	var rcs []apiv1.APICallRc
	if err := json.Unmarshal([]byte(body), &rcs); err != nil || len(rcs) != 1 ||
		rcs[0].RetCode != apiCallRcError|apiCallRcFailInvldStorPoolName {
		t.Fatalf("not FAIL_INVLD_STOR_POOL_NAME: %s (%v)", body, err)
	}
}

// S10, review r2 M11: an autoplace of a restored definition, whose
// shared volume stands before any replica, is refused with
// FAIL_INVLD_STOR_POOL_NAME unless its filter reaches a pool of the
// volume's space and format.
func TestSharedAutoplaceOfARestoredDefinition(t *testing.T) {
	t.Parallel()

	raw, qcow2 := crdv1alpha1.SharedVolumeFormatRaw, crdv1alpha1.SharedVolumeFormatQcow2

	for name, tc := range map[string]struct {
		space  string
		format crdv1alpha1.SharedVolumeFormat
		filter apiv1.AutoSelectFilter
		allow  bool
	}{
		"its pool":             {"san-a", raw, apiv1.AutoSelectFilter{PlaceCount: 2, StoragePool: "san"}, true},
		"its pool by kind":     {"san-a", raw, apiv1.AutoSelectFilter{PlaceCount: 2, ProviderList: []string{apiv1.StoragePoolKindSharedLVM}}, true},
		"another space":        {"san-b", raw, apiv1.AutoSelectFilter{PlaceCount: 2, StoragePool: "san"}, false},
		"another format":       {"san-a", qcow2, apiv1.AutoSelectFilter{PlaceCount: 2, StoragePool: "san"}, false},
		"a local pool":         {"san-a", raw, apiv1.AutoSelectFilter{PlaceCount: 1, StoragePool: "thin"}, false},
		"no pool named at all": {"san-a", raw, apiv1.AutoSelectFilter{PlaceCount: 1}, false},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			st := seedSharedDefinition(t)
			rd := apiv1.ResourceDefinition{Name: "pvc-r", LayerStack: []string{apiv1.LayerKindStorage}}

			if err := st.ResourceDefinitions().Create(t.Context(), &rd); err != nil {
				t.Fatal(err)
			}

			shared, _ := st.(store.SharedStore)

			err := shared.SharedVolumes().Create(t.Context(), &crdv1alpha1.SharedVolume{
				ObjectMeta: metav1.ObjectMeta{Name: store.SharedVolumeName("pvc-r", 0)},
				Spec: crdv1alpha1.SharedVolumeSpec{
					SharedSpaceID: tc.space, ResourceDefinition: "pvc-r", Format: tc.format, VirtualSizeKib: 1 << 20,
				},
			})
			if err != nil {
				t.Fatal(err)
			}

			rec := httptest.NewRecorder()

			got := (&Server{Store: st}).refuseAutoplaceMultiPlaceWithoutReplication(t.Context(), rec, &rd, &tc.filter)
			if got != tc.allow {
				t.Fatalf("allowed %v, want %v: %d %s", got, tc.allow, rec.Code, rec.Body.String())
			}

			if !tc.allow {
				if rec.Code != http.StatusBadRequest {
					t.Fatalf("got %d %s", rec.Code, rec.Body.String())
				}

				wantPoolRefusal(t, rec.Body.String())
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
			apiv1.AutoSelectFilter{PlaceCount: 2, ProviderList: []string{apiv1.StoragePoolKindSharedLVM}},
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

// docs/shared-lun.md 4.3, D55: `ps cdp` never makes a shared pool, not even
// lvm on one device with a volume group, which was once the door that
// initialised the LUN: the answer says how to make the volume group and
// register the pool instead, and nothing is created or stamped.
func TestSharedDevicePoolRefused(t *testing.T) {
	cases := map[string]string{
		"shared space, lvm, one device": `{"provider_kind":"LVM","pool_name":"san_a","device_paths":["/dev/sdb"],` +
			`"with_storage_pool":{"name":"san","shared_space":"san-a"}}`,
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
			refused := strings.Contains(got, "storage-pool create --shared-space") && strings.Contains(got, "vgcreate --setautoactivation n") ||
				strings.Contains(got, "external_locking is not supported")
			if code != http.StatusBadRequest || !refused {
				t.Fatalf("got %d %s; want 400 with the commands to use", code, got)
			}

			spaces, _ := st.(store.SharedStore).SharedSpaces().List(t.Context())
			if len(spaces) != 0 {
				t.Fatalf("spaces %+v: the refusal created one", spaces)
			}

			devs, _ := st.PhysicalDevices().ListForNode(t.Context(), "n3")
			for i := range devs {
				if devs[i].AttachTo != nil {
					t.Fatalf("device %s stamped: %+v", devs[i].Name, devs[i].AttachTo)
				}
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
