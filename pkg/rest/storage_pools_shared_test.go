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
	"io"
	"net/http"
	"strings"
	"testing"

	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/store"
)

func readSharedBody(t *testing.T, resp *http.Response) string {
	t.Helper()

	defer func() { _ = resp.Body.Close() }()

	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}

	return string(raw)
}

// A pool of a shared kind is created with its space and reads on the wire
// as LVM with shared_space and free_space_mgr_name set to the id, while
// the store keeps the real kind (docs/shared-lun.md 4.2).
func TestSPCreateSharedKindWireMapping(t *testing.T) {
	st := doorStore(t)

	base, stop := startServerWithStore(t, st)
	defer stop()

	resp := httpPost(t, base+"/v1/nodes/node-a/storage-pools", []byte(
		`{"storage_pool_name":"san","provider_kind":"SHARED_LVM","shared_space":"san-a","props":{"StorDriver/StorPoolName":"san_a"}}`))
	defer func() { _ = resp.Body.Close() }()

	if body := readSharedBody(t, resp); resp.StatusCode != http.StatusCreated {
		t.Fatalf("create: %d %s", resp.StatusCode, body)
	}

	stored, err := st.StoragePools().Get(t.Context(), "node-a", "san")
	if err != nil {
		t.Fatalf("get from store: %v", err)
	}

	if stored.ProviderKind != apiv1.StoragePoolKindSharedLVM || stored.Props["StorDriver/LvmVg"] != "san_a" {
		t.Fatalf("stored kind %q props %v; want SHARED_LVM with the VG alias expanded", stored.ProviderKind, stored.Props)
	}

	var wire map[string]any

	got := httpGet(t, base+"/v1/nodes/node-a/storage-pools/san")
	defer func() { _ = got.Body.Close() }()

	err = json.Unmarshal([]byte(readSharedBody(t, got)), &wire)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}

	if wire["provider_kind"] != apiv1.StoragePoolKindLVM || wire["shared_space"] != "san-a" ||
		wire["free_space_mgr_name"] != "san-a" {
		t.Fatalf("wire row %v; want provider_kind LVM, shared_space and free_space_mgr_name san-a", wire)
	}
}

// LVM and LVM_THIN with shared_space keep today's meaning, an
// anti-affinity label, as upstream: `linstor sp c lvmthin ... --shared-space`
// is accepted (D37), and the create call is not mapped to a shared kind
// while N1 is open.
// docs/shared-lun-qcow2.md 4: a pool of the qcow2 kind is created with its
// space and reads on the wire as LVM_THIN with the space, while the store
// keeps the real kind.
func TestSPCreateSharedQcow2WireMapping(t *testing.T) {
	st := doorStore(t)

	base, stop := startServerWithStore(t, st)
	defer stop()

	resp := httpPost(t, base+"/v1/nodes/node-a/storage-pools", []byte(
		`{"storage_pool_name":"san","provider_kind":"SHARED_LVM_QCOW2","shared_space":"san-a","props":{"StorDriver/LvmVg":"san_a"}}`))
	defer func() { _ = resp.Body.Close() }()

	if body := readSharedBody(t, resp); resp.StatusCode != http.StatusCreated {
		t.Fatalf("create: %d %s", resp.StatusCode, body)
	}

	stored, err := st.StoragePools().Get(t.Context(), "node-a", "san")
	if err != nil || stored.ProviderKind != apiv1.StoragePoolKindSharedLVMQcow2 {
		t.Fatalf("stored %+v %v; want SHARED_LVM_QCOW2", stored, err)
	}

	var wire map[string]any

	got := httpGet(t, base+"/v1/nodes/node-a/storage-pools/san")
	defer func() { _ = got.Body.Close() }()

	err = json.Unmarshal([]byte(readSharedBody(t, got)), &wire)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}

	if wire["provider_kind"] != apiv1.StoragePoolKindLVMThin || wire["shared_space"] != "san-a" {
		t.Fatalf("wire row %v; want provider_kind LVM_THIN and shared_space san-a", wire)
	}
}

func TestSPCreateLVMWithSharedSpaceStaysLVM(t *testing.T) {
	for _, kind := range []string{apiv1.StoragePoolKindLVM, apiv1.StoragePoolKindLVMThin} {
		t.Run(kind, func(t *testing.T) {
			st := store.NewInMemory()
			seedNodeForF2(t, st, "node-a")

			base, stop := startServerWithStore(t, st)
			defer stop()

			resp := httpPost(t, base+"/v1/nodes/node-a/storage-pools", []byte(
				`{"storage_pool_name":"san","provider_kind":"`+kind+`","shared_space":"Label_1","props":{"StorDriver/LvmVg":"vg"}}`))
			defer func() { _ = resp.Body.Close() }()

			if body := readSharedBody(t, resp); resp.StatusCode != http.StatusCreated {
				t.Fatalf("create: %d %s", resp.StatusCode, body)
			}

			stored, err := st.StoragePools().Get(t.Context(), "node-a", "san")
			if err != nil {
				t.Fatalf("get: %v", err)
			}

			if stored.ProviderKind != kind {
				t.Fatalf("stored kind %q; %s with shared_space must stay %s", stored.ProviderKind, kind, kind)
			}
		})
	}
}

func TestSPCreateSharedRefusals(t *testing.T) {
	cases := map[string]struct {
		body string
		want string
	}{
		"shared kind without a space": {
			`{"storage_pool_name":"san","provider_kind":"SHARED_LVM","props":{"StorDriver/LvmVg":"san_a"}}`,
			"requires a shared space",
		},
		"the qcow2 kind without a space": {
			`{"storage_pool_name":"san","provider_kind":"SHARED_LVM_QCOW2","props":{"StorDriver/LvmVg":"san_a"}}`,
			"requires a shared space",
		},
		"shared kind with a space that cannot name an object": {
			`{"storage_pool_name":"san","provider_kind":"SHARED_LVM","shared_space":"San_A","props":{"StorDriver/LvmVg":"san_a"}}`,
			"invalid shared space id",
		},
		"external locking on a shared kind": {
			`{"storage_pool_name":"san","provider_kind":"SHARED_LVM","shared_space":"san-a","external_locking":true,"props":{"StorDriver/LvmVg":"san_a"}}`,
			"external_locking is not supported",
		},
		"external locking on LVM": {
			`{"storage_pool_name":"lvm","provider_kind":"LVM","shared_space":"san-a","external_locking":true,"props":{"StorDriver/LvmVg":"vg"}}`,
			"external_locking is not supported",
		},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			st := store.NewInMemory()
			seedNodeForF2(t, st, "node-a")

			base, stop := startServerWithStore(t, st)
			defer stop()

			resp := httpPost(t, base+"/v1/nodes/node-a/storage-pools", []byte(tc.body))
			defer func() { _ = resp.Body.Close() }()

			body := readSharedBody(t, resp)
			if resp.StatusCode != http.StatusBadRequest || !strings.Contains(body, tc.want) {
				t.Fatalf("got %d %s; want 400 naming %q", resp.StatusCode, body, tc.want)
			}

			pools, err := st.StoragePools().List(t.Context())
			if err != nil {
				t.Fatalf("list: %v", err)
			}

			if len(pools) != 0 {
				t.Fatalf("a refused create left %d pools", len(pools))
			}
		})
	}
}

// docs/shared-lun.md D6: a modify that asks for external locking is
// refused as well; a round-tripped GET body (external_locking false or
// absent) still goes through.
func TestSPModifyRefusesExternalLocking(t *testing.T) {
	st := store.NewInMemory()
	seedNodeForF2(t, st, "node-a")

	err := st.StoragePools().Create(t.Context(), &apiv1.StoragePool{
		StoragePoolName: "lvm",
		NodeName:        "node-a",
		ProviderKind:    apiv1.StoragePoolKindLVM,
		Props:           map[string]string{"StorDriver/LvmVg": "vg"},
	})
	if err != nil {
		t.Fatalf("seed: %v", err)
	}

	base, stop := startServerWithStore(t, st)
	defer stop()

	resp := httpPut(t, base+"/v1/nodes/node-a/storage-pools/lvm", []byte(`{"external_locking":true}`))
	defer func() { _ = resp.Body.Close() }()
	if body := readSharedBody(t, resp); resp.StatusCode != http.StatusBadRequest ||
		!strings.Contains(body, "external_locking is not supported") {
		t.Fatalf("got %d %s; want 400", resp.StatusCode, body)
	}

	roundTrip := httpPut(t, base+"/v1/nodes/node-a/storage-pools/lvm", []byte(`{"external_locking":false}`))
	defer func() { _ = roundTrip.Body.Close() }()

	if body := readSharedBody(t, roundTrip); roundTrip.StatusCode != http.StatusOK {
		t.Fatalf("round-trip body refused: %d %s", roundTrip.StatusCode, body)
	}
}

func TestSharedThinIsThinForOversubscription(t *testing.T) {
	if !isThinProvider(apiv1.StoragePoolKindSharedLVMQcow2) {
		t.Error("SHARED_LVM_QCOW2 must honour the oversubscription ratio")
	}

	if isThinProvider(apiv1.StoragePoolKindSharedLVM) {
		t.Error("SHARED_LVM is thick")
	}
}
