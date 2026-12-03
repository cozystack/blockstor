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

package v1

import (
	"encoding/json"
	"testing"
)

func TestIsSharedPoolKind(t *testing.T) {
	t.Parallel()

	for _, kind := range []string{StoragePoolKindSharedLVM, StoragePoolKindSharedLVMQcow2} {
		if !IsSharedPoolKind(kind) {
			t.Errorf("IsSharedPoolKind(%q) = false", kind)
		}
	}

	for _, kind := range []string{
		StoragePoolKindLVM, StoragePoolKindLVMThin, StoragePoolKindZFS, StoragePoolKindZFSThin,
		StoragePoolKindFile, StoragePoolKindFileThin, StoragePoolKindDiskless, "",
	} {
		if IsSharedPoolKind(kind) {
			t.Errorf("IsSharedPoolKind(%q) = true", kind)
		}
	}
}

func wireFields(t *testing.T, value any) map[string]any {
	t.Helper()

	raw, err := json.Marshal(value)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}

	var fields map[string]any

	err = json.Unmarshal(raw, &fields)
	if err != nil {
		t.Fatalf("unmarshal: %v", err)
	}

	return fields
}

// docs/shared-lun.md 4.2: a shared pool reads as LVM / LVM_THIN with its
// space id, no external locking and no snapshot support, whatever the
// Go value carries.
func TestStoragePoolWireMappingSharedKinds(t *testing.T) {
	t.Parallel()

	cases := map[string]string{
		StoragePoolKindSharedLVM:      StoragePoolKindLVM,
		StoragePoolKindSharedLVMQcow2: StoragePoolKindLVMThin,
	}

	for kind, wire := range cases {
		pool := StoragePool{
			StoragePoolName:  "san",
			NodeName:         "node-a",
			ProviderKind:     kind,
			SharedSpaceID:    "san-a",
			FreeSpaceMgrName: "san-a",
			SupportsSnapshot: true,
			ExternalLocking:  true,
		}

		var rows []map[string]any

		raw, err := json.Marshal([]StoragePool{pool})
		if err != nil || json.Unmarshal(raw, &rows) != nil || len(rows) != 1 {
			t.Fatalf("marshal a list: %v", err)
		}

		views := map[string]map[string]any{
			"value":   wireFields(t, pool),
			"pointer": wireFields(t, &pool),
			"list":    rows[0],
		}

		for name, fields := range views {
			if fields["provider_kind"] != wire {
				t.Errorf("%s %s: provider_kind %v, want %s", kind, name, fields["provider_kind"], wire)
			}

			if fields["shared_space"] != "san-a" || fields["free_space_mgr_name"] != "san-a" {
				t.Errorf("%s %s: shared_space %v free_space_mgr_name %v, want the space id",
					kind, name, fields["shared_space"], fields["free_space_mgr_name"])
			}

			if _, set := fields["external_locking"]; set {
				t.Errorf("%s %s: external_locking on the wire: %v", kind, name, fields["external_locking"])
			}

			if _, set := fields["supports_snapshots"]; set {
				t.Errorf("%s %s: supports_snapshots on the wire: %v", kind, name, fields["supports_snapshots"])
			}
		}

		if pool.ProviderKind != kind {
			t.Errorf("marshalling changed the Go value's kind to %q", pool.ProviderKind)
		}
	}
}

// An old kind with a sharedSpaceID is an anti-affinity label and keeps
// every field as it is.
func TestStoragePoolWireMappingOldKindsUnchanged(t *testing.T) {
	t.Parallel()

	pool := StoragePool{
		StoragePoolName:  "thin",
		NodeName:         "node-a",
		ProviderKind:     StoragePoolKindLVMThin,
		SharedSpaceID:    "label",
		SupportsSnapshot: true,
	}

	fields := wireFields(t, pool)
	if fields["provider_kind"] != StoragePoolKindLVMThin || fields["supports_snapshots"] != true ||
		fields["shared_space"] != "label" {
		t.Fatalf("old kind altered on the wire: %v", fields)
	}
}
