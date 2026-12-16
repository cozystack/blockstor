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

package validate_test

import (
	"errors"
	"strings"
	"testing"

	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/validate"
)

func TestStoragePoolCreateShared(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name     string
		kind     string
		space    string
		locking  bool
		wantErr  error
		accepted bool
	}{
		{name: "shared thick", kind: apiv1.StoragePoolKindSharedLVM, space: "san-a", accepted: true},
		{name: "shared dotted", kind: apiv1.StoragePoolKindSharedLVM, space: "san.a-1", accepted: true},
		{name: "shared qcow2", kind: apiv1.StoragePoolKindSharedLVMQcow2, space: "san-a", accepted: true},
		{name: "shared qcow2 without a space", kind: apiv1.StoragePoolKindSharedLVMQcow2, wantErr: validate.ErrSharedSpaceID},
		{name: "old kind with a free label", kind: apiv1.StoragePoolKindLVM, space: "Any_Label", accepted: true},
		{name: "old kind without a space", kind: apiv1.StoragePoolKindZFS, accepted: true},
		{name: "shared without a space", kind: apiv1.StoragePoolKindSharedLVM, wantErr: validate.ErrSharedSpaceID},
		{name: "shared with uppercase", kind: apiv1.StoragePoolKindSharedLVM, space: "San-A", wantErr: validate.ErrSharedSpaceID},
		{name: "shared too long", kind: apiv1.StoragePoolKindSharedLVM, space: strings.Repeat("a", 64), wantErr: validate.ErrSharedSpaceID},
		{name: "external locking on LVM", kind: apiv1.StoragePoolKindLVM, space: "x", locking: true, wantErr: validate.ErrExternalLocking},
		{name: "external locking on shared", kind: apiv1.StoragePoolKindSharedLVM, space: "san-a", locking: true, wantErr: validate.ErrExternalLocking},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			err := validate.StoragePoolCreate(tc.kind, tc.space, tc.locking)
			if tc.accepted {
				if err != nil {
					t.Fatalf("refused: %v", err)
				}

				return
			}

			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("got %v, want %v", err, tc.wantErr)
			}
		})
	}
}
