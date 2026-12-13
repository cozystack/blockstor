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

package cli

import (
	"errors"
	"testing"

	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/validate"
)

// The native door lets a snapshot of a qcow2 shared definition through,
// as the REST door does, and still refuses one of a raw shared
// definition.
func TestSharedSnapshotRefusalFollowsThePoolKind(t *testing.T) {
	t.Parallel()

	replicas := []apiv1.Resource{{Name: "pvc-q", NodeName: "n1", Props: map[string]string{apiv1.KeyStorPoolName: "pool"}}}

	cases := map[string]struct {
		kind    string
		refused bool
		qcow2   bool
	}{
		"qcow2 shared pool": {apiv1.StoragePoolKindSharedLVMQcow2, false, true},
		"raw shared pool":   {apiv1.StoragePoolKindSharedLVM, true, false},
		"local pool":        {apiv1.StoragePoolKindLVMThin, false, false},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			pool := apiv1.StoragePool{StoragePoolName: "pool", NodeName: "n1", ProviderKind: tc.kind}
			if tc.kind != apiv1.StoragePoolKindLVMThin {
				pool.SharedSpaceID = "space-a"
			}

			space, err := sharedSnapshotQcow2(replicas, []apiv1.StoragePool{pool})
			if got := errors.Is(err, validate.ErrSharedSnapshot); got != tc.refused {
				t.Fatalf("refused = %v, want %v (err %v)", got, tc.refused, err)
			}

			if qcow2 := space != ""; qcow2 != tc.qcow2 {
				t.Fatalf("qcow2 = %v, want %v", qcow2, tc.qcow2)
			}
		})
	}
}
