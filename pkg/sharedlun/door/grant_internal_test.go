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

package door

import (
	"errors"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/sharedlun/attach"
	"github.com/cozystack/blockstor/pkg/store"
)

// docs/shared-lun-snapshots.md S5: a volume whose chain holds a layer
// left writable outside a merge, or a layer that is gone, is not granted.
func TestGrantableChecksTheChain(t *testing.T) {
	t.Parallel()

	st := store.NewInMemory()
	layers := st.SharedLayers()

	for _, id := range []string{"0000000a", "0000000b"} {
		err := layers.Create(t.Context(), &crdv1alpha1.SharedLayer{
			ObjectMeta: metav1.ObjectMeta{Name: "san-a." + id},
			Spec:       crdv1alpha1.SharedLayerSpec{SharedSpaceID: "san-a", ID: id, LVName: "bsl_" + id, VirtualSizeKib: 1},
		})
		if err != nil {
			t.Fatal(err)
		}
	}

	err := layers.PatchStatus(t.Context(), "san-a.0000000b", func(s *crdv1alpha1.SharedLayerStatus) {
		s.Permission = crdv1alpha1.SharedLayerPermissionReadWrite
	})
	if err != nil {
		t.Fatal(err)
	}

	entry := func(id string) crdv1alpha1.SharedChainEntry {
		return crdv1alpha1.SharedChainEntry{Layer: "san-a." + id, ID: id, LVName: "bsl_" + id}
	}

	for name, tc := range map[string]struct {
		chain []crdv1alpha1.SharedChainEntry
		ok    bool
	}{
		"no chain":       {ok: true},
		"read-only":      {chain: []crdv1alpha1.SharedChainEntry{entry("0000000a")}, ok: true},
		"writable":       {chain: []crdv1alpha1.SharedChainEntry{entry("0000000a"), entry("0000000b")}},
		"a layer absent": {chain: []crdv1alpha1.SharedChainEntry{entry("0000000c")}},
	} {
		vol := &crdv1alpha1.SharedVolume{ObjectMeta: metav1.ObjectMeta{Name: "pvc-1-00000"}}
		vol.Spec.Chain = tc.chain

		err := grantable(t.Context(), st, vol)
		if (err == nil) != tc.ok || (err != nil && !errors.Is(err, attach.ErrNotReady)) {
			t.Errorf("%s: %v", name, err)
		}
	}
}
