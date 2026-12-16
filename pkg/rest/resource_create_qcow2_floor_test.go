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

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/store"
)

// QN5: a resource created on a named qcow2 pool needs free only the
// volume's initial allocation; its virtual size is bounded by the
// over-subscription ratios alone. A raw shared pool, like any thick
// pool, still needs the whole size free.
func TestResourceCreateOnAQcow2PoolNeedsOnlyItsInitialAllocation(t *testing.T) {
	const gib = int64(1) << 20

	for name, tc := range map[string]struct {
		kind    string
		free    int64
		ratio   string
		refused bool
		reason  string
	}{
		"qcow2 under a ratio that allows it": {kind: apiv1.StoragePoolKindSharedLVMQcow2, free: 8 * gib, ratio: "200"},
		"qcow2 under the default ratio":      {kind: apiv1.StoragePoolKindSharedLVMQcow2, free: 8 * gib, refused: true},
		"qcow2 without its initial allocation free": {
			kind: apiv1.StoragePoolKindSharedLVMQcow2, free: 1 << 10, ratio: "2000000", refused: true,
			reason: "Because a qcow2 volume of 1073741824 KiB starts with an LV of",
		},
		"raw shared": {kind: apiv1.StoragePoolKindSharedLVM, free: 8 * gib, ratio: "200", refused: true},
	} {
		st := store.NewInMemory()
		ctx := t.Context()

		err := st.SharedSpaces().Create(ctx, &crdv1alpha1.SharedSpace{
			ObjectMeta: metav1.ObjectMeta{Name: "san-a"}, Spec: crdv1alpha1.SharedSpaceSpec{VGName: "san_a"},
			Status: crdv1alpha1.SharedSpaceStatus{TotalCapacity: tc.free, FreeCapacity: tc.free, ExtentSizeKib: 4 << 10},
		})
		if err != nil {
			t.Fatal(err)
		}

		err = st.Nodes().Create(ctx, &apiv1.Node{
			Name: "n1", Type: apiv1.NodeTypeSatellite,
			Props: map[string]string{apiv1.SharedSpaceNodeProp("san-a"): "true"},
		})
		if err != nil {
			t.Fatal(err)
		}

		err = st.StoragePools().Create(ctx, &apiv1.StoragePool{
			NodeName: "n1", StoragePoolName: "san", ProviderKind: tc.kind, SharedSpaceID: "san-a",
			FreeCapacity: tc.free, TotalCapacity: tc.free,
		})
		if err != nil {
			t.Fatal(err)
		}

		err = st.ResourceDefinitions().Create(ctx, &apiv1.ResourceDefinition{Name: "pvc-1"})
		if err != nil {
			t.Fatal(err)
		}

		err = st.VolumeDefinitions().Create(ctx, "pvc-1", &apiv1.VolumeDefinition{VolumeNumber: 0, SizeKib: 1024 * gib})
		if err != nil {
			t.Fatal(err)
		}

		if tc.ratio != "" {
			err = st.ControllerProps().Set(ctx, map[string]string{"MaxOversubscriptionRatio": tc.ratio})
			if err != nil {
				t.Fatal(err)
			}
		}

		base, stop := startServerWithStore(t, st)

		body, _ := json.Marshal(apiv1.ResourceCreate{
			Resource: apiv1.Resource{NodeName: "n1", Props: map[string]string{"StorPoolName": "san"}},
		})

		resp := httpPost(t, base+"/v1/resource-definitions/pvc-1/resources/n1", body)
		answer, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()

		stop()

		if refused := resp.StatusCode == http.StatusConflict; refused != tc.refused {
			t.Errorf("%s: status %d, want refused %v", name, resp.StatusCode, tc.refused)
		}

		if tc.reason != "" && !strings.Contains(string(answer), tc.reason) {
			t.Errorf("%s: the refusal does not name the initial LV: %s", name, answer)
		}
	}
}
