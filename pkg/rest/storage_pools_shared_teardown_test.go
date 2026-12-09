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
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/store"
)

// docs/shared-lun.md D61: `sp d` of the last pool of a shared space ends
// the space, so it is refused, with nothing written, while a volume of the
// space is left on the LUN; the pool of a node beside another pool of the
// space goes as before.
func TestSPDeleteOfTheLastSharedPoolWithVolumesIsRefused(t *testing.T) {
	st := store.NewInMemory()

	for _, node := range []string{"node-a", "node-b"} {
		err := st.StoragePools().Create(t.Context(), &apiv1.StoragePool{
			NodeName: node, StoragePoolName: "san", ProviderKind: apiv1.StoragePoolKindSharedLVM, SharedSpaceID: "san-a",
		})
		if err != nil {
			t.Fatal(err)
		}
	}

	err := st.SharedVolumes().Create(t.Context(), &crdv1alpha1.SharedVolume{
		ObjectMeta: metav1.ObjectMeta{Name: "pvc-1-00000"},
		Spec:       crdv1alpha1.SharedVolumeSpec{SharedSpaceID: "san-a", ResourceDefinition: "pvc-1"},
	})
	if err != nil {
		t.Fatal(err)
	}

	base, stop := startServerWithStore(t, st)
	defer stop()

	del := func(node string) (int, string) {
		t.Helper()

		req, err := http.NewRequestWithContext(t.Context(), http.MethodDelete, base+"/v1/nodes/"+node+"/storage-pools/san", nil)
		if err != nil {
			t.Fatal(err)
		}

		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}

		defer func() { _ = resp.Body.Close() }()

		return resp.StatusCode, readSharedBody(t, resp)
	}

	if code, body := del("node-b"); code != http.StatusOK {
		t.Fatalf("a pool beside another pool of the space: %d %s", code, body)
	}

	code, body := del("node-a")
	if code != http.StatusConflict || !strings.Contains(body, "pvc-1/0") {
		t.Fatalf("the last pool with a volume left: want 409 naming the volume, got %d %s", code, body)
	}

	if _, err = st.StoragePools().Get(t.Context(), "node-a", "san"); err != nil {
		t.Fatalf("the refused pool must stay: %v", err)
	}
}
