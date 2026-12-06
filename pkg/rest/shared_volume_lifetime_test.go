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
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/store"
)

// lifetimeStore is seedSharedDefinition with a SharedVolume for pvc-s and
// for both volumes of pvc-v, a definition without replicas, and n1 the
// coordinator of san-a.
func lifetimeStore(t *testing.T) store.Store {
	t.Helper()

	st := seedSharedDefinition(t)
	shared, _ := st.(store.SharedStore)
	ctx := t.Context()

	err := shared.SharedSpaces().Create(ctx, &crdv1alpha1.SharedSpace{
		ObjectMeta: metav1.ObjectMeta{Name: "san-a"}, Spec: crdv1alpha1.SharedSpaceSpec{VGName: "san_a"},
		Status: crdv1alpha1.SharedSpaceStatus{Coordinator: crdv1alpha1.SharedSpaceCoordinator{Node: "n1"}},
	})
	if err != nil {
		t.Fatal(err)
	}

	err = st.ResourceDefinitions().Create(ctx, &apiv1.ResourceDefinition{Name: "pvc-v", LayerStack: []string{apiv1.LayerKindStorage}})
	if err != nil {
		t.Fatal(err)
	}

	for vn := range int32(2) {
		err = st.VolumeDefinitions().Create(ctx, "pvc-v", &apiv1.VolumeDefinition{VolumeNumber: vn, SizeKib: 1024})
		if err != nil {
			t.Fatal(err)
		}
	}

	for _, vol := range []struct {
		rd string
		vn int32
	}{{"pvc-s", 0}, {"pvc-v", 0}, {"pvc-v", 1}} {
		err = shared.SharedVolumes().Create(ctx, &crdv1alpha1.SharedVolume{
			ObjectMeta: metav1.ObjectMeta{Name: store.SharedVolumeName(vol.rd, vol.vn)},
			Spec: crdv1alpha1.SharedVolumeSpec{
				SharedSpaceID: "san-a", ResourceDefinition: vol.rd, VolumeNumber: vol.vn,
				Format: crdv1alpha1.SharedVolumeFormatQcow2, VirtualSizeKib: 1024, PhysicalSizeKib: 1024,
			},
		})
		if err != nil {
			t.Fatal(err)
		}
	}

	return st
}

func sharedVolumeExists(t *testing.T, st store.Store, rd string, vn int32) bool {
	t.Helper()

	shared, _ := st.(store.SharedStore)
	_, err := shared.SharedVolumes().Get(t.Context(), store.SharedVolumeName(rd, vn))

	return err == nil
}

func call(t *testing.T, method, url string) int {
	t.Helper()

	var resp *http.Response

	switch method {
	case http.MethodDelete:
		resp = httpDelete(t, url)
	default:
		resp = httpPost(t, url, nil)
	}

	_ = resp.Body.Close()

	return resp.StatusCode
}

// D12: a SharedVolume is removed by the explicit deletes only: the
// definition's deletion, truncate, a volume definition's deletion and the
// explicit delete of the last replica; the node-lost cascade keeps it and
// takes the node out of the coordinator field instead (9.2).
func TestSharedVolumeLifetime(t *testing.T) {
	type check struct {
		rd   string
		vn   int32
		want bool
	}

	for name, tc := range map[string]struct {
		steps  [][2]string
		checks []check
	}{
		"replica delete, not the last": {
			[][2]string{{http.MethodDelete, "/v1/resource-definitions/pvc-s/resources/n1"}},
			[]check{{"pvc-s", 0, true}},
		},
		"replica delete, the last": {
			[][2]string{
				{http.MethodDelete, "/v1/resource-definitions/pvc-s/resources/n1"},
				{http.MethodDelete, "/v1/resource-definitions/pvc-s/resources/n2"},
			},
			[]check{{"pvc-s", 0, false}},
		},
		"node lost": {
			[][2]string{{http.MethodPost, "/v1/nodes/n1/lost?force=true"}, {http.MethodPost, "/v1/nodes/n2/lost?force=true"}},
			[]check{{"pvc-s", 0, true}},
		},
		"definition delete": {
			[][2]string{{http.MethodDelete, "/v1/resource-definitions/pvc-s"}},
			[]check{{"pvc-s", 0, false}, {"pvc-v", 0, true}},
		},
		"truncate": {
			[][2]string{{http.MethodDelete, "/v1/resource-definitions/pvc-s/resources"}},
			[]check{{"pvc-s", 0, false}},
		},
		"volume definition delete": {
			[][2]string{{http.MethodDelete, "/v1/resource-definitions/pvc-v/volume-definitions/1"}},
			[]check{{"pvc-v", 0, true}, {"pvc-v", 1, false}},
		},
	} {
		t.Run(name, func(t *testing.T) {
			st := lifetimeStore(t)

			base, stop := startServerWithStore(t, st)
			defer stop()

			for _, step := range tc.steps {
				if code := call(t, step[0], base+step[1]); code >= http.StatusBadRequest {
					t.Fatalf("%s %s: %d", step[0], step[1], code)
				}
			}

			for _, c := range tc.checks {
				if got := sharedVolumeExists(t, st, c.rd, c.vn); got != c.want {
					t.Fatalf("%s/%d exists %v, want %v", c.rd, c.vn, got, c.want)
				}
			}

			if name == "node lost" {
				space, _ := st.(store.SharedStore).SharedSpaces().Get(t.Context(), "san-a")
				if space.Status.Coordinator.Node != "" {
					t.Fatalf("node lost kept coordinator.node %q", space.Status.Coordinator.Node)
				}
			}
		})
	}
}
