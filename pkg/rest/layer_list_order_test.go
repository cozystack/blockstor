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
	"testing"

	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/store"
)

// luksAboveDRBD is the stack LINSTOR refuses on every path: LUKS has no
// DRBD child in its layer graph. The satellite applies layers in a fixed
// order, so a stored copy of it came up as DRBD,LUKS,STORAGE.
func luksAboveDRBD() []string {
	return []string{apiv1.LayerKindLUKS, apiv1.LayerKindDRBD, apiv1.LayerKindStorage}
}

// postRaw posts body and returns the status and the decoded LINSTOR
// envelope.
func postRaw(t *testing.T, url string, body any) (int, []apiv1.APICallRc) {
	t.Helper()

	raw, err := json.Marshal(body)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}

	resp := httpPost(t, url, raw)
	defer func() { _ = resp.Body.Close() }()

	got, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}

	var rcs []apiv1.APICallRc

	err = json.Unmarshal(got, &rcs)
	if err != nil {
		t.Fatalf("POST %s: status %d, body not an ApiCallRc list: %s", url, resp.StatusCode, got)
	}

	return resp.StatusCode, rcs
}

// rdCreateRefusal is what the definition door answers for stack: the
// reference every other path that takes a layer list must match.
func rdCreateRefusal(t *testing.T, stack []string) apiv1.APICallRc {
	t.Helper()

	base, stop := startServerWithStore(t, store.NewInMemory())
	defer stop()

	status, rcs := postRaw(t, base+"/v1/resource-definitions", map[string]any{
		"resource_definition": map[string]any{"name": "rd-ref"},
		"layer_list":          stack,
	})
	if status != http.StatusBadRequest || len(rcs) != 1 {
		t.Fatalf("rd create with %v: status %d, %v; want one 400", stack, status, rcs)
	}

	return rcs[0]
}

// The layer_list linstor-csi sends on autoplace, on an explicit resource
// create and on make-available is refused the way the definition door
// refuses it, with the same code and message, and nothing is written: the
// definition keeps no stack and no replica is placed. These paths used to
// store the list as given, and the satellite then built a different stack
// from it without a word.
func TestCSILayerListRefusesAStackTheDoorsRefuse(t *testing.T) {
	t.Parallel()

	want := rdCreateRefusal(t, luksAboveDRBD())

	for _, tc := range []struct {
		name  string
		path  string
		body  any
		stack []string
	}{
		{
			name: "autoplace",
			path: "/v1/resource-definitions/rd-csi/autoplace",
			body: apiv1.AutoPlaceRequest{
				SelectFilter: apiv1.AutoSelectFilter{PlaceCount: 1, StoragePool: "pool"},
				LayerList:    luksAboveDRBD(),
			},
		},
		{
			name: "autoplace onto a definition that has a stack",
			path: "/v1/resource-definitions/rd-csi/autoplace",
			body: apiv1.AutoPlaceRequest{
				SelectFilter: apiv1.AutoSelectFilter{PlaceCount: 1, StoragePool: "pool"},
				LayerList:    luksAboveDRBD(),
			},
			stack: wantCanonicalStack(),
		},
		{
			name: "resource create",
			path: "/v1/resource-definitions/rd-csi/resources",
			body: apiv1.ResourceCreate{
				Resource:  apiv1.Resource{Name: "rd-csi", NodeName: "n1"},
				LayerList: luksAboveDRBD(),
			},
		},
		{
			name: "make-available",
			path: "/v1/resource-definitions/rd-csi/resources/n1/make-available",
			body: apiv1.ResourceMakeAvailable{LayerList: luksAboveDRBD()},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			st := store.NewInMemory()
			ctx := t.Context()

			if err := st.ResourceDefinitions().Create(ctx, &apiv1.ResourceDefinition{
				Name: "rd-csi", LayerStack: tc.stack,
			}); err != nil {
				t.Fatalf("seed rd: %v", err)
			}

			if err := st.Nodes().Create(ctx, &apiv1.Node{Name: "n1"}); err != nil {
				t.Fatalf("seed node: %v", err)
			}

			if err := st.StoragePools().Create(ctx, &apiv1.StoragePool{
				StoragePoolName: "pool", NodeName: "n1", ProviderKind: apiv1.StoragePoolKindLVMThin,
			}); err != nil {
				t.Fatalf("seed pool: %v", err)
			}

			base, stop := startServerWithStore(t, st)
			defer stop()

			status, rcs := postRaw(t, base+tc.path, tc.body)
			if status != http.StatusBadRequest {
				t.Fatalf("status %d, want 400: %v", status, rcs)
			}

			if len(rcs) != 1 || rcs[0].RetCode != want.RetCode || rcs[0].Message != want.Message {
				t.Fatalf("answer %+v, want the definition door's %+v", rcs, want)
			}

			rd, err := st.ResourceDefinitions().Get(ctx, "rd-csi")
			if err != nil {
				t.Fatalf("get: %v", err)
			}

			if len(rd.LayerStack) != len(tc.stack) {
				t.Fatalf("stored stack %v, want %v", rd.LayerStack, tc.stack)
			}

			placed, err := st.Resources().ListByDefinition(ctx, "rd-csi")
			if err != nil {
				t.Fatalf("list: %v", err)
			}

			if len(placed) != 0 {
				t.Fatalf("a refused request placed %d replicas", len(placed))
			}
		})
	}
}

// A group written straight to the CRD before admission checked the order
// may still carry a stack no door accepts. A spawn from it is refused with
// the definition door's message, before any definition is written.
func TestSpawnRefusesAGroupStackTheDoorsRefuse(t *testing.T) {
	t.Parallel()

	want := rdCreateRefusal(t, luksAboveDRBD())

	st := store.NewInMemory()
	ctx := t.Context()

	if err := st.ResourceGroups().Create(ctx, &apiv1.ResourceGroup{
		Name:         "rg-luks-above",
		SelectFilter: apiv1.AutoSelectFilter{LayerStack: luksAboveDRBD()},
	}); err != nil {
		t.Fatalf("seed rg: %v", err)
	}

	base, stop := startServerWithStore(t, st)
	defer stop()

	status, rcs := postRaw(t, base+"/v1/resource-groups/rg-luks-above/spawn", apiv1.ResourceGroupSpawn{
		ResourceDefinitionName: "pvc-luks-above",
		DefinitionsOnly:        true,
	})
	if status != http.StatusBadRequest {
		t.Fatalf("status %d, want 400: %v", status, rcs)
	}

	if len(rcs) != 1 || rcs[0].RetCode != want.RetCode ||
		rcs[0].Message != "resource group 'rg-luks-above': "+want.Message {
		t.Fatalf("answer %+v, want the definition door's %q for the group", rcs, want.Message)
	}

	if _, err := st.ResourceDefinitions().Get(ctx, "pvc-luks-above"); err == nil {
		t.Fatal("a refused spawn wrote the definition")
	}
}
