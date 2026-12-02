// SPDX-License-Identifier: Apache-2.0

//go:build integration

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

// The layer list an autoplace carries is held to the shapes the definition
// door accepts. `rd c --layer-list luks,drbd,storage` has always been
// refused, while `r c --auto-place N --layer-list luks,drbd,storage`, and
// the same list from linstor-csi on its autoplace call, was stored as
// given; the satellite then built DRBD,LUKS,STORAGE from it and nobody was
// told. LINSTOR refuses that list on both paths.
package integration

import (
	"context"
	"net/http"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/types"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/tests/integration/harness"
)

// refusalMessage returns the message of the first error entry in a
// machine-readable LINSTOR envelope, failing the test when there is none.
func refusalMessage(t *testing.T, what string, rows []map[string]any) string {
	t.Helper()

	for _, rc := range rows {
		code, ok := rc["ret_code"].(float64)
		if ok && code < 0 {
			msg, _ := rc["message"].(string)

			return msg
		}
	}

	t.Fatalf("%s was not refused: %v", what, rows)

	return ""
}

// assertNothingBuilt checks that a refused autoplace left the definition
// without a stack and without replicas.
func assertNothingBuilt(t *testing.T, stack *harness.Stack, rdName string) {
	t.Helper()

	ctx := context.Background()

	var rd blockstoriov1alpha1.ResourceDefinition

	err := stack.Env.Client.Get(ctx, types.NamespacedName{Name: rdName}, &rd)
	if err != nil {
		t.Fatalf("get rd %s: %v", rdName, err)
	}

	if len(rd.Spec.LayerStack) != 0 {
		t.Errorf("a refused autoplace stored the stack %v on %s", rd.Spec.LayerStack, rdName)
	}

	var list blockstoriov1alpha1.ResourceList

	err = stack.Env.Client.List(ctx, &list)
	if err != nil {
		t.Fatalf("list resources: %v", err)
	}

	for i := range list.Items {
		if list.Items[i].Spec.ResourceDefinitionName == rdName {
			t.Errorf("a refused autoplace placed %s", list.Items[i].Name)
		}
	}
}

func TestAutoplaceLayerListRefusesLUKSAboveDRBD(t *testing.T) {
	stack := harness.StartStack(t)
	harness.SeedThreeNodeCluster(t, stack)

	cli := &harness.CLI{URL: stack.RestURL}

	// The reference: what the definition door answers for this list.
	want := refusalMessage(t, "rd c --layer-list luks,drbd,storage",
		cli.JSON(t, "resource-definition", "create", "--layer-list", "luks,drbd,storage", "layer-order-ref"))
	if !strings.Contains(want, "DRBD must be the first layer") {
		t.Fatalf("premise: the definition door refused with %q, want the layer-order refusal", want)
	}

	t.Run("linstor CLI", func(t *testing.T) {
		const rdName = "layer-order-cli"

		cli.Run(t, "resource-definition", "create", rdName)
		cli.Run(t, "volume-definition", "create", rdName, "64M")

		got := refusalMessage(t, "r c --auto-place 2 --layer-list luks,drbd,storage",
			cli.JSON(t, "resource", "create", rdName, "--auto-place", "2",
				"--storage-pool", "lvm-thin", "--layer-list", "luks,drbd,storage"))
		if got != want {
			t.Errorf("autoplace refused with %q, want the definition door's %q", got, want)
		}

		assertNothingBuilt(t, stack, rdName)
	})

	t.Run("linstor-csi autoplace", func(t *testing.T) {
		const rdName = "layer-order-csi"

		cli.Run(t, "resource-definition", "create", rdName)
		cli.Run(t, "volume-definition", "create", rdName, "64M")

		status, body := b434HTTP(t, http.MethodPost,
			stack.RestURL+"/v1/resource-definitions/"+rdName+"/autoplace", map[string]any{
				"select_filter": map[string]any{"place_count": 2, "storage_pool": "lvm-thin"},
				"layer_list":    []string{"LUKS", "DRBD", "STORAGE"},
			})
		if status != http.StatusBadRequest || !strings.Contains(string(body), want) {
			t.Errorf("autoplace answered %d %s, want 400 with %q", status, body, want)
		}

		assertNothingBuilt(t, stack, rdName)
	})
}
