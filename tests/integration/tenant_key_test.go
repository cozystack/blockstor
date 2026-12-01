//go:build integration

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

package integration

import (
	"testing"

	"github.com/cozystack/blockstor/pkg/tenantkey"
	"github.com/cozystack/blockstor/tests/integration/harness"
)

// The tenant key is chosen the way linstor-csi chooses it: a property on
// the resource group a StorageClass maps to, set here with the linstor
// CLI, read into the definition's spec.encryption.keySecretRef when the
// definition is created by `rg spawn-resources` or `rd create`.
func TestTenantKeyThroughTheCLI(t *testing.T) {
	stack := harness.StartStack(t)
	harness.SeedThreeNodeCluster(t, stack)

	cli := &harness.CLI{URL: stack.RestURL}

	cli.Run(t, "resource-group", "create", "sc-tenant-a", "--place-count", "1")
	cli.Run(t, "volume-group", "create", "sc-tenant-a")
	harness.AssertNotRefused(t, "rg set-property",
		cli.JSON(t, "resource-group", "set-property", "sc-tenant-a", tenantkey.PropKey, "tenant-a/volume-key"))

	harness.AssertNotRefused(t, "rg spawn-resources",
		cli.JSON(t, "resource-group", "spawn-resources", "sc-tenant-a", "tk-spawn", "4M"))
	harness.AssertNotRefused(t, "rd create",
		cli.JSON(t, "resource-definition", "create", "tk-rd", "--resource-group", "sc-tenant-a"))
	harness.AssertNotRefused(t, "rd create without a key",
		cli.JSON(t, "resource-definition", "create", "tk-plain", "--resource-group", wfRG))

	for _, name := range []string{"tk-spawn", "tk-rd"} {
		rd := getRDWithVDs(t, stack, name)
		if rd.Spec.Encryption == nil || rd.Spec.Encryption.KeySecretRef == nil ||
			rd.Spec.Encryption.KeySecretRef.String() != "tenant-a/volume-key" {
			t.Errorf("%s: encryption %+v, want the group's tenant key", name, rd.Spec.Encryption)
		}
	}

	if rd := getRDWithVDs(t, stack, "tk-plain"); rd.Spec.Encryption != nil && rd.Spec.Encryption.KeySecretRef != nil {
		t.Errorf("tk-plain: encryption %+v, want none", rd.Spec.Encryption)
	}
}
