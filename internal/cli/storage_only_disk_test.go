// SPDX-License-Identifier: Apache-2.0

package cli_test

import (
	"context"
	"strings"
	"testing"

	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/store"
)

// The CLI writes the objects itself, so the refusal of the REST API does not
// cover it: without DRBD a disk on another node would be a second, empty
// volume. A replica that has its disk may still change its pool.
func TestToggleDiskNeedsDRBD(t *testing.T) {
	t.Parallel()

	for name, def := range map[string]*apiv1.ResourceDefinition{
		"definition": {Name: "pvc-x", LayerStack: []string{"STORAGE"}},
		"group":      {Name: "pvc-x", ResourceGroupName: "rg"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			app, _, errBuf := newApp(t, func(ctx context.Context, backend store.Store) {
				_ = backend.ResourceGroups().Create(ctx, &apiv1.ResourceGroup{
					Name: "rg", SelectFilter: apiv1.AutoSelectFilter{LayerStack: []string{"STORAGE"}},
				})
				_ = backend.ResourceDefinitions().Create(ctx, def)
				_ = backend.Resources().Create(ctx, &apiv1.Resource{Name: "pvc-x", NodeName: "node-1"})
				_ = backend.Resources().Create(ctx, &apiv1.Resource{
					Name: "pvc-x", NodeName: "node-2", Flags: []string{apiv1.ResourceFlagDiskless},
				})
			})

			for _, argv := range [][]string{
				{"r", "td", "node-2", "pvc-x", "--storage-pool", "data"},
				{"r", "td", "node-2", "pvc-x", "--storage-pool", "data", "--migrate-from", "node-1"},
				{"r", "td", "node-3", "pvc-x", "--storage-pool", "data", "--migrate-from", "node-1"},
			} {
				errBuf.Reset()

				if app.Run(t.Context(), argv) == 0 || !strings.Contains(errBuf.String(), "no DRBD layer") {
					t.Errorf("%v: %q, want a refusal", argv, errBuf.String())
				}
			}

			res := getResource(t, app, "node-2")
			if !containsFlag(res.Flags, apiv1.ResourceFlagDiskless) || res.Props["BlockstorMigratingFrom"] != "" {
				t.Errorf("the refused commands changed node-2: %v %v", res.Flags, res.Props)
			}

			if _, err := appStore(t, app).Resources().Get(t.Context(), "pvc-x", "node-3"); err == nil {
				t.Error("the refused move left a replica on node-3")
			}

			if app.Run(t.Context(), []string{"r", "td", "node-1", "pvc-x", "--storage-pool", "other"}) != 0 {
				t.Errorf("pool change: %s", errBuf.String())
			}

			if res := getResource(t, app, "node-1"); res.Props["StorPoolName"] != "other" {
				t.Errorf("pool of node-1 = %v, want other", res.Props)
			}
		})
	}
}
