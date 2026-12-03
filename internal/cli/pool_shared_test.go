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

package cli_test

import (
	"context"
	"strings"
	"testing"

	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/store"
)

// The native door creates the shared kinds (docs/shared-lun.md 4.3):
// the real kind is stored, the space id comes from --shared-space, and
// both name the bare VG.
func TestStoragePoolCreateSharedKinds(t *testing.T) {
	t.Parallel()

	for token, kind := range map[string]string{
		"shared-lvm":      apiv1.StoragePoolKindSharedLVM,
		"shared-lvm-thin": apiv1.StoragePoolKindSharedLVMThin,
	} {
		t.Run(token, func(t *testing.T) {
			t.Parallel()

			app, _, errBuf := newApp(t, func(ctx context.Context, backend store.Store) {
				_ = backend.Nodes().Create(ctx, &apiv1.Node{Name: "node-1"})
			})

			argv := []string{"sp", "c", token, "node-1", "san", "san_a", "--shared-space", "san-a"}
			if got := app.Run(t.Context(), argv); got != 0 {
				t.Fatalf("create exit = %d (stderr: %s)", got, errBuf.String())
			}

			pool, err := appStore(t, app).StoragePools().Get(t.Context(), "node-1", "san")
			if err != nil {
				t.Fatalf("get pool: %v", err)
			}

			if pool.ProviderKind != kind || pool.SharedSpaceID != "san-a" || pool.Props["StorDriver/LvmVg"] != "san_a" {
				t.Fatalf("stored kind %q space %q props %v", pool.ProviderKind, pool.SharedSpaceID, pool.Props)
			}
		})
	}
}

func TestStoragePoolCreateSharedNeedsSpace(t *testing.T) {
	t.Parallel()

	app, _, errBuf := newApp(t, func(ctx context.Context, backend store.Store) {
		_ = backend.Nodes().Create(ctx, &apiv1.Node{Name: "node-1"})
	})

	if got := app.Run(t.Context(), []string{"sp", "c", "shared-lvm", "node-1", "san", "san_a"}); got == 0 {
		t.Fatal("a shared pool without --shared-space was created")
	}

	if !strings.Contains(errBuf.String(), "requires a shared space") {
		t.Fatalf("stderr %q does not name the missing shared space", errBuf.String())
	}

	_, err := appStore(t, app).StoragePools().Get(t.Context(), "node-1", "san")
	if err == nil {
		t.Fatal("the refused pool is in the store")
	}
}
