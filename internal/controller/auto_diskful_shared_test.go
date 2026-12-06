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

package controller_test

import (
	"context"
	"slices"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"

	controllerpkg "github.com/cozystack/blockstor/internal/controller"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/store"
)

// docs/shared-lun.md 10.3: auto-diskful skips a definition in a shared
// pool, whose replicas attach one copy and have no disk to add.
func TestAutoDisklessSkipsSharedDefinition(t *testing.T) {
	t.Parallel()

	got := reconcileDisklessAttach(t, "pvc-shared", 2, []diskfulPeer{{node: "n2", pool: "san"}})

	if !slices.Contains(got.Spec.Flags, apiv1.ResourceFlagDiskless) {
		t.Errorf("a replica of a definition in a shared pool was given a disk: %v %v", got.Spec.Flags, got.Spec.Props)
	}
}

// fireAutoDiskful arms the auto-diskful timer of rd and fires it.
func fireAutoDiskful(t *testing.T, st store.Store, rd string) {
	t.Helper()

	t0 := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	rec := &controllerpkg.AutoDiskfulReconciler{Store: st, Now: func() time.Time { return t0 }}
	req := ctrl.Request{NamespacedName: types.NamespacedName{Name: rd}}

	_, err := rec.Reconcile(t.Context(), req)
	if err != nil {
		t.Fatalf("Reconcile (arm): %v", err)
	}

	rec.Now = func() time.Time { return t0.Add(6 * time.Minute) }

	_, err = rec.Reconcile(t.Context(), req)
	if err != nil {
		t.Fatalf("Reconcile (fire): %v", err)
	}
}

func disklessNodes(t *testing.T, st store.Store, rd string) []string {
	t.Helper()

	list, err := st.Resources().ListByDefinition(t.Context(), rd)
	if err != nil {
		t.Fatalf("list: %v", err)
	}

	var out []string

	for i := range list {
		if slices.Contains(list[i].Flags, apiv1.ResourceFlagDiskless) {
			out = append(out, list[i].NodeName)
		}
	}

	slices.Sort(out)

	return out
}

func TestAutoDiskfulTimerSkipsSharedDefinition(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	st := store.NewInMemory()
	rd := seedAutoDiskfulFixture(t, ctx, st, 2, "", "5", []string{"n1"}, []string{"n2", "n3"})

	err := st.StoragePools().Create(ctx, &apiv1.StoragePool{
		StoragePoolName: "san", NodeName: "n1", ProviderKind: apiv1.StoragePoolKindSharedLVM, SharedSpaceID: "san-a",
	})
	if err != nil {
		t.Fatalf("seed shared pool: %v", err)
	}

	err = st.Resources().PatchResourceSpec(ctx, rd.Name, "n1", func(res *apiv1.Resource) error {
		res.Props = map[string]string{apiv1.KeyStorPoolName: "san"}

		return nil
	})
	if err != nil {
		t.Fatalf("pin n1 to the shared pool: %v", err)
	}

	fireAutoDiskful(t, st, rd.Name)

	if got := disklessNodes(t, st, rd.Name); !slices.Equal(got, []string{"n2", "n3"}) {
		t.Fatalf("diskless replicas after the timer fired: %v; a shared definition must be left alone", got)
	}
}

// A node whose only pool is shared is no target for a promotion: a volume
// in a shared pool is created by the space's coordinator only.
func TestAutoDiskfulTimerNeverTargetsSharedPool(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	st := store.NewInMemory()
	rd := seedAutoDiskfulFixture(t, ctx, st, 2, "", "5", []string{"n1"}, []string{"n2", "n3"})

	for _, n := range []string{"n2", "n3"} {
		err := st.StoragePools().Delete(ctx, n, "pool")
		if err != nil {
			t.Fatalf("drop local pool on %s: %v", n, err)
		}

		err = st.StoragePools().Create(ctx, &apiv1.StoragePool{
			StoragePoolName: "san", NodeName: n, ProviderKind: apiv1.StoragePoolKindSharedLVMQcow2, SharedSpaceID: "san-a",
		})
		if err != nil {
			t.Fatalf("seed shared pool: %v", err)
		}
	}

	fireAutoDiskful(t, st, rd.Name)

	if got := disklessNodes(t, st, rd.Name); !slices.Equal(got, []string{"n2", "n3"}) {
		t.Fatalf("diskless replicas after the timer fired: %v; nothing may be promoted into a shared pool", got)
	}
}
