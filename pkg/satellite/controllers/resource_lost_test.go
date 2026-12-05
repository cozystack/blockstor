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

package controllers

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/satellite"
	"github.com/cozystack/blockstor/pkg/storage"
)

// docs/storage-pool-lost.md 4.1: a live replica of a lost pool is not
// applied over and over against ErrPoolLost. It gets the StorageLost
// condition once, runs no command, and is not requeued.
func TestALiveReplicaOfALostPoolIsHeldWithoutRetries(t *testing.T) {
	t.Parallel()

	const (
		node   = "n1"
		pool   = "lvm"
		rdName = "pvc-lost"
	)

	res := &blockstoriov1alpha1.Resource{
		ObjectMeta: metav1.ObjectMeta{Name: rdName + "." + node, Finalizers: []string{SatelliteResourceFinalizer}},
		Spec:       blockstoriov1alpha1.ResourceSpec{NodeName: node, ResourceDefinitionName: rdName, StoragePool: pool},
	}
	sp := &blockstoriov1alpha1.StoragePool{
		ObjectMeta: metav1.ObjectMeta{Name: pool + "." + node},
		Spec: blockstoriov1alpha1.StoragePoolSpec{
			NodeName: node, PoolName: pool, ProviderKind: "LVM",
			Lost: &blockstoriov1alpha1.StorageLost{At: metav1.Now(), Requester: "CN=ops", Pool: node + "/" + pool},
		},
	}

	patches := 0
	base := fake.NewClientBuilder().WithScheme(newToggleDiskTestScheme(t)).
		WithObjects(makeStorageOnlyRD(rdName), res, sp).
		WithStatusSubresource(&blockstoriov1alpha1.Resource{}).
		WithInterceptorFuncs(interceptor.Funcs{
			SubResourcePatch: func(ctx context.Context, cli client.Client, sub string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
				patches++

				// The fake client takes no apply patch: store what it asks.
				applied, _ := obj.(*blockstoriov1alpha1.Resource)

				var live blockstoriov1alpha1.Resource
				if err := cli.Get(ctx, client.ObjectKeyFromObject(obj), &live); err != nil {
					return fmt.Errorf("get: %w", err)
				}

				live.Status.Conditions = applied.Status.Conditions

				if err := cli.Status().Update(ctx, &live); err != nil {
					return fmt.Errorf("update: %w", err)
				}

				return nil
			},
		}).Build()

	fx := storage.NewFakeExec()
	reconciler := &ResourceReconciler{Client: base, Config: Config{
		NodeName: node,
		Apply: satellite.NewReconciler(satellite.ReconcilerConfig{
			Providers: map[string]storage.Provider{pool: satellite.NewLostProvider("LVM")}, NodeName: node,
		}),
		Exec: fx, APIReader: base,
	}}

	for range 3 {
		result, err := reconciler.Reconcile(t.Context(), ctrl.Request{NamespacedName: types.NamespacedName{Name: res.Name}})
		if err != nil || result.Requeue || result.RequeueAfter != 0 { //nolint:staticcheck // Requeue is read to prove it is unset
			t.Fatalf("reconcile of a replica of a lost pool: %+v %v", result, err)
		}
	}

	if patches != 1 {
		t.Errorf("%d status patches over three passes, want 1", patches)
	}

	var got blockstoriov1alpha1.Resource
	if err := base.Get(t.Context(), client.ObjectKeyFromObject(res), &got); err != nil {
		t.Fatal(err)
	}

	cond := meta.FindStatusCondition(got.Status.Conditions, blockstoriov1alpha1.ConditionStorageLost)
	if cond == nil || cond.Status != metav1.ConditionTrue || !strings.Contains(cond.Message, "CN=ops") ||
		got.Status.ApplyFailure != nil {
		t.Fatalf("status %+v", got.Status)
	}

	if calls := fx.CommandLines(); len(calls) != 0 {
		t.Fatalf("commands ran for a replica of a lost pool: %v", calls)
	}
}
