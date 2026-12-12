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

package controllers_test

import (
	"testing"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/satellite/controllers"
	"github.com/cozystack/blockstor/pkg/satellite/intent"
	"github.com/cozystack/blockstor/pkg/storage"
)

// docs/storage-pool-lost.md 4.1, 4.6: a lost pool is served without its
// storage. The satellite runs no command on it, answers no probe, reads
// it missing with the StorageLost condition, and a replica of it deletes
// without the storage. Its finalizer goes without a probe of the backing.
func TestASatelliteServesALostPoolWithoutItsStorage(t *testing.T) {
	t.Parallel()

	pool := probedPool(apiv1.StoragePoolKindLVM, "tok", map[string]string{"StorDriver/LvmVg": "vg"})
	pool.Spec.Lost = &blockstoriov1alpha1.StorageLost{At: metav1.Now(), Requester: "admin", Pool: "n1/lvm"}
	pool.Status.FreeCapacity, pool.Status.TotalCapacity = 100, 200

	cli := fake.NewClientBuilder().WithScheme(newStoragePoolScheme(t)).
		WithStatusSubresource(&blockstoriov1alpha1.StoragePool{}).WithObjects(pool).Build()

	fx := storage.NewFakeExec()
	apply := newSatelliteReconcilerForTests()
	reconciler := &controllers.StoragePoolReconciler{Client: cli, Config: controllers.Config{
		NodeName: "n1", Apply: apply, Exec: fx, ProbeHost: probeHost{}, KernelStatus: kernelStates{},
	}}

	req := ctrl.Request{NamespacedName: types.NamespacedName{Name: "lvm.n1"}}
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatal(err)
	}

	var got blockstoriov1alpha1.StoragePool
	if err := cli.Get(t.Context(), client.ObjectKey{Name: "lvm.n1"}, &got); err != nil {
		t.Fatal(err)
	}

	if !got.Status.PoolMissing || got.Status.TotalCapacity != 0 || got.Status.Probe != nil ||
		!meta.IsStatusConditionTrue(got.Status.Conditions, controllers.StoragePoolConditionStorageLost) {
		t.Fatalf("status %+v", got.Status)
	}

	resp, err := apply.DeleteResource(t.Context(), &intent.DeleteResourceRequest{
		Name: "pvc-a", StoragePool: "lvm", VolumeNumbers: []int32{0},
	})
	if err != nil || !resp.GetOk() {
		t.Fatalf("delete of a replica in the lost pool: %v %+v", err, resp)
	}

	if err := cli.Delete(t.Context(), &got); err != nil {
		t.Fatal(err)
	}

	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatal(err)
	}

	if err := cli.Get(t.Context(), client.ObjectKey{Name: "lvm.n1"}, &got); err == nil {
		t.Fatalf("the finalizer stayed: %v", got.Finalizers)
	}

	if calls := fx.CommandLines(); len(calls) != 0 {
		t.Fatalf("commands ran on a lost pool: %v", calls)
	}
}
