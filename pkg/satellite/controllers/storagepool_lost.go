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
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/log"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/satellite"
)

// StoragePoolConditionStorageLost is True on a pool whose storage was
// declared lost (docs/storage-pool-lost.md 4.1).
const StoragePoolConditionStorageLost = "StorageLost"

// lostOrProbed serves a lost pool, or answers a pending probe request;
// done says the pass ends with result (docs/storage-pool-lost.md 4.4).
func (r *StoragePoolReconciler) lostOrProbed(ctx context.Context, pool *blockstoriov1alpha1.StoragePool) (ctrl.Result, bool) {
	if pool.Spec.Lost != nil {
		return r.holdLost(ctx, pool), true
	}

	if r.answerProbe(ctx, pool) {
		// The status write bumped the object; the next pass works on
		// the fresh one.
		return ctrl.Result{RequeueAfter: time.Second}, true
	}

	return ctrl.Result{}, false
}

// holdLost serves a pool whose storage was declared lost: its volumes are
// absent, so the pool's provider runs no storage operation, takes their
// deletion as done and refuses everything else. The pool reads missing
// with no capacity. Nothing of the backing is probed again.
func (r *StoragePoolReconciler) holdLost(ctx context.Context, pool *blockstoriov1alpha1.StoragePool) ctrl.Result {
	r.Config.Apply.RegisterProvider(pool.Spec.PoolName, satellite.NewLostProvider(pool.Spec.ProviderKind))

	lost := pool.Spec.Lost
	changed := meta.SetStatusCondition(&pool.Status.Conditions, metav1.Condition{
		Type: StoragePoolConditionStorageLost, Status: metav1.ConditionTrue, Reason: "DeclaredLost",
		Message: "declared lost at " + lost.At.UTC().Format(time.RFC3339) + " by " + lost.Requester + " on " + lost.Pool,
	})

	if !changed && pool.Status.PoolMissing && pool.Status.FreeCapacity == 0 && pool.Status.TotalCapacity == 0 {
		return ctrl.Result{}
	}

	pool.Status.PoolMissing = true
	pool.Status.FreeCapacity, pool.Status.TotalCapacity = 0, 0

	err := r.Status().Update(ctx, pool)
	if err != nil {
		log.FromContext(ctx).Info("Status.Update for a lost pool", "storagepool", pool.Name, "err", err)

		return ctrl.Result{RequeueAfter: time.Second}
	}

	return ctrl.Result{}
}
