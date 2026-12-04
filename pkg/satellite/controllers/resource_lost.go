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

	"github.com/cockroachdb/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
)

// storageLostFieldOwner owns the StorageLost condition of a replica.
const storageLostFieldOwner = "blockstor-satellite-storage-lost"

// holdLostReplica answers a live replica of a lost pool with a steady
// state instead of an apply (docs/storage-pool-lost.md 4.1): no storage
// operation and no DRBD change runs, the replica carries the StorageLost
// condition, and nothing is requeued. The replica's deletion is the next
// event that does something.
func (r *ResourceReconciler) holdLostReplica(
	ctx context.Context, res *blockstoriov1alpha1.Resource, pool *blockstoriov1alpha1.StoragePool,
) (ctrl.Result, error) {
	lost := pool.Spec.Lost
	message := "storage pool " + pool.Spec.PoolName + " on " + pool.Spec.NodeName + " was declared lost at " +
		lost.At.UTC().Format(time.RFC3339) + " by " + lost.Requester +
		"; nothing runs on this replica until it is deleted"

	current := meta.FindStatusCondition(res.Status.Conditions, blockstoriov1alpha1.ConditionStorageLost)
	if current != nil && current.Status == metav1.ConditionTrue && current.Message == message {
		return ctrl.Result{}, nil
	}

	apply := &blockstoriov1alpha1.Resource{
		TypeMeta: metav1.TypeMeta{
			Kind:       resourceKind,
			APIVersion: blockstoriov1alpha1.GroupVersion.String(),
		},
		ObjectMeta: metav1.ObjectMeta{Name: res.Name},
		Status: blockstoriov1alpha1.ResourceStatus{
			Conditions: []metav1.Condition{{
				Type:               blockstoriov1alpha1.ConditionStorageLost,
				Status:             metav1.ConditionTrue,
				Reason:             "PoolDeclaredLost",
				Message:            message,
				LastTransitionTime: metav1.Now(),
			}},
		},
	}

	err := r.Status().Patch(ctx, apply,
		client.Apply, //nolint:staticcheck // SA1019: applyconfiguration-gen output not yet available for our CRDs
		client.FieldOwner(storageLostFieldOwner))
	if err != nil {
		return ctrl.Result{}, errors.Wrapf(err, "ssa StorageLost Condition on Resource %s", res.Name)
	}

	log.FromContext(ctx).Info("holding a replica of a lost storage pool until it is deleted",
		"resource", res.Name, "pool", pool.Spec.PoolName)

	return ctrl.Result{}, nil
}
