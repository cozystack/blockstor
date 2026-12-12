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

package controller

import (
	"context"
	"errors"
	"fmt"
	"time"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/naming"
	"github.com/cozystack/blockstor/pkg/store"
)

// StoragePoolReconciler is intentionally minimal. StoragePool CRDs in
// blockstor describe a per-node storage pool; the satellite is the
// authority on capacity, traits, and reachability. On every Apply
// reconcile the satellite re-publishes the pool's status (free /
// total / supportsSnapshots) into the CRD via gRPC + the controller's
// store-side Status writer. Nothing for a controller-runtime
// reconciler to do here — driving capacity from the K8s side would
// just race the satellite's authoritative view.
//
// We keep the reconciler registered (rather than dropping it) so the
// controller-runtime manager owns the watch + cache the REST handlers
// also share — that's how the scheme stays consistent when other
// controllers (RG, RD) need to look up a StoragePool indirectly.
//
// Its one job is the end state of `sp lost` (docs/storage-pool-lost.md
// 4.3): a pool declared lost is removed once no replica and no snapshot
// volume is left in it, as upstream's `node lost` leaves a pool.
type StoragePoolReconciler struct {
	client.Client
	Scheme *runtime.Scheme

	// Store reads the replicas and snapshots of a lost pool and removes
	// it; nil leaves lost pools to the operator.
	Store store.Store
}

// lostPoolRecheck is how often a lost pool with volumes left is looked
// at again. The deletion of a replica wakes its pool at once; that of a
// snapshot, whose object does not name the pool, waits for the recheck.
const lostPoolRecheck = 30 * time.Second

// +kubebuilder:rbac:groups=blockstor.org,resources=storagepools,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=blockstor.org,resources=storagepools/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=blockstor.org,resources=storagepools/finalizers,verbs=update

// Reconcile removes a lost pool that is empty. Every other pool is the
// satellite's: it is authoritative on capacity, traits and reachability.
func (r *StoragePoolReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	if r.Store == nil {
		return ctrl.Result{}, nil
	}

	var pool blockstoriov1alpha1.StoragePool

	err := r.Get(ctx, req.NamespacedName, &pool)
	if err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	if pool.Spec.Lost == nil || !pool.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil
	}

	left, err := lostPoolContents(ctx, r.Store, pool.Spec.NodeName, pool.Spec.PoolName)
	if err != nil {
		return ctrl.Result{}, err
	}

	// A shared pool's row also waits for the space's snapshots and
	// layers, which no replica holds, so the record of the loss stays
	// while they name the space (docs/shared-lun-snapshots.md, the lost
	// space).
	if pool.Spec.SharedSpaceID != "" {
		more, err := spaceDependants(ctx, r.Client, pool.Spec.SharedSpaceID, false)
		if err != nil {
			return ctrl.Result{}, err
		}

		left = append(left, more...)
	}

	if len(left) > 0 {
		return ctrl.Result{RequeueAfter: lostPoolRecheck}, nil
	}

	err = r.Store.StoragePools().Delete(ctx, pool.Spec.NodeName, pool.Spec.PoolName)
	if err != nil && !errors.Is(err, store.ErrNotFound) {
		return ctrl.Result{}, fmt.Errorf("remove the empty lost pool %s: %w", pool.Name, err)
	}

	err = store.UnregisterSharedPool(ctx, r.Store, pool.Spec.NodeName, pool.Spec.SharedSpaceID)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("unregister the lost pool %s from its space: %w", pool.Name, err)
	}

	logf.FromContext(ctx).Info("removed the empty lost storage pool", "pool", pool.Name, "lost", pool.Spec.Lost.Pool)

	return ctrl.Result{}, nil
}

// lostPoolContents names the replicas and snapshots still in the pool.
func lostPoolContents(ctx context.Context, st store.Store, node, pool string) ([]string, error) {
	replicas, err := store.ReplicasInPool(ctx, st, node, pool)
	if err != nil {
		return nil, fmt.Errorf("replicas in %s on %s: %w", pool, node, err)
	}

	snapshots, err := store.SnapshotsInPool(ctx, st, node, pool)
	if err != nil {
		return nil, fmt.Errorf("snapshots in %s on %s: %w", pool, node, err)
	}

	return append(replicas, snapshots...), nil
}

// SetupWithManager sets up the controller with the Manager. The deletion
// of a replica wakes the pool it was in, which may be lost and now empty.
func (r *StoragePoolReconciler) SetupWithManager(mgr ctrl.Manager) error {
	deletesOnly := predicate.Funcs{
		CreateFunc:  func(event.CreateEvent) bool { return false },
		UpdateFunc:  func(event.UpdateEvent) bool { return false },
		DeleteFunc:  func(event.DeleteEvent) bool { return true },
		GenericFunc: func(event.GenericEvent) bool { return false },
	}

	return ctrl.NewControllerManagedBy(mgr).
		For(&blockstoriov1alpha1.StoragePool{}).
		Watches(&blockstoriov1alpha1.Resource{},
			handler.EnqueueRequestsFromMapFunc(poolOfReplica),
			builder.WithPredicates(deletesOnly)).
		Watches(&blockstoriov1alpha1.SharedLayer{},
			handler.EnqueueRequestsFromMapFunc(r.poolsOfLayer),
			builder.WithPredicates(deletesOnly)).
		Named("storagepool").
		Complete(r)
}

// poolsOfLayer maps a layer to the pools of its space, whose rows wait
// for it when the space is lost.
func (r *StoragePoolReconciler) poolsOfLayer(ctx context.Context, obj client.Object) []reconcile.Request {
	item, ok := obj.(*blockstoriov1alpha1.SharedLayer)
	if !ok {
		return nil
	}

	var pools blockstoriov1alpha1.StoragePoolList

	err := r.List(ctx, &pools)
	if err != nil {
		return nil
	}

	var out []reconcile.Request

	for i := range pools.Items {
		if pools.Items[i].Spec.SharedSpaceID == item.Spec.SharedSpaceID {
			out = append(out, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&pools.Items[i])})
		}
	}

	return out
}

// poolOfReplica maps a replica to the object name of its pool.
func poolOfReplica(_ context.Context, obj client.Object) []reconcile.Request {
	res, ok := obj.(*blockstoriov1alpha1.Resource)
	if !ok || res.Spec.StoragePool == "" || res.Spec.NodeName == "" {
		return nil
	}

	name := naming.Key(res.Spec.StoragePool + "." + res.Spec.NodeName)

	return []reconcile.Request{{NamespacedName: types.NamespacedName{Name: name}}}
}
