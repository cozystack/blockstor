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
	"fmt"

	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlcontroller "sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/poollost"
	"github.com/cozystack/blockstor/pkg/store/k8s"
)

// lostRequestWorkers is how many requests are decided at once. A
// decision waits up to poollost.DefaultProbeWait for probe answers, so
// it runs on its own workers rather than hold up the pools' cleanup.
const lostRequestWorkers = 4

// +kubebuilder:rbac:groups=blockstor.org,resources=storagepools,verbs=get;list;watch;update;patch
// +kubebuilder:rbac:groups=blockstor.org,resources=storagepools/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=blockstor.org,resources=sharedspaces,verbs=get;list;watch;update;patch
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch

// StoragePoolLostReconciler decides the requests to declare a pool's
// storage lost (docs/storage-pool-lost.md 3): it probes the satellites,
// applies the checks of 4.4, records the loss when they pass, and
// answers in the pool's status either way.
type StoragePoolLostReconciler struct {
	client.Client

	// APIReader reads the pool past the cache before a decision, so an
	// answer the cache does not show yet is not decided twice; nil
	// reads through the client.
	APIReader client.Reader

	// Decider runs the probes and the checks.
	Decider *poollost.Decider
}

// Reconcile decides the pool's request when it has one not answered yet.
func (r *StoragePoolLostReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var pool blockstoriov1alpha1.StoragePool

	err := r.Get(ctx, req.NamespacedName, &pool)
	if err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	if !lostRequestPending(&pool) {
		return ctrl.Result{}, nil
	}

	if r.APIReader != nil {
		err = r.APIReader.Get(ctx, req.NamespacedName, &pool)
		if err != nil {
			return ctrl.Result{}, client.IgnoreNotFound(err)
		}

		if !lostRequestPending(&pool) {
			return ctrl.Result{}, nil
		}
	}

	// The decision works on the pool as just read, not on the cache's.
	wire := k8s.StoragePoolToWire(&pool)

	err = r.Decider.AnswerPool(ctx, &wire)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("decide the lost request of %s: %w", pool.Name, err)
	}

	return ctrl.Result{}, nil
}

// lostRequestPending tells whether the pool carries a request that is
// not answered yet.
func lostRequestPending(pool *blockstoriov1alpha1.StoragePool) bool {
	want, got := pool.Spec.LostRequest, pool.Status.LostRequest
	if want == nil || !pool.DeletionTimestamp.IsZero() {
		return false
	}

	// To the second: the API drops the fraction of a time it writes, so
	// the answer to a request whose at carried one reads back without it.
	return got == nil || got.Requester != want.Requester || !apiv1.SameSecond(got.At.Time, want.At.Time)
}

// SetupWithManager sets up the controller with the Manager.
func (r *StoragePoolLostReconciler) SetupWithManager(mgr ctrl.Manager) error {
	pending := predicate.NewPredicateFuncs(func(obj client.Object) bool {
		pool, ok := obj.(*blockstoriov1alpha1.StoragePool)

		return ok && lostRequestPending(pool)
	})

	return ctrl.NewControllerManagedBy(mgr).
		For(&blockstoriov1alpha1.StoragePool{}, builder.WithPredicates(pending)).
		WithOptions(ctrlcontroller.Options{MaxConcurrentReconciles: lostRequestWorkers}).
		Named("storagepool-lost").
		Complete(r)
}
