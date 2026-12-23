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
	"slices"
	"time"

	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
)

// SharedSpaceLostFinalizer holds a lost space's object, the record of
// the loss, while anything still names the space
// (docs/shared-lun-snapshots.md, the lost space). Only a lost space
// carries it: the deletion of a working space is as it was.
const SharedSpaceLostFinalizer = "blockstor.org/shared-space-lost"

// lostSpaceRecheck is how often a deleted lost space is looked at while
// something still names it.
const lostSpaceRecheck = 30 * time.Second

// SharedSpaceLostReconciler keeps a lost space's object until no pool
// row, volume, layer or snapshot names the space.
type SharedSpaceLostReconciler struct {
	client.Client
}

// Reconcile implements reconcile.Reconciler for SharedSpaces.
func (r *SharedSpaceLostReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var space blockstoriov1alpha1.SharedSpace

	err := r.Get(ctx, req.NamespacedName, &space)
	if err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	if space.DeletionTimestamp.IsZero() {
		if space.Spec.Lost == nil || slices.Contains(space.Finalizers, SharedSpaceLostFinalizer) {
			return ctrl.Result{}, nil
		}

		controllerutil.AddFinalizer(&space, SharedSpaceLostFinalizer)

		return ctrl.Result{}, r.update(ctx, &space)
	}

	if !slices.Contains(space.Finalizers, SharedSpaceLostFinalizer) {
		return ctrl.Result{}, nil
	}

	left, err := spaceDependants(ctx, r.Client, space.Name, true)
	if err != nil {
		return ctrl.Result{}, err
	}

	if len(left) > 0 {
		logf.FromContext(ctx).V(1).Info("a deleted lost space is still named", "space", space.Name, "by", left)

		return ctrl.Result{RequeueAfter: lostSpaceRecheck}, nil
	}

	controllerutil.RemoveFinalizer(&space, SharedSpaceLostFinalizer)

	return ctrl.Result{}, r.update(ctx, &space)
}

func (r *SharedSpaceLostReconciler) update(ctx context.Context, space *blockstoriov1alpha1.SharedSpace) error {
	err := r.Update(ctx, space)
	if err != nil {
		return fmt.Errorf("update the finalizers of shared space %s: %w", space.Name, err)
	}

	return nil
}

// spaceDependants names what still names the space: its shared
// snapshots and layers, and with all, its pool rows and volumes.
func spaceDependants(ctx context.Context, cli client.Reader, spaceID string, all bool) ([]string, error) {
	var (
		snaps  blockstoriov1alpha1.SnapshotList
		layers blockstoriov1alpha1.SharedLayerList
		out    []string
	)

	err := cli.List(ctx, &snaps, client.MatchingLabels{blockstoriov1alpha1.SnapshotLabelSharedSpace: spaceID})
	if err != nil {
		return nil, fmt.Errorf("list the snapshots of %s: %w", spaceID, err)
	}

	for i := range snaps.Items {
		out = append(out, "snapshot "+snaps.Items[i].Name)
	}

	err = cli.List(ctx, &layers)
	if err != nil {
		return nil, fmt.Errorf("list shared layers: %w", err)
	}

	for i := range layers.Items {
		if layers.Items[i].Spec.SharedSpaceID == spaceID {
			out = append(out, "layer "+layers.Items[i].Name)
		}
	}

	if !all {
		return out, nil
	}

	more, err := spacePoolsAndVolumes(ctx, cli, spaceID)
	if err != nil {
		return nil, err
	}

	return append(out, more...), nil
}

// spacePoolsAndVolumes names the space's pool rows and volumes.
func spacePoolsAndVolumes(ctx context.Context, cli client.Reader, spaceID string) ([]string, error) {
	var (
		pools blockstoriov1alpha1.StoragePoolList
		vols  blockstoriov1alpha1.SharedVolumeList
		out   []string
	)

	err := cli.List(ctx, &pools)
	if err != nil {
		return nil, fmt.Errorf("list storage pools: %w", err)
	}

	for i := range pools.Items {
		if pools.Items[i].Spec.SharedSpaceID == spaceID {
			out = append(out, "pool "+pools.Items[i].Name)
		}
	}

	err = cli.List(ctx, &vols)
	if err != nil {
		return nil, fmt.Errorf("list shared volumes: %w", err)
	}

	for i := range vols.Items {
		if vols.Items[i].Spec.SharedSpaceID == spaceID {
			out = append(out, "volume "+vols.Items[i].Name)
		}
	}

	return out, nil
}

// spaceOfObject maps a layer, volume or pool row to its space.
func spaceOfObject(_ context.Context, obj client.Object) []reconcile.Request {
	switch o := obj.(type) {
	case *blockstoriov1alpha1.SharedLayer:
		return spaceRequest(o.Spec.SharedSpaceID)
	case *blockstoriov1alpha1.SharedVolume:
		return spaceRequest(o.Spec.SharedSpaceID)
	case *blockstoriov1alpha1.StoragePool:
		return spaceRequest(o.Spec.SharedSpaceID)
	default:
		return nil
	}
}

func spaceRequest(spaceID string) []reconcile.Request {
	if spaceID == "" {
		return nil
	}

	return []reconcile.Request{{NamespacedName: types.NamespacedName{Name: spaceID}}}
}

// SetupWithManager sets up the controller with the Manager. The deletion
// of anything that names a space wakes it.
func (r *SharedSpaceLostReconciler) SetupWithManager(mgr ctrl.Manager) error {
	deletesOnly := predicate.Funcs{
		CreateFunc:  func(event.CreateEvent) bool { return false },
		UpdateFunc:  func(event.UpdateEvent) bool { return false },
		DeleteFunc:  func(event.DeleteEvent) bool { return true },
		GenericFunc: func(event.GenericEvent) bool { return false },
	}
	byLabel := func(_ context.Context, obj client.Object) []reconcile.Request {
		return spaceRequest(obj.GetLabels()[blockstoriov1alpha1.SnapshotLabelSharedSpace])
	}

	err := ctrl.NewControllerManagedBy(mgr).
		For(&blockstoriov1alpha1.SharedSpace{}).
		Watches(&blockstoriov1alpha1.SharedLayer{}, handler.EnqueueRequestsFromMapFunc(spaceOfObject),
			builder.WithPredicates(deletesOnly)).
		Watches(&blockstoriov1alpha1.SharedVolume{}, handler.EnqueueRequestsFromMapFunc(spaceOfObject),
			builder.WithPredicates(deletesOnly)).
		Watches(&blockstoriov1alpha1.StoragePool{}, handler.EnqueueRequestsFromMapFunc(spaceOfObject),
			builder.WithPredicates(deletesOnly)).
		Watches(&blockstoriov1alpha1.Snapshot{}, handler.EnqueueRequestsFromMapFunc(byLabel),
			builder.WithPredicates(deletesOnly)).
		Named("shared-space-lost").
		Complete(r)
	if err != nil {
		return fmt.Errorf("set up shared-space-lost: %w", err)
	}

	return nil
}
