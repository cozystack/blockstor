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
	"slices"

	ctrlbuilder "sigs.k8s.io/controller-runtime/pkg/builder"
	ctrl "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	ctrlmgr "sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/naming"
	"github.com/cozystack/blockstor/pkg/sharedlun/attach"
	"github.com/cozystack/blockstor/pkg/sharedlun/door"
	"github.com/cozystack/blockstor/pkg/store"
)

// SharedAttachReconciler is the controller's part of the attach gate
// (docs/shared-lun.md 6.1): it is the one writer that drains
// attach.releasing on a node's epoch-qualified confirmation, drops a
// fenced entry once its node confirmed or is gone, releases a node whose
// attachment is being deleted, and keeps the wire's INACTIVE flag equal
// to "not in attach.nodes".
type SharedAttachReconciler struct {
	ctrl.Client

	Store store.Store
}

// Reconcile implements reconcile.Reconciler for SharedVolumes.
func (r *SharedAttachReconciler) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	shared, ok := r.Store.(store.SharedStore)
	if !ok {
		return reconcile.Result{}, nil
	}

	vol, err := shared.SharedVolumes().Get(ctx, req.Name)
	if errors.Is(err, store.ErrNotFound) {
		return reconcile.Result{}, nil
	}

	if err != nil {
		return reconcile.Result{}, fmt.Errorf("get shared volume %s: %w", req.Name, err)
	}

	rdName := vol.Spec.ResourceDefinition

	replicas, err := r.Store.Resources().ListByDefinition(ctx, rdName)
	if err != nil && !errors.Is(err, store.ErrNotFound) {
		return reconcile.Result{}, fmt.Errorf("list resources of %s: %w", rdName, err)
	}

	reports := door.Reports(ctx, r.Store, replicas, &vol)

	_, err = shared.SharedVolumes().UpdateAttach(ctx, vol.Name,
		func(fresh *blockstoriov1alpha1.SharedVolume) (blockstoriov1alpha1.SharedVolumeAttach, bool, error) {
			change := attach.Settle(&fresh.Spec.Attach, reports)
			if !change.Changed {
				// One write at a time: the move is judged on an attach
				// that nothing else is changing (9.2, step 3).
				change = attach.MoveWriter(fresh, reports)
			}

			return change.Attach, change.Changed, nil
		})
	if err != nil && !errors.Is(err, store.ErrNotFound) {
		return reconcile.Result{}, fmt.Errorf("settle the attach of %s: %w", vol.Name, err)
	}

	return reconcile.Result{}, r.syncInactive(ctx, shared, rdName, replicas)
}

// syncInactive sets INACTIVE on exactly the replicas of rdName whose node
// is in attach.nodes of none of the definition's volumes, and rewrites it
// when someone changed it (6.1). Satellites do not read it for shared
// pools; it is what LINSTOR clients see.
func (r *SharedAttachReconciler) syncInactive(ctx context.Context, shared store.SharedStore, rdName string,
	replicas []apiv1.Resource,
) error {
	all, err := shared.SharedVolumes().List(ctx)
	if err != nil {
		return fmt.Errorf("list shared volumes: %w", err)
	}

	var vols []blockstoriov1alpha1.SharedVolume

	for i := range all {
		if naming.Same(all[i].Spec.ResourceDefinition, rdName) {
			vols = append(vols, all[i])
		}
	}

	for i := range replicas {
		res := &replicas[i]
		want := attach.Inactive(vols, res.NodeName)

		if slices.Contains(res.Flags, apiv1.ResourceFlagInactive) == want || slices.Contains(res.Flags, apiv1.ResourceFlagDelete) {
			continue
		}

		err = r.Store.Resources().PatchResourceSpec(ctx, rdName, res.NodeName, func(live *apiv1.Resource) error {
			live.Flags = slices.DeleteFunc(live.Flags, func(f string) bool { return f == apiv1.ResourceFlagInactive })
			if want {
				live.Flags = append(live.Flags, apiv1.ResourceFlagInactive)
			}

			return nil
		})
		if err != nil && !errors.Is(err, store.ErrNotFound) {
			return fmt.Errorf("set INACTIVE on %s/%s: %w", rdName, res.NodeName, err)
		}
	}

	return nil
}

// SetupWithManager watches SharedVolumes, the Resources of their
// definitions, and blockstor Nodes, whose deletion can drop a fenced
// entry.
func (r *SharedAttachReconciler) SetupWithManager(mgr ctrlmgr.Manager) error {
	err := ctrlbuilder.ControllerManagedBy(mgr).
		For(&blockstoriov1alpha1.SharedVolume{}).
		Watches(&blockstoriov1alpha1.Resource{}, handler.EnqueueRequestsFromMapFunc(r.volumesOfResource)).
		Watches(&blockstoriov1alpha1.Node{}, handler.EnqueueRequestsFromMapFunc(r.allVolumes)).
		Named("shared-attach").
		Complete(r)
	if err != nil {
		return fmt.Errorf("set up shared-attach: %w", err)
	}

	return nil
}

// volumesOfResource maps a Resource to the SharedVolumes of its
// definition.
func (r *SharedAttachReconciler) volumesOfResource(ctx context.Context, obj ctrl.Object) []reconcile.Request {
	res, ok := obj.(*blockstoriov1alpha1.Resource)
	if !ok {
		return nil
	}

	var list blockstoriov1alpha1.SharedVolumeList

	err := r.List(ctx, &list)
	if err != nil {
		return nil
	}

	var out []reconcile.Request

	for i := range list.Items {
		if naming.Same(list.Items[i].Spec.ResourceDefinition, res.Spec.ResourceDefinitionName) {
			out = append(out, reconcile.Request{NamespacedName: ctrl.ObjectKeyFromObject(&list.Items[i])})
		}
	}

	return out
}

// allVolumes maps a Node to every SharedVolume: a node's comings and
// goings change the reports of every volume that names it, and there are
// few volumes per node event.
func (r *SharedAttachReconciler) allVolumes(ctx context.Context, _ ctrl.Object) []reconcile.Request {
	var list blockstoriov1alpha1.SharedVolumeList

	err := r.List(ctx, &list)
	if err != nil {
		return nil
	}

	out := make([]reconcile.Request, 0, len(list.Items))
	for i := range list.Items {
		out = append(out, reconcile.Request{NamespacedName: ctrl.ObjectKeyFromObject(&list.Items[i])})
	}

	return out
}
