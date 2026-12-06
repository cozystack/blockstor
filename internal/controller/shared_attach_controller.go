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
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrlbuilder "sigs.k8s.io/controller-runtime/pkg/builder"
	ctrl "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	ctrlmgr "sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/naming"
	"github.com/cozystack/blockstor/pkg/sharedlun/attach"
	"github.com/cozystack/blockstor/pkg/sharedlun/door"
	"github.com/cozystack/blockstor/pkg/store"
)

// imageMoves counts the moves of each qcow2 image between nodes
// (docs/shared-lun-qcow2.md 9.5).
var imageMoves = promauto.With(metrics.Registry).NewCounterVec(prometheus.CounterOpts{
	Name: "blockstor_shared_volume_image_moves_total",
	Help: "Moves of a qcow2 volume's image from one node to the other since the controller started.",
}, []string{metricVolume})

// metricVolume is the label that names a shared volume in a metric.
const metricVolume = "volume"

// SharedAttachReconciler is the controller's part of the attach gate
// (docs/shared-lun.md 6.1): it is the one writer that drains
// attach.releasing on a node's epoch-qualified confirmation, drops a
// fenced entry once its node confirmed or is gone, releases a node whose
// attachment is being deleted, and keeps the wire's INACTIVE flag equal
// to "not in attach.nodes". For a qcow2 volume it moves the writer
// (docs/shared-lun-qcow2.md 9.2) and keeps the Contended condition.
type SharedAttachReconciler struct {
	ctrl.Client

	Store store.Store

	// Moves remembers the image moves for Contended; the zero value is
	// ready.
	Moves attach.Moves
	// Now is time.Now unless a test sets it.
	Now func() time.Time
}

// Reconcile implements reconcile.Reconciler for SharedVolumes.
func (r *SharedAttachReconciler) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	shared, ok := r.Store.(store.SharedStore)
	if !ok {
		return reconcile.Result{}, nil
	}

	vol, err := shared.SharedVolumes().Get(ctx, req.Name)
	if errors.Is(err, store.ErrNotFound) {
		r.Moves.Forget(req.Name)
		imageMoves.DeleteLabelValues(req.Name)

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

	moved := false

	_, err = shared.SharedVolumes().UpdateAttach(ctx, vol.Name,
		func(fresh *blockstoriov1alpha1.SharedVolume) (blockstoriov1alpha1.SharedVolumeAttach, bool, error) {
			change := attach.Settle(&fresh.Spec.Attach, reports)
			moved = false

			if !change.Changed {
				// One write at a time: the move is judged on an attach
				// that nothing else is changing (9.2, step 3).
				change = attach.MoveWriter(fresh, reports)
				moved = change.Changed
			}

			return change.Attach, change.Changed, nil
		})
	if err != nil && !errors.Is(err, store.ErrNotFound) {
		return reconcile.Result{}, fmt.Errorf("settle the attach of %s: %w", vol.Name, err)
	}

	result, err := r.syncContended(ctx, shared, &vol, moved && err == nil)
	if err != nil {
		return reconcile.Result{}, err
	}

	return result, r.syncInactive(ctx, shared, rdName, replicas)
}

// syncContended records a move of the image of a qcow2 volume and keeps
// its Contended condition (docs/shared-lun-qcow2.md 9.5): True while the
// image moved ContentionMoves times or more within ContentionWindow.
// While it is True the volume is looked at again after the window, so
// that the condition clears once the moves stop. A volume that was never
// contended gets no condition, which spares a status write per volume.
func (r *SharedAttachReconciler) syncContended(ctx context.Context, shared store.SharedStore,
	vol *blockstoriov1alpha1.SharedVolume, moved bool,
) (reconcile.Result, error) {
	if vol.Spec.Format != blockstoriov1alpha1.SharedVolumeFormatQcow2 {
		return reconcile.Result{}, nil
	}

	now := time.Now
	if r.Now != nil {
		now = r.Now
	}

	if moved {
		r.Moves.Record(vol.Name, now())
		imageMoves.WithLabelValues(vol.Name).Inc()
	}

	want := attach.Contended(r.Moves.Count(vol.Name, now()))

	var result reconcile.Result
	if want.Status == metav1.ConditionTrue {
		result.RequeueAfter = attach.ContentionWindow
	}

	cur := meta.FindStatusCondition(vol.Status.Conditions, want.Type)
	if cur == nil && want.Status != metav1.ConditionTrue {
		return result, nil
	}

	if cur != nil && cur.Status == want.Status && cur.Reason == want.Reason {
		return result, nil
	}

	err := shared.SharedVolumes().PatchStatus(ctx, vol.Name, func(status *blockstoriov1alpha1.SharedVolumeStatus) {
		meta.SetStatusCondition(&status.Conditions, want)
	})
	if err != nil && !errors.Is(err, store.ErrNotFound) {
		return reconcile.Result{}, fmt.Errorf("set Contended on %s: %w", vol.Name, err)
	}

	return result, nil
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
