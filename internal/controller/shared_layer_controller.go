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

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/sharedlun/attach"
	"github.com/cozystack/blockstor/pkg/sharedlun/coordinator"
	"github.com/cozystack/blockstor/pkg/sharedlun/layer"
	"github.com/cozystack/blockstor/pkg/sharedlun/take"
	"github.com/cozystack/blockstor/pkg/store"
)

// SharedLayerReconciler keeps a layer's dependants and its Hidden
// condition, removes a layer nothing references (docs/shared-lun-
// snapshots.md S14, S22), and drops its finalizer once the coordinator
// removed its LV.
type SharedLayerReconciler struct {
	client.Client

	Shared store.SharedStore
	// Store reads the reports of the volumes' nodes, which say when a
	// layer a failed take left Freezing can no longer be written; nil
	// settles no layer.
	Store store.Store
	// Now is the clock the merge holds are compared with; nil means
	// time.Now.
	Now func() time.Time
}

// sharedLayerSettlePoll is how often a layer a failed take left Freezing
// is looked at again while a node may still write it: node reports do
// not enqueue layers.
const sharedLayerSettlePoll = 10 * time.Second

// Reconcile implements reconcile.Reconciler for SharedLayers.
func (r *SharedLayerReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var item blockstoriov1alpha1.SharedLayer

	err := r.Get(ctx, req.NamespacedName, &item)
	if err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	space, lost, err := lostSpace(ctx, r.Client, item.Spec.SharedSpaceID)
	if err != nil {
		return ctrl.Result{}, err
	}

	if !item.DeletionTimestamp.IsZero() {
		return r.release(ctx, &item, space, lost)
	}

	world, err := r.world(ctx)
	if err != nil {
		return ctrl.Result{}, err
	}

	graph := world.Graph()

	err = r.report(ctx, &item, graph)
	if err != nil {
		return ctrl.Result{}, err
	}

	// A layer a volume still releases is referenced: nothing else
	// moves it until the drop is confirmed (7.2).
	left, err := r.drain(ctx, &item)
	if err != nil || left {
		return ctrl.Result{RequeueAfter: sharedLayerSettlePoll}, err
	}

	if !lost && item.Status.Phase != blockstoriov1alpha1.SharedLayerPhaseReady {
		return r.settle(ctx, &item)
	}

	// A removal a pass left half done is finished on direct reads
	// whatever the cache says: kept if referenced, which clears the mark
	// that refuses every new reference, or confirmed and deleted (S22).
	if item.Spec.Removing {
		return ctrl.Result{}, r.remove(ctx, item.Name)
	}

	if !lost && graph.Referenced(item.Name) {
		return r.scheduleMerge(ctx, &item, world)
	}

	// A pass over the cache only proposes a removal; TryRemove decides on
	// direct reads. A layer that is not Ready yet belongs to a take in
	// progress, except in a lost space, where no take completes.
	if graph.Referenced(item.Name) {
		return ctrl.Result{}, nil
	}

	return ctrl.Result{}, r.remove(ctx, item.Name)
}

// settle makes Ready a layer a take that failed after its switch left
// Freezing or unmarked under the tops of the volumes that hold it. A
// layer no chain holds belongs to a take still in progress, or to none.
func (r *SharedLayerReconciler) settle(ctx context.Context, item *blockstoriov1alpha1.SharedLayer) (ctrl.Result, error) {
	if r.Store == nil {
		return ctrl.Result{}, nil
	}

	vols, err := r.Shared.SharedVolumes().List(ctx)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("list shared volumes: %w", err)
	}

	var holding []*blockstoriov1alpha1.SharedVolume

	for i := range vols {
		if slices.ContainsFunc(vols[i].Spec.Chain, func(e blockstoriov1alpha1.SharedChainEntry) bool {
			return e.Layer == item.Name
		}) {
			holding = append(holding, &vols[i])
		}
	}

	if len(holding) == 0 {
		return ctrl.Result{}, nil
	}

	settled, err := take.Settle(ctx, r.Shared, func(ctx context.Context, vol *blockstoriov1alpha1.SharedVolume) (attach.Reports, error) {
		return volumeReports(ctx, r.Store, vol)
	}, holding, item.Name)
	if err != nil || settled {
		return ctrl.Result{}, err
	}

	return ctrl.Result{RequeueAfter: sharedLayerSettlePoll}, nil
}

// world is every volume, layer, snapshot reference and space, from the
// cache.
func (r *SharedLayerReconciler) world(ctx context.Context) (*layer.World, error) {
	vols, err := r.Shared.SharedVolumes().List(ctx)
	if err != nil {
		return nil, fmt.Errorf("list shared volumes: %w", err)
	}

	layers, err := r.Shared.SharedLayers().List(ctx)
	if err != nil {
		return nil, fmt.Errorf("list shared layers: %w", err)
	}

	snaps, err := r.Shared.SnapshotLayers().List(ctx)
	if err != nil {
		return nil, fmt.Errorf("list snapshot layers: %w", err)
	}

	unresolved, err := r.Shared.SnapshotLayers().Unresolved(ctx)
	if err != nil {
		return nil, fmt.Errorf("list snapshot layers: %w", err)
	}

	spaces, err := r.Shared.SharedSpaces().List(ctx)
	if err != nil {
		return nil, fmt.Errorf("list shared spaces: %w", err)
	}

	byName := make(map[string]*blockstoriov1alpha1.SharedSpace, len(spaces))
	for i := range spaces {
		byName[spaces[i].Name] = &spaces[i]
	}

	return &layer.World{Volumes: vols, Layers: layers, Snaps: snaps, Spaces: byName, Unresolved: unresolved}, nil
}

// drain removes the volumes that confirmed the drop from the layer's
// releasing (7.2) and reports whether any are left. Without the node
// reports nothing drains, and the entries hold the layer as references.
func (r *SharedLayerReconciler) drain(ctx context.Context, item *blockstoriov1alpha1.SharedLayer) (bool, error) {
	if len(item.Spec.Releasing) == 0 || r.Store == nil {
		return false, nil
	}

	left, err := layer.DrainReleasing(ctx, r.Shared, item, func(ctx context.Context,
		vol *blockstoriov1alpha1.SharedVolume,
	) (attach.Reports, error) {
		return volumeReports(ctx, r.Store, vol)
	})
	if err != nil {
		return true, fmt.Errorf("drain the releasing of %s: %w", item.Name, err)
	}

	return left, nil
}

// report writes the layer's dependants and Hidden condition, for display.
func (r *SharedLayerReconciler) report(ctx context.Context, item *blockstoriov1alpha1.SharedLayer, graph *layer.Graph) error {
	deps := graph.Dependants(item.Name)
	hidden := metav1.ConditionFalse

	if graph.Hidden(item.Name) {
		hidden = metav1.ConditionTrue
	}

	cond := meta.FindStatusCondition(item.Status.Conditions, blockstoriov1alpha1.SharedLayerConditionHidden)
	if item.Status.Dependants == deps && cond != nil && cond.Status == hidden {
		return nil
	}

	err := r.Shared.SharedLayers().PatchStatus(ctx, item.Name, func(status *blockstoriov1alpha1.SharedLayerStatus) {
		status.Dependants = deps
		meta.SetStatusCondition(&status.Conditions, metav1.Condition{
			Type: blockstoriov1alpha1.SharedLayerConditionHidden, Status: hidden,
			Reason: "Snapshots", Message: fmt.Sprintf("%d snapshots name the layer", deps.Snapshots),
		})
	})
	if err != nil {
		return fmt.Errorf("report the dependants of %s: %w", item.Name, err)
	}

	return nil
}

// remove runs the two phases of S22 and asks for the layer's deletion
// once the removal is confirmed; the coordinator removes the LV when
// releasing is empty.
func (r *SharedLayerReconciler) remove(ctx context.Context, name string) error {
	removal, err := layer.TryRemove(ctx, r.Shared, name)
	if err != nil || removal != layer.Confirmed {
		return err
	}

	err = r.Shared.SharedLayers().Delete(ctx, name)
	if err != nil && !errors.Is(err, store.ErrNotFound) {
		return fmt.Errorf("delete layer %s: %w", name, err)
	}

	return nil
}

// release drops the finalizer of a deleted layer once the coordinator
// reports its LV removed, or in a lost space, where nothing removes it,
// once no node lists a device of it.
func (r *SharedLayerReconciler) release(ctx context.Context, item *blockstoriov1alpha1.SharedLayer,
	space *blockstoriov1alpha1.SharedSpace, lost bool,
) (ctrl.Result, error) {
	if !slices.Contains(item.Finalizers, blockstoriov1alpha1.SharedLayerFinalizer) {
		return ctrl.Result{}, nil
	}

	if !meta.IsStatusConditionTrue(item.Status.Conditions, coordinator.SharedLayerConditionRemoved) {
		if !lost {
			return ctrl.Result{}, nil
		}

		released, err := r.releaseLost(ctx, item, space)
		if err != nil || released {
			return ctrl.Result{}, err
		}

		return ctrl.Result{RequeueAfter: lostLayerRecheck}, nil
	}

	return ctrl.Result{}, r.dropFinalizer(ctx, item)
}

// dropFinalizer removes the layer's finalizer.
func (r *SharedLayerReconciler) dropFinalizer(ctx context.Context, item *blockstoriov1alpha1.SharedLayer) error {
	controllerutil.RemoveFinalizer(item, blockstoriov1alpha1.SharedLayerFinalizer)

	err := r.Update(ctx, item)
	if err != nil {
		return fmt.Errorf("drop the finalizer of %s: %w", item.Name, err)
	}

	return nil
}

// SetupWithManager registers the loop: a layer, and every layer on a
// change of a volume or a snapshot, which may drop a reference.
func (r *SharedLayerReconciler) SetupWithManager(mgr ctrl.Manager) error {
	err := ctrl.NewControllerManagedBy(mgr).
		For(&blockstoriov1alpha1.SharedLayer{}).
		Watches(&blockstoriov1alpha1.SharedVolume{}, handler.EnqueueRequestsFromMapFunc(r.allLayers)).
		Watches(&blockstoriov1alpha1.Snapshot{}, handler.EnqueueRequestsFromMapFunc(r.allLayers)).
		Named("shared-layer").
		Complete(r)
	if err != nil {
		return fmt.Errorf("set up shared-layer: %w", err)
	}

	return nil
}

func (r *SharedLayerReconciler) allLayers(ctx context.Context, _ client.Object) []reconcile.Request {
	var list blockstoriov1alpha1.SharedLayerList

	err := r.List(ctx, &list)
	if err != nil {
		return nil
	}

	out := make([]reconcile.Request, 0, len(list.Items))
	for i := range list.Items {
		out = append(out, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&list.Items[i])})
	}

	return out
}
