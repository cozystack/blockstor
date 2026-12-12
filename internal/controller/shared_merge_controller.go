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

	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/sharedlun/attach"
	"github.com/cozystack/blockstor/pkg/sharedlun/layer"
	"github.com/cozystack/blockstor/pkg/store"
)

// SharedMergeReconciler moves the merge whose records name a volume
// through its flow (docs/shared-lun-snapshots.md S25): re-check,
// rechecked, the volume's spec.merge, and the clear once the writer let
// go of the job and the base's growth closed.
type SharedMergeReconciler struct {
	client.Client

	Shared store.SharedStore
	// Store reads the reports of the volume's nodes.
	Store store.Store
	// Now is the clock the holds are compared with; nil means time.Now.
	Now func() time.Time

	// extension bounds a commit's wait for its base's extension (8.2).
	extension layer.ExtensionWaits
}

// sharedMergePoll is how often a volume with merge records is looked at
// again: the reports of its nodes and the coordinator's status writes do
// not all enqueue it.
const sharedMergePoll = 5 * time.Second

// sharedMergeNext is how soon a volume whose merge's records were cleared
// is looked at again, for records of another merge of it.
const sharedMergeNext = time.Second

// Reconcile implements reconcile.Reconciler for SharedVolumes.
func (r *SharedMergeReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	layers, err := r.Shared.SharedLayers().List(ctx)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("list shared layers: %w", err)
	}

	merge, ok := layer.HeldMerge(req.Name, layers)
	if !ok {
		return ctrl.Result{}, nil
	}

	reports, err := r.reports(ctx, req.Name)
	if err != nil {
		return ctrl.Result{}, err
	}

	now := r.now()

	state, err := layer.StepMerge(ctx, r.Shared, reports, merge, now)
	if err != nil {
		return ctrl.Result{}, err
	}

	// A commit whose base is not extended in time is held off, and the
	// next step clears its records: a snapshot or a join does not wait
	// on it (review r2 N2).
	if r.extension.Expired(merge, state.Step, now) {
		hold, timeouts := r.extension.HoldFor(merge)
		logf.FromContext(ctx).Info("the base of the merge was not extended in time", "volume", req.Name, "layer", merge.Layer,
			"timeoutsInARow", timeouts, "heldFor", hold)

		err = layer.HoldMerge(ctx, r.Shared, merge, layer.MergeHoldExtensionTimedOut, now.Add(hold))
		if err != nil {
			return ctrl.Result{}, fmt.Errorf("hold the merge of %s off: %w", req.Name, err)
		}

		// Counted once the hold stands: a retry of a failed write is
		// the same timeout, not the next (review r4 MINOR 8).
		r.extension.TimedOut(merge, now)

		return ctrl.Result{RequeueAfter: sharedMergeNext}, nil
	}

	if state.Waits != nil {
		logf.FromContext(ctx).Info("the merge waits", "volume", req.Name, "layer", merge.Layer, "reason", state.Waits.Error())
	}

	if state.Step == layer.MergeStarted || state.Step == layer.MergeRecorded {
		logf.FromContext(ctx).Info("the merge moved", "step", state.Step, "volume", req.Name, "kind", merge.Kind,
			"layer", merge.Layer, "into", merge.Into, "above", merge.Above, "epoch", merge.Epoch)
	}

	if state.Step == layer.MergeCleared {
		return ctrl.Result{RequeueAfter: sharedMergeNext}, nil
	}

	return ctrl.Result{RequeueAfter: sharedMergePoll}, nil
}

func (r *SharedMergeReconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}

	return time.Now()
}

// reports are the reports of the volume's nodes; none once the volume is
// gone.
func (r *SharedMergeReconciler) reports(ctx context.Context, name string) (attach.Reports, error) {
	vol, err := r.Shared.SharedVolumes().Get(ctx, name)
	if errors.Is(err, store.ErrNotFound) {
		return attach.Reports{}, nil
	}

	if err != nil {
		return nil, fmt.Errorf("read the volume %s: %w", name, err)
	}

	return volumeReports(ctx, r.Store, &vol)
}

// SetupWithManager registers the loop: a volume, and the volume a
// layer's merge record names.
func (r *SharedMergeReconciler) SetupWithManager(mgr ctrl.Manager) error {
	err := ctrl.NewControllerManagedBy(mgr).
		For(&blockstoriov1alpha1.SharedVolume{}).
		Watches(&blockstoriov1alpha1.SharedLayer{}, handler.EnqueueRequestsFromMapFunc(mergeOfLayer)).
		Named("shared-merge").
		Complete(r)
	if err != nil {
		return fmt.Errorf("set up shared-merge: %w", err)
	}

	return nil
}

func mergeOfLayer(_ context.Context, obj client.Object) []reconcile.Request {
	item, ok := obj.(*blockstoriov1alpha1.SharedLayer)
	if !ok || item.Spec.Merge == nil {
		return nil
	}

	return []reconcile.Request{{NamespacedName: client.ObjectKey{Name: item.Spec.Merge.Volume}}}
}
