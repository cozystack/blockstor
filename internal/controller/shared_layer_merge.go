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

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/sharedlun/layer"
)

// sharedLayerMergePoll is how often a layer whose merge waits is looked
// at again: the space's capacity, a hold's deadline and the fence's
// enforcement do not enqueue layers.
const sharedLayerMergePoll = 30 * time.Second

// The reasons of MergeWaiting False.
const (
	// mergeReasonMerging: a merge holds the layer.
	mergeReasonMerging = "Merging"
	// mergeReasonScheduled: the merge's records were just taken.
	mergeReasonScheduled = "Scheduled"
)

// scheduleMerge takes the records of the merge of a hidden layer with one
// direct dependant (8.2, S25), or says in MergeWaiting why it waits. The
// merge's flow goes on in the merge controller from the records.
func (r *SharedLayerReconciler) scheduleMerge(ctx context.Context, item *blockstoriov1alpha1.SharedLayer,
	world *layer.World,
) (ctrl.Result, error) {
	err := layer.LiftHold(ctx, r.Shared, item, world.Graph(), r.now())
	if err != nil {
		return ctrl.Result{}, err
	}

	if item.Spec.Merge != nil {
		return ctrl.Result{}, r.mergeWaiting(ctx, item, metav1.ConditionFalse, mergeReasonMerging,
			"the merge of "+item.Spec.Merge.Volume+" holds the layer")
	}

	merge, err := layer.ScheduleMerge(ctx, r.Shared, world, item.Name, r.now())

	var wait *layer.WaitError

	switch {
	case errors.As(err, &wait):
		return ctrl.Result{RequeueAfter: sharedLayerMergePoll},
			r.mergeWaiting(ctx, item, metav1.ConditionTrue, wait.Reason, wait.Message)
	case err != nil:
		return ctrl.Result{}, fmt.Errorf("schedule the merge of %s: %w", item.Name, err)
	case merge == nil:
		return ctrl.Result{}, r.noMerge(ctx, item)
	}

	logf.FromContext(ctx).Info("the merge is planned", "volume", merge.Volume, "kind", merge.Kind, "layer", merge.Layer,
		"into", merge.Into, "above", merge.Above, "epoch", merge.Epoch)

	return ctrl.Result{}, r.mergeWaiting(ctx, item, metav1.ConditionFalse, mergeReasonScheduled,
		fmt.Sprintf("a %s by the writer of %s", merge.Kind, merge.Volume))
}

func (r *SharedLayerReconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}

	return time.Now()
}

// mergeWaiting writes the layer's MergeWaiting condition.
func (r *SharedLayerReconciler) mergeWaiting(ctx context.Context, item *blockstoriov1alpha1.SharedLayer,
	status metav1.ConditionStatus, reason, message string,
) error {
	cond := meta.FindStatusCondition(item.Status.Conditions, blockstoriov1alpha1.SharedLayerConditionMergeWaiting)
	if cond != nil && cond.Status == status && cond.Reason == reason && cond.Message == message {
		return nil
	}

	err := r.Shared.SharedLayers().PatchStatus(ctx, item.Name, func(st *blockstoriov1alpha1.SharedLayerStatus) {
		meta.SetStatusCondition(&st.Conditions, metav1.Condition{
			Type: blockstoriov1alpha1.SharedLayerConditionMergeWaiting, Status: status, Reason: reason, Message: message,
		})
	})
	if err != nil {
		return fmt.Errorf("report the merge of %s: %w", item.Name, err)
	}

	return nil
}

// noMerge drops MergeWaiting from a layer that has no merge to wait for.
func (r *SharedLayerReconciler) noMerge(ctx context.Context, item *blockstoriov1alpha1.SharedLayer) error {
	if meta.FindStatusCondition(item.Status.Conditions, blockstoriov1alpha1.SharedLayerConditionMergeWaiting) == nil {
		return nil
	}

	err := r.Shared.SharedLayers().PatchStatus(ctx, item.Name, func(st *blockstoriov1alpha1.SharedLayerStatus) {
		meta.RemoveStatusCondition(&st.Conditions, blockstoriov1alpha1.SharedLayerConditionMergeWaiting)
	})
	if err != nil {
		return fmt.Errorf("report the merge of %s: %w", item.Name, err)
	}

	return nil
}
