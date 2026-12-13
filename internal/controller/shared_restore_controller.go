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
	"io"
	"time"

	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/naming"
	"github.com/cozystack/blockstor/pkg/sharedlun/take"
	"github.com/cozystack/blockstor/pkg/store"
)

// sharedRestoreRetry is how often a refused restore is tried again: the
// check of S22 refuses a layer while a removal or a merge holds it,
// which passes.
const sharedRestoreRetry = 10 * time.Second

// sharedRestoreWaitPoll is how often a restore that waits for its
// snapshot's take looks again.
const sharedRestoreWaitPoll = 2 * time.Second

// SharedRestoreReconciler restores the volumes of a definition whose
// volume definitions carry BlockstorRestoreFromSnapshot naming a shared
// snapshot (docs/shared-lun-snapshots.md S10, S47): it creates each
// one's SharedVolume over the snapshot's layer, with the check of S22,
// and reports on the definition in the condition SharedVolumesRestored.
// Whatever door wrote the definition, this is where its shared volumes
// are made; the volume controller makes no empty one for such a volume.
type SharedRestoreReconciler struct {
	client.Client

	Store  store.Store
	Shared store.SharedStore

	// Random is the source of layer ids; nil means crypto/rand.
	Random io.Reader
}

// +kubebuilder:rbac:groups=blockstor.org,resources=resourcedefinitions,verbs=get;list;watch
// +kubebuilder:rbac:groups=blockstor.org,resources=resourcedefinitions/status,verbs=get;update;patch

// Reconcile implements reconcile.Reconciler.
func (r *SharedRestoreReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var rd blockstoriov1alpha1.ResourceDefinition

	err := r.Get(ctx, req.NamespacedName, &rd)
	if err != nil || !rd.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	declared := declaredRestores(&rd)
	if len(declared) == 0 {
		return ctrl.Result{}, nil
	}

	owner := &metav1.OwnerReference{
		APIVersion: blockstoriov1alpha1.GroupVersion.String(), Kind: "ResourceDefinition", Name: rd.Name, UID: rd.UID,
	}

	waiting, err := take.RestoreVolumes(ctx, r.Store, r.Shared, rd.Name, owner, declared, r.Random)

	cond := metav1.Condition{
		Type:   blockstoriov1alpha1.ResourceDefinitionConditionSharedVolumesRestored,
		Status: metav1.ConditionTrue,
		Reason: blockstoriov1alpha1.SharedRestoreReasonRestored, Message: "every volume restored from a shared snapshot has its shared volume",
	}
	result := ctrl.Result{}

	switch {
	case errors.Is(err, take.ErrRestoreRefused):
		cond.Status, cond.Reason, cond.Message = metav1.ConditionFalse, blockstoriov1alpha1.SharedRestoreReasonRefused, err.Error()
		result.RequeueAfter = sharedRestoreRetry
	case err != nil:
		return ctrl.Result{}, err
	case waiting != "":
		cond.Status, cond.Reason, cond.Message = metav1.ConditionFalse, blockstoriov1alpha1.SharedRestoreReasonWaiting, waiting
		result.RequeueAfter = sharedRestoreWaitPoll
	default:
		// Restored: the declarations go, so the volume definitions are
		// ordinary ones from here on and a volume deleted later is made
		// empty, not restored again from a snapshot that may be gone. The
		// condition is reported at the generation without them, which is
		// what a door waiting on it reads.
		err = r.dropDeclarations(ctx, &rd)
		if err != nil {
			return ctrl.Result{}, err
		}
	}

	cond.ObservedGeneration = rd.Generation

	return result, r.report(ctx, &rd, &cond)
}

// dropDeclarations removes the restore property from the volume
// definitions of rd once their volumes are restored.
func (r *SharedRestoreReconciler) dropDeclarations(ctx context.Context, rd *blockstoriov1alpha1.ResourceDefinition) error {
	for i := range rd.Spec.VolumeDefinitions {
		vd := &rd.Spec.VolumeDefinitions[i]
		if _, ok := take.DeclaredFrom(vd.VolumeNumber, vd.SizeKib, vd.Props); ok && !vd.Deleting() {
			delete(vd.Props, store.RestoreFromSnapshotProp)
		}
	}

	err := r.Update(ctx, rd)
	if err != nil {
		return fmt.Errorf("drop the restore declarations of %s: %w", rd.Name, err)
	}

	return nil
}

// declaredRestores are the volumes of rd restored from a shared
// snapshot, by their volume definitions' property (S47).
func declaredRestores(rd *blockstoriov1alpha1.ResourceDefinition) []take.Declared {
	var out []take.Declared

	for _, vd := range rd.Spec.VolumeDefinitions {
		if vd.Deleting() {
			continue
		}

		if decl, ok := take.DeclaredFrom(vd.VolumeNumber, vd.SizeKib, vd.Props); ok {
			out = append(out, decl)
		}
	}

	return out
}

// report writes cond on rd when it changed.
func (r *SharedRestoreReconciler) report(ctx context.Context, rd *blockstoriov1alpha1.ResourceDefinition, cond *metav1.Condition) error {
	if old := apimeta.FindStatusCondition(rd.Status.Conditions, cond.Type); old != nil && old.Status == cond.Status &&
		old.Reason == cond.Reason && old.Message == cond.Message && old.ObservedGeneration == cond.ObservedGeneration {
		return nil
	}

	patch := client.MergeFromWithOptions(rd.DeepCopy(), client.MergeFromWithOptimisticLock{})
	apimeta.SetStatusCondition(&rd.Status.Conditions, *cond)

	err := r.Status().Patch(ctx, rd, patch)
	if err != nil {
		return fmt.Errorf("report the restore of %s: %w", rd.Name, err)
	}

	return nil
}

// SetupWithManager registers the controller: it follows the definitions,
// and the snapshots they are restored from, whose take it may wait for.
func (r *SharedRestoreReconciler) SetupWithManager(mgr ctrl.Manager) error {
	err := ctrl.NewControllerManagedBy(mgr).
		For(&blockstoriov1alpha1.ResourceDefinition{}).
		Watches(&blockstoriov1alpha1.Snapshot{}, handler.EnqueueRequestsFromMapFunc(r.restoredFrom)).
		Named("shared-restore").
		Complete(r)
	if err != nil {
		return fmt.Errorf("set up shared-restore: %w", err)
	}

	return nil
}

// restoredFrom maps a shared snapshot to the definitions restored from
// it.
func (r *SharedRestoreReconciler) restoredFrom(ctx context.Context, obj client.Object) []reconcile.Request {
	snap, ok := obj.(*blockstoriov1alpha1.Snapshot)
	if !ok || !IsSharedSnapshot(snap) {
		return nil
	}

	var list blockstoriov1alpha1.ResourceDefinitionList

	err := r.List(ctx, &list)
	if err != nil {
		return nil
	}

	var out []reconcile.Request

	for i := range list.Items {
		for _, decl := range declaredRestores(&list.Items[i]) {
			if naming.Same(decl.Source, snap.Spec.ResourceDefinitionName) && naming.Same(decl.Snapshot, snap.Spec.SnapshotName) {
				out = append(out, reconcile.Request{NamespacedName: client.ObjectKey{Name: list.Items[i].Name}})

				break
			}
		}
	}

	return out
}
