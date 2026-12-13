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
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/sharedlun/attach"
	"github.com/cozystack/blockstor/pkg/sharedlun/door"
	"github.com/cozystack/blockstor/pkg/sharedlun/layer"
	"github.com/cozystack/blockstor/pkg/sharedlun/take"
	"github.com/cozystack/blockstor/pkg/store"
)

// sharedTakeDeadline bounds a shared take, counted from the snapshot's
// creation: the coordinator creates and formats the next top within it,
// or the take is abandoned (S31).
const sharedTakeDeadline = snapshotSuspendDeadline

// sharedTakePoll is how often a take that waits for the coordinator
// looks again.
const sharedTakePoll = time.Second

// SharedSnapshotReconciler takes the snapshots of definitions in a shared
// qcow2 pool (docs/shared-lun-snapshots.md 5.1): per volume, the old top
// becomes a frozen layer under a new pristine top, and the snapshot names
// the layers. No satellite takes part (S12, C15).
type SharedSnapshotReconciler struct {
	SnapshotReconciler

	Shared store.SharedStore

	// Random is the source of layer ids; nil means crypto/rand.
	Random io.Reader
	// Now is the clock; nil means time.Now.
	Now func() time.Time
}

// IsSharedSnapshot reports whether snap is a snapshot of a definition in
// a shared pool (S32).
func IsSharedSnapshot(snap *blockstoriov1alpha1.Snapshot) bool {
	return snap.Labels[blockstoriov1alpha1.SnapshotLabelSharedSpace] != ""
}

// Reconcile implements reconcile.Reconciler.
func (r *SharedSnapshotReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var snap blockstoriov1alpha1.Snapshot

	err := r.Get(ctx, req.NamespacedName, &snap)
	if err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	if !IsSharedSnapshot(&snap) || !snap.DeletionTimestamp.IsZero() || takeEnded(&snap) || namedElsewhere(&snap) {
		return ctrl.Result{}, nil
	}

	plans, cut, ready, err := r.prepare(ctx, &snap)
	if err != nil {
		return r.fail(ctx, &snap, plans, nil, err)
	}

	if !ready {
		return ctrl.Result{RequeueAfter: sharedTakePoll}, nil
	}

	layers, done, err := r.stepInTime(ctx, &snap, plans, cut)
	if err != nil {
		return r.fail(ctx, &snap, plans, cut, err)
	}

	if !done {
		return ctrl.Result{RequeueAfter: sharedTakePoll}, nil
	}

	named, err := r.nameInTime(ctx, &snap, layers)
	if err != nil {
		return r.fail(ctx, &snap, plans, cut, err)
	}

	if !named {
		return ctrl.Result{RequeueAfter: sharedTakePoll}, nil
	}

	err = r.markSnapshotSuccessful(ctx, &snap)
	if err != nil {
		return ctrl.Result{}, err
	}

	// The snapshot names the layers: they are no merge's any more, and
	// the take's holds go (S25).
	err = r.release(ctx, &snap, plans)
	if err != nil {
		return ctrl.Result{}, err
	}

	// The cut leaves the records once the snapshot holds the take; one
	// left behind by a crash here is swept past its deadline.
	return ctrl.Result{}, r.clearCut(ctx, &snap, plans, cut)
}

// prepare readies the take of snap: the checks REST made before writing
// the snapshot, made here before the take's first write whatever door
// wrote it (S47), the plans and the cut. ready is false while the cut of
// the snapshot's group is not decided yet.
func (r *SharedSnapshotReconciler) prepare(ctx context.Context, snap *blockstoriov1alpha1.Snapshot,
) (map[int32]take.Plan, *take.Cut, bool, error) {
	if !planRecorded(snap) {
		err := take.Admit(ctx, r.Shared, snap.Spec.ResourceDefinitionName, volumeNumbers(snap))
		if err != nil {
			return nil, nil, false, err
		}
	}

	plans, planned, err := r.plan(ctx, snap)
	if err != nil || !planned {
		return plans, nil, false, err
	}

	cut, decided, err := r.decideCut(ctx, snap)
	if err == nil && !decided {
		err = r.cutInTime(ctx, snap)
	}

	return plans, cut, decided && err == nil, err
}

// stepInTime is a step of the take, which fails once a cut of it fails
// or the take outlives its deadline. The deadline holds whatever the
// step answers: a step that keeps failing in a way no retry mends ends
// with it too (review r4 M2).
func (r *SharedSnapshotReconciler) stepInTime(ctx context.Context, snap *blockstoriov1alpha1.Snapshot,
	plans map[int32]take.Plan, cut *take.Cut,
) ([]blockstoriov1alpha1.SnapshotSharedLayer, bool, error) {
	layers, done, err := r.step(ctx, snap, plans, cut)
	if err == nil && !done {
		err = errors.Join(r.cutFailed(ctx, snap, cut), r.batchFailed(ctx, snap))
	}

	if (err != nil || !done) && r.now().After(snap.CreationTimestamp.Add(sharedTakeDeadline)) {
		return nil, false, errors.Join(
			fmt.Errorf("%w: the take did not complete in %s", take.ErrFailed, sharedTakeDeadline), err)
	}

	return layers, done, err
}

// sharedCut is the cut the snapshot's volumes switch in (S24); nil when
// it records none, or an empty one: the controller decided there is
// none (S47).
func sharedCut(snap *blockstoriov1alpha1.Snapshot) (*take.Cut, error) {
	value := snap.Annotations[blockstoriov1alpha1.SnapshotAnnotationSharedCut]
	if value == "" {
		return nil, nil //nolint:nilnil // no cut is a nil one
	}

	return take.ParseCut(value)
}

// cutFailed fails a take that waits on a cut another snapshot of which
// already failed: that snapshot took its next tops back, so the cut
// would never be ready and the take would wait out its deadline. A
// snapshot of the batch none of whose volumes is in the cut, as one
// taken offline, carries the cut's annotation too and does not count
// (review r3 MINOR 3).
func (r *SharedSnapshotReconciler) cutFailed(ctx context.Context, snap *blockstoriov1alpha1.Snapshot, cut *take.Cut) error {
	if cut == nil {
		return nil
	}

	var list blockstoriov1alpha1.SnapshotList

	err := r.List(ctx, &list)
	if err != nil {
		return fmt.Errorf("list the snapshots of the cut %s: %w", cut.ID, err)
	}

	for i := range list.Items {
		other := &list.Items[i]
		if other.Name == snap.Name || !slices.ContainsFunc(other.Status.Flags, isSnapshotFailureFlag) {
			continue
		}

		if theirs, err := sharedCut(other); err == nil && theirs != nil && theirs.ID == cut.ID && inCut(other, cut) {
			return fmt.Errorf("%w: the snapshot %s of the cut %s failed", take.ErrFailed, other.Spec.SnapshotName, cut.ID)
		}
	}

	return nil
}

// inCut reports whether a volume of snap is in the cut.
func inCut(snap *blockstoriov1alpha1.Snapshot, cut *take.Cut) bool {
	return slices.ContainsFunc(snap.Spec.VolumeDefinitions, func(vd blockstoriov1alpha1.SnapshotVolumeRef) bool {
		return slices.Contains(cut.Volumes, store.SharedVolumeName(snap.Spec.ResourceDefinitionName, vd.VolumeNumber))
	})
}

// clearCut takes the cut off the records of the snapshot's volumes.
func (r *SharedSnapshotReconciler) clearCut(ctx context.Context, snap *blockstoriov1alpha1.Snapshot,
	plans map[int32]take.Plan, cut *take.Cut,
) error {
	if cut == nil {
		return nil
	}

	for vn := range plans {
		err := take.ClearCut(ctx, r.Shared, store.SharedVolumeName(snap.Spec.ResourceDefinitionName, vn), cut.ID)
		if err != nil {
			return err
		}
	}

	return nil
}

// plan returns the plan of every volume of the snapshot, recording the
// ones missing on the snapshot first. planned is false when a refusal
// is to be recorded.
func (r *SharedSnapshotReconciler) plan(ctx context.Context, snap *blockstoriov1alpha1.Snapshot) (map[int32]take.Plan, bool, error) {
	plans := map[int32]take.Plan{}
	missing, first := false, !planRecorded(snap)

	for _, vd := range snap.Spec.VolumeDefinitions {
		plan, ok := take.ParsePlan(snap.Annotations[sharedTakeKey(vd.VolumeNumber)])
		if ok {
			plans[vd.VolumeNumber] = plan

			continue
		}

		// A direct read (S9): a pristine top a lagging cache still shows
		// would name the layer under a top already written to.
		vol, err := r.Shared.SharedVolumes().GetDirect(ctx, store.SharedVolumeName(snap.Spec.ResourceDefinitionName, vd.VolumeNumber))
		if err != nil {
			return plans, false, fmt.Errorf("%w: volume %d: %w", take.ErrFailed, vd.VolumeNumber, err)
		}

		plan, err = take.NewPlan(&vol, r.Random)
		if err != nil {
			return plans, false, err
		}

		plans[vd.VolumeNumber] = plan
		missing = true
	}

	if !missing {
		return plans, true, nil
	}

	// The cut is the controller's to decide (S47): one a snapshot was
	// written with is dropped with the first plans, and decided again.
	if first {
		delete(snap.Annotations, blockstoriov1alpha1.SnapshotAnnotationSharedCut)
	}

	return plans, true, r.recordPlans(ctx, snap, plans)
}

// planRecorded reports whether a take of snap recorded its plan, which
// it does once the snapshot passed its checks.
func planRecorded(snap *blockstoriov1alpha1.Snapshot) bool {
	for key := range snap.Annotations {
		if strings.HasPrefix(key, blockstoriov1alpha1.SnapshotAnnotationSharedTakePrefix) {
			return true
		}
	}

	return false
}

// namedElsewhere reports a snapshot that names its layers with no take
// of this controller recorded: written with its layers, as an import or a
// store that writes the spec before the status does, it was not taken
// here, and a take started over it would fail it and drop the layers it
// names.
func namedElsewhere(snap *blockstoriov1alpha1.Snapshot) bool {
	return len(snap.Spec.SharedLayers) > 0 && !planRecorded(snap)
}

// volumeNumbers are the numbers of snap's volumes.
func volumeNumbers(snap *blockstoriov1alpha1.Snapshot) []int32 {
	out := make([]int32, 0, len(snap.Spec.VolumeDefinitions))
	for _, vd := range snap.Spec.VolumeDefinitions {
		out = append(out, vd.VolumeNumber)
	}

	return out
}

// recordPlans writes the plans the snapshot lacks, under the
// resourceVersion read: a pass that lost the race leaves the winner's.
func (r *SharedSnapshotReconciler) recordPlans(ctx context.Context, snap *blockstoriov1alpha1.Snapshot, plans map[int32]take.Plan) error {
	if snap.Annotations == nil {
		snap.Annotations = map[string]string{}
	}

	for vn, plan := range plans {
		if _, ok := snap.Annotations[sharedTakeKey(vn)]; !ok {
			snap.Annotations[sharedTakeKey(vn)] = plan.String()
		}
	}

	err := r.Update(ctx, snap)
	if err != nil {
		return fmt.Errorf("record the take of %s: %w", snap.Name, err)
	}

	return nil
}

func sharedTakeKey(vn int32) string {
	return blockstoriov1alpha1.SnapshotAnnotationSharedTakePrefix + strconv.Itoa(int(vn))
}

// step runs the next step of every volume's take and returns the layers
// once every take is done.
func (r *SharedSnapshotReconciler) step(ctx context.Context, snap *blockstoriov1alpha1.Snapshot,
	plans map[int32]take.Plan, cut *take.Cut,
) ([]blockstoriov1alpha1.SnapshotSharedLayer, bool, error) {
	layers := make([]blockstoriov1alpha1.SnapshotSharedLayer, 0, len(plans))
	done := true

	for _, vn := range slices.Sorted(maps.Keys(plans)) {
		res, err := take.Step(ctx, r.Shared, r.reports, store.SharedVolumeName(snap.Spec.ResourceDefinitionName, vn), plans[vn], cut, r.now())
		if err != nil {
			return nil, false, fmt.Errorf("volume %d: %w", vn, err)
		}

		done = done && res.Done
		layers = append(layers, blockstoriov1alpha1.SnapshotSharedLayer{VolumeNumber: vn, Layer: res.Layer})
	}

	return layers, done, nil
}

// nameInTime names the layers, which fails once the take outlives its
// deadline waiting for a merge to let go of them. It reports true once
// the layers stand and every snapshot of the request the snapshot was
// taken in names its own (S46): a snapshot of a batch is not SUCCESSFUL
// alone.
func (r *SharedSnapshotReconciler) nameInTime(ctx context.Context, snap *blockstoriov1alpha1.Snapshot,
	layers []blockstoriov1alpha1.SnapshotSharedLayer,
) (bool, error) {
	named, err := r.name(ctx, snap, layers)
	if err == nil && !named && r.now().After(snap.CreationTimestamp.Add(sharedTakeDeadline)) {
		err = fmt.Errorf("%w: the take did not complete in %s: a merge holds its layer", take.ErrFailed, sharedTakeDeadline)
	}

	if err != nil || !named {
		return false, err
	}

	return r.batchReady(ctx, snap)
}

// name writes the layers on the snapshot, then the check of S22; a
// refused reference is taken back. It reports whether the layers stand.
// A layer a merge record holds is not a failure: the take holds its
// layers off merges (take.Hold), so the record is one a re-check rolls
// back or one taken before the hold, which is cancelled here; the take
// names the layers again once it is gone.
func (r *SharedSnapshotReconciler) name(ctx context.Context, snap *blockstoriov1alpha1.Snapshot,
	layers []blockstoriov1alpha1.SnapshotSharedLayer,
) (bool, error) {
	rd, name := snap.Spec.ResourceDefinitionName, snap.Spec.SnapshotName

	// A snapshot waiting for its batch named its layers on an earlier
	// pass; the check is made again all the same.
	if !slices.Equal(snap.Spec.SharedLayers, layers) {
		err := r.Shared.SnapshotLayers().Set(ctx, rd, name, layers)
		if err != nil {
			return false, fmt.Errorf("name the layers of %s: %w", snap.Name, err)
		}
	}

	names := make([]string, 0, len(layers))
	for _, ref := range layers {
		names = append(names, ref.Layer)
	}

	err := layer.CheckReferences(ctx, r.Shared, &layer.Check{Layers: names})
	if err == nil {
		return true, nil
	}

	undoErr := r.Shared.SnapshotLayers().Set(ctx, rd, name, nil)

	if errors.Is(err, layer.ErrHeldByMerge) && undoErr == nil {
		return false, r.cancelMerges(ctx, names)
	}

	return false, errors.Join(fmt.Errorf("%w: %w", take.ErrFailed, err), undoErr)
}

// cancelMerges cancels every merge whose record holds one of the layers
// (S25).
func (r *SharedSnapshotReconciler) cancelMerges(ctx context.Context, names []string) error {
	for _, name := range names {
		item, err := r.Shared.SharedLayers().GetDirect(ctx, name)
		if err != nil {
			return fmt.Errorf("read layer %s: %w", name, err)
		}

		if item.Spec.Merge == nil {
			continue
		}

		_, err = layer.CancelFor(ctx, r.Shared, item.Spec.Merge.Volume, layer.MergeHoldTakePending, r.now())
		if err != nil {
			return fmt.Errorf("cancel the merge that holds layer %s: %w", name, err)
		}
	}

	return nil
}

// release lifts the holds of the snapshot's takes from their layers
// (take.Release).
func (r *SharedSnapshotReconciler) release(ctx context.Context, snap *blockstoriov1alpha1.Snapshot,
	plans map[int32]take.Plan,
) error {
	space := snap.Labels[blockstoriov1alpha1.SnapshotLabelSharedSpace]

	for _, plan := range plans {
		err := take.Release(ctx, r.Shared, space, plan)
		if err != nil {
			return err
		}
	}

	return nil
}

// fail records a take that cannot complete as FAILED, after clearing the
// next tops it asked for and its cut; an error that is neither a refusal
// nor a failure is returned for a retry.
func (r *SharedSnapshotReconciler) fail(ctx context.Context, snap *blockstoriov1alpha1.Snapshot,
	plans map[int32]take.Plan, cut *take.Cut, cause error,
) (ctrl.Result, error) {
	if cause == nil {
		return ctrl.Result{}, nil
	}

	refusal, refused := take.RefusalOf(cause)

	if !refused && !errors.Is(cause, take.ErrFailed) && !errors.Is(cause, take.ErrInUse) {
		if apierrors.IsConflict(cause) {
			return ctrl.Result{Requeue: true}, nil
		}

		return ctrl.Result{}, cause
	}

	for vn, plan := range plans {
		err := take.Abandon(ctx, r.Shared, store.SharedVolumeName(snap.Spec.ResourceDefinitionName, vn), plan)
		if err != nil {
			return ctrl.Result{}, err
		}
	}

	err := r.clearCut(ctx, snap, plans, cut)
	if err != nil {
		return ctrl.Result{}, err
	}

	// A snapshot that named its layers and failed with its batch (S46)
	// names them no more: a failed snapshot is never restored from.
	err = r.Shared.SnapshotLayers().Set(ctx, snap.Spec.ResourceDefinitionName, snap.Spec.SnapshotName, nil)
	if err != nil && !errors.Is(err, store.ErrNotFound) {
		return ctrl.Result{}, fmt.Errorf("take the layers off %s: %w", snap.Name, err)
	}

	// The layer of a take that failed after its switch is hidden: a merge
	// or a removal takes it once the hold is gone (5.2, 8.2).
	err = r.release(ctx, snap, plans)
	if err != nil {
		return ctrl.Result{}, err
	}

	// A refusal before the take's first write says which, and the
	// message a door answers it with (S47).
	if refused {
		return ctrl.Result{}, r.stampSnapshotOutcome(ctx, snap, blockstoriov1alpha1.SnapshotStatusFlagFailed,
			refusal.Reason, refusal.Error())
	}

	return ctrl.Result{}, r.stampSnapshotFailure(ctx, snap, blockstoriov1alpha1.SnapshotStatusFlagFailed,
		"snapshot aborted: "+cause.Error())
}

// reports are the reports of the nodes of vol's definition.
func (r *SharedSnapshotReconciler) reports(ctx context.Context, vol *blockstoriov1alpha1.SharedVolume) (attach.Reports, error) {
	if r.Store == nil {
		return attach.Reports{}, nil
	}

	return volumeReports(ctx, r.Store, vol)
}

// volumeReports are the reports of the nodes of vol's definition.
func volumeReports(ctx context.Context, st store.Store, vol *blockstoriov1alpha1.SharedVolume) (attach.Reports, error) {
	replicas, err := st.Resources().ListByDefinition(ctx, vol.Spec.ResourceDefinition)
	if err != nil {
		return nil, fmt.Errorf("list the replicas of %s: %w", vol.Spec.ResourceDefinition, err)
	}

	return door.Reports(ctx, st, replicas, vol), nil
}

func (r *SharedSnapshotReconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}

	return time.Now()
}

// SetupWithManager registers the controller for the shared snapshots.
func (r *SharedSnapshotReconciler) SetupWithManager(mgr ctrl.Manager) error {
	err := ctrl.NewControllerManagedBy(mgr).
		For(&blockstoriov1alpha1.Snapshot{}, builder.WithPredicates(predicate.NewPredicateFuncs(func(obj client.Object) bool {
			return obj.GetLabels()[blockstoriov1alpha1.SnapshotLabelSharedSpace] != ""
		}))).
		Named("shared-snapshot").
		Complete(r)
	if err != nil {
		return fmt.Errorf("set up shared-snapshot: %w", err)
	}

	return nil
}
