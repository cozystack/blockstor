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
	"sort"
	"strings"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/util/retry"
	ctrl "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/naming"
	"github.com/cozystack/blockstor/pkg/sharedlun/coordinator"
	"github.com/cozystack/blockstor/pkg/sharedlun/vg"
)

// TeardownWait bounds how long the removal of a space waits for a member
// that has not reported its part done (D61): an offline node, or one
// whose path to the LUN fails. What such a member keeps (its keys on the
// LUN, its metadata copies) is then reported as left behind, and the
// space goes all the same.
const TeardownWait = 10 * time.Minute

// teardownRecheck is how often a removal that waits looks again; the
// watches on pools, volumes and nodes wake it sooner.
const teardownRecheck = 15 * time.Second

// Reasons of the Teardown condition and the Events of a removal (D61).
const (
	teardownReasonReferenced  = "Referenced"
	teardownReasonTearingDown = "TearingDown"
	teardownEventRemoving     = "Removing"
	teardownEventRemoved      = "Removed"
	teardownEventLeftBehind   = "TeardownLeftBehind"
	teardownAction            = "RemoveSharedSpace"
)

// The removal of a space deletes its coordinator's Lease in the
// controller's namespace (D61); the leader-election Role is not bound on a
// deployment that runs without leader election.
// +kubebuilder:rbac:groups=coordination.k8s.io,resources=leases,verbs=delete,namespace=system

// ensureFinalizer adds the finalizer of D61 to a live space that lacks it,
// so that its removal waits for its members. Reconcile adds it before
// anything else, the members above all: a space without it is dropped on
// delete with no teardown, so a delete landing after a member was written
// would leave the member's keys and the coordinator's Lease behind.
func (r *FenceReconciler) ensureFinalizer(ctx context.Context, space *blockstoriov1alpha1.SharedSpace) error {
	if !space.DeletionTimestamp.IsZero() ||
		controllerutil.ContainsFinalizer(space, blockstoriov1alpha1.SharedSpaceFinalizer) {
		return nil
	}

	orig := space.DeepCopy()
	controllerutil.AddFinalizer(space, blockstoriov1alpha1.SharedSpaceFinalizer)

	err := r.Patch(ctx, space, ctrl.MergeFrom(orig))
	if err != nil {
		return fmt.Errorf("add the finalizer of shared space %s: %w", space.Name, err)
	}

	return nil
}

// removeUnused asks for the deletion of a space whose last pool is gone,
// as LINSTOR's `sp d` of the last pool of a shared space leaves nothing of
// it (D61). Only a space that had a member, which every node with a pool
// gets, is removed: a space the door has just created for adoption has
// none until its first pool. Pools and volumes are read past the cache;
// the deletion itself is held by the finalizer, and the teardown starts
// only once a second direct read after it finds nothing, so a pool
// created meanwhile is refused or rolled back by its door.
func (r *FenceReconciler) removeUnused(ctx context.Context, spaceID string) error {
	var space blockstoriov1alpha1.SharedSpace

	err := r.direct().Get(ctx, ctrl.ObjectKey{Name: spaceID}, &space)
	if err != nil {
		return ctrl.IgnoreNotFound(err)
	}

	if !space.DeletionTimestamp.IsZero() || len(space.Spec.Members) == 0 {
		return nil
	}

	refs, err := r.references(ctx, spaceID)
	if err != nil || len(refs) > 0 {
		return err
	}

	err = r.Delete(ctx, &space, ctrl.Preconditions{UID: &space.UID})
	if err != nil {
		return ctrl.IgnoreNotFound(err)
	}

	log.FromContext(ctx).Info("the last pool of the shared space is gone; the space is removed", "space", spaceID)
	r.event(&space, corev1.EventTypeNormal, teardownEventRemoving,
		"the last pool of the shared space is gone; blockstor removes its state for it (the volume group stays)")

	return nil
}

// references lists what names the space, past the cache: its live pools
// of a shared kind and its volumes, those being deleted included (their
// LV is removed only by a coordinator, which needs a pool).
func (r *FenceReconciler) references(ctx context.Context, spaceID string) ([]string, error) {
	pools, err := r.poolNodes(ctx, r.direct(), spaceID)
	if err != nil {
		return nil, err
	}

	var refs []string
	for _, node := range pools {
		refs = append(refs, "a pool on "+node)
	}

	var vols blockstoriov1alpha1.SharedVolumeList

	err = r.direct().List(ctx, &vols)
	if err != nil {
		return nil, fmt.Errorf("list shared volumes: %w", err)
	}

	for i := range vols.Items {
		if vols.Items[i].Spec.SharedSpaceID == spaceID {
			refs = append(refs, "volume "+vols.Items[i].Name)
		}
	}

	return refs, nil
}

// tearDown removes a deleted space once nothing names it (D61): it waits
// while a pool or a volume does, then starts the teardown, waits for the
// members' reports up to TeardownWait, removes the Lease and the node
// properties, reports what was left behind, and drops the finalizer. It
// answers held when the space is held by a pool or a volume before its
// teardown started: its fences are then still decided as for a live space.
func (r *FenceReconciler) tearDown(ctx context.Context, space *blockstoriov1alpha1.SharedSpace) (
	reconcile.Result, bool, error,
) {
	if !controllerutil.ContainsFinalizer(space, blockstoriov1alpha1.SharedSpaceFinalizer) {
		return reconcile.Result{}, false, nil
	}

	refs, err := r.references(ctx, space.Name)
	if err != nil {
		return reconcile.Result{}, false, err
	}

	if len(refs) > 0 {
		msg := "the space is removed once nothing names it; still named by " + strings.Join(refs, ", ")
		err = r.setTeardown(ctx, space.Name, false, metav1.ConditionFalse, teardownReasonReferenced, msg)

		return reconcile.Result{RequeueAfter: teardownRecheck}, space.Status.Teardown.Since == nil, err
	}

	if space.Status.Teardown.Since == nil {
		return reconcile.Result{RequeueAfter: time.Second}, false, r.setTeardown(ctx, space.Name, true, metav1.ConditionUnknown,
			teardownReasonTearingDown, "the members remove their keys, metadata copies and state of the space")
	}

	waiting, err := r.teardownWaiting(ctx, space)
	if err != nil {
		return reconcile.Result{}, false, err
	}

	left := r.clock().Sub(space.Status.Teardown.Since.Time)
	if len(waiting) > 0 && left < TeardownWait {
		until := space.Status.Teardown.Since.Add(TeardownWait).UTC().Format(time.RFC3339)
		msg := "waiting for " + joinWaiting(waiting, "; ") + "; what they keep is reported left behind after " + until

		return reconcile.Result{RequeueAfter: min(teardownRecheck, TeardownWait-left)}, false,
			r.setTeardown(ctx, space.Name, false, metav1.ConditionUnknown, teardownReasonTearingDown, msg)
	}

	leftovers, err := r.lostLeftovers(ctx, space)
	if err != nil {
		return reconcile.Result{}, false, err
	}

	if len(leftovers) > 0 {
		msg := "the space was declared lost; waiting until no node has devices of it, still on " +
			strings.Join(leftovers, ", ")

		return reconcile.Result{RequeueAfter: teardownRecheck}, false,
			r.setTeardown(ctx, space.Name, false, metav1.ConditionUnknown, teardownReasonTearingDown, msg)
	}

	return reconcile.Result{}, false, r.finishTeardown(ctx, space, waiting)
}

// lostLeftovers names the nodes that still report devices of a space
// declared lost (docs/storage-pool-lost.md 4.2). Its object goes only
// once there are none: the refusal of a new space with its volume group
// name reads them from it. A node that no longer exists has none; the
// doors read the leftovers the same way.
func (r *FenceReconciler) lostLeftovers(ctx context.Context, space *blockstoriov1alpha1.SharedSpace) ([]string, error) {
	if space.Spec.Lost == nil {
		return nil, nil
	}

	var nodes []string

	for _, left := range space.Status.LostLeftovers {
		var bn blockstoriov1alpha1.Node

		err := r.Get(ctx, ctrl.ObjectKey{Name: naming.Key(left.Node)}, &bn)
		if apierrors.IsNotFound(err) {
			continue
		}

		if err != nil {
			return nil, fmt.Errorf("read the Node %s: %w", left.Node, err)
		}

		nodes = append(nodes, left.Node)
	}

	sort.Strings(nodes)

	return nodes, nil
}

// waitingMember is a member whose teardown report is not done, with
// why: the reason it reported, or that its node is not online.
type waitingMember struct {
	node string
	why  string
	// offline: its node is not online, so it could not act at all.
	offline bool
	// noPV: its node is online and found no device of the space's PV, so
	// the LUN or its PV no longer exists there.
	noPV bool
}

func (w waitingMember) String() string { return w.node + " (" + w.why + ")" }

func joinWaiting(waiting []waitingMember, sep string) string {
	names := make([]string, 0, len(waiting))
	for _, w := range waiting {
		names = append(names, w.String())
	}

	return strings.Join(names, sep)
}

// teardownWaiting lists the members whose report is not done, with why:
// the reason they reported, or that their node is not online. A member
// whose blockstor Node is gone (node lost) has nothing to report.
func (r *FenceReconciler) teardownWaiting(ctx context.Context, space *blockstoriov1alpha1.SharedSpace) (
	[]waitingMember, error,
) {
	var out []waitingMember

	for _, m := range space.Spec.Members {
		i := slices.IndexFunc(space.Status.Teardown.Nodes, func(n blockstoriov1alpha1.SharedSpaceTeardownNode) bool {
			return naming.Same(n.Node, m.Node)
		})
		if i >= 0 && space.Status.Teardown.Nodes[i].Done {
			continue
		}

		var bn blockstoriov1alpha1.Node

		err := r.Get(ctx, ctrl.ObjectKey{Name: naming.Key(m.Node)}, &bn)
		if apierrors.IsNotFound(err) {
			continue
		}

		if err != nil {
			return nil, fmt.Errorf("read the Node %s: %w", m.Node, err)
		}

		w := waitingMember{node: m.Node, why: "its node is " + strings.ToLower(bn.Status.ConnectionStatus)}
		if bn.Status.ConnectionStatus == blockstoriov1alpha1.NodeConnectionStatusOnline {
			w.why = "not reported yet"
		} else {
			w.offline = true
		}

		if i >= 0 && space.Status.Teardown.Nodes[i].Reason != "" {
			w.why = space.Status.Teardown.Nodes[i].Reason
			w.noPV = !w.offline && strings.Contains(w.why, vg.ErrDeviceNotFound.Error())
		}

		out = append(out, w)
	}

	sort.Slice(out, func(a, b int) bool { return out[a].node < out[b].node })

	return out, nil
}

// finishTeardown removes the coordinator's Lease and the node properties,
// reports what was left behind, and drops the finalizer.
func (r *FenceReconciler) finishTeardown(ctx context.Context, space *blockstoriov1alpha1.SharedSpace,
	waiting []waitingMember,
) error {
	logger := log.FromContext(ctx).WithValues("space", space.Name)

	if r.Namespace != "" {
		lease := &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{
			Name: coordinator.LeaseName(space.Name), Namespace: r.Namespace,
		}}

		err := r.Delete(ctx, lease)
		if err != nil && !apierrors.IsNotFound(err) {
			return fmt.Errorf("delete the coordinator Lease of shared space %s: %w", space.Name, err)
		}
	}

	err := r.unpublish(ctx, space.Name, nil, &livePools{r: r, spaceID: space.Name})
	if err != nil {
		return err
	}

	left := leftBehind(space, waiting)
	if left != "" {
		logger.Info("shared space removed; left behind", "leftBehind", left)
		r.event(space, corev1.EventTypeWarning, teardownEventLeftBehind, "the shared space is removed; left behind: "+left)
	} else {
		logger.Info("shared space removed")
		r.event(space, corev1.EventTypeNormal, teardownEventRemoved, "the shared space is removed; the volume group stays")
	}

	controllerutil.RemoveFinalizer(space, blockstoriov1alpha1.SharedSpaceFinalizer)

	err = r.Update(ctx, space)
	if err != nil {
		return ctrl.IgnoreNotFound(fmt.Errorf("drop the finalizer of shared space %s: %w", space.Name, err))
	}

	return nil
}

// leftBehind is what the removal leaves: the members not done with their
// part, and what the done ones could not remove. A member not done says
// different things by why: a node that is not online keeps its keys and
// copies until it returns; an online node that finds no device of the
// space's PV has no key of the space on any device it reaches, since the
// LUN or the PV is gone there; any other online node may keep its keys.
// The copies of an online node go with its janitor once the space is gone.
func leftBehind(space *blockstoriov1alpha1.SharedSpace, waiting []waitingMember) string {
	var offline, noPV, failed []waitingMember

	for _, w := range waiting {
		switch {
		case w.offline:
			offline = append(offline, w)
		case w.noPV:
			noPV = append(noPV, w)
		default:
			failed = append(failed, w)
		}
	}

	var parts []string

	after := "not done after " + TeardownWait.String()

	if len(offline) > 0 {
		parts = append(parts, after+", their node is not online; their keys on the LUN and metadata copies "+
			"may stay until the node returns: "+joinWaiting(offline, ", "))
	}

	if len(noPV) > 0 {
		parts = append(parts, after+", no device on their node carries the PV of the space: the LUN or its PV "+
			"no longer exists there, so no key of the space is left on a device they reach, and their metadata "+
			"copies are removed by their satellite: "+joinWaiting(noPV, ", "))
	}

	if len(failed) > 0 {
		parts = append(parts, after+", their node is online but its part failed; their keys may stay on the LUN "+
			"(sg_persist removes them) and their metadata copies are removed by their satellite: "+joinWaiting(failed, ", "))
	}

	for _, n := range space.Status.Teardown.Nodes {
		if n.Done && n.LeftBehind != "" {
			parts = append(parts, n.Node+": "+n.LeftBehind)
		}
	}

	return strings.Join(parts, "; ")
}

// setTeardown writes the Teardown condition, and teardown.since when
// start is set and it is not set yet.
func (r *FenceReconciler) setTeardown(ctx context.Context, spaceID string, start bool,
	status metav1.ConditionStatus, reason, message string,
) error {
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var space blockstoriov1alpha1.SharedSpace

		err := r.direct().Get(ctx, ctrl.ObjectKey{Name: spaceID}, &space)
		if err != nil {
			return err
		}

		changed := meta.SetStatusCondition(&space.Status.Conditions, metav1.Condition{
			Type: blockstoriov1alpha1.SharedSpaceConditionTeardown, Status: status, Reason: reason, Message: message,
		})

		if start && space.Status.Teardown.Since == nil {
			now := metav1.NewTime(r.clock())
			space.Status.Teardown.Since, changed = &now, true

			log.FromContext(ctx).Info("teardown of the shared space started; its members remove their state",
				"space", spaceID)
		}

		if !changed {
			return nil
		}

		return r.Status().Update(ctx, &space)
	})
	if err != nil {
		return ctrl.IgnoreNotFound(fmt.Errorf("record the teardown of shared space %s: %w", spaceID, err))
	}

	return nil
}

func (r *FenceReconciler) event(space *blockstoriov1alpha1.SharedSpace, eventType, reason, note string) {
	if r.Recorder == nil {
		return
	}

	r.Recorder.Eventf(space, nil, eventType, reason, teardownAction, "%s", note)
}

func (r *FenceReconciler) clock() time.Time {
	if r.Now != nil {
		return r.Now()
	}

	return time.Now()
}
