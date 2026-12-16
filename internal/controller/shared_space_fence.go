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
	"sort"
	"time"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/client-go/tools/events"
	"k8s.io/client-go/util/retry"
	ctrl "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/naming"
	"github.com/cozystack/blockstor/pkg/sharedlun/attach"
	"github.com/cozystack/blockstor/pkg/sharedlun/reservation"
	"github.com/cozystack/blockstor/pkg/store"
)

// Evidence texts recorded in a fenced member (9.2).
const (
	evidenceTaint    = "its Kubernetes Node carries the " + OutOfServiceTaint + " taint"
	evidenceNodeGone = "its blockstor Node object is gone (node lost or node delete --force)"
)

// FenceReconciler keeps the fence decision of a shared space with
// persistent reservations (docs/shared-lun.md 9.2, 9.7, D45, D49, D51).
// Only the controller writes spec.members: satellites, the coordinator
// among them, cannot write a SharedSpace spec, so a satellite can neither
// let a fenced node back nor lose a fence by rewriting its status.
//
//   - Every node with a pool of the space gets a member entry at epoch 1;
//     entries are never removed.
//   - On a space that runs or is enabling reservations, evidence that a
//     member is dead (the out-of-service taint, or its blockstor Node gone;
//     deleting the Kubernetes Node is not evidence) fences it.
//   - Once the coordinator verified the preempt of a fenced member's keys,
//     the member is overruled in the volumes of the space, so they may be
//     attached elsewhere.
//   - A member whose satellite reported its key lost from its path gets the
//     next epoch; its old key is then stale and preempted.
//   - A fenced member that is back, online, without evidence and named by
//     no volume and not as coordinator is admitted again under the next
//     epoch.
//   - The node property of D26 reads false on a node that cannot be given
//     a volume of the space (D50), so linstor-csi does not offer it.
type FenceReconciler struct {
	ctrl.Client

	// Reader reads the space past the cache before a decision (m2 of
	// review r2); the Client when nil.
	Reader ctrl.Reader
	Store  store.Store

	// Namespace holds the coordinators' Leases, which the removal of a
	// space deletes (D61); empty leaves them alone.
	Namespace string
	// Recorder records the Events of a removal; nil records none.
	Recorder events.EventRecorder
	// Now replaces time.Now in tests.
	Now func() time.Time
}

func (r *FenceReconciler) direct() ctrl.Reader {
	if r.Reader != nil {
		return r.Reader
	}

	return r.Client
}

// Reconcile implements reconcile.Reconciler for SharedSpaces.
func (r *FenceReconciler) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	var space blockstoriov1alpha1.SharedSpace

	err := r.Get(ctx, req.NamespacedName, &space)
	if apierrors.IsNotFound(err) {
		// D26: a space that is gone leaves no node offered for it.
		return reconcile.Result{}, r.unpublish(ctx, req.Name, nil, &livePools{r: r, spaceID: req.Name})
	}

	if err != nil {
		return reconcile.Result{}, err
	}

	var result reconcile.Result

	if !space.DeletionTimestamp.IsZero() {
		var held bool

		// D61: a space deleted while a pool still names it is held, and
		// its fences are still decided for the volumes its pools serve.
		result, held, err = r.tearDown(ctx, &space)
		if err != nil || !held {
			return result, err
		}
	}

	pools, err := r.poolNodes(ctx, r.Client, space.Name)
	if err != nil {
		return reconcile.Result{}, err
	}

	named, err := r.namedNodes(ctx, space.Name)
	if err != nil {
		return reconcile.Result{}, err
	}

	err = r.decide(ctx, space.Name, pools, named)
	if err != nil {
		return reconcile.Result{}, err
	}

	err = r.direct().Get(ctx, req.NamespacedName, &space)
	if err != nil {
		return reconcile.Result{}, ctrl.IgnoreNotFound(err)
	}

	for _, m := range space.Spec.Members {
		if !attach.Preempted(&space, m.Node) {
			continue
		}

		err = store.ForgetSharedNodeIn(ctx, r.Store, m.Node, space.Name)
		if err != nil {
			return reconcile.Result{}, fmt.Errorf("overrule %s in shared space %s: %w", m.Node, space.Name, err)
		}
	}

	return result, r.settle(ctx, &space, pools)
}

// settle publishes the node property of D26, adds the finalizer of D61
// and removes a space whose last pool is gone.
func (r *FenceReconciler) settle(ctx context.Context, space *blockstoriov1alpha1.SharedSpace, pools []string) error {
	err := r.publish(ctx, space, pools)
	if err != nil || !space.DeletionTimestamp.IsZero() {
		return err
	}

	// After the members: the finalizer is a patch of its own, so a
	// decision written above on a fresh read is not refused as stale.
	err = r.ensureFinalizer(ctx, space)
	if err != nil {
		return err
	}

	if len(pools) == 0 {
		return r.removeUnused(ctx, space.Name)
	}

	return nil
}

// decide rewrites spec.members from the pools, the evidence and what the
// satellites and the coordinator observed.
func (r *FenceReconciler) decide(ctx context.Context, spaceID string, pools []string, named map[string]bool) error {
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var space blockstoriov1alpha1.SharedSpace

		err := r.direct().Get(ctx, ctrl.ObjectKey{Name: spaceID}, &space)
		if err != nil {
			return err
		}

		next, err := r.members(ctx, &space, pools, named)
		if err != nil {
			return err
		}

		enforced := enforcedNext(&space)
		if slices.Equal(next, space.Spec.Members) && enforced == space.Spec.ReservationsEnforced {
			return nil
		}

		old := space.Spec.Members
		space.Spec.Members, space.Spec.ReservationsEnforced = next, enforced

		err = r.Update(ctx, &space)
		if err == nil {
			logMemberChanges(log.FromContext(ctx), &space, old, next)
		}

		return err
	})
	if err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("update the members of shared space %s: %w", spaceID, err)
	}

	return nil
}

// members is the next spec.members of space.
func (r *FenceReconciler) members(ctx context.Context, space *blockstoriov1alpha1.SharedSpace, pools []string,
	named map[string]bool,
) ([]blockstoriov1alpha1.SharedSpaceMember, error) {
	next := slices.Clone(space.Spec.Members)

	for _, node := range pools {
		if !slices.ContainsFunc(next, func(m blockstoriov1alpha1.SharedSpaceMember) bool { return naming.Same(m.Node, node) }) {
			next = append(next, blockstoriov1alpha1.SharedSpaceMember{Node: node, KeyEpoch: 1})
		}
	}

	fencing := space.Spec.Reservations != blockstoriov1alpha1.SharedSpaceReservationsDisabled &&
		(space.Status.Reservations.State == blockstoriov1alpha1.SharedSpaceReservationsEnabled ||
			space.Status.Reservations.State == blockstoriov1alpha1.SharedSpaceReservationsEnabling)

	for i := range next {
		m := &next[i]

		evidence, online, err := r.evidence(ctx, m.Node)
		if err != nil {
			return nil, err
		}

		step(space, m, fencing, evidence, online && !named[naming.Key(m.Node)])
	}

	sort.Slice(next, func(i, j int) bool { return next[i].Node < next[j].Node })

	return next, nil
}

// logMemberChanges logs the fence decisions an update of spec.members
// made: a fence decided, a verified preempt recorded, a lost
// registration's next epoch, and a fenced node admitted again.
func logMemberChanges(logger logr.Logger, space *blockstoriov1alpha1.SharedSpace,
	old, next []blockstoriov1alpha1.SharedSpaceMember,
) {
	spaceID := space.Name

	for _, m := range next {
		i := slices.IndexFunc(old, func(o blockstoriov1alpha1.SharedSpaceMember) bool { return naming.Same(o.Node, m.Node) })
		if i < 0 {
			continue
		}

		was := old[i]
		memberLog := logger.WithValues("space", spaceID, "node", m.Node,
			"keyPrefix", reservation.FormatPrefix(m.Node), "keyEpoch", m.KeyEpoch)

		if msg := memberChange(space, &was, &m); msg != "" {
			memberLog.Info(msg, memberChangeValues(&was, &m)...)
		}
	}
}

// enforcedNext is spec.reservationsEnforced: set once the coordinator
// reported the space Enabled, cleared only when reservations is Disabled.
func enforcedNext(space *blockstoriov1alpha1.SharedSpace) bool {
	if space.Spec.Reservations == blockstoriov1alpha1.SharedSpaceReservationsDisabled {
		return false
	}

	return space.Spec.ReservationsEnforced ||
		space.Status.Reservations.State == blockstoriov1alpha1.SharedSpaceReservationsEnabled
}

// step moves member m by one decision: fenced on evidence where the space
// fences, the next epoch after a lost registration, or admitted again at
// the next epoch once nothing speaks against the node; idle says it is
// online and named by no volume.
func step(space *blockstoriov1alpha1.SharedSpace, m *blockstoriov1alpha1.SharedSpaceMember, fencing bool,
	evidence string, idle bool,
) {
	// The coordinator's report of a verified preempt is of this epoch
	// and this fence (PreemptReported reads the member as it stands in
	// spec); spec keeps it from here on (M5 of review r2).
	if m.Fenced && attach.PreemptReported(space, m.Node) {
		m.Preempted = true
	}

	switch {
	case !m.Fenced && fencing && evidence != "":
		m.Fenced, m.Evidence = true, evidence
	case !m.Fenced && (registrationLost(space, m) || rotationAsked(space, m)):
		m.KeyEpoch++
	case m.Fenced && evidence == "" && idle && !naming.Same(space.Status.Coordinator.Node, m.Node) &&
		(!attach.Enforced(space) || m.Preempted):
		m.Fenced, m.Evidence, m.Preempted = false, "", false
		m.KeyEpoch++
	}

	aboveScannedKey(space, m)

	m.KeyEpoch = min(m.KeyEpoch, reservation.MaxEpoch)
}

// aboveScannedKey moves a member that is not fenced above the epoch of
// its key the LU carried before the space registered any: that key is
// not one it may issue again (docs/storage-pool-lost.md 4.2).
func aboveScannedKey(space *blockstoriov1alpha1.SharedSpace, m *blockstoriov1alpha1.SharedSpaceMember) {
	floor, found := reservation.EpochFloor(space.Status.Reservations.KeyScan.MaxEpochByPrefix, m.Node)
	if found && !m.Fenced && m.KeyEpoch <= floor && floor < reservation.MaxEpoch {
		m.KeyEpoch = floor + 1
	}
}

// registrationLost: the member's satellite reported its key of the
// member's epoch gone from its path (D44); the next epoch lets it register
// again, and its old key is then stale.
func registrationLost(space *blockstoriov1alpha1.SharedSpace, m *blockstoriov1alpha1.SharedSpaceMember) bool {
	seen, ok := attach.Observed(space, m.Node)

	return ok && seen.KeyEpoch == m.KeyEpoch && seen.State == blockstoriov1alpha1.SharedSpaceNodeUnregistered &&
		seen.Reason == reservation.ReasonRegistrationLost
}

// memberChange is the log message of a fence decision between was and m,
// "" when there is none.
func memberChange(space *blockstoriov1alpha1.SharedSpace, was, m *blockstoriov1alpha1.SharedSpaceMember) string {
	nextEpoch := !was.Fenced && !m.Fenced && m.KeyEpoch > was.KeyEpoch

	switch {
	case !was.Fenced && m.Fenced:
		return "shared space member fenced; the coordinator preempts its keys"
	case was.Fenced && m.Fenced && !was.Preempted && m.Preempted:
		return "shared space member's preempt verified and recorded; its volumes are released"
	case was.Fenced && !m.Fenced:
		return "fenced shared space member admitted again at a new epoch"
	case nextEpoch && rotationAsked(space, was):
		return "shared space member's key is on dead nexuses; it moves its live paths to a new epoch"
	case nextEpoch:
		return "shared space member lost its registration; it registers again at a new epoch"
	}

	return ""
}

// memberChangeValues are the values logged with memberChange.
func memberChangeValues(was, m *blockstoriov1alpha1.SharedSpaceMember) []any {
	switch {
	case m.Fenced:
		return []any{"evidence", m.Evidence}
	case m.KeyEpoch > was.KeyEpoch:
		return []any{"previousEpoch", was.KeyEpoch}
	}

	return nil
}

// rotationAsked: the coordinator found the member's current key on more
// I_T nexuses than the member has live paths (ReasonKeyRotation); the
// next epoch lets the member move its live paths to a new key and the
// copies left on dead nexuses become stale.
func rotationAsked(space *blockstoriov1alpha1.SharedSpace, m *blockstoriov1alpha1.SharedSpaceMember) bool {
	seen, ok := attach.Observed(space, m.Node)

	return ok && seen.KeyEpoch == m.KeyEpoch && seen.State == blockstoriov1alpha1.SharedSpaceNodeRegistered &&
		seen.Reason == reservation.ReasonKeyRotation
}

// evidence is the statement that node is dead, if any, and whether its
// blockstor Node is online.
func (r *FenceReconciler) evidence(ctx context.Context, node string) (string, bool, error) {
	var kn corev1.Node

	err := r.Get(ctx, ctrl.ObjectKey{Name: node}, &kn)
	if err != nil && !apierrors.IsNotFound(err) {
		return "", false, fmt.Errorf("read the Kubernetes Node %s: %w", node, err)
	}

	tainted := err == nil && slices.ContainsFunc(kn.Spec.Taints, func(t corev1.Taint) bool { return t.Key == OutOfServiceTaint })

	var bn blockstoriov1alpha1.Node

	err = r.Get(ctx, ctrl.ObjectKey{Name: naming.Key(node)}, &bn)
	if apierrors.IsNotFound(err) {
		return evidenceNodeGone, false, nil
	}

	if err != nil {
		return "", false, fmt.Errorf("read the Node %s: %w", node, err)
	}

	online := bn.Status.ConnectionStatus == blockstoriov1alpha1.NodeConnectionStatusOnline

	if tainted {
		return evidenceTaint, online, nil
	}

	return "", online, nil
}

// poolNodes are the nodes with a live pool of the space, as reader sees
// them.
func (r *FenceReconciler) poolNodes(ctx context.Context, reader ctrl.Reader, spaceID string) ([]string, error) {
	var list blockstoriov1alpha1.StoragePoolList

	err := reader.List(ctx, &list)
	if err != nil {
		return nil, fmt.Errorf("list storage pools: %w", err)
	}

	var out []string

	for i := range list.Items {
		pool := &list.Items[i]
		if pool.Spec.SharedSpaceID == spaceID && apiv1.IsSharedPoolKind(pool.Spec.ProviderKind) &&
			pool.DeletionTimestamp.IsZero() && !slices.ContainsFunc(out, func(n string) bool { return naming.Same(n, pool.Spec.NodeName) }) {
			out = append(out, pool.Spec.NodeName)
		}
	}

	return out, nil
}

// namedNodes are the nodes a volume of the space still names in its
// attach lists or as creatingNode, by naming.Key.
func (r *FenceReconciler) namedNodes(ctx context.Context, spaceID string) (map[string]bool, error) {
	var list blockstoriov1alpha1.SharedVolumeList

	err := r.List(ctx, &list)
	if err != nil {
		return nil, fmt.Errorf("list shared volumes: %w", err)
	}

	out := map[string]bool{}

	for i := range list.Items {
		vol := &list.Items[i]
		if vol.Spec.SharedSpaceID != spaceID {
			continue
		}

		for _, n := range vol.Spec.Attach.Nodes {
			out[naming.Key(n)] = true
		}

		for _, rel := range vol.Spec.Attach.Releasing {
			out[naming.Key(rel.Node)] = true
		}

		for _, f := range vol.Spec.Attach.Fenced {
			out[naming.Key(f.Node)] = true
		}

		if vol.Status.CreatingNode != "" {
			out[naming.Key(vol.Status.CreatingNode)] = true
		}
	}

	return out, nil
}

// publish writes the node property of D26 for every node with a pool of
// the space: true, or false while the space fences with a reservation and
// the node cannot be given a volume for a while (attach.Offered). linstor-csi reads it into the
// node's topology when its node plugin registers. The property goes with
// the node's last pool of the space (unpublish). A write is made only for
// a node whose pool a direct read still finds: the cache may trail the
// delete of the pool, whose door removed the property already.
func (r *FenceReconciler) publish(ctx context.Context, space *blockstoriov1alpha1.SharedSpace, pools []string) error {
	prop := apiv1.SharedSpaceNodeProp(space.Name)
	live := &livePools{r: r, spaceID: space.Name}

	for _, node := range pools {
		want := "true"
		if !attach.Offered(space, node) {
			want = "false"
		}

		current, err := r.Store.Nodes().Get(ctx, node)
		if errors.Is(err, store.ErrNotFound) || (err == nil && current.Props[prop] == want) {
			continue
		}

		if err == nil {
			var has bool

			has, err = live.has(ctx, node)
			if err != nil {
				return err
			}

			if !has {
				continue
			}
		}

		if err == nil {
			err = r.Store.Nodes().PatchProps(ctx, node, func(props map[string]string) error {
				props[prop] = want

				return nil
			})
		}

		if err != nil && !errors.Is(err, store.ErrNotFound) {
			return fmt.Errorf("set %s on node %s: %w", prop, node, err)
		}
	}

	return r.unpublish(ctx, space.Name, pools, live)
}

// unpublish removes the property of D26 for spaceID, under every
// namespace, from each node that carries it without a pool of the space:
// its last pool was deleted, also where the door that deleted it did not
// remove the property, or the space is gone. A direct read confirms that
// the node has no live pool before anything is removed.
func (r *FenceReconciler) unpublish(ctx context.Context, spaceID string, pools []string, live *livePools) error {
	nodes, err := r.Store.Nodes().List(ctx)
	if err != nil {
		return fmt.Errorf("list nodes: %w", err)
	}

	for i := range nodes {
		node := nodes[i].Name
		if !carries(nodes[i].Props, spaceID) || slices.ContainsFunc(pools, func(n string) bool { return naming.Same(n, node) }) {
			continue
		}

		has, err := live.has(ctx, node)
		if err != nil {
			return err
		}

		if has {
			continue
		}

		err = r.Store.Nodes().PatchProps(ctx, node, func(props map[string]string) error {
			for key := range props {
				if apiv1.IsSharedSpaceNodeProp(key, spaceID) {
					delete(props, key)
				}
			}

			return nil
		})
		if err != nil && !errors.Is(err, store.ErrNotFound) {
			return fmt.Errorf("remove the property of shared space %s from node %s: %w", spaceID, node, err)
		}

		log.FromContext(ctx).Info("removed the node's shared-space property with its last pool of the space",
			"space", spaceID, "node", node)
	}

	return nil
}

// carries reports whether props hold the property of D26 for spaceID
// under any namespace.
func carries(props map[string]string, spaceID string) bool {
	for key := range props {
		if apiv1.IsSharedSpaceNodeProp(key, spaceID) {
			return true
		}
	}

	return false
}

// livePools reads the nodes with a live pool of a space past the cache,
// once, when a write needs them.
type livePools struct {
	r       *FenceReconciler
	spaceID string
	nodes   []string
	read    bool
}

func (l *livePools) has(ctx context.Context, node string) (bool, error) {
	if !l.read {
		nodes, err := l.r.poolNodes(ctx, l.r.direct(), l.spaceID)
		if err != nil {
			return false, err
		}

		l.nodes, l.read = nodes, true
	}

	return slices.ContainsFunc(l.nodes, func(n string) bool { return naming.Same(n, node) }), nil
}
