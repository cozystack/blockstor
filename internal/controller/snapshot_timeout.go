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
	"slices"
	"strings"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/go-logr/logr"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/util/retry"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/naming"
)

// snapshotSuspendDeadline bounds how long a Snapshot may stay frozen
// in the suspend/take phase before the controller force-aborts and
// resumes I/O. Mirrors upstream LINSTOR, which puts a hard 2-minute
// timeout on the snapshot take phase
// (CtrlSnapshotCrtApiCallHandler's take step) and, on expiry, aborts
// the snapshot and resumes I/O on every suspended replica.
//
// Without this bound a hung take (satellite stuck, zfs/lvm hang, a
// node silently unreachable without ever stamping a per-node
// Failed=true) would leave the controller waiting for all-Ready
// forever while the volume's DRBD I/O stayed suspended — a permanent
// application outage. The deadline is the fail-safe: when it expires
// the controller always drives toward resume, never toward staying
// frozen.
const snapshotSuspendDeadline = 2 * time.Minute

// snapshotSuspendRequeueCap caps the RequeueAfter the controller
// returns while a Snapshot is still frozen in suspend. The controller
// is event-driven, but a silently-hung take produces no further
// events (no satellite Status write ever lands), so without an
// explicit requeue the deadline above would never be re-evaluated and
// the timeout abort would never fire. We requeue at
// min(remaining-to-deadline, cap) so the controller wakes up at (or
// just after) the deadline even with zero other activity, while still
// re-checking periodically before then in case the deadline anchor
// (metadata.CreationTimestamp) is far in the future.
const snapshotSuspendRequeueCap = 15 * time.Second

// groupAssembleRequeueAfter is how often the controller re-checks a
// grouped snapshot that is still ASSEMBLING — i.e. some siblings of the
// `snapshot create-multiple` batch have not yet had their CRD
// propagate to the controller's watch cache. The suspend barrier holds
// the whole group at Phase 0 until every member is observable; this
// short requeue makes the barrier re-evaluate promptly once the
// remaining siblings land, instead of waiting for the next unrelated
// watch event. It is well under the ≤5s consistency budget so the
// extra siblings are picked up and the whole group is suspended in one
// pass with negligible added latency. A Create event for each sibling
// also wakes the others (they share the GroupID label), so this is a
// backstop, not the primary trigger.
const groupAssembleRequeueAfter = time.Second

// inSuspendPhase reports whether the Snapshot is currently frozen in
// the suspend/take window — Spec.SuspendIO=true and the orchestration
// has not yet drained back to all-Ready (or already-cleared). This is
// the window where a hung take wedges the volume, so it is the only
// window where the deadline / RequeueAfter machinery applies.
func inSuspendPhase(snap *blockstoriov1alpha1.Snapshot, siblings []blockstoriov1alpha1.Snapshot) bool {
	if !snap.Spec.SuspendIO {
		return false
	}

	// Once every sibling's every targeted node is Ready the success
	// drain is imminent (Phase 3 clears SuspendIO on the next pass);
	// there is no hang to guard against, so don't arm the deadline.
	return !allSiblingsReady(siblings)
}

// suspendDeadlineExceeded reports whether the Snapshot has been frozen
// in suspend longer than snapshotSuspendDeadline. The deadline anchor
// is metadata.CreationTimestamp: the store stamps Spec.SuspendIO=true
// at create time (pkg/store/k8s/snapshots.go::wireToCRDSnapshot), so
// Phase 1 begins effectively at create — CreationTimestamp is the
// earliest moment any satellite could have been told to freeze, which
// makes it a conservative (never-too-early) anchor for the abort.
//
// A zero CreationTimestamp (only reachable in a hand-built CRD that
// never went through the apiserver) is treated as "not yet expired"
// so a malformed object can't trip a spurious abort.
func suspendDeadlineExceeded(snap *blockstoriov1alpha1.Snapshot, now time.Time) bool {
	created := snap.CreationTimestamp.Time
	if created.IsZero() {
		return false
	}

	return now.Sub(created) > snapshotSuspendDeadline
}

// suspendRequeueAfter returns the RequeueAfter the controller should
// set while the Snapshot is frozen in suspend so the deadline is
// actually reached even with no other events. It is
// min(remaining-to-deadline, snapshotSuspendRequeueCap), clamped to a
// small positive floor so a just-expired deadline still re-enqueues
// promptly (the abort itself happens on the next pass).
func suspendRequeueAfter(snap *blockstoriov1alpha1.Snapshot, now time.Time) time.Duration {
	created := snap.CreationTimestamp.Time
	if created.IsZero() {
		// No usable anchor — fall back to the periodic cap so we at
		// least keep re-checking (e.g. for an UpToDate transition).
		return snapshotSuspendRequeueCap
	}

	remaining := created.Add(snapshotSuspendDeadline).Sub(now)
	if remaining <= 0 {
		// Deadline already passed; requeue almost immediately so the
		// abort fires on the next pass.
		return time.Second
	}

	if remaining < snapshotSuspendRequeueCap {
		return remaining
	}

	return snapshotSuspendRequeueCap
}

// abortGroupWithReason force-aborts the whole transactional batch the
// same way the per-node-Failed abort path does (clear Spec.SuspendIO /
// Spec.TakeSnapshot on every sibling so suspended peers resume), and
// additionally stamps the controller-side terminal markers on every
// sibling's Status so `linstor s l` shows WHY the snapshot aborted.
//
// This is the controller-driven half of the failure-reason contract:
// a timeout / non-UpToDate abort is one the satellites can't stamp
// themselves (a hung or unreachable satellite never writes a per-node
// Failed=true), so the controller records the FAILED_DISCONNECT flag +
// a Condition itself. Flag/Condition stamping is best-effort relative
// to the resume — the resume (clearing SuspendIO) is the safety-
// critical action and runs first via abortGroup.
func (r *SnapshotReconciler) abortGroupWithReason(
	ctx context.Context, siblings []blockstoriov1alpha1.Snapshot, reason string,
) (ctrl.Result, error) {
	return r.abortGroupWithFlag(ctx, siblings, blockstoriov1alpha1.SnapshotStatusFlagFailedDisconnect, reason)
}

// abortGroupWithFlag is abortGroupWithReason with the failure flag to
// stamp: a group recovered from a failure a satellite stamped keeps
// that failure's flag.
func (r *SnapshotReconciler) abortGroupWithFlag(
	ctx context.Context, siblings []blockstoriov1alpha1.Snapshot, flag, reason string,
) (ctrl.Result, error) {
	// Resume first: clearing Spec.SuspendIO on every sibling is the
	// outage fix and must happen even if the Status stamps below fail.
	err := r.abortGroup(ctx, siblings, reason)
	if err != nil {
		return ctrl.Result{}, err
	}

	for i := range siblings {
		stampErr := r.stampSnapshotFailure(ctx, &siblings[i], flag, reason)
		if stampErr != nil {
			return ctrl.Result{}, errors.Wrapf(stampErr,
				"on sibling %q", siblings[i].Name)
		}
	}

	return ctrl.Result{}, nil
}

// stampGroupFailed records a per-node failure on every sibling of the
// batch, not only on the one whose satellite gave up. LINSTOR aborts a
// multi-snapshot request as a whole and flags every snapshot
// definition in it FAILED_DEPLOYMENT (blockstor's FAILED), so none of
// them is ever SUCCESSFUL, not even once the failed one is deleted.
// Without the record a sibling whose own nodes all took their snapshot
// would be marked SUCCESSFUL as soon as the failed sibling is gone.
// Re-run on every pass while a node reports Failed, so a stamp that
// did not land is retried.
func (r *SnapshotReconciler) stampGroupFailed(
	ctx context.Context, siblings []blockstoriov1alpha1.Snapshot, reason string,
) error {
	for i := range siblings {
		err := r.stampSnapshotFailure(ctx, &siblings[i], blockstoriov1alpha1.SnapshotStatusFlagFailed, reason)
		if err != nil {
			return errors.Wrapf(err, "on sibling %q", siblings[i].Name)
		}
	}

	return nil
}

// stampSnapshotFailure adds a failure flag and the SnapshotComplete=False
// Condition carrying reason to the Snapshot's Status. A Snapshot whose
// status already records an outcome, a failure stamped by a satellite
// or by an earlier pass, or SUCCESSFUL, is left as it is, reason
// included. Retried against a fresh read so it converges with the
// satellites' concurrent status writes.
func (r *SnapshotReconciler) stampSnapshotFailure(
	ctx context.Context, snap *blockstoriov1alpha1.Snapshot, flag, reason string,
) error {
	return r.stampSnapshotOutcome(ctx, snap, flag, blockstoriov1alpha1.SnapshotReasonAborted, reason)
}

// stampSnapshotOutcome is stampSnapshotFailure with the condition's
// reason given: a refusal of a shared take before its first write
// carries the kind of refusal there (S47), which a door answers by.
func (r *SnapshotReconciler) stampSnapshotOutcome(
	ctx context.Context, snap *blockstoriov1alpha1.Snapshot, flag, condReason, reason string,
) error {
	key := client.ObjectKeyFromObject(snap)

	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var current blockstoriov1alpha1.Snapshot

		getErr := r.Get(ctx, key, &current)
		if getErr != nil {
			if apierrors.IsNotFound(getErr) {
				return nil
			}

			return errors.Wrap(getErr, "get Snapshot for "+flag+" stamp")
		}

		if slices.ContainsFunc(current.Status.Flags, isSnapshotOutcomeFlag) {
			return nil
		}

		current.Status.Flags = append(current.Status.Flags, flag)
		upsertSnapshotAbortCondition(&current, condReason, reason)

		return r.Status().Update(ctx, &current)
	})
	if err != nil {
		return errors.Wrap(err, "stamp Snapshot Status "+flag)
	}

	return nil
}

// groupAbortReason reports whether the take of the batch already
// ended in failure, the reason to record and the failure flag to stamp
// on the siblings that lack one: an abort a sibling has on record, or
// a failure stamped on a sibling's status. The latter covers a snapshot
// aborted before Spec.AbortReason existed, and keeps its flag: a
// satellite's FAILED is LINSTOR's FAILED_DEPLOYMENT, not a disconnect.
func groupAbortReason(siblings []blockstoriov1alpha1.Snapshot) (string, string, bool) {
	for i := range siblings {
		if reason := recordedAbortReason(&siblings[i]); reason != "" {
			return reason, blockstoriov1alpha1.SnapshotStatusFlagFailedDisconnect, true
		}
	}

	for i := range siblings {
		if idx := slices.IndexFunc(siblings[i].Status.Flags, isSnapshotFailureFlag); idx >= 0 {
			return "snapshot aborted: the take of '" + siblings[i].Spec.SnapshotName +
				"' failed; resume of I/O requested", siblings[i].Status.Flags[idx], true
		}
	}

	return "", "", false
}

// isSnapshotFailureFlag reports whether a status flag records a failed
// take.
func isSnapshotFailureFlag(flag string) bool {
	return flag == blockstoriov1alpha1.SnapshotStatusFlagFailed ||
		flag == blockstoriov1alpha1.SnapshotStatusFlagFailedDisconnect
}

// isSnapshotOutcomeFlag reports whether a status flag already records
// how the take ended.
func isSnapshotOutcomeFlag(flag string) bool {
	switch flag {
	case blockstoriov1alpha1.SnapshotStatusFlagSuccessful,
		blockstoriov1alpha1.SnapshotStatusFlagFailed,
		blockstoriov1alpha1.SnapshotStatusFlagFailedDisconnect:
		return true
	}

	return false
}

// upsertSnapshotAbortCondition sets (or refreshes) the
// SnapshotComplete=False Condition carrying the abort reason. Uses
// meta.SetStatusCondition's idempotence: re-stamping the same
// Status+Reason+Message leaves LastTransitionTime untouched.
func upsertSnapshotAbortCondition(snap *blockstoriov1alpha1.Snapshot, condReason, reason string) {
	cond := metav1.Condition{
		Type:    blockstoriov1alpha1.SnapshotStatusConditionType,
		Status:  metav1.ConditionFalse,
		Reason:  condReason,
		Message: reason,
	}

	setSnapshotCondition(&snap.Status.Conditions, &cond)
}

// setSnapshotCondition is a minimal SetStatusCondition: upserts cond
// by Type, preserving LastTransitionTime when nothing observable
// changed. Returns true iff the slice was mutated. Implemented inline
// (rather than apimachinery's meta.SetStatusCondition) only to keep
// the controller's import surface small — semantics match.
func setSnapshotCondition(conditions *[]metav1.Condition, cond *metav1.Condition) bool {
	now := metav1.Now()

	for i := range *conditions {
		if (*conditions)[i].Type != cond.Type {
			continue
		}

		existing := &(*conditions)[i]
		if existing.Status == cond.Status &&
			existing.Reason == cond.Reason &&
			existing.Message == cond.Message {
			return false
		}

		if existing.Status != cond.Status {
			existing.LastTransitionTime = now
		}

		existing.Status = cond.Status
		existing.Reason = cond.Reason
		existing.Message = cond.Message

		return true
	}

	cond.LastTransitionTime = now
	*conditions = append(*conditions, *cond)

	return true
}

// notUpToDateAbortReason is the abort reason for a take refused on
// node's replica; tail says what became of the I/O.
func notUpToDateAbortReason(node, tail string) string {
	return "snapshot aborted: replica on node '" + node + blockstoriov1alpha1.SnapshotAbortNotUpToDateMark + tail
}

// isNotUpToDateAbort reports whether reason records a take refused
// because a targeted replica was not UpToDate.
func isNotUpToDateAbort(reason string) bool {
	return strings.Contains(reason, blockstoriov1alpha1.SnapshotAbortNotUpToDateMark)
}

// deleteRefusedGroup deletes every snapshot of a group whose take was
// refused because a replica was not UpToDate. LINSTOR does the same:
// that refusal flags each snapshot definition of the request DELETE,
// resumes I/O and deletes them before answering the create with
// FAIL_SNAPSHOT_NOT_UPTODATE. A snapshot kept instead held a finalizer
// per node and kept its resource definition from being deleted once
// the CSI snapshot that asked for it was gone, since no DeleteSnapshot
// ever names a snapshot whose create never succeeded.
//
// The delete waits until no node reports I/O suspended for the group:
// a satellite tears a deleting snapshot down without resuming, so a
// delete that overtook the resume would leave the volume frozen. The
// satellite's status write on resume brings the group back here.
func (r *SnapshotReconciler) deleteRefusedGroup(
	ctx context.Context, logger logr.Logger, siblings []blockstoriov1alpha1.Snapshot,
) error {
	// A take that succeeded on any sibling is never discarded here: its
	// record contradicts the refusal, and LINSTOR never deletes a
	// SUCCESSFUL snapshot definition from this path.
	if slices.ContainsFunc(siblings, func(s blockstoriov1alpha1.Snapshot) bool {
		return slices.Contains(s.Status.Flags, blockstoriov1alpha1.SnapshotStatusFlagSuccessful)
	}) {
		return nil
	}

	if held := siblingNodesSuspended(siblings); len(held) > 0 {
		logger.V(1).Info("refused snapshot kept until every node resumed I/O",
			"suspended_nodes", held)

		return nil
	}

	for i := range siblings {
		if !siblings[i].DeletionTimestamp.IsZero() {
			continue
		}

		logger.Info("deleting snapshot whose take was refused on a non-UpToDate replica",
			"snapshot", siblings[i].Name)

		err := r.Delete(ctx, &siblings[i])
		if err != nil && !apierrors.IsNotFound(err) {
			return errors.Wrapf(err, "delete refused snapshot %q", siblings[i].Name)
		}
	}

	return nil
}

// siblingNodesSuspended names the nodes, as snapshot/node, that still
// report I/O suspended for the take on any sibling.
func siblingNodesSuspended(siblings []blockstoriov1alpha1.Snapshot) []string {
	var held []string

	for i := range siblings {
		for _, entry := range siblings[i].Status.NodeStatus {
			if entry.SuspendIOAcked {
				held = append(held, siblings[i].Name+"/"+entry.NodeName)
			}
		}
	}

	return held
}

// groupRefusedNotUpToDate reports whether any sibling records a take
// refused because a targeted replica was not UpToDate.
func groupRefusedNotUpToDate(siblings []blockstoriov1alpha1.Snapshot) bool {
	for i := range siblings {
		if isNotUpToDateAbort(recordedAbortReason(&siblings[i])) {
			return true
		}
	}

	return false
}

// allTargetedReplicasUpToDate verifies every targeted diskful replica
// of every sibling reports DiskState=UpToDate before the controller
// promotes Phase 1 → Phase 2 (TakeSnapshot=true). Snapshotting a
// non-UpToDate device (Inconsistent / SyncTarget / Outdated) captures
// torn bytes; upstream LINSTOR refuses with "Cannot take snapshot from
// non-UpToDate DRBD device". The Phase-2 gate otherwise only checks
// SuspendIOAcked, which says "the kernel froze I/O" but not "the
// frozen bytes are good".
//
// Returns (ok, offendingNode). ok=true means every targeted diskful
// replica is UpToDate (or — defensively — has not reported a disk
// state yet, in which case we don't block: the SuspendIOAcked gate
// already proves the satellite is live, and a missing observed state
// shouldn't wedge the snapshot). Diskless / tie-breaker replicas hold
// no data and are excluded from the denominator.
func (r *SnapshotReconciler) allTargetedReplicasUpToDate(
	ctx context.Context, siblings []blockstoriov1alpha1.Snapshot,
) (bool, string, error) {
	for i := range siblings {
		ok, node, err := r.siblingReplicasUpToDate(ctx, &siblings[i])
		if err != nil {
			return false, "", err
		}

		if !ok {
			return false, node, nil
		}
	}

	return true, "", nil
}

// siblingReplicasUpToDate is the per-sibling half of
// allTargetedReplicasUpToDate. Lists every Resource of the sibling's
// parent RD and, for each targeted diskful replica, requires that no
// observed volume disk-state is non-UpToDate.
func (r *SnapshotReconciler) siblingReplicasUpToDate(
	ctx context.Context, snap *blockstoriov1alpha1.Snapshot,
) (bool, string, error) {
	var resList blockstoriov1alpha1.ResourceList

	err := r.List(ctx, &resList)
	if err != nil {
		return false, "", errors.Wrap(err, "list Resources for UpToDate gate")
	}

	for i := range resList.Items {
		res := &resList.Items[i]

		if !naming.Same(res.Spec.ResourceDefinitionName, snap.Spec.ResourceDefinitionName) {
			continue
		}

		// The node list carries the registered spelling, the replica its
		// node's CR name.
		if !slices.ContainsFunc(snap.Spec.Nodes, func(n string) bool { return naming.Same(n, res.Spec.NodeName) }) {
			continue
		}

		// Diskless / tie-breaker replicas hold no data — they never
		// take the snapshot and have no meaningful UpToDate state.
		if slices.Contains(res.Spec.Flags, apiv1.ResourceFlagDiskless) ||
			slices.Contains(res.Spec.Flags, apiv1.ResourceFlagTieBreaker) {
			continue
		}

		if node, ok := replicaNotUpToDate(res); !ok {
			return false, node, nil
		}
	}

	return true, "", nil
}

// replicaNotUpToDate reports whether a diskful replica has any
// observed volume that is NOT UpToDate. Returns (nodeName, false) for
// the first such volume; (",", true) when every observed volume is
// UpToDate. A replica with no observed volume state yet is treated as
// UpToDate (not blocking) — see allTargetedReplicasUpToDate's
// rationale.
func replicaNotUpToDate(res *blockstoriov1alpha1.Resource) (string, bool) {
	for i := range res.Status.Volumes {
		state := res.Status.Volumes[i].DiskState
		if state == "" {
			// Not observed yet — don't block on a missing reading.
			continue
		}

		if state != drbdDiskStateUpToDate {
			return res.Spec.NodeName, false
		}
	}

	return "", true
}

// drbdDiskStateUpToDate is the DRBD-9 disk_state token that means the
// local replica holds a complete, consistent copy of the data — the
// only state safe to snapshot. Matches the literal the rest of the
// controller already compares against (resource_migration_controller).
const drbdDiskStateUpToDate = "UpToDate"

// stampIOSuspendedCondition keeps the IOSuspended condition in step
// with the per-node acks. A satellite sets its ack once the kernel
// froze I/O and clears it only once the kernel reports it resumed, so
// the condition says what the kernels say. A Snapshot that never
// suspended gets no condition at all.
func (r *SnapshotReconciler) stampIOSuspendedCondition(ctx context.Context, snap *blockstoriov1alpha1.Snapshot) error {
	if _, ok := ioSuspendedCondition(snap); !ok {
		return nil
	}

	key := client.ObjectKeyFromObject(snap)

	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var current blockstoriov1alpha1.Snapshot

		getErr := r.Get(ctx, key, &current)
		if getErr != nil {
			if apierrors.IsNotFound(getErr) {
				return nil
			}

			return errors.Wrap(getErr, "get Snapshot for IOSuspended stamp")
		}

		fresh, freshOK := ioSuspendedCondition(&current)
		if !freshOK || !setSnapshotCondition(&current.Status.Conditions, &fresh) {
			return nil
		}

		return r.Status().Update(ctx, &current)
	})
	if err != nil {
		return errors.Wrap(err, "stamp Snapshot IOSuspended condition")
	}

	return nil
}

// ioSuspendedCondition computes the IOSuspended condition for snap.
// ok is false when nothing was ever suspended and the condition does
// not exist yet.
func ioSuspendedCondition(snap *blockstoriov1alpha1.Snapshot) (metav1.Condition, bool) {
	var nodes []string

	for i := range snap.Status.NodeStatus {
		if snap.Status.NodeStatus[i].SuspendIOAcked {
			nodes = append(nodes, snap.Status.NodeStatus[i].NodeName)
		}
	}

	if len(nodes) > 0 {
		return metav1.Condition{
			Type:    blockstoriov1alpha1.SnapshotIOSuspendedConditionType,
			Status:  metav1.ConditionTrue,
			Reason:  "Suspended",
			Message: "I/O is suspended on node(s) " + strings.Join(nodes, ", "),
		}, true
	}

	for i := range snap.Status.Conditions {
		if snap.Status.Conditions[i].Type == blockstoriov1alpha1.SnapshotIOSuspendedConditionType {
			return metav1.Condition{
				Type:    blockstoriov1alpha1.SnapshotIOSuspendedConditionType,
				Status:  metav1.ConditionFalse,
				Reason:  "Resumed",
				Message: "I/O is not suspended on any replica",
			}, true
		}
	}

	return metav1.Condition{}, false
}
