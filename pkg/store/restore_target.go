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

package store

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
)

// ErrRestoreTargetTaken reports a definition that carries a restore marker
// naming another snapshot.
var ErrRestoreTargetTaken = errors.New("resource definition is already a restore of another snapshot")

// ErrRestoreTargetTearingDown reports a prepared target whose every replica is
// still being deleted.
var ErrRestoreTargetTearingDown = errors.New("prepared restore target still has replicas being deleted")

// uncachedVolumeLister lists a definition's volumes from the API server.
type uncachedVolumeLister interface {
	ListUncached(ctx context.Context, rdName string) ([]apiv1.VolumeDefinition, error)
}

// uncachedReplicaLister lists a definition's replicas from the API server.
type uncachedReplicaLister interface {
	ListByDefinitionUncached(ctx context.Context, rdName string) ([]apiv1.Resource, error)
}

// LiveVolumes reads a definition's volumes past the cache where the store can;
// a store without a cache answers the same question from its only copy.
func LiveVolumes(ctx context.Context, st Store, rdName string) ([]apiv1.VolumeDefinition, error) {
	vds := st.VolumeDefinitions()
	if direct, ok := vds.(uncachedVolumeLister); ok {
		return direct.ListUncached(ctx, rdName) //nolint:wrapcheck // the caller wraps with the definition
	}

	return vds.List(ctx, rdName) //nolint:wrapcheck // the caller wraps with the definition
}

// GetResourceUncached reads one replica from the API server where the store
// has a direct reader, and through the store otherwise. A decision on whether
// a replica a create collided with is live, or already being deleted, has to
// see the object as it is now: a cache that trails shows a replica accepted
// for deletion as a live one.
func GetResourceUncached(ctx context.Context, st Store, rdName, node string) (apiv1.Resource, error) {
	resources := st.Resources()
	if direct, ok := resources.(interface {
		GetUncached(ctx context.Context, rdName, node string) (apiv1.Resource, error)
	}); ok {
		return direct.GetUncached(ctx, rdName, node) //nolint:wrapcheck // the store wraps with the replica it names
	}

	return resources.Get(ctx, rdName, node) //nolint:wrapcheck // the store wraps with the replica it names
}

// LiveReplicas reads a definition's replicas past the cache where the store can.
func LiveReplicas(ctx context.Context, st Store, rdName string) ([]apiv1.Resource, error) {
	resources := st.Resources()
	if direct, ok := resources.(uncachedReplicaLister); ok {
		return direct.ListByDefinitionUncached(ctx, rdName) //nolint:wrapcheck // the caller wraps with the definition
	}

	return resources.ListByDefinition(ctx, rdName) //nolint:wrapcheck // the caller wraps with the definition
}

// PreparedRestoreTarget reports whether a definition with no restore marker is
// the target LINSTOR's own restore sequence prepares for snapshot: created
// empty, its volume definitions restored from that snapshot, and no replica
// holding data yet.
//
// That is the documented flow (`rd c`, `s vd restore`, `s rsc restore`) and the
// one linstor-csi runs for every volume restored from a snapshot: VolFromSnap
// creates the definition itself, restores the volume definitions only when the
// definition has none, and then asks for the resources. The definition it made
// carries no marker, and has to be taken as this restore's target rather than
// as somebody else's.
//
// Only that state is taken. A definition already marked is judged by its
// marker; one being deleted, one whose volumes are not exactly the snapshot's,
// and one with a live replica may hold somebody's data, and are not prepared.
//
// The target's own layer stack is not judged: the restore gives it the
// source's (see AdoptPreparedRestoreTarget), as LINSTOR does. LINSTOR builds
// every restored resource from the snapshot's layer data, whatever stack the
// definition or its group names (CtrlRscCrtApiHelper.createResourceFromSnapshot
// hands the snapshot's layer object to ResourceControllerFactory.create), so
// the bytes are always read back through the stack they were written under.
// That is what makes a restore into a definition of another StorageClass safe:
// Velero's data mover restores a replicated volume's snapshot into a
// storage-only class for its backup PVC, and gets the source's DRBD over the
// copy rather than a raw device with DRBD's metadata at its end.
//
// A prepared target is still refused, with an error saying why, before
// anything is written to it, when its replicas are all still being deleted
// (ErrRestoreTargetTearingDown): placing over them races the tear-down, and a
// retry once it finished takes the target cleanly. A source whose stack its
// group has not decided yet is ErrLayerStackUndecided, which a retry outlasts.
//
// The definition, its volumes and its replicas are all read from the API
// server. linstor-csi's volume restore and the resource restore after it can
// land on different replicas of this server, and a cache on the second that
// has not seen the first's writes answers both questions wrong.
func PreparedRestoreTarget(ctx context.Context, st Store, cached *apiv1.ResourceDefinition, snap *apiv1.Snapshot) (bool, error) {
	live, err := st.ResourceDefinitions().GetUncached(ctx, cached.Name)
	if errors.Is(err, ErrNotFound) {
		return false, nil
	}

	if err != nil {
		return false, fmt.Errorf("read %q: %w", cached.Name, err)
	}

	rd := &live

	if rd.Props[RestoreFromSnapshotProp] != "" || slices.Contains(rd.Flags, apiv1.ResourceFlagDelete) {
		return false, nil
	}

	vds, err := LiveVolumes(ctx, st, rd.Name)
	if err != nil {
		return false, fmt.Errorf("list the volumes of %q: %w", rd.Name, err)
	}

	if !sameVolumes(vds, snap.VolumeDefinitions) {
		return false, nil
	}

	replicas, err := LiveReplicas(ctx, st, rd.Name)
	if err != nil {
		return false, fmt.Errorf("list the replicas of %q: %w", rd.Name, err)
	}

	for i := range replicas {
		if !slices.Contains(replicas[i].Flags, apiv1.ResourceFlagDelete) {
			return false, nil
		}
	}

	if len(replicas) > 0 {
		return false, fmt.Errorf("%w: %q", ErrRestoreTargetTearingDown, rd.Name)
	}

	// The stack itself is read again when the marker is stamped; this read
	// only refuses a source whose stack is undecided before anything is
	// written to the target.
	_, err = sourceLayerStack(ctx, st, snap)
	if err != nil {
		return false, err
	}

	return true, nil
}

// ErrLayerStackUndecided reports a definition that leaves its layer stack to
// a resource group that sets one, which the controller has not yet written
// onto it. The satellite brings nothing up for it until then
// (checkLayerStackPinned), so the stack its volumes will have is not known:
// a clone or restore that took one now would be guessing. It clears on its
// own, once the controller pins the stack, so a retry is the answer.
var ErrLayerStackUndecided = errors.New("the resource definition's layer stack comes from its group and is not pinned yet")

// EffectiveLayerStack is the stack the data plane brings rd's volumes up
// under. It returns a copy.
//
//   - A definition's own stack is that stack.
//   - An empty stack under no group, a group that is gone, or a group that
//     sets no stack is the default stack, which is what the satellite builds.
//   - An empty stack under a group that sets one is ErrLayerStackUndecided:
//     the controller pins it once, to the group's stack when nothing is on
//     disk yet and to the default stack when data is already there, and
//     until then nothing is built.
//
// Clones and restores write this onto the definition that receives the
// source's bytes, because those bytes were laid down under it and a
// different stack over them either formats them away or reads them wrong.
// A group that cannot be read is an error, never a guess.
func EffectiveLayerStack(ctx context.Context, st Store, rd *apiv1.ResourceDefinition) ([]string, error) {
	if len(rd.LayerStack) > 0 {
		return slices.Clone(rd.LayerStack), nil
	}

	groupStack, err := GroupLayerStack(ctx, st, rd.ResourceGroupName)
	if err != nil {
		return nil, err
	}

	return layerStackUnder(rd.Name, rd.LayerStack, rd.ResourceGroupName, groupStack)
}

// GroupLayerStack is the layer stack the named group sets, nil for no group,
// a group that is gone, or one that sets none.
func GroupLayerStack(ctx context.Context, st Store, rgName string) ([]string, error) {
	if rgName == "" {
		return nil, nil
	}

	rg, err := st.ResourceGroups().Get(ctx, rgName)
	if errors.Is(err, ErrNotFound) {
		return nil, nil
	}

	if err != nil {
		return nil, fmt.Errorf("read resource group %q for its layer stack: %w", rgName, err)
	}

	return rg.SelectFilter.LayerStack, nil
}

// layerStackUnder is EffectiveLayerStack once the group's stack is known.
func layerStackUnder(rdName string, own []string, rgName string, groupStack []string) ([]string, error) {
	if len(own) > 0 {
		return slices.Clone(own), nil
	}

	if len(groupStack) == 0 {
		return apiv1.DefaultLayerStack(), nil
	}

	return nil, fmt.Errorf("%w: %q in group %q", ErrLayerStackUndecided, rdName, rgName)
}

// UnappliedGroupStack is the value of apiv1.UnappliedGroupLayerStackAnnotation
// for a definition that holds data under stack in the named group: the group's
// stack when stack is missing one of its layers, "" otherwise. A clone or
// restore target carries its source's bytes, so its stack is the source's and
// not a choice; when that leaves it short of what its group asks for (a
// plaintext copy in a LUKS group), it is flagged the way the controller flags
// a definition it pinned over data.
func UnappliedGroupStack(ctx context.Context, st Store, rgName string, stack []string) (string, error) {
	groupStack, err := GroupLayerStack(ctx, st, rgName)
	if err != nil {
		return "", err
	}

	if !apiv1.LacksLayerOf(stack, groupStack) {
		return "", nil
	}

	return strings.Join(groupStack, ","), nil
}

// sameVolumes reports whether a definition's volumes are exactly the ones the
// snapshot recorded: the same numbers at the same sizes, nothing more.
func sameVolumes(vds []apiv1.VolumeDefinition, recorded []apiv1.SnapshotVolumeDef) bool {
	if len(recorded) == 0 || len(vds) != len(recorded) {
		return false
	}

	sizes := make(map[int32]int64, len(recorded))
	for i := range recorded {
		sizes[recorded[i].VolumeNumber] = recorded[i].SizeKib
	}

	for i := range vds {
		size, ok := sizes[vds[i].VolumeNumber]
		if !ok || size != vds[i].SizeKib {
			return false
		}
	}

	return true
}

// stampRestoreMarker writes the restore marker for snap onto a prepared target,
// reporting whether this call wrote it, as opposed to finding the same one
// already there. It is a patch, so a second request racing this one over the
// same target writes the same value; a marker naming another snapshot that
// landed in between is ErrRestoreTargetTaken, and it is left as it is.
func stampRestoreMarker(ctx context.Context, st Store, rdName string, snap *apiv1.Snapshot) (bool, error) {
	marker := snap.ResourceName + ":" + snap.Name

	stack, err := sourceLayerStack(ctx, st, snap)
	if err != nil {
		return false, err
	}

	var wrote bool

	err = st.ResourceDefinitions().PatchResourceDefinitionSpec(ctx, rdName, func(rd *apiv1.ResourceDefinition) error {
		current := rd.Props[RestoreFromSnapshotProp]
		if current != "" && !SameRestoreMarker(current, marker) {
			return fmt.Errorf("%w: %q carries %q", ErrRestoreTargetTaken, rdName, current)
		}

		// The mutate runs again on a conflict, so the answer is the last
		// run's, against the state the patch actually applied to.
		wrote = current == ""

		// The snapshot's bytes were laid down under the source's stack, so
		// that is the stack they are read back through, whatever the target
		// was created with or has been given since. Nothing is on the target
		// yet, so no layer it named has written anything. A copy left short
		// of what its group asks for (a plaintext copy in a LUKS group) is
		// flagged by the controller, as every such definition is.
		rd.Props = WithRestoreMarker(rd.Props, snap)
		rd.LayerStack = slices.Clone(stack)

		return nil
	})
	if err != nil {
		return false, fmt.Errorf("stamp the restore marker on %q: %w", rdName, err)
	}

	return wrote, nil
}

// AdoptPreparedRestoreTarget marks a target PreparedRestoreTarget judged
// prepared as this restore's. It reports whether this call is the one that
// marked it: false means the same marker was already there, put by another
// request for the same restore, so the caller judges the target as that
// request's leftover, the way any retry is judged.
//
// Once the marker is on, it stays. linstor-csi re-issues CreateVolume on a
// timeout, and the retry finds the marker this call just wrote, resumes and
// places the replica; this call then meets that replica as AlreadyExists when
// it places its own, which the placement already takes as placed. Taking the
// marker back off on seeing a replica would leave a definition CSI was told is
// restored with no marker, so every later replica would come up blank and every
// later call would be refused.
//
// The window this leaves is a replica placed by hand between the judgement and
// the marker: it is treated as part of the restore. On a target the caller
// prepared for exactly this restore nothing else places one in that moment, and
// a replica placed any later lands on a definition already marked as a restore,
// the state any writer racing a restore on its own target meets.
func AdoptPreparedRestoreTarget(ctx context.Context, st Store, rdName string, snap *apiv1.Snapshot) (bool, error) {
	return stampRestoreMarker(ctx, st, rdName, snap)
}

// sourceLayerStack is the stack the snapshot's source lays its volumes down
// under, which a restore of that snapshot inherits.
func sourceLayerStack(ctx context.Context, st Store, snap *apiv1.Snapshot) ([]string, error) {
	source, err := st.ResourceDefinitions().Get(ctx, snap.ResourceName)
	if err != nil {
		return nil, fmt.Errorf("read the source %q of snapshot %q: %w", snap.ResourceName, snap.Name, err)
	}

	stack, err := EffectiveLayerStack(ctx, st, &source)
	if err != nil {
		return nil, fmt.Errorf("the layer stack of the source %q: %w", source.Name, err)
	}

	return stack, nil
}

// ErrRestoreTargetGroupGone reports a restore leftover whose parent resource
// group no longer exists.
var ErrRestoreTargetGroupGone = errors.New("restore leftover is parented to a resource group that no longer exists")

// ErrRestoreRollbackAbandoned reports a restore leftover an earlier attempt
// left when its rollback gave up.
var ErrRestoreRollbackAbandoned = errors.New("restore leftover is what an earlier attempt left when its rollback gave up")

// ErrRestoreTargetForeign reports a restore leftover holding a volume the
// restore would not have written.
var ErrRestoreTargetForeign = errors.New("restore leftover holds a volume this restore would not have written")

// JudgeRestoreLeftover is the CLI's door onto the judgement the REST restore
// makes over a definition that already carries this restore's marker, so the
// two judge a leftover the same way: neither re-places what the other leaves
// alone, nor finishes what the other refuses. What each door then places
// still differs where the doors themselves do: the CLI always places replicas,
// while a bare REST restore places none.
//
// It returns (progress, true, nil) for this restore's own leftover, and
// (_, false, nil) for anything else under the name, which is not this
// restore's to judge. The gates run in the order the REST door runs them:
// a tear-down (the DELETE flag, or every replica being deleted), then a
// volume the restore would not have written, then a parent group that is
// gone, then a mark left by a rollback that gave up.
// Past them the leftover is judged by store.AssessLeftover: finished means the
// snapshot's volumes and at least one replica with a disk (HoldsData), and is
// not re-placed: re-placing it would stamp a replica on a node the operator
// had emptied, restored from the point-in-time beside one that had moved on
// with live writes.
func JudgeRestoreLeftover(
	ctx context.Context, st Store, rdName string, snap *apiv1.Snapshot,
) (LeftoverProgress, bool, error) {
	return JudgeRestoreLeftoverOf(ctx, st, rdName, snap.ResourceName, snap.Name, snap)
}

// JudgeRestoreLeftoverOf is JudgeRestoreLeftover for a restore named by its
// source and snapshot, with snap nil once the snapshot is gone: the leftover
// is then judged against the volumes the definition recorded when it was
// restored (RestoreVolumesProp), since an absent snapshot cannot unmake a
// finished target.
func JudgeRestoreLeftoverOf(
	ctx context.Context, st Store, rdName, srcRD, snapName string, snap *apiv1.Snapshot,
) (LeftoverProgress, bool, error) {
	rd, err := st.ResourceDefinitions().GetUncached(ctx, rdName)
	if errors.Is(err, ErrNotFound) {
		return LeftoverUnfinished, false, nil
	}

	if err != nil {
		return LeftoverUnfinished, false, fmt.Errorf("read %q: %w", rdName, err)
	}

	marker := srcRD + ":" + snapName
	if !SameRestoreMarker(rd.Props[RestoreFromSnapshotProp], marker) {
		return LeftoverUnfinished, false, nil
	}

	if slices.Contains(rd.Flags, apiv1.ResourceFlagDelete) {
		return LeftoverTearingDown, true, fmt.Errorf("%w: %q is being deleted", ErrRestoreTargetTearingDown, rd.Name)
	}

	vds, err := LiveVolumes(ctx, st, rd.Name)
	if err != nil {
		return LeftoverUnfinished, true, fmt.Errorf("list the volumes of %q: %w", rd.Name, err)
	}

	progress, err := AssessLeftover(ctx, st, rd.Name, vds, snap, true)
	if err != nil {
		return LeftoverUnfinished, true, err
	}

	if progress == LeftoverTearingDown {
		return progress, true, fmt.Errorf("%w: %q", ErrRestoreTargetTearingDown, rd.Name)
	}

	if progress == LeftoverForeign {
		return progress, true, fmt.Errorf("%w: delete %q and %s", ErrRestoreTargetForeign, rd.Name, restoreAgainFrom(snap))
	}

	err = RestoreTargetGroupSurvived(ctx, st, &rd)
	if err != nil {
		return progress, true, err
	}

	mark, err := liveRollbackMark(ctx, st, &rd)
	if err != nil {
		return progress, true, err
	}

	err = rollbackMarkRefusal(rd.Name, mark, snap)
	if err != nil {
		return progress, true, err
	}

	return progress, true, nil
}

// liveRollbackMark is the rollback mark a retry has to answer for: the one on
// rd, unless it is an in-progress mark nobody holds any more, which the retry
// takes over (TakeOverStaleRollback).
func liveRollbackMark(ctx context.Context, st Store, rd *apiv1.ResourceDefinition) (string, error) {
	mark := rd.Props[RollbackAbandonedProp]
	if mark != RollbackInProgress {
		return mark, nil
	}

	took, err := TakeOverStaleRollback(ctx, st, rd.Name, time.Now())
	if err != nil {
		return "", err
	}

	if took {
		return "", nil
	}

	return mark, nil
}

// rollbackMarkRefusal is the CLI door's refusal over a rollback mark, worded
// for the step it names; nil when there is none.
func rollbackMarkRefusal(rdName, step string, snap *apiv1.Snapshot) error {
	again := restoreAgainFrom(snap)

	switch step {
	case "":
		return nil
	case RollbackInProgress:
		return fmt.Errorf("%w: %q is being rolled back by the attempt that created it, "+
			"or that attempt stopped mid-way; %s once it has finished, which on the REST door takes under a minute, "+
			"and a retry takes over a mark nobody has touched for two minutes; to keep it as it stands sooner, run "+
			"`blockstor resource-definition set-property %s %s` with no value, "+
			"or delete it by hand. "+
			"Cleared while the rollback still runs, it stops that rollback before it deletes anything",
			ErrRestoreRollbackAbandoned, rdName, again, rdName, RollbackAbandonedProp)
	case RollbackStepSnapshots, RollbackStepReadSnapshots:
		// Stopped at the definition's snapshots, before touching anything:
		// `rd d` refuses it over those snapshots, so the way to keep it is
		// the clear, as the REST door says.
		return fmt.Errorf("%w (%s): %q is whole, and the rollback stopped at its snapshots; "+
			"delete the snapshots if they are not needed, then delete %q by hand and %s, or run "+
			"`blockstor resource-definition set-property %s %s` with no value to keep it as it stands",
			ErrRestoreRollbackAbandoned, step, rdName, rdName, again, rdName, RollbackAbandonedProp)
	default:
		return fmt.Errorf("%w (%s): delete %q by hand, then %s",
			ErrRestoreRollbackAbandoned, step, rdName, again)
	}
}

// restoreAgainFrom is the way back to a restore once a leftover has been
// deleted: the same restore while its snapshot is there, and another snapshot
// once it is gone, since the same one has nothing left to restore from.
func restoreAgainFrom(snap *apiv1.Snapshot) string {
	if snap == nil {
		return "restore it from another snapshot"
	}

	return "restore again"
}

// RestoreTargetGroupSurvived refuses a restore target whose parent group no
// longer exists. Both doors ask it before they write anything onto a
// definition that is already there, prepared or a leftover: a marker or a
// replica on a definition parented to nothing lists fine and places badly.
func RestoreTargetGroupSurvived(ctx context.Context, st Store, rd *apiv1.ResourceDefinition) error {
	if rd.ResourceGroupName == "" {
		return nil
	}

	_, err := st.ResourceGroups().Get(ctx, rd.ResourceGroupName)
	if errors.Is(err, ErrNotFound) {
		return fmt.Errorf("%w: %q, group %q", ErrRestoreTargetGroupGone, rd.Name, rd.ResourceGroupName)
	}

	if err != nil {
		return fmt.Errorf("read resource group %q: %w", rd.ResourceGroupName, err)
	}

	return nil
}

// ErrAdoptedLeftoverRollingBack refuses to adopt a leftover whose creator has
// started rolling it back.
var ErrAdoptedLeftoverRollingBack = errors.New("the attempt that created it is rolling it back")

// ClaimAdoptedLeftover is the adopting half of the handshake with the attempt
// that created a restore's definition, which may still be running. Both doors
// take it before they write anything onto a leftover.
//
// It is one patch: the mutate refuses a definition that carries the creator's
// rollback mark (RollbackAbandonedProp) and otherwise writes the adoption mark
// (RestoreAdoptedProp), plus the volumes snap holds (RestoreVolumesProp) when
// snap is given. The patch is a compare-and-swap on both backends, and the
// rollback writes its own mark the same way, so the two serialise: a claim
// that lands first is seen by the rollback's later adoption read, which then
// yields; a rollback that lands first is seen by the claim's mutate, which then
// writes nothing. A refused claim therefore leaves nothing behind to release.
//
// The mark is a fresh random token, so a write that answered an error can be
// told from another claim's: one that landed anyway is read back and accepted.
// A write that may have landed and cannot be confirmed is reported as the
// error it was; its mark then stays, which fails closed, since an adoption
// mark only ever makes a rollback leave the definition in place, and the
// client's retry claims it again. A definition deleted and recreated under the
// name before the patch is marked the same way, for the same reason.
func ClaimAdoptedLeftover(ctx context.Context, st Store, rdName string, snap *apiv1.Snapshot) error {
	return claimLeftover(ctx, st, rdName, snap, false)
}

var errFinishedLeftoverAlreadyAdopted = errors.New("finished leftover already carries an adoption mark")

// ClaimFinishedLeftover protects a completed clone or restore from a
// concurrent rollback. Replays can reuse a mark that is still present on
// the live definition, without writing a fresh token on every request.
func ClaimFinishedLeftover(ctx context.Context, st Store, rdName string) error {
	err := claimLeftover(ctx, st, rdName, nil, true)
	if !errors.Is(err, errFinishedLeftoverAlreadyAdopted) {
		return err
	}

	current, err := st.ResourceDefinitions().GetUncached(ctx, rdName)
	if err != nil {
		return fmt.Errorf("verify adoption of %q: %w", rdName, err)
	}

	if current.Props[RollbackAbandonedProp] != "" {
		return fmt.Errorf("%q cannot be adopted: %w", rdName, ErrAdoptedLeftoverRollingBack)
	}

	if current.Props[RestoreAdoptedProp] != "" {
		return nil
	}

	return claimLeftover(ctx, st, rdName, nil, false)
}

func claimLeftover(ctx context.Context, st Store, rdName string, snap *apiv1.Snapshot, reuseMark bool) error {
	token := newAdoptionToken()

	err := st.ResourceDefinitions().PatchResourceDefinitionSpec(ctx, rdName,
		func(rd *apiv1.ResourceDefinition) error {
			// The ordering argument above holds for the half of this patch
			// that reaches the server: a write decided on a stale view is
			// refused by the compare-and-swap. This refusal never reaches it.
			// It is decided on the view the store hands the mutate, which on
			// the Kubernetes backend is the informer cache, so a rollback mark
			// already taken back off can still refuse a claim inside the
			// cache's lag. That is on purpose: it fails closed, and the
			// driver's retry claims again on a fresher view.
			if rd.Props[RollbackAbandonedProp] != "" {
				return ErrAdoptedLeftoverRollingBack
			}

			if reuseMark && rd.Props[RestoreAdoptedProp] != "" {
				return errFinishedLeftoverAlreadyAdopted
			}

			if rd.Props == nil {
				rd.Props = map[string]string{}
			}

			rd.Props[RestoreAdoptedProp] = token

			if snap != nil {
				rd.Props[RestoreVolumesProp] = EncodeRestoreVolumes(snap.VolumeDefinitions)
			}

			return nil
		})
	if errors.Is(err, errFinishedLeftoverAlreadyAdopted) {
		return errFinishedLeftoverAlreadyAdopted
	}

	if errors.Is(err, ErrAdoptedLeftoverRollingBack) {
		return fmt.Errorf("%q cannot be adopted: %w", rdName, ErrAdoptedLeftoverRollingBack)
	}

	if err != nil && !claimLanded(ctx, st, rdName, token) {
		return fmt.Errorf("mark %q as adopted: %w", rdName, err)
	}

	return nil
}

// ClaimReadBackBudget bounds the read that checks whether a claim whose patch
// answered an error landed anyway.
const ClaimReadBackBudget = 2 * time.Second

// claimLanded reports whether a claim whose patch answered an error carries
// its own token anyway, as a write at its deadline may. It reads detached from
// ctx: a write that failed at the request's deadline leaves ctx dead, and the
// read that would accept it has to go out regardless.
func claimLanded(ctx context.Context, st Store, rdName, token string) bool {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), ClaimReadBackBudget)
	defer cancel()

	current, err := st.ResourceDefinitions().GetUncached(ctx, rdName)
	if err != nil {
		return false
	}

	return current.Props[RestoreAdoptedProp] == token
}

// newAdoptionToken names one claim. It is random, so two claims in the same
// instant are still two tokens.
func newAdoptionToken() string {
	var b [8]byte

	_, _ = rand.Read(b[:]) // crypto/rand.Read does not fail

	return hex.EncodeToString(b[:])
}

// ErrRollbackYielded reports a rollback that left the definition alone because
// another request marked it adopted, and may already have answered for it.
var ErrRollbackYielded = errors.New("another request marked the definition adopted, so it was left in place")

// ErrRollbackAnswered reports a rollback that left the definition alone because
// it already reads as finished. A replay takes the adoption mark before it
// answers, but the clone status poll answers a finished leftover without
// writing anything, so the mark cannot be what tells the creator somebody was
// told it is done.
var ErrRollbackAnswered = errors.New("it already reads as finished, so a retry or a status poll " +
	"may have answered for it, and it was left in place")

// ReadsAsFinished is the judgement a replay or a status poll would make of the
// definition now, with the volumes and replicas read past the cache. It is
// judged against the shape the definition recorded when it was restored
// (RestoreVolumesProp), which is the snapshot's, so it reads no snapshot.
// needReplica is the door's own: a clone and a placed restore need a replica,
// a bare restore does not.
//
// A rollback asks it after its in-progress mark is on. A replay settles this
// through the adoption mark instead; the clone status poll, which writes
// nothing, may have answered for the definition before the mark landed, and is
// seen here because the creator's own writes have stopped and nothing it
// already placed is gone yet.
func ReadsAsFinished(ctx context.Context, st Store, rdName string, needReplica bool) (bool, error) {
	rd, err := st.ResourceDefinitions().GetUncached(ctx, rdName)
	if errors.Is(err, ErrNotFound) {
		return false, nil
	}

	if err != nil {
		return false, fmt.Errorf("read %q: %w", rdName, err)
	}

	// Being deleted is not finished, to the poll or the replay either.
	if slices.Contains(rd.Flags, apiv1.ResourceFlagDelete) {
		return false, nil
	}

	vds, err := LiveVolumes(ctx, st, rdName)
	if errors.Is(err, ErrNotFound) {
		return false, nil
	}

	if err != nil {
		return false, fmt.Errorf("list the volumes of %q: %w", rdName, err)
	}

	progress, err := AssessLeftover(ctx, st, rdName, vds, nil, needReplica)
	if err != nil {
		return false, err
	}

	return progress == LeftoverFinished, nil
}

// ErrRestoreUnfinished refuses deleting the restore marker of a definition
// whose restore is not finished.
var ErrRestoreUnfinished = errors.New("the restore this marker drives is not finished")

// RestoreMarkerClearRefusal is the state check an operator's delete of
// RestoreFromSnapshotProp passes. The satellite restores a volume from the
// snapshot only while the marker is there, so a definition still missing a
// volume or a diskful replica would bring the rest up blank; once it holds
// both, a further replica syncs from its peers and the marker drives nothing.
// Nil means the marker may go.
func RestoreMarkerClearRefusal(ctx context.Context, st Store, rdName string) error {
	finished, err := ReadsAsFinished(ctx, st, rdName, true)
	if err != nil {
		return err
	}

	if !finished {
		return fmt.Errorf("%q: %w: it does not hold every volume and a diskful replica yet", rdName, ErrRestoreUnfinished)
	}

	// A diskful replica in the spec is a replica assigned, not one the
	// satellite has restored: the marker is what makes it bring the volume up
	// from the snapshot, so it has to have done that, and reported every
	// volume UpToDate, before the marker can go.
	restored, err := holdsARestoredReplica(ctx, st, rdName)
	if err != nil {
		return err
	}

	if !restored {
		return fmt.Errorf("%q: %w: no replica with a disk reports every volume UpToDate yet", rdName, ErrRestoreUnfinished)
	}

	return nil
}

// holdsARestoredReplica reports whether some replica of rdName with a disk has
// every volume reported UpToDate by its satellite, read past the cache.
func holdsARestoredReplica(ctx context.Context, st Store, rdName string) (bool, error) {
	replicas, err := LiveReplicas(ctx, st, rdName)
	if err != nil {
		return false, fmt.Errorf("list the replicas of %q: %w", rdName, err)
	}

	for i := range replicas {
		if HoldsData(&replicas[i]) && volumesUpToDate(replicas[i].Volumes) {
			return true, nil
		}
	}

	return false, nil
}

func volumesUpToDate(vols []apiv1.Volume) bool {
	if len(vols) == 0 {
		return false
	}

	for i := range vols {
		if vols[i].State.DiskState != diskStateUpToDate {
			return false
		}
	}

	return true
}

// diskStateUpToDate is the disk state a satellite reports for a volume whose
// local copy is complete.
const diskStateUpToDate = "UpToDate"

// DeletesRestoreMarker reports whether a set of prop edits deletes the restore
// marker by name, the spelling ServerOwnedPropEditByOperator lets through.
func DeletesRestoreMarker(overrideProps map[string]string, deleteProps []string) bool {
	if v, set := overrideProps[RestoreFromSnapshotProp]; set && v == "" {
		return true
	}

	return slices.Contains(deleteProps, RestoreFromSnapshotProp)
}

// AdoptedElsewhere reads, past the cache, whether a request has adopted the
// definition (ClaimAdoptedLeftover). A rollback asks it after its own mark has
// landed, so a claim that landed before is seen here and one that comes after
// refuses itself. A definition that is gone was adopted by nobody.
func AdoptedElsewhere(ctx context.Context, st Store, rdName string) (bool, error) {
	current, err := st.ResourceDefinitions().GetUncached(ctx, rdName)
	if errors.Is(err, ErrNotFound) {
		return false, nil
	}

	if err != nil {
		return false, fmt.Errorf("read %q back to check for a request that adopted it: %w", rdName, err)
	}

	return current.Props[RestoreAdoptedProp] != "", nil
}

// HoldRollback is the creating half of the handshake ClaimAdoptedLeftover
// describes, for a door that rolls back synchronously: it writes the
// in-progress mark through the API server, then reads the definition back
// past the cache. Nil means the rollback may delete. ErrRollbackYielded means a
// request adopted the definition, ErrRollbackAnswered that it already reads as
// finished (ReadsAsFinished, with needReplica the door's), and any other error
// means the handshake could not be held; all of them mean nothing may be
// deleted, and the mark is taken back off so a retry is not refused over a
// definition left whole.
//
// A definition already gone answers ErrRollbackGone: nothing of it is left to
// remove, and deleting by name would take whatever stands under the name by
// then.
func HoldRollback(ctx context.Context, st Store, rdName string, needReplica bool) error {
	err := setRollbackMark(ctx, st, rdName, RollbackInProgress)
	if errors.Is(err, ErrNotFound) {
		return fmt.Errorf("%q: %w", rdName, ErrRollbackGone)
	}

	if err != nil {
		return standDown(ctx, st, rdName, fmt.Errorf("mark %q as rolling back: %w", rdName, err))
	}

	adopted, err := AdoptedElsewhere(ctx, st, rdName)
	if err != nil {
		return standDown(ctx, st, rdName, err)
	}

	if adopted {
		return standDown(ctx, st, rdName, fmt.Errorf("%q: %w", rdName, ErrRollbackYielded))
	}

	finished, err := ReadsAsFinished(ctx, st, rdName, needReplica)
	if err != nil {
		return standDown(ctx, st, rdName, err)
	}

	if finished {
		return standDown(ctx, st, rdName, fmt.Errorf("%q: %w", rdName, ErrRollbackAnswered))
	}

	return nil
}

// ErrRollbackGone reports a rollback whose definition was already gone, so
// there was nothing to remove.
var ErrRollbackGone = errors.New("the definition was already gone")

// errRollbackMarkNotOurs is a definition that no longer carries the
// in-progress mark the rollback wrote: an operator cleared it, or the
// definition under the name is not the one the mark went on.
var errRollbackMarkNotOurs = errors.New("the rollback mark is no longer on the definition")

// EnterDestructiveRollback replaces the in-progress mark HoldRollback wrote
// with step, the first step that takes the definition apart, before that step
// runs. In-progress is then only ever over a definition left whole, which is
// what lets an operator clear it (RollbackMarkClearRefusal). The write checks
// the definition still carries the in-progress mark, the identity check a
// delete by name needs: a definition recreated under the name since carries
// none.
//
// ErrRollbackGone means nothing is left to remove. Any other error means
// nothing may be deleted; the in-progress mark is taken back off unless it was
// not this rollback's to begin with.
func EnterDestructiveRollback(ctx context.Context, st Store, rdName, step string) error {
	err := st.ResourceDefinitions().PatchResourceDefinitionSpec(ctx, rdName,
		func(rd *apiv1.ResourceDefinition) error {
			if rd.Props[RollbackAbandonedProp] != RollbackInProgress {
				return errRollbackMarkNotOurs
			}

			rd.Props = MarkRollback(rd.Props, step, time.Now())

			return nil
		})

	switch {
	case err == nil:
		return nil
	case errors.Is(err, ErrNotFound):
		return fmt.Errorf("%q: %w", rdName, ErrRollbackGone)
	case errors.Is(err, errRollbackMarkNotOurs):
		return markNotOursOrBehind(ctx, st, rdName, err)
	default:
		return standDown(ctx, st, rdName, fmt.Errorf("mark %q as being taken apart: %w", rdName, err))
	}
}

// ErrMarkReadBehind is a rollback's step write that refused over a view of the
// definition older than the rollback's own in-progress mark.
var ErrMarkReadBehind = errors.New("the write read a definition older than its own mark")

// markNotOursOrBehind settles a write that refused because the definition did
// not carry the in-progress mark. The refusal is decided from the store's
// cache, and a cache that has not seen the mark yet reads exactly like a mark
// an operator cleared; left at that, the mark stays on a definition nobody is
// rolling back, and every retry is refused over it for good. The API server
// decides: a mark that is really gone or replaced is not the rollback's to
// touch, and any other answer, the mark still there or a read that failed,
// stands the rollback down with nothing deleted and the mark taken off.
func markNotOursOrBehind(ctx context.Context, st Store, rdName string, notOurs error) error {
	live, err := st.ResourceDefinitions().GetUncached(ctx, rdName)
	if errors.Is(err, ErrNotFound) {
		return fmt.Errorf("%q: %w", rdName, ErrRollbackGone)
	}

	if err == nil && live.Props[RollbackAbandonedProp] != RollbackInProgress {
		return fmt.Errorf("%q: %w", rdName, notOurs)
	}

	if err == nil {
		err = fmt.Errorf("mark %q as being taken apart: %w", rdName, ErrMarkReadBehind)
	} else {
		err = fmt.Errorf("read %q back to check its rollback mark: %w", rdName, err)
	}

	return standDown(ctx, st, rdName, err)
}

// standDown takes the in-progress mark back off a definition a rollback leaves
// whole, for why. A mark that cannot be taken off refuses every retry over the
// definition, so that is said beside why rather than dropped.
func standDown(ctx context.Context, st Store, rdName string, why error) error {
	err := releaseInProgress(ctx, st, rdName)
	if err != nil {
		return errors.Join(why, fmt.Errorf("%w: %w; a retry is refused until the mark is cleared", ErrRollbackMarkStuck, err))
	}

	return why
}

// ErrRollbackMarkStuck reports a rollback that left the definition whole and
// could not take its in-progress mark back off, so every retry is refused over
// it until the mark is cleared.
var ErrRollbackMarkStuck = errors.New("the rollback mark could not be taken off")

// ReleaseRollback takes the in-progress mark HoldRollback put back off, for a
// rollback that held the handshake and then could not delete: the definition is
// still there and nobody is rolling it back any more, so a retry has to be able
// to resume it rather than meet a rollback that will never finish.
func ReleaseRollback(ctx context.Context, st Store, rdName string) error {
	err := setRollbackMark(ctx, st, rdName, "")
	if err != nil && !errors.Is(err, ErrNotFound) {
		return fmt.Errorf("clear the rollback mark on %q: %w", rdName, err)
	}

	return nil
}

// releaseInProgress removes the in-progress mark and nothing else: standDown
// runs for a rollback that never got as far as naming a step, and a step mark
// under the name belongs to a rollback that did take something apart.
func releaseInProgress(ctx context.Context, st Store, rdName string) error {
	err := st.ResourceDefinitions().PatchResourceDefinitionSpec(ctx, rdName,
		func(rd *apiv1.ResourceDefinition) error {
			if rd.Props[RollbackAbandonedProp] == RollbackInProgress {
				UnmarkRollback(rd.Props)
			}

			return nil
		})
	if err != nil && !errors.Is(err, ErrNotFound) {
		return fmt.Errorf("clear the rollback mark on %q: %w", rdName, err)
	}

	return nil
}

// TakeOverStaleRollback takes an in-progress mark off a definition when it is
// older than StaleRollbackAfter, and reports whether it did. A retry calls it
// before refusing over the mark.
//
// The in-progress mark only ever stands over a definition left whole: a
// rollback swaps it for the step it is about to run before it deletes
// anything (EnterDestructiveRollback). A stale one is a rollback whose process
// stopped before either, so taking it off hands the retry an unfinished
// leftover, which it resumes. Should that rollback still be alive past its
// budget, its swap finds the mark gone and it stands down without deleting.
//
// The check runs again on the object the patch writes, so a mark a newer
// rollback wrote in between is left alone.
func TakeOverStaleRollback(ctx context.Context, st Store, rdName string, now time.Time) (bool, error) {
	took := false

	err := st.ResourceDefinitions().PatchResourceDefinitionSpec(ctx, rdName,
		func(rd *apiv1.ResourceDefinition) error {
			// A mark another retry already took off counts as taken: there
			// is no rollback left to refuse over.
			took = rd.Props[RollbackAbandonedProp] == "" || rollbackMarkStale(rd.Props, now)
			if took {
				UnmarkRollback(rd.Props)
			}

			return nil
		})
	if errors.Is(err, ErrNotFound) {
		return false, nil
	}

	if err != nil {
		return false, fmt.Errorf("take over the stale rollback mark on %q: %w", rdName, err)
	}

	return took, nil
}

// setRollbackMark writes the rollback mark, or removes it when step is empty.
func setRollbackMark(ctx context.Context, st Store, rdName, step string) error {
	return st.ResourceDefinitions().PatchResourceDefinitionSpec(ctx, rdName, //nolint:wrapcheck // callers wrap with the definition they name
		func(rd *apiv1.ResourceDefinition) error {
			if step == "" {
				UnmarkRollback(rd.Props)

				return nil
			}

			rd.Props = MarkRollback(rd.Props, step, time.Now())

			return nil
		})
}
