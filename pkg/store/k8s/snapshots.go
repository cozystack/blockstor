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

package k8s

import (
	"context"
	"maps"
	"slices"
	"sort"

	"github.com/cockroachdb/errors"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/naming"
	"github.com/cozystack/blockstor/pkg/store"
)

// LabelSnapshot is the label that lets us List snapshots by parent RD.
const LabelSnapshot = "blockstor.org/snapshot-name"

// LabelSnapshotGroupID is the label that lets the controller-side
// SnapshotReconciler List sibling Snapshots in the same transactional
// multi-RD batch (b353). Stamped by `wireToCRDSnapshot` whenever the
// wire DTO carries a non-empty Spec.GroupID — empty GroupID means
// "single-snap path" and the label is omitted entirely so the
// b351 single-Snapshot orchestrator path stays unchanged.
const LabelSnapshotGroupID = "blockstor.org/snapshot-group-id"

type snapshots struct {
	c ctrlclient.Client

	// apiReader is the manager's direct reader when the store has one.
	// ListByDefinitionUncached and PatchSnapshotProps read through it, so a
	// prop write never starts from a copy the cache has not caught up with.
	apiReader ctrlclient.Reader
}

func snapshotCRDName(rdName, snapName string) string {
	return Name(rdName + "." + snapName)
}

func (s *snapshots) List(ctx context.Context) ([]apiv1.Snapshot, error) {
	var crdList crdv1alpha1.SnapshotList

	err := s.c.List(ctx, &crdList)
	if err != nil {
		return nil, errors.Wrap(err, "list Snapshot CRDs")
	}

	parents, err := s.collectParentRDs(ctx, crdList.Items)
	if err != nil {
		return nil, err
	}

	out := make([]apiv1.Snapshot, 0, len(crdList.Items))
	for i := range crdList.Items {
		out = append(out, crdToWireSnapshot(&crdList.Items[i], parents[crdList.Items[i].Spec.ResourceDefinitionName]))
	}

	sort.Slice(out, func(i, j int) bool {
		if out[i].ResourceName != out[j].ResourceName {
			return out[i].ResourceName < out[j].ResourceName
		}

		return out[i].Name < out[j].Name
	})

	return out, nil
}

// ListByDefinition returns the snapshots of one definition, narrowed on the
// spec.resourceDefinitionName selectable field.
//
// It used to select on the definition LABEL, and a label is written by
// whoever created the object: pkg/linstormigrate builds adopted Snapshots
// from a LINSTOR dump with none. This list is what `rd d` is refused on and
// what sweeps the leftovers behind it, so on an adopted cluster a snapshot the
// selector could not see was a definition deleted with snapshots still on it,
// and the mop-up missing them too. Same label blindness the Resource and
// StoragePool reads were moved off, one kind over and on a delete gate.
func (s *snapshots) ListByDefinition(ctx context.Context, rdName string) ([]apiv1.Snapshot, error) {
	return s.listByDefinitionThrough(ctx, s.c, rdName)
}

// ListByDefinitionUncached reads the definition's snapshots from the API server
// when a direct reader is wired, and through the cache otherwise. The field
// selector travels either way: the API server answers it from the selectable
// field the CRD declares.
//
// A server that refuses the selector, which is what a cluster whose CRD
// predates the selectable field does, is answered by the exhaustive read on
// the same direct reader. Handing it to ListByDefinition instead put the read
// back on the cache on exactly the cluster the fallback exists for, where the
// index the binaries register serves it from the informer: a snapshot that
// raced the delete and had not reached the informer was invisible to the `rd
// d` refusal and to the sweep, and the definition went over it. The Resource
// and StoragePool reads pass their reader into the exhaustive path the same
// way.
func (s *snapshots) ListByDefinitionUncached(ctx context.Context, rdName string) ([]apiv1.Snapshot, error) {
	if s.apiReader == nil {
		return s.ListByDefinition(ctx, rdName)
	}

	return s.listByDefinitionThrough(ctx, s.apiReader, rdName)
}

func (s *snapshots) Get(ctx context.Context, rdName, snapName string) (apiv1.Snapshot, error) {
	var crd crdv1alpha1.Snapshot

	err := s.c.Get(ctx, types.NamespacedName{Name: snapshotCRDName(rdName, snapName)}, &crd)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return apiv1.Snapshot{}, errors.Wrapf(store.ErrNotFound, "snapshot %q on RD %q", snapName, rdName)
		}

		return apiv1.Snapshot{}, errors.Wrapf(err, "get Snapshot %s/%s", rdName, snapName)
	}

	parent, _ := s.getParentRD(ctx, crd.Spec.ResourceDefinitionName)

	return crdToWireSnapshot(&crd, parent), nil
}

func (s *snapshots) Create(ctx context.Context, in *apiv1.Snapshot) error {
	if in == nil {
		return errors.New("nil Snapshot")
	}

	// The spec stores the definition's CR name and the registered spelling
	// is kept for display, as for a replica; see spellings.go.
	rd, err := storedRDName(ctx, s.c, in.ResourceName)
	if err != nil {
		return err
	}

	shown := *in
	shown.ResourceName = rd.display

	crd := wireToCRDSnapshot(&shown)
	dropNameAnnotations(crd.Annotations)
	crd.Spec.ResourceDefinitionName = rd.crName
	crd.Labels[LabelResourceDefinition] = rd.crName
	rd.annotate(&crd.ObjectMeta, AnnotationLinstorRDName)

	crd.Spec.LUKSKeys, err = s.sourceLUKSKeys(ctx, rd.crName, crd.Spec.Nodes)
	if err != nil {
		return err
	}

	err = s.c.Create(ctx, crd)
	if err != nil {
		if apierrors.IsAlreadyExists(err) {
			return errors.Wrapf(store.ErrAlreadyExists, "snapshot %q on RD %q", in.Name, in.ResourceName)
		}

		return errors.Wrapf(err, "create Snapshot %s/%s", in.ResourceName, in.Name)
	}

	in.UUID = string(crd.UID)

	return nil
}

func (s *snapshots) Update(ctx context.Context, in *apiv1.Snapshot) error {
	if in == nil {
		return errors.New("nil Snapshot")
	}

	// RetryOnConflict mirrors the RD/RG store fixes (ee2f4af, bfa98f5):
	// the satellite reconciler stamps `Status.NodeStatus` concurrently
	// with REST snapshot-prop patches, which racy-conflict with "the
	// object has been modified". Re-fetch + retry handles it.
	return errors.Wrapf(retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var existing crdv1alpha1.Snapshot

		key := types.NamespacedName{Name: snapshotCRDName(in.ResourceName, in.Name)}

		err := s.c.Get(ctx, key, &existing)
		if err != nil {
			if apierrors.IsNotFound(err) {
				return errors.Wrapf(store.ErrNotFound, "snapshot %q on RD %q", in.Name, in.ResourceName)
			}

			return errors.Wrapf(err, "get Snapshot %s/%s", in.ResourceName, in.Name)
		}

		// Preserve the Bug-351 orchestration flags across REST
		// prop-patch updates: they live on Spec but are NOT part
		// of the wire DTO (the apiserver only stamps SuspendIO=true
		// at Create time; the controller-side SnapshotReconciler
		// flips them through their lifecycle). Without this
		// preservation a `linstor s set-property <rd> <snap> <key>
		// <val>` mid-orchestration would clobber the in-flight
		// suspend/take state and either re-trigger the suspend
		// broadcast or — worse — silently abandon a suspended
		// cluster mid-snapshot.
		preservedSuspendIO := existing.Spec.SuspendIO
		preservedTakeSnapshot := existing.Spec.TakeSnapshot
		// b353: GroupID is a transactional-batch handle stamped
		// exactly once by handleSnapshotCreateMulti at Create time.
		// A REST prop-patch (`linstor s set-property ...`) MUST NOT
		// clobber it — losing GroupID mid-orchestration would
		// silently demote the Snapshot to single-snap orchestration
		// and break the cross-RD suspend-window invariant for its
		// already-suspended siblings.
		preservedGroupID := existing.Spec.GroupID
		// b046/b353: GroupSize is the group-assembled denominator the
		// controller's suspend barrier gates on. Like GroupID it is
		// stamped once at Create time and a REST prop-patch must not
		// clobber it — a lost GroupSize would let the barrier open early
		// (or never) and break the cross-RD suspend-window invariant.
		preservedGroupSize := existing.Spec.GroupSize
		// The definition's CR name, fixed at Create; the wire carries the
		// display spelling (see spellings.go).
		preservedRD := existing.Spec.ResourceDefinitionName
		// The source replicas' wrapped LUKS passwords, copied at Create:
		// the snapshot's bytes cannot be read without them.
		preservedLUKSKeys := existing.Spec.LUKSKeys
		// The controller's record of an aborted take: lost, the next
		// pass could freeze I/O again for a take that is over.
		preservedAbortReason := existing.Spec.AbortReason
		// The frozen layers of a shared snapshot: lost, the layers lose a
		// direct dependant and S22 may remove what the snapshot reads.
		preservedSharedLayers := existing.Spec.SharedLayers

		existing.Spec = wireToCRDSnapshotSpec(in)
		existing.Spec.LUKSKeys = preservedLUKSKeys
		existing.Spec.SuspendIO = preservedSuspendIO
		existing.Spec.TakeSnapshot = preservedTakeSnapshot
		existing.Spec.GroupID = preservedGroupID
		existing.Spec.GroupSize = preservedGroupSize
		existing.Spec.ResourceDefinitionName = preservedRD
		existing.Spec.AbortReason = preservedAbortReason
		existing.Spec.SharedLayers = preservedSharedLayers
		mergeUserAnnotationsInto(&existing.ObjectMeta, withoutCallerNameAnnotations(in.Annotations), AnnotationLinstorRDName)

		return s.c.Update(ctx, &existing)
	}), "update Snapshot %s/%s", in.ResourceName, in.Name)
}

// PatchSnapshotProps reads the snapshot from the API server, runs mutate on
// its props and updates it under the resourceVersion it read, so a write
// that came in between makes the update conflict and mutate run again on
// the fresh object instead of being written over.
func (s *snapshots) PatchSnapshotProps(
	ctx context.Context, rdName, snapName string, mutate func(map[string]string) error,
) error {
	_, err := s.patchProps(ctx, rdName, snapName, nil, mutate)

	return err
}

// PatchOwnedSnapshotProps is PatchSnapshotProps with the owner checked on
// each read the update is conditioned on.
func (s *snapshots) PatchOwnedSnapshotProps(
	ctx context.Context, rdName, snapName string, owner store.SnapshotOwner, mutate func(map[string]string) error,
) (string, error) {
	return s.patchProps(ctx, rdName, snapName, &owner, mutate)
}

func (s *snapshots) Delete(ctx context.Context, rdName, snapName string) error {
	crd := &crdv1alpha1.Snapshot{ObjectMeta: metav1.ObjectMeta{Name: snapshotCRDName(rdName, snapName)}}

	err := s.c.Delete(ctx, crd)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return errors.Wrapf(store.ErrNotFound, "snapshot %q on RD %q", snapName, rdName)
		}

		return errors.Wrapf(err, "delete Snapshot %s/%s", rdName, snapName)
	}

	return nil
}

// DeleteOwned reads the snapshot past the cache, refuses one owner does not
// name, and deletes the one it read under its UID and resourceVersion. A
// snapshot replaced in between, or changed by its satellite, fails the
// precondition, and the check runs again on a fresh read.
func (s *snapshots) DeleteOwned(ctx context.Context, rdName, snapName string, owner store.SnapshotOwner) error {
	reader := ctrlclient.Reader(s.c)
	if s.apiReader != nil {
		reader = s.apiReader
	}

	key := types.NamespacedName{Name: snapshotCRDName(rdName, snapName)}

	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var crd crdv1alpha1.Snapshot

		err := reader.Get(ctx, key, &crd)
		if apierrors.IsNotFound(err) {
			return errors.Wrapf(store.ErrNotFound, "snapshot %q on RD %q", snapName, rdName)
		}

		if err != nil {
			return errors.Wrapf(err, "get Snapshot %s/%s", rdName, snapName)
		}

		if !owner.Owns(string(crd.UID), crd.Spec.GroupID) {
			return errors.Wrapf(store.ErrNotOwned, "snapshot %q on RD %q", snapName, rdName)
		}

		uid, version := crd.UID, crd.ResourceVersion

		err = s.c.Delete(ctx, &crd, ctrlclient.Preconditions{UID: &uid, ResourceVersion: &version})
		if apierrors.IsNotFound(err) {
			return errors.Wrapf(store.ErrNotFound, "snapshot %q on RD %q", snapName, rdName)
		}

		return err //nolint:wrapcheck // a conflict is retried as it is, the rest wrapped below
	})
	if errors.Is(err, store.ErrNotFound) || errors.Is(err, store.ErrNotOwned) {
		return err //nolint:wrapcheck // already wrapped inside, the sentinel kept
	}

	return errors.Wrapf(err, "delete Snapshot %s/%s", rdName, snapName)
}

// listByDefinitionThrough lists the definition's snapshots under every
// spelling of its name (see spellings.go), through one reader, and falls back
// to the exhaustive read on that same reader when the server cannot select.
func (s *snapshots) listByDefinitionThrough(
	ctx context.Context, reader ctrlclient.Reader, rdName string,
) ([]apiv1.Snapshot, error) {
	spellings, err := rdSpellings(ctx, reader, rdName)
	if err != nil {
		return nil, err
	}

	var kept []crdv1alpha1.Snapshot

	seen := map[string]struct{}{}

	for _, spelling := range spellings {
		var crdList crdv1alpha1.SnapshotList

		err := reader.List(ctx, &crdList, ctrlclient.MatchingFields{FieldSnapshotDefinitionName: spelling})
		if err != nil {
			if !SelectorUnsupported(err) {
				return nil, errors.Wrapf(err, "list Snapshot CRDs for RD %q", spelling)
			}

			log.FromContext(ctx).V(1).Info("scoped Snapshot read unavailable; reading every snapshot instead",
				"resourceDefinition", rdName, "reason", err.Error())

			return s.listByDefinitionExhaustively(ctx, reader, rdName, spellings)
		}

		for i := range crdList.Items {
			if _, dup := seen[crdList.Items[i].Name]; dup {
				continue
			}

			seen[crdList.Items[i].Name] = struct{}{}

			kept = append(kept, crdList.Items[i])
		}
	}

	return s.wireSnapshots(ctx, rdName, kept)
}

// getParentRD fetches the parent ResourceDefinition for a Snapshot,
// returning nil + the not-found error when the parent has already
// been deleted (orphan Snapshot — the view layer still has to render
// the snapshot row without panicking on nil-deref).
func (s *snapshots) getParentRD(ctx context.Context, rdName string) (*crdv1alpha1.ResourceDefinition, error) {
	if rdName == "" {
		return nil, nil //nolint:nilnil // empty name == no parent to look up
	}

	var rd crdv1alpha1.ResourceDefinition

	err := s.c.Get(ctx, types.NamespacedName{Name: Name(rdName)}, &rd)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil //nolint:nilnil // orphan snapshot — no parent
		}

		return nil, errors.Wrapf(err, "get parent RD %q for Snapshot", rdName)
	}

	return &rd, nil
}

// collectParentRDs batches the parent-RD lookups for a List call so
// the view of 50 snapshots-on-the-same-RD doesn't trigger 50 separate
// API server GETs. Missing parents (orphan Snapshots) silently
// produce a nil entry in the map — the wire-shape conversion folds
// nil into empty maps.
func (s *snapshots) collectParentRDs(
	ctx context.Context, snaps []crdv1alpha1.Snapshot,
) (map[string]*crdv1alpha1.ResourceDefinition, error) {
	out := make(map[string]*crdv1alpha1.ResourceDefinition, len(snaps))

	for i := range snaps {
		rdName := snaps[i].Spec.ResourceDefinitionName

		if _, seen := out[rdName]; seen {
			continue
		}

		rd, err := s.getParentRD(ctx, rdName)
		if err != nil {
			return nil, err
		}

		out[rdName] = rd
	}

	return out, nil
}

// crdToWireSnapshot converts the Snapshot CRD into the wire DTO.
// `parent` is the parent ResourceDefinition CRD at conversion time —
// nil when the parent has been deleted (orphan Snapshot). The parent
// supplies the `resource_definition_props` map and per-volume
// `volume_definition_props` blocks F20 added to the snapshot DTO.
func crdToWireSnapshot(
	crd *crdv1alpha1.Snapshot, parent *crdv1alpha1.ResourceDefinition,
) apiv1.Snapshot {
	out := apiv1.Snapshot{
		Name:                    crd.Spec.SnapshotName,
		ResourceName:            shownName(&crd.ObjectMeta, AnnotationLinstorRDName, crd.Spec.ResourceDefinitionName),
		Nodes:                   crd.Spec.Nodes,
		Props:                   crd.Spec.Props,
		Annotations:             withoutNameAnnotations(userAnnotations(crd.Annotations)),
		UUID:                    string(crd.UID),
		SnapshotDefinitionProps: crd.Spec.Props,
		AbortReason:             crd.Spec.AbortReason,
	}

	out.SharedSpaceID = crd.Labels[crdv1alpha1.SnapshotLabelSharedSpace]
	for _, ref := range crd.Spec.SharedLayers {
		out.SharedLayers = append(out.SharedLayers, apiv1.SnapshotSharedLayer{VolumeNumber: ref.VolumeNumber, Layer: ref.Layer})
	}

	// A writer that predates Spec.AbortReason keeps the record only in
	// the annotation the controller writes beside it.
	if out.AbortReason == "" {
		out.AbortReason = crd.Annotations[crdv1alpha1.AnnotationSnapshotAbortReason]
	}

	showSharedRefusal(crd, &out)

	// Parent-RD-derived fields — guarded by nil-check so an orphan
	// Snapshot whose RD has already been deleted still renders.
	var vdPropsByNumber map[int32]map[string]string

	if parent != nil {
		out.ResourceDefinitionProps = parent.Spec.Props
		vdPropsByNumber = vdPropsMap(parent)
	}

	// Surface Status.Flags on the wire: the persisted SUCCESSFUL the
	// State column and linstor-csi's restore wait read, and the
	// failure markers. Defensive copy: the CRD's slice header gets
	// reused across List calls, sharing the backing array would let a
	// downstream mutation reach back into the informer cache.
	if len(crd.Status.Flags) > 0 {
		out.Flags = make([]string, len(crd.Status.Flags))
		copy(out.Flags, crd.Status.Flags)
	}

	// A delete only stamps a DeletionTimestamp while a satellite finalizer
	// holds the snapshot, and that lasts until the on-disk delete succeeds.
	// Served as a plain snapshot, a restore read it as live and was restored
	// from data being destroyed. Same flag resources carry for the same state,
	// and like theirs it outranks every other State, so the persisted
	// SUCCESSFUL is not served beside it: a client that checks for SUCCESSFUL
	// before DELETE would otherwise restore from it.
	out.Flags = withDeletingFlag(out.Flags, crd.DeletionTimestamp != nil)
	if crd.DeletionTimestamp != nil {
		out.Flags = slices.DeleteFunc(out.Flags, func(flag string) bool {
			return flag == apiv1.SnapshotFlagSuccessful
		})
	}

	if len(crd.Spec.VolumeDefinitions) > 0 {
		out.VolumeDefinitions = wireVolumeDefinitions(crd.Spec.VolumeDefinitions, vdPropsByNumber)
	}

	out.Snapshots = wirePerNodeSnapshots(crd)

	for _, failure := range crd.Status.DeleteFailures {
		out.DeleteFailures = append(out.DeleteFailures, apiv1.SnapshotDeleteFailure{
			NodeName: failure.NodeName,
			Message:  failure.Message,
		})
	}

	return out
}

// vdPropsMap indexes the parent RD's per-volume Props by volume number
// so crdToWireSnapshot can attach them to each SnapshotVolumeDef.
func vdPropsMap(parent *crdv1alpha1.ResourceDefinition) map[int32]map[string]string {
	out := make(map[int32]map[string]string, len(parent.Spec.VolumeDefinitions))

	for i := range parent.Spec.VolumeDefinitions {
		vd := &parent.Spec.VolumeDefinitions[i]
		if len(vd.Props) > 0 {
			out[vd.VolumeNumber] = vd.Props
		}
	}

	return out
}

// wireVolumeDefinitions builds the on-wire snapshot volume-definition
// list. Each volume carries the props recorded when the snapshot was
// taken; a snapshot recorded before they were kept falls back to the
// parent RD's current per-volume Props.
func wireVolumeDefinitions(
	vds []crdv1alpha1.SnapshotVolumeRef,
	vdPropsByNumber map[int32]map[string]string,
) []apiv1.SnapshotVolumeDef {
	out := make([]apiv1.SnapshotVolumeDef, 0, len(vds))

	for i := range vds {
		props := vds[i].Props
		if props == nil {
			props = vdPropsByNumber[vds[i].VolumeNumber]
		}

		out = append(out, apiv1.SnapshotVolumeDef{
			VolumeNumber:          vds[i].VolumeNumber,
			SizeKib:               vds[i].SizeKib,
			VolumeDefinitionProps: props,
		})
	}

	return out
}

// wirePerNodeSnapshots renders the per-node `snapshots[]` payload.
// Prefers satellite-reported Status.NodeStatus when present; otherwise
// synthesises one entry per Spec.Nodes target so the wire shape stays
// non-empty between CreateSnapshot and the first satellite ack
// (linstor-csi's ListSnapshots hard-fails on an empty list).
func wirePerNodeSnapshots(crd *crdv1alpha1.Snapshot) []apiv1.SnapshotPerNode {
	switch {
	case len(crd.Status.NodeStatus) > 0:
		out := make([]apiv1.SnapshotPerNode, 0, len(crd.Status.NodeStatus))
		for i := range crd.Status.NodeStatus {
			out = append(out, apiv1.SnapshotPerNode{
				SnapshotName:    crd.Spec.SnapshotName,
				NodeName:        crd.Status.NodeStatus[i].NodeName,
				CreateTimestamp: crd.Status.NodeStatus[i].CreateTimestamp,
				SnapshotVolumes: snapshotVolumesFromVDs(crd.Spec.VolumeDefinitions),
				StoragePool:     crd.Status.NodeStatus[i].StoragePool,
			})
		}

		return out
	case len(crd.Spec.Nodes) > 0:
		out := make([]apiv1.SnapshotPerNode, 0, len(crd.Spec.Nodes))
		for _, node := range crd.Spec.Nodes {
			out = append(out, apiv1.SnapshotPerNode{
				SnapshotName:    crd.Spec.SnapshotName,
				NodeName:        node,
				SnapshotVolumes: snapshotVolumesFromVDs(crd.Spec.VolumeDefinitions),
			})
		}

		return out
	}

	return nil
}

// snapshotVolumesFromVDs derives the per-node `snapshot_volumes[]`
// array from the snapshot's volume definitions. Each VD slot
// surfaces as one SnapshotVolume entry — upstream's CLI reads the
// `vlm_nr` column from this. `state` is left blank: blockstor does
// not yet track per-volume per-node snapshot state, but the slot
// is still emitted so the CLI table renders the volume_number
// column without an empty list.
func snapshotVolumesFromVDs(vds []crdv1alpha1.SnapshotVolumeRef) []apiv1.SnapshotVolume {
	if len(vds) == 0 {
		return nil
	}

	out := make([]apiv1.SnapshotVolume, 0, len(vds))
	for i := range vds {
		out = append(out, apiv1.SnapshotVolume{
			VolumeNumber: vds[i].VolumeNumber,
		})
	}

	return out
}

func wireToCRDSnapshot(in *apiv1.Snapshot) *crdv1alpha1.Snapshot {
	spec := wireToCRDSnapshotSpec(in)
	// Bug 351: a freshly-created SINGLE-snapshot enters the
	// controller-side orchestration's Phase 1 with
	// Spec.SuspendIO=true. The satellite reconcilers see the
	// flag, run `drbdsetup suspend-io <rd>`, and stamp
	// Status.NodeStatus[].SuspendIOAcked; the controller-side
	// SnapshotReconciler then advances through Phase 2
	// (TakeSnapshot=true) and Phase 3 (clear both). The store-only
	// stamp keeps the REST handler oblivious to the orchestration
	// shape — the wire DTO doesn't carry these flags.
	//
	// Bug 046 / Bug-353 atomicity fix: a GROUPED snapshot (non-empty
	// GroupID) must NOT enter suspend at Create time. The siblings of a
	// `snapshot create-multiple` batch are created sequentially, so
	// stamping SuspendIO here would freeze each sibling's volumes the
	// instant its own CRD landed — siblings ~15s apart, blowing the
	// ≤5s consistency budget. Instead the controller-side
	// SnapshotReconciler holds the whole group at Phase 0 until every
	// member exists (Spec.GroupSize observed) and then opens the
	// suspend-io barrier on ALL siblings in one pass, so they enter
	// suspend together. Leaving SuspendIO=false here is what defers
	// Phase 1 entry to that coordinated flip.
	// A shared snapshot is taken by the controller alone, with no
	// suspend on any node (docs/shared-lun-snapshots.md S32).
	if in.GroupID == "" && in.SharedSpaceID == "" {
		spec.SuspendIO = true
	}

	labels := map[string]string{
		LabelResourceDefinition: in.ResourceName,
		LabelSnapshot:           in.Name,
	}

	// b353: when the caller (handleSnapshotCreateMulti) stamped a
	// GroupID on the wire DTO, mirror it as a label so the
	// controller-side SnapshotReconciler can List sibling Snapshots
	// in the same transactional batch by label selector instead of
	// scanning the whole Snapshot collection on every Reconcile.
	if in.GroupID != "" {
		labels[LabelSnapshotGroupID] = in.GroupID
	}

	if in.SharedSpaceID != "" {
		labels[crdv1alpha1.SnapshotLabelSharedSpace] = in.SharedSpaceID
	}

	return &crdv1alpha1.Snapshot{
		ObjectMeta: metav1.ObjectMeta{
			Name:        snapshotCRDName(in.ResourceName, in.Name),
			Labels:      labels,
			Annotations: cloneAnnotations(in.Annotations),
		},
		Spec: spec,
	}
}

func wireToCRDSnapshotSpec(in *apiv1.Snapshot) crdv1alpha1.SnapshotSpec {
	spec := crdv1alpha1.SnapshotSpec{
		ResourceDefinitionName: in.ResourceName,
		SnapshotName:           in.Name,
		Nodes:                  in.Nodes,
		Props:                  in.Props,
		GroupID:                in.GroupID,
		GroupSize:              in.GroupSize,
	}

	if len(in.VolumeDefinitions) > 0 {
		spec.VolumeDefinitions = make([]crdv1alpha1.SnapshotVolumeRef, 0, len(in.VolumeDefinitions))
		for i := range in.VolumeDefinitions {
			spec.VolumeDefinitions = append(spec.VolumeDefinitions, crdv1alpha1.SnapshotVolumeRef{
				VolumeNumber: in.VolumeDefinitions[i].VolumeNumber,
				SizeKib:      in.VolumeDefinitions[i].SizeKib,
				Props:        recordedVolumeProps(in.VolumeDefinitions[i].VolumeDefinitionProps),
			})
		}
	}

	return spec
}

// recordedVolumeProps is the copy of a volume definition's props a
// snapshot keeps: the props that travel with a definition's data, never
// a passphrase. An empty map is recorded as empty rather than absent, so
// a snapshot of a volume definition without props does not fall back to
// whatever the definition carries later.
func recordedVolumeProps(props map[string]string) map[string]string {
	out := store.TravellingProps(props)
	if out == nil {
		out = map[string]string{}
	}

	return out
}

// listByDefinitionExhaustively filters every snapshot here, on the
// authoritative Spec.ResourceDefinitionName, read through the reader the
// scoped attempt used so a fallback never changes which one answers.
func (s *snapshots) listByDefinitionExhaustively(
	ctx context.Context, reader ctrlclient.Reader, rdName string, spellings []string,
) ([]apiv1.Snapshot, error) {
	var crdList crdv1alpha1.SnapshotList

	err := reader.List(ctx, &crdList)
	if err != nil {
		return nil, errors.Wrapf(err, "list Snapshot CRDs for RD %q", rdName)
	}

	kept := make([]crdv1alpha1.Snapshot, 0, len(crdList.Items))

	for i := range crdList.Items {
		if slices.Contains(spellings, crdList.Items[i].Spec.ResourceDefinitionName) {
			kept = append(kept, crdList.Items[i])
		}
	}

	return s.wireSnapshots(ctx, rdName, kept)
}

// wireSnapshots converts a definition's snapshots, reading the parent once.
//
// The parent read's error is propagated rather than dropped. A snapshot whose
// definition is GONE is not an error — getParentRD answers (nil, nil) for both
// the missing name and the NotFound, because an orphan snapshot is a real
// shape and must still list. What reaches here is a read that actually failed,
// and swallowing it returned a successful listing with
// ResourceDefinitionProps silently absent from every row: the caller cannot
// tell "this definition has no props" from "nobody could read them".
func (s *snapshots) wireSnapshots(
	ctx context.Context, rdName string, items []crdv1alpha1.Snapshot,
) ([]apiv1.Snapshot, error) {
	parent, err := s.getParentRD(ctx, rdName)
	if err != nil {
		return nil, err
	}

	out := make([]apiv1.Snapshot, 0, len(items))
	for i := range items {
		out = append(out, crdToWireSnapshot(&items[i], parent))
	}

	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })

	return out, nil
}

// sourceLUKSKeys copies the wrapped LUKS password of every volume of the
// definition's replicas on nodes, or on every node when nodes is empty: the
// snapshot's bytes on a node are encrypted under that node's replica's
// password, and the replica may be gone before the snapshot is restored.
//
// The replicas are read from the API server when the store has a direct
// reader: a replica formatted a moment ago may not have reached the cache,
// and a snapshot that misses its key cannot be restored.
func (s *snapshots) sourceLUKSKeys(ctx context.Context, rdCRName string, nodes []string) ([]crdv1alpha1.SnapshotLUKSKey, error) {
	reader := ctrlclient.Reader(s.c)
	if s.apiReader != nil {
		reader = s.apiReader
	}

	replicas, err := ResourceCRDsOfDefinition(ctx, reader, rdCRName)
	if err != nil {
		return nil, err
	}

	wanted := make(map[string]bool, len(nodes))
	for _, node := range nodes {
		wanted[naming.Key(node)] = true
	}

	var out []crdv1alpha1.SnapshotLUKSKey

	for i := range replicas {
		replica := &replicas[i]
		if len(wanted) > 0 && !wanted[naming.Key(replica.Spec.NodeName)] {
			continue
		}

		for _, vol := range replica.Spec.Volumes {
			if vol.LUKSKey == nil {
				continue
			}

			out = append(out, crdv1alpha1.SnapshotLUKSKey{
				NodeName:     replica.Spec.NodeName,
				VolumeNumber: vol.VolumeNumber,
				LUKSKey:      *vol.LUKSKey.DeepCopy(),
			})
		}
	}

	return out, nil
}

// ResourceCRDsOfDefinition lists the Resource CRs of the definition rdName,
// under every spelling a replica may name it by, scoped by the selectable
// field where the server serves it and by a single full read otherwise. The
// auto-snapshot runnable shares it with the REST create, so both take a
// snapshot from, and copy the LUKS passwords of, the same replicas.
func ResourceCRDsOfDefinition(ctx context.Context, reader ctrlclient.Reader, rdName string) ([]crdv1alpha1.Resource, error) {
	spellings, err := rdSpellings(ctx, reader, rdName)
	if err != nil {
		return nil, err
	}

	var out []crdv1alpha1.Resource

	seen := map[string]bool{}

	for _, spelling := range spellings {
		var list crdv1alpha1.ResourceList

		err := reader.List(ctx, &list, ctrlclient.MatchingFields{FieldResourceDefinitionName: spelling})
		if SelectorUnsupported(err) {
			return resourceCRDsNamedAnyOf(ctx, reader, spellings)
		}

		if err != nil {
			return nil, errors.Wrapf(err, "list the replicas of %q", rdName)
		}

		for i := range list.Items {
			if !seen[list.Items[i].Name] {
				seen[list.Items[i].Name] = true

				out = append(out, list.Items[i])
			}
		}
	}

	return out, nil
}

// resourceCRDsNamedAnyOf is ResourceCRDsOfDefinition for a server that cannot
// select on the field: one full read, filtered here.
func resourceCRDsNamedAnyOf(ctx context.Context, reader ctrlclient.Reader, spellings []string) ([]crdv1alpha1.Resource, error) {
	var list crdv1alpha1.ResourceList

	err := reader.List(ctx, &list)
	if err != nil {
		return nil, errors.Wrapf(err, "list the replicas of %q", spellings[0])
	}

	out := list.Items[:0]

	for i := range list.Items {
		if slices.Contains(spellings, list.Items[i].Spec.ResourceDefinitionName) {
			out = append(out, list.Items[i])
		}
	}

	return out, nil
}

// showSharedRefusal shows the kind and the message of the refusal of a
// shared snapshot refused before its take's first write, which its
// condition records (docs/shared-lun-snapshots.md S47).
func showSharedRefusal(crd *crdv1alpha1.Snapshot, out *apiv1.Snapshot) {
	cond := apimeta.FindStatusCondition(crd.Status.Conditions, crdv1alpha1.SnapshotStatusConditionType)
	if cond == nil || cond.Status != metav1.ConditionFalse || !crdv1alpha1.IsSnapshotRefusalReason(cond.Reason) {
		return
	}

	out.AbortCode = cond.Reason
	if out.AbortReason == "" {
		out.AbortReason = cond.Message
	}
}

func (s *snapshots) patchProps(
	ctx context.Context, rdName, snapName string, owner *store.SnapshotOwner, mutate func(map[string]string) error,
) (string, error) {
	reader := ctrlclient.Reader(s.c)
	if s.apiReader != nil {
		reader = s.apiReader
	}

	key := types.NamespacedName{Name: snapshotCRDName(rdName, snapName)}

	var (
		mutateErr error
		written   string
	)

	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var crd crdv1alpha1.Snapshot

		getErr := reader.Get(ctx, key, &crd)
		if apierrors.IsNotFound(getErr) {
			return errors.Wrapf(store.ErrNotFound, "snapshot %q on RD %q", snapName, rdName)
		}

		if getErr != nil {
			return errors.Wrapf(getErr, "get Snapshot %s/%s", rdName, snapName)
		}

		if owner != nil && !owner.Owns(string(crd.UID), crd.Spec.GroupID) {
			return errors.Wrapf(store.ErrNotOwned, "snapshot %q on RD %q", snapName, rdName)
		}

		props := maps.Clone(crd.Spec.Props)
		if props == nil {
			props = map[string]string{}
		}

		mutateErr = mutate(props)
		if mutateErr != nil {
			return nil //nolint:nilerr // mutate's refusal is returned below, not retried
		}

		crd.Spec.Props = props
		written = string(crd.UID)

		return s.c.Update(ctx, &crd)
	})

	if mutateErr != nil {
		return "", mutateErr
	}

	if err != nil {
		return "", errors.Wrapf(err, "patch the props of Snapshot %s/%s", rdName, snapName)
	}

	return written, nil
}
