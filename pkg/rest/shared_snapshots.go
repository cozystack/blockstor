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

package rest

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/naming"
	"github.com/cozystack/blockstor/pkg/sharedlun/take"
	"github.com/cozystack/blockstor/pkg/store"
	"github.com/cozystack/blockstor/pkg/validate"
)

// sharedSnapshotSpace returns the shared space of a definition whose
// replicas sit in a SHARED_LVM_QCOW2 pool, empty for any other
// definition: its snapshots are layers on the LUN
// (docs/shared-lun-snapshots.md 13.1).
func (s *Server) sharedSnapshotSpace(ctx context.Context, rd string) (string, error) {
	replicas, pools, err := s.sharedFacts(ctx, rd)
	if err != nil {
		return "", err
	}

	pool, ok := validate.DefinitionSharedPool(replicas, pools)
	if !ok || pool.ProviderKind != apiv1.StoragePoolKindSharedLVMQcow2 {
		return "", nil
	}

	return pool.SharedSpaceID, nil
}

// sharedSnapshotTarget makes snap a shared snapshot when rd is in a
// shared qcow2 pool: no nodes, its space recorded (S32). Its checks and
// its cut are the controller's (S47). A node list the caller asked for
// (asked) is ignored, since the snapshot is one copy on the LUN, and the
// answer says so (S40). It returns the space, empty for any other
// definition, the notes for the answer, and false when an answer has
// been written.
func (s *Server) sharedSnapshotTarget(
	w http.ResponseWriter, r *http.Request, rd string, snap *apiv1.Snapshot, asked bool,
) (string, []apiv1.APICallRc, bool) {
	space, err := s.sharedSnapshotSpace(r.Context(), rd)
	if err != nil {
		writeStoreError(w, err)

		return "", nil, false
	}

	if space == "" {
		return "", nil, true
	}

	prepareSharedSnapshot(snap, space)

	var notes []apiv1.APICallRc
	if asked {
		notes = append(notes, apiv1.APICallRc{
			RetCode: maskInfo,
			Message: "the node list was ignored: a snapshot of a shared pool is one copy on the LUN, " +
				"listed on every node of shared space " + space + " that is not fenced",
		})
	}

	return space, notes, true
}

// prepareSharedSnapshot makes snap a shared snapshot of space: no nodes
// and no group of the per-node path, and none of the annotations the
// controller decides, the cut and the plans of the take (S47), which a
// request does not set.
func prepareSharedSnapshot(snap *apiv1.Snapshot, space string) {
	for key := range snap.Annotations {
		if key == crdv1alpha1.SnapshotAnnotationSharedCut || key == crdv1alpha1.SnapshotAnnotationSharedBatch ||
			strings.HasPrefix(key, crdv1alpha1.SnapshotAnnotationSharedTakePrefix) {
			delete(snap.Annotations, key)
		}
	}

	snap.SharedSpaceID, snap.Nodes = space, nil
	snap.GroupID, snap.GroupSize = "", 0
}

// snapshotDeleteCoversEveryNode decides a snapshot delete that names
// nodes. Only a shared snapshot takes one, and only one naming every node
// it is listed on: it is one copy on the LUN and cannot be hidden on some
// nodes without storing that (S40). False means an answer has been
// written.
func (s *Server) snapshotDeleteCoversEveryNode(w http.ResponseWriter, r *http.Request, rd, snapName string, nodes []string) bool {
	snap, err := s.Store.Snapshots().Get(r.Context(), rd, snapName)
	if errors.Is(err, store.ErrNotFound) {
		return true // answered as a snapshot that is gone
	}

	if err != nil || snap.SharedSpaceID == "" {
		writeError(w, http.StatusNotImplemented,
			"deleting snapshot '"+snapName+"' of '"+rd+"' on some nodes only is not supported: "+
				"leave out the node list to delete it everywhere")

		return false
	}

	listed, _, err := s.sharedSpaceNodes(r.Context(), snap.SharedSpaceID)
	if err != nil {
		writeStoreError(w, err)

		return false
	}

	for _, node := range listed {
		if !slices.ContainsFunc(nodes, func(n string) bool { return naming.Same(n, node) }) {
			writeError(w, http.StatusBadRequest,
				"snapshot '"+snapName+"' of '"+rd+"' is in a shared pool: it is one copy on the LUN, "+
					"listed on every node of its space; delete it without --nodes")

			return false
		}
	}

	return true
}

// writeVolumeRestoreFailed answers a volume-definition restore whose
// volumes were not written: a shared restore refused by S22 with
// FAIL_IN_USE, anything else as the store error it is.
func writeVolumeRestoreFailed(w http.ResponseWriter, target, snapName string, err error) {
	if errors.Is(err, take.ErrRestoreRefused) {
		writeSharedInUse(w, target, "snapshot restore of '"+snapName+"' into '"+target+"' refused: "+err.Error())

		return
	}

	writeStoreError(w, err)
}

// sharedRefusalRc answers a shared snapshot the controller refused
// before its take's first write, by the kind of refusal (S47):
// FAIL_IN_USE, a state that passes, but for a chain no merge can shorten
// and a raw shared pool FAIL_SNAPSHOTS_NOT_SUPPORTED with HTTP 400: no
// retry clears it, only deleting a snapshot does. The CSI snapshotter
// retries either; the code and the message tell the operator which.
func sharedRefusalRc(rd, message, code string) (int, apiv1.APICallRc) {
	if code == crdv1alpha1.SnapshotReasonChainSealed || code == crdv1alpha1.SnapshotReasonNotSupported {
		return http.StatusBadRequest, apiv1.APICallRc{
			RetCode: apiCallRcError | apiCallRcFailSnapshotsNotSupported,
			Message: message,
			ObjRefs: map[string]string{objRefRscDfn: rd},
		}
	}

	return http.StatusConflict, apiv1.APICallRc{
		RetCode: apiCallRcError | apiCallRcFailInUse,
		Message: message,
		Cause:   causeInUse,
		ObjRefs: map[string]string{objRefRscDfn: rd},
	}
}

// sharedRefusal returns the first take in refs the controller refused
// before its first write (S47).
func sharedRefusal(refs []snapshotRef, outcomes map[snapshotRef]takeOutcome) (takeOutcome, bool) {
	for _, ref := range refs {
		if outcome, ok := outcomes[ref]; ok && outcome.end == takeFailed &&
			crdv1alpha1.IsSnapshotRefusalReason(outcome.code) {
			return outcome, true
		}
	}

	return takeOutcome{}, false
}

// answerSharedRefusal answers a shared snapshot the controller refused,
// what as the subject of the message: a cut this phase does not serve
// with 501, any other refusal by sharedRefusalRc.
func answerSharedRefusal(w http.ResponseWriter, rd, what string, outcome takeOutcome) {
	message := what + " refused: " + outcome.reason

	if outcome.code == crdv1alpha1.SnapshotReasonGroupAcrossNodes {
		writeError(w, http.StatusNotImplemented, message)

		return
	}

	code, rc := sharedRefusalRc(rd, message, outcome.code)
	writeJSON(w, code, []apiv1.APICallRc{rc})
}

// dropRefused deletes the snapshots of a refused request: a refused
// create leaves nothing, as when the door checked it itself.
func (s *Server) dropRefused(ctx context.Context, refs []snapshotRef) []apiv1.APICallRc {
	return s.undoMulti(ctx, refs)
}

// sharedQcow2Entries returns the definitions of the entries of a batch
// in a shared qcow2 pool, and whether the batch has entries of other
// pools too. An error is a read that failed: it decides nothing.
func (s *Server) sharedQcow2Entries(ctx context.Context, entries []multiSnapshotCreateEntry) ([]string, bool, error) {
	var rds []string

	mixed := false

	for i := range entries {
		space, err := s.sharedSnapshotSpace(ctx, entries[i].ResourceName)
		if err != nil {
			return nil, false, err
		}

		if space == "" {
			mixed = true

			continue
		}

		rds = append(rds, entries[i].ResourceName)
	}

	return rds, mixed, nil
}

// prepareSharedFromMulti makes snap, an entry of a multi-snapshot on a
// definition in a shared qcow2 pool, a layer on the LUN taken by the
// controller alone, outside the suspend group of its siblings. The batch
// runs no qcow2 volume beside other entries (handleSnapshotCreateMulti);
// the controller decides the cut of its running volumes (S24, S41, S47).
func prepareSharedFromMulti(snap *apiv1.Snapshot, space string) {
	prepareSharedSnapshot(snap, space)
	snap.Snapshots = makeSnapshotPerNode(snap.Name, snap.Nodes, snap.VolumeDefinitions)
}

// writeSharedInUse answers FAIL_IN_USE, which linstor-csi retries.
func writeSharedInUse(w http.ResponseWriter, rd, message string) {
	writeJSON(w, http.StatusConflict, []apiv1.APICallRc{{
		RetCode: apiCallRcError | apiCallRcFailInUse,
		Message: message,
		Cause:   causeInUse,
		ObjRefs: map[string]string{objRefRscDfn: rd},
	}})
}

// restoreSharedVolumes creates the SharedVolumes of rd restored from the
// shared snapshot snap (docs/shared-lun-snapshots.md S10), before any of
// rd's replicas is placed: the volume controller then finds them and
// creates none. Each goes with rd. A refusal wraps take.ErrRestoreRefused
// and takes back the volumes restored before it, so that a retry starts
// clean.
func (s *Server) restoreSharedVolumes(ctx context.Context, rd string, snap *apiv1.Snapshot) error {
	shared, ok := s.Store.(store.SharedStore)
	if !ok {
		return fmt.Errorf("%w: this server keeps no shared volumes", take.ErrRestoreRefused)
	}

	def, err := s.Store.ResourceDefinitions().Get(ctx, rd)
	if err != nil {
		return fmt.Errorf("read resource definition %s: %w", rd, err)
	}

	owner := &metav1.OwnerReference{
		APIVersion: crdv1alpha1.GroupVersion.String(), Kind: "ResourceDefinition",
		Name: naming.Key(rd), UID: types.UID(def.UUID),
	}

	type restored struct {
		from   string
		target *take.Target
		chain  []crdv1alpha1.SharedChainEntry
	}

	var done []restored

	for i := range snap.VolumeDefinitions {
		vd := &snap.VolumeDefinitions[i]

		idx := slices.IndexFunc(snap.SharedLayers, func(l apiv1.SnapshotSharedLayer) bool { return l.VolumeNumber == vd.VolumeNumber })
		if idx < 0 {
			err = fmt.Errorf("%w: snapshot %s names no layer of volume %d", take.ErrRestoreRefused, snap.Name, vd.VolumeNumber)

			break
		}

		next := restored{from: snap.SharedLayers[idx].Layer, target: &take.Target{
			Definition: rd, VolumeNumber: vd.VolumeNumber, VirtualSizeKib: vd.SizeKib, Owner: owner,
		}}

		next.chain, err = take.Restore(ctx, shared, next.from, next.target, rand.Reader)
		if err != nil {
			err = fmt.Errorf("restore volume %d of %s: %w", vd.VolumeNumber, rd, err)

			break
		}

		done = append(done, next)
	}

	if err == nil {
		return nil
	}

	errs := []error{err}
	for _, back := range done {
		errs = append(errs, take.Unrestore(ctx, shared, back.from, back.chain, back.target))
	}

	return errors.Join(errs...)
}

// showSharedSnapshotNodes fills the nodes of every shared snapshot in
// snaps, computed when read (S12): the nodes of its space that have a
// pool of it and are not fenced. The data is on the LUN, so any of them
// can restore it, and each node's pool is the space's pool there, so a
// restore stays in the space (S10).
func (s *Server) showSharedSnapshotNodes(ctx context.Context, snaps []apiv1.Snapshot) error {
	nodes := map[string][]string{}
	pools := map[string]map[string]string{}

	for i := range snaps {
		snap := &snaps[i]

		space := snap.SharedSpaceID
		if space == "" {
			continue
		}

		if _, ok := nodes[space]; !ok {
			members, byNode, err := s.sharedSpaceNodes(ctx, space)
			if err != nil {
				return err
			}

			nodes[space], pools[space] = members, byNode
		}

		snap.Nodes = slices.Clone(nodes[space])
		perNode := make([]apiv1.SnapshotPerNode, 0, len(snap.Nodes))

		for _, entry := range makeSnapshotPerNode(snap.Name, snap.Nodes, snap.VolumeDefinitions) {
			entry.StoragePool = pools[space][naming.Key(entry.NodeName)]
			perNode = append(perNode, entry)
		}

		snap.Snapshots = perNode
	}

	return nil
}

// showSharedSnapshot is showSharedSnapshotNodes for one snapshot. False
// means an answer has been written.
func (s *Server) showSharedSnapshot(w http.ResponseWriter, r *http.Request, snap *apiv1.Snapshot) bool {
	one := []apiv1.Snapshot{*snap}

	err := s.showSharedSnapshotNodes(r.Context(), one)
	if err != nil {
		writeStoreError(w, err)

		return false
	}

	*snap = one[0]

	return true
}

// sharedSpaceNodes returns the nodes with a SHARED_LVM_QCOW2 pool of
// space that are not fenced, sorted, and the pool of each by node key;
// none for a lost space.
func (s *Server) sharedSpaceNodes(ctx context.Context, space string) ([]string, map[string]string, error) {
	pools, err := s.Store.StoragePools().List(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("list storage pools: %w", err)
	}

	fenced := map[string]bool{}

	if shared, ok := s.Store.(store.SharedStore); ok {
		obj, err := shared.SharedSpaces().Get(ctx, space)
		if err != nil && !errors.Is(err, store.ErrNotFound) {
			return nil, nil, fmt.Errorf("read shared space %s: %w", space, err)
		}

		// A lost space's snapshots are on no node: nothing reads its LUN
		// (docs/shared-lun-snapshots.md, the lost space).
		if obj.Spec.Lost != nil {
			return nil, map[string]string{}, nil
		}

		for _, member := range obj.Spec.Members {
			fenced[naming.Key(member.Node)] = member.Fenced
		}
	}

	var out []string

	byNode := map[string]string{}

	for i := range pools {
		pool := &pools[i]

		key := naming.Key(pool.NodeName)
		if pool.SharedSpaceID != space || pool.ProviderKind != apiv1.StoragePoolKindSharedLVMQcow2 || fenced[key] || byNode[key] != "" {
			continue
		}

		byNode[key] = pool.StoragePoolName
		out = append(out, pool.NodeName)
	}

	slices.Sort(out)

	return out, byNode, nil
}
