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

var (
	errSharedVolumeMissing = errors.New("the shared volume is not created yet")
	errSharedChainChange   = errors.New("another chain change of the shared volume is pending")
	// errSharedGroupOnline: the cut would span running qcow2 volumes
	// that the suspend of one node cannot hold together (S24); answered
	// 501.
	errSharedGroupOnline = errors.New("a snapshot of several running qcow2 volumes at one instant is served only " +
		"when one node writes them all")
)

// sharedSnapshotTarget makes snap a shared snapshot when rd is in a
// shared qcow2 pool: no nodes, its space recorded (S32). A node list the
// caller asked for (asked) is ignored, since the snapshot is one copy on
// the LUN, and the answer says so (S40). It returns the space, empty for
// any other definition, the notes for the answer, and false when an
// answer has been written.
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

	if s.refuseSharedSnapshotVolumes(w, r, rd, snap) {
		return "", nil, false
	}

	cut, err := s.sharedCutOf(r.Context(), []string{rd})
	if !s.answerSharedCut(w, rd, err) {
		return "", nil, false
	}

	setSharedCut(snap, cut)
	snap.SharedSpaceID, snap.Nodes = space, nil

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

// refuseSharedSnapshotVolumes refuses a snapshot of a shared definition
// whose volumes the offline take cannot serve: a volume without its
// SharedVolume yet, one being deleted, attached anywhere (S7, S35), with
// a merge or another chain change pending (S23). It answers FAIL_IN_USE,
// which linstor-csi retries.
func (s *Server) refuseSharedSnapshotVolumes(w http.ResponseWriter, r *http.Request, rd string, snap *apiv1.Snapshot) bool {
	refusal, err := splitRefusal(s.sharedSnapshotVolumesRefusal(r.Context(), rd, snap))
	if err != nil {
		writeStoreError(w, err)

		return true
	}

	if refusal != nil {
		code, rc := sharedRefusalRc(rd, "snapshot of resource definition '"+rd+"' refused: "+refusal.Error(), refusal)
		writeJSON(w, code, []apiv1.APICallRc{rc})

		return true
	}

	return false
}

// volumeRefusalError is why the volumes of a shared snapshot cannot be taken
// now, as opposed to an error of reading them.
type volumeRefusalError struct{ error }

func (r volumeRefusalError) Unwrap() error { return r.error }

// splitRefusal separates a refusal from an error of reading: the first
// result is the refusal, the second the failure.
func splitRefusal(err error) (error, error) {
	var ref volumeRefusalError
	if errors.As(err, &ref) {
		return ref.error, nil
	}

	return nil, err
}

// sharedSnapshotVolumesRefusal returns, as a volumeRefusalError, why a volume
// of snap cannot be taken now (FAIL_IN_USE); any other error is one of
// reading.
func (s *Server) sharedSnapshotVolumesRefusal(ctx context.Context, rd string, snap *apiv1.Snapshot) error {
	shared, ok := s.Store.(store.SharedStore)
	if !ok {
		return nil
	}

	for _, vd := range snap.VolumeDefinitions {
		name := store.SharedVolumeName(rd, vd.VolumeNumber)

		vol, err := shared.SharedVolumes().Get(ctx, name)

		switch {
		case errors.Is(err, store.ErrNotFound):
			err = fmt.Errorf("%w: %s", errSharedVolumeMissing, name)
		case err != nil:
			return fmt.Errorf("read shared volume %s: %w", name, err)
		default:
			err = s.sealedChain(ctx, shared, &vol)
			if err != nil && !errors.Is(err, take.ErrChainSealed) {
				return err
			}

			// A merge is no refusal: the take cancels it (S23).
			if err == nil {
				err = take.Shaped(&vol)
			}
		}

		if err == nil && vol.Spec.NextTop != nil {
			err = fmt.Errorf("%w: %s", errSharedChainChange, name)
		}

		if err != nil {
			return volumeRefusalError{err}
		}
	}

	return nil
}

// sealedChain is take.Sealed on the snapshots' layers, read only for a
// chain at its bound: a refusal wraps take.ErrChainSealed, any other
// error is one of reading.
func (s *Server) sealedChain(ctx context.Context, shared store.SharedStore, vol *crdv1alpha1.SharedVolume) error {
	if len(vol.Spec.Chain) < crdv1alpha1.MaxChainEntries {
		return nil
	}

	refs, err := shared.SnapshotLayers().List(ctx)
	if err != nil {
		return fmt.Errorf("list the layers of the snapshots: %w", err)
	}

	err = take.Sealed(vol, refs)
	if err != nil {
		return fmt.Errorf("snapshot of shared volume %s: %w", vol.Name, err)
	}

	return nil
}

// sharedRefusalRc answers a refusal of a shared snapshot's volumes:
// FAIL_IN_USE, a state that passes, but for a chain no merge can shorten
// (take.ErrChainSealed) FAIL_SNAPSHOTS_NOT_SUPPORTED with HTTP 400: no
// retry clears it, only deleting a snapshot does. The CSI snapshotter
// retries either; the code and the message tell the operator which.
func sharedRefusalRc(rd, message string, refusal error) (int, apiv1.APICallRc) {
	if errors.Is(refusal, take.ErrChainSealed) {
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

// sharedRunning counts the running volumes of the shared entries of a
// batch, and returns those entries' definitions; mixed is true when the
// batch has other entries too, which the suspend group cuts while a
// running shared volume goes on writing. An error is a read that failed:
// it decides nothing about the batch.
func (s *Server) sharedRunning(ctx context.Context, entries []multiSnapshotCreateEntry) (int, bool, []string, error) {
	shared, ok := s.Store.(store.SharedStore)
	running, mixed := 0, false

	var rds []string

	for i := range entries {
		space, err := s.sharedSnapshotSpace(ctx, entries[i].ResourceName)
		if err != nil {
			return 0, false, nil, err
		}

		if space == "" || !ok {
			mixed = true

			continue
		}

		rds = append(rds, entries[i].ResourceName)

		vols, err := shared.SharedVolumes().List(ctx)
		if err != nil {
			return 0, false, nil, fmt.Errorf("list shared volumes: %w", err)
		}

		for j := range vols {
			if naming.Same(vols[j].Spec.ResourceDefinition, entries[i].ResourceName) && len(vols[j].Spec.Attach.Nodes) > 0 {
				running++
			}
		}
	}

	return running, mixed, rds, nil
}

// multiSharedCut is the cut of the running volumes of the shared entries
// of a batch that the batch takes, nil when there is none to cut; false
// when an answer has been written.
func (s *Server) multiSharedCut(ctx context.Context, w http.ResponseWriter, entries []multiSnapshotCreateEntry,
	rds []string,
) (*take.Cut, bool) {
	taken, err := s.sharedTakenRDs(ctx, entries, rds)
	if err != nil {
		writeStoreError(w, err)

		return nil, false
	}

	cut, err := s.sharedCutOf(ctx, taken)
	if !s.answerSharedCut(w, "", err) {
		return nil, false
	}

	return cut, true
}

// sharedTakenRDs keeps of rds, the shared definitions of a batch, those
// whose entry the batch takes: an entry its volumes refuse (FAIL_IN_USE)
// is left out of the cut, or its siblings would wait for a volume that
// never stages (S24). An entry that fails on its own create is left out
// too, as is one whose snapshot exists already, which its create would
// refuse (a retried batch). An error is a read that failed.
func (s *Server) sharedTakenRDs(ctx context.Context, entries []multiSnapshotCreateEntry, rds []string) ([]string, error) {
	var taken []string

	for i := range entries {
		entry := &entries[i]
		if entry.Name == "" || !slices.ContainsFunc(rds, func(rd string) bool { return naming.Same(rd, entry.ResourceName) }) {
			continue
		}

		_, err := s.Store.Snapshots().Get(ctx, entry.ResourceName, entry.Name)
		if err == nil {
			continue
		}

		if !errors.Is(err, store.ErrNotFound) {
			return nil, fmt.Errorf("read snapshot %s/%s: %w", entry.ResourceName, entry.Name, err)
		}

		snap := apiv1.Snapshot{Name: entry.Name, ResourceName: entry.ResourceName, VolumeDefinitions: entry.VolumeDefs}

		if s.hydrateSnapshotFromRD(ctx, &snap, entry.ResourceName) != nil {
			continue
		}

		refusal, err := splitRefusal(s.sharedSnapshotVolumesRefusal(ctx, entry.ResourceName, &snap))
		if err != nil {
			return nil, err
		}

		if refusal == nil {
			taken = append(taken, entry.ResourceName)
		}
	}

	return taken, nil
}

// prepareSharedFromMulti makes snap, an entry of a multi-snapshot on a
// definition in a shared qcow2 pool, a layer on the LUN taken by the
// controller alone, outside the suspend group of its siblings. The batch
// runs no qcow2 volume beside other entries (handleSnapshotCreateMulti);
// its running volumes switch in one cut, recorded on every shared entry
// (S24, S41).
func prepareSharedFromMulti(snap *apiv1.Snapshot, space string, cut *take.Cut) {
	setSharedCut(snap, cut)
	snap.SharedSpaceID, snap.Nodes = space, nil
	snap.GroupID, snap.GroupSize = "", 0
	snap.Snapshots = makeSnapshotPerNode(snap.Name, snap.Nodes, snap.VolumeDefinitions)
}

// sharedMultiRefusal is the refusal of a shared entry of a batch whose
// volumes cannot be taken now, or the error of reading them; nil when
// the entry may be written.
func (s *Server) sharedMultiRefusal(ctx context.Context, entry *multiSnapshotCreateEntry, snap *apiv1.Snapshot,
) *apiv1.APICallRc {
	refusal, err := splitRefusal(s.sharedSnapshotVolumesRefusal(ctx, entry.ResourceName, snap))
	if err != nil {
		rc := multiSnapshotEntryErr(entry, err)

		return &rc
	}

	if refusal != nil {
		_, rc := sharedRefusalRc(entry.ResourceName, entry.ResourceName+"/"+entry.Name+": "+refusal.Error(), refusal)

		return &rc
	}

	return nil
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
