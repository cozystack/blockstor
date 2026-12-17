// SPDX-License-Identifier: Apache-2.0

package rest

import (
	"context"
	"net/http"
	"slices"

	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/naming"
	"github.com/cozystack/blockstor/pkg/store"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

// cloneSharedSnapshotTarget makes the internal snapshot of a clone a
// shared snapshot when the source is in a shared qcow2 pool
// (docs/shared-lun-snapshots.md S11): a layer on the LUN, taken by the
// controller alone. It returns the space, empty for any other source,
// and false when a refusal has been written.
func (s *Server) cloneSharedSnapshotTarget(
	w http.ResponseWriter, r *http.Request, src *apiv1.ResourceDefinition, snap *apiv1.Snapshot, cloneName string,
) (string, bool) {
	ctx := r.Context()

	space, err := s.sharedSnapshotSpace(ctx, src.Name)
	if err != nil {
		writeCloneStoreError(w, src.Name, cloneName, err)

		return "", false
	}

	if space == "" {
		return "", true
	}

	lost, err := s.sharedSpaceLost(ctx, space)
	if err != nil {
		writeCloneStoreError(w, src.Name, cloneName, err)

		return "", false
	}

	if lost != nil {
		writeCloneRefused(w, http.StatusConflict, src.Name, cloneName,
			lostSharedRc("clone of resource definition '"+src.Name+"'", space, lost))

		return "", false
	}

	// The take's checks are the controller's (S47): the clone answers
	// their refusal once the take ends (materializeSharedClone).
	prepareSharedSnapshot(snap, space)

	return space, true
}

// takenSharedClone reads the clone's internal snapshot back once taken,
// with its node list computed (S12); false when it answered instead.
func (s *Server) takenSharedClone(
	w http.ResponseWriter, r *http.Request, src *apiv1.ResourceDefinition, req *rdCloneRequest, snap *apiv1.Snapshot,
) (apiv1.Snapshot, bool) {
	taken, err := s.Store.Snapshots().Get(r.Context(), src.Name, snap.Name)
	if err != nil {
		writeCloneStoreError(w, src.Name, req.Name, err)

		return taken, false
	}

	if !slices.Contains(taken.Flags, apiv1.SnapshotFlagSuccessful) {
		writeCloneRefused(w, http.StatusConflict, src.Name, req.Name, &apiv1.APICallRc{
			RetCode: apiCallRcError | apiCallRcFailInUse,
			Message: "clone of resource definition '" + src.Name + "' refused: the internal snapshot '" +
				snap.Name + "' is not taken yet",
			Cause:  causeInUse,
			Correc: correcRetryClone,
		})

		return taken, false
	}

	shown := s.showSharedSnapshot(w, r, &taken)

	return taken, shown
}

// materializeSharedClone restores the clone from a shared internal
// snapshot once its take is over, on the nodes of the source's replicas
// that can restore it, and then deletes the snapshot: the clone's
// volumes reference the layer, which outlives the snapshot (S11).
func (s *Server) materializeSharedClone(
	w http.ResponseWriter, r *http.Request, src *apiv1.ResourceDefinition, req *rdCloneRequest,
	snap *apiv1.Snapshot, resume bool,
) {
	ctx := r.Context()
	ref := snapshotRef{rd: src.Name, name: snap.Name}
	outcomes := s.waitSnapshotsSettled(ctx, []snapshotRef{ref})

	if s.answerRefusedClone(ctx, w, src, req, writtenSnapshot{ref, store.SnapshotOwner{UID: snap.UUID}}, outcomes) {
		return
	}

	if failures := takeFailureRcs([]snapshotRef{ref}, outcomes); len(failures) > 0 {
		_ = s.Store.Snapshots().Delete(ctx, src.Name, snap.Name)

		rc := failures[0]
		rc.Message = "clone of resource definition '" + src.Name + "' failed: " + rc.Message
		writeCloneRefused(w, http.StatusInternalServerError, src.Name, req.Name, &rc)

		return
	}

	taken, ok := s.takenSharedClone(w, r, src, req, snap)
	if !ok {
		return
	}

	var err error

	taken.Nodes, err = s.cloneSharedPlacement(ctx, src, taken.Nodes)
	if err != nil {
		writeCloneStoreError(w, src.Name, req.Name, err)

		return
	}

	if len(taken.Nodes) == 0 {
		writeCloneRefused(w, http.StatusConflict, src.Name, req.Name, &apiv1.APICallRc{
			RetCode: apiCallRcError,
			Message: "clone of resource definition '" + src.Name +
				"' refused: no node of the source's replicas can restore it",
			Cause:  "a clone is placed on the nodes of the source's replicas, in its shared space and not fenced",
			Correc: "place a replica of the source on a node of its shared space",
		})

		return
	}

	if !s.materializeClone(ctx, w, src, req, &taken, resume) {
		return
	}

	err = s.Store.Snapshots().Delete(ctx, src.Name, snap.Name)
	if err != nil {
		log.FromContext(ctx).WithName("rest").Error(err, "delete the internal snapshot of a shared clone",
			"source", src.Name, "snapshot", snap.Name)
	}
}

// answerRefusedClone answers a clone whose internal snapshot the
// controller refused before its take's first write (S47), as the door
// answered its own check, after deleting the snapshot; false when it was
// not refused.
func (s *Server) answerRefusedClone(ctx context.Context, w http.ResponseWriter, src *apiv1.ResourceDefinition,
	req *rdCloneRequest, written writtenSnapshot, outcomes map[snapshotRef]takeOutcome,
) bool {
	outcome, refused := sharedRefusal([]snapshotRef{written.snapshotRef}, outcomes)
	if !refused {
		return false
	}

	s.dropRefused(ctx, []writtenSnapshot{written})

	message := "clone of resource definition '" + src.Name + "' refused: " + outcome.reason

	if cutNotServed(outcome.code) {
		writeCloneRefused(w, http.StatusNotImplemented, src.Name, req.Name, &apiv1.APICallRc{
			RetCode: apiCallRcError, Message: message,
		})

		return true
	}

	code, rc := sharedRefusalRc(src.Name, message, outcome.code)
	rc.ObjRefs = nil
	writeCloneRefused(w, code, src.Name, req.Name, &rc)

	return true
}

// cloneSharedPlacement returns the nodes of listed, the nodes a shared
// snapshot is restorable on, that hold a replica of src.
func (s *Server) cloneSharedPlacement(ctx context.Context, src *apiv1.ResourceDefinition, listed []string) ([]string, error) {
	replicas, err := s.Store.Resources().ListByDefinition(ctx, src.Name)
	if err != nil {
		return nil, err //nolint:wrapcheck // surfaced via writeCloneStoreError
	}

	var nodes []string

	for _, node := range listed {
		if slices.ContainsFunc(replicas, func(res apiv1.Resource) bool { return naming.Same(res.NodeName, node) }) {
			nodes = append(nodes, node)
		}
	}

	return nodes, nil
}
