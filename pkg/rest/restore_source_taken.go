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
	"net/http"

	"github.com/cockroachdb/errors"

	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/store"
)

// restoreSourceTaken waits for the take of a snapshot something is about to be
// restored from. It returns the outcome and whether the restore may go on.
//
// A Snapshot object is an order, not data: the take behind it can still be
// refused, over a replica that is not UpToDate, or fail. A definition restored
// from one that never succeeded has nothing to be cloned from, so every
// satellite falls back to a blank volume, no replica is UpToDate, and none is
// a source for the others.
//
// A Server without a take wait has no controller to settle a take and goes on.
func (s *Server) restoreSourceTaken(ctx context.Context, rdName, snapName string) (takeOutcome, bool) {
	if s.SnapshotTakeWait <= 0 {
		return takeOutcome{}, true
	}

	ref := snapshotRef{rd: rdName, name: snapName}
	outcome := s.waitSnapshotsSettled(ctx, []snapshotRef{ref})[ref]

	return outcome, outcome.end == takeSucceeded
}

// restoreSourceNotTakenRc is the refusal of a restore or a clone whose snapshot
// was not taken: what became of the take, and the band LINSTOR gives a take
// refused on a replica that is not UpToDate.
func restoreSourceNotTakenRc(prefix, snapName string, outcome takeOutcome) *apiv1.APICallRc {
	callRc := &apiv1.APICallRc{RetCode: apiCallRcError}

	switch outcome.end {
	case takeRefused:
		callRc.RetCode |= apiCallRcFailSnapshotNotUpToDate
		callRc.Message = prefix + snapshotNotUpToDateMessage
	case takeFailed:
		callRc.Message = prefix + "the take of snapshot '" + snapName + "' failed (" + outcome.flag + ")"
	case takeDeleted:
		callRc.Message = prefix + "snapshot '" + snapName + "' was deleted before its take ended"
	case takeOpen, takeSucceeded:
		callRc.Message = prefix + "snapshot '" + snapName + "' is not taken yet"
	}

	callRc.Cause = "there is no data to restore from a snapshot that was not taken"
	if outcome.reason != "" {
		callRc.Cause = outcome.reason
	}

	return callRc
}

// cloneSnapshotIsTaken holds a clone until its internal snapshot is taken, and
// refuses it when the take did not succeed. False means a refusal has been
// written.
//
// It runs before anything is written under the target's name, so a refused
// clone leaves no definition: linstor-csi's status poll then answers 404, and
// its retry issues the clone again. A take refused on a replica that is not
// UpToDate is already deleted by the controller when the wait ends; one that
// failed otherwise is kept by it, and is dropped here so the retry takes a new
// one. A take still open when the wait ends is left for the retry to find.
func (s *Server) cloneSnapshotIsTaken(
	ctx context.Context, w http.ResponseWriter, srcName string, snap *apiv1.Snapshot, cloneName string,
) bool {
	outcome, taken := s.restoreSourceTaken(ctx, srcName, snap.Name)
	if taken {
		return true
	}

	callRc := restoreSourceNotTakenRc("clone of resource definition '"+srcName+"' refused: ", snap.Name, outcome)
	callRc.Correc = correcRetryClone

	status := http.StatusServiceUnavailable

	switch outcome.end {
	case takeRefused, takeDeleted:
		// The controller deletes a refused snapshot at once, so the wait can
		// miss the refusal and see only the delete.
		callRc.Correc = correcRetryOnceUpToDate(srcName)
	case takeFailed:
		dropped, err := store.DropFailedCloneSnapshot(ctx, s.Store, srcName, snap.Name, cloneName)
		if err != nil {
			callRc.Details = "the failed snapshot was kept: " + scrubImplDetails(err.Error())
		}

		if !dropped {
			status = http.StatusConflict
			callRc.Correc = "delete the snapshot '" + snap.Name + "' of '" + srcName + "', then clone again"
		}

		// The snapshot cannot be deleted while a definition restored from it
		// exists; the clone's own takes the snapshot with it.
		if errors.Is(err, store.ErrCloneSnapshotInUse) {
			callRc.Correc = correcDeleteRestoredFirst
		}
	case takeOpen, takeSucceeded:
	}

	writeCloneRefused(w, status, srcName, cloneName, callRc)

	return false
}

// correcDeleteRestoredFirst is the way out of a clone stopped by a FAILED
// snapshot something was already restored from: what came out of it holds no
// data. It must not be given for a snapshot that was taken, where the
// definition named can be a volume in use.
const correcDeleteRestoredFirst = "delete the resource definition restored from it, named in the details, " +
	"then clone again"

// cloneSnapshotIsNotAbandoned refuses a clone that would reuse the snapshot of
// an attempt given up long ago, and drops that snapshot so the retry takes a
// new one; see store.DropAbandonedCloneSnapshot. False means a refusal has
// been written.
func (s *Server) cloneSnapshotIsNotAbandoned(
	ctx context.Context, w http.ResponseWriter, srcName string, snap *apiv1.Snapshot, cloneName string,
) bool {
	dropped, err := store.DropAbandonedCloneSnapshot(ctx, s.Store, snap, cloneName)
	if err == nil && !dropped {
		return true
	}

	callRc := &apiv1.APICallRc{
		RetCode: apiCallRcError,
		Message: "clone of resource definition '" + srcName + "' refused: snapshot '" + snap.Name +
			"' was left by an earlier attempt that was given up",
		Cause:  "the clone would be made of the source as it was then",
		Correc: correcRetryClone,
	}
	status := http.StatusServiceUnavailable

	if err != nil {
		callRc.Details = "the snapshot was kept: " + scrubImplDetails(err.Error())
	}

	if errors.Is(err, store.ErrCloneSnapshotInUse) {
		status = http.StatusConflict
		callRc.Correc = "clone '" + srcName + "' under a different name"
	}

	writeCloneRefused(w, status, srcName, cloneName, callRc)

	return false
}

// cloneSourceIsUpToDate refuses a clone over a replica that is not UpToDate
// before its snapshot is ordered, which suspends I/O on the source. False
// means a refusal has been written.
func (s *Server) cloneSourceIsUpToDate(
	ctx context.Context, w http.ResponseWriter, srcName string, nodes []string, cloneName string,
) bool {
	node, state, err := store.ReplicaNotUpToDate(ctx, s.Store, srcName, nodes)
	if err != nil {
		writeCloneStoreError(w, srcName, cloneName, err)

		return false
	}

	if node == "" {
		return true
	}

	callRc := restoreSourceNotTakenRc("clone of resource definition '"+srcName+"' refused: ",
		cloneSnapshotName(cloneName), takeOutcome{end: takeRefused})
	callRc.Cause = "the replica on node '" + node + "' is " + state
	callRc.Correc = correcRetryOnceUpToDate(srcName)

	writeCloneRefused(w, http.StatusServiceUnavailable, srcName, cloneName, callRc)

	return false
}

func correcRetryOnceUpToDate(srcName string) string {
	return "retry the clone once every replica of '" + srcName + "' is UpToDate"
}

// restoreSnapshotIsTaken is cloneSnapshotIsTaken for the restore door. The
// snapshot is the operator's, so nothing is deleted here. One being deleted is
// let through: the replay of a finished restore does not need it any more, and
// anything else is refused by store.RestoreSourceWithdrawn. False means a
// refusal has been written.
func (s *Server) restoreSnapshotIsTaken(
	ctx context.Context, w http.ResponseWriter, srcRD string, snap *apiv1.Snapshot, toResource string,
) bool {
	outcome, taken := s.restoreSourceTaken(ctx, srcRD, snap.Name)
	if taken || outcome.end == takeDeleted {
		return true
	}

	callRc := restoreSourceNotTakenRc(
		"snapshot restore of '"+snap.Name+"' into '"+toResource+"' refused: ", snap.Name, outcome)
	callRc.Correc = "take a new snapshot of '" + srcRD + "' and restore from it"

	status := http.StatusConflict
	if outcome.end == takeOpen {
		status = http.StatusServiceUnavailable
		callRc.Correc = correcRetryRestore
	}

	writeJSON(w, status, []apiv1.APICallRc{*callRc})

	return false
}
