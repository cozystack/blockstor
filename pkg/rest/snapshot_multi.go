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
	"encoding/hex"
	"math"
	"net/http"
	"strings"
	"sync"

	"github.com/cockroachdb/errors"
	apierrors "k8s.io/apimachinery/pkg/api/errors"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/naming"
	"github.com/cozystack/blockstor/pkg/sharedlun/take"
	"github.com/cozystack/blockstor/pkg/store"
	"github.com/cozystack/blockstor/pkg/validate"
)

// registerSnapshotMulti wires `POST /v1/actions/snapshot/multi`. The
// linstor CLI's `snapshot create-multiple` and a few operator
// bookkeeping flows (consistency groups, scheduled-snapshot jobs)
// fan out one snapshot per (rd, snap, nodes) tuple here. The batch
// is all or nothing, as upstream LINSTOR's one transaction
// (handleSnapshotCreateMulti).
func (s *Server) registerSnapshotMulti(mux *http.ServeMux) {
	mux.HandleFunc("POST /v1/actions/snapshot/multi",
		s.requireStore(s.handleSnapshotCreateMulti))
}

// multiSnapshotCreateBody is the wire shape upstream LINSTOR's
// `linstor snapshot create-multiple` uses for the batch endpoint.
// Each entry is the same per-RD POST shape — fanned out one
// Snapshot at a time.
type multiSnapshotCreateBody struct {
	Snapshots []multiSnapshotCreateEntry `json:"snapshots"`
}

// multiSnapshotCreateEntry is one per-RD slot in the multi-create
// request. Mirrors apiv1.Snapshot's JSON keys so callers can build a
// single envelope without learning two wire shapes.
type multiSnapshotCreateEntry struct {
	ResourceName string                    `json:"resource_name"`
	Name         string                    `json:"name"`
	Nodes        []string                  `json:"nodes,omitempty"`
	Props        map[string]string         `json:"props,omitempty"`
	Flags        []string                  `json:"flags,omitempty"`
	VolumeDefs   []apiv1.SnapshotVolumeDef `json:"volume_definitions,omitempty"`
}

// handleSnapshotCreateMulti POSTs one snapshot per entry. The wire
// path matches upstream LINSTOR's `/v1/actions/snapshot/multi`
// action shape. The batch is all or nothing, as upstream's one
// transaction: a refused entry refuses the batch, its refusals are the
// answer, with upstream's status for them, and no entry is created.
//
// b353: every entry in the batch is stamped with the same
// crypto/rand-generated GroupID + SuspendIO=true so the
// controller-side SnapshotReconciler gates phase advancement on
// the UNION of every sibling's targeted nodes — a single
// suspend-io broadcast spans the whole multi-RD batch, giving
// cross-RD point-in-time consistency (DB + WAL on separate RDs
// snapshot at the same instant rather than at independently
// drifting per-RD suspend windows).
func (s *Server) handleSnapshotCreateMulti(w http.ResponseWriter, r *http.Request) {
	var body multiSnapshotCreateBody

	if !decodeJSON(w, r, &body) {
		return
	}

	if len(body.Snapshots) == 0 {
		writeError(w, http.StatusBadRequest, "snapshots list is required and must be non-empty")

		return
	}

	if !s.refuseMixedMulti(r.Context(), w, body.Snapshots) {
		return
	}

	groupID, err := newSnapshotGroupID()
	if err != nil {
		writeError(w, http.StatusInternalServerError, "generate snapshot group id: "+err.Error())

		return
	}

	results := make([]apiv1.APICallRc, 0, len(body.Snapshots))

	// groupSize is the denominator the controller-side
	// SnapshotReconciler uses to decide the group is fully ASSEMBLED
	// before opening the suspend-io barrier. The siblings are created
	// sequentially below (one Store.Create per entry, with hydration +
	// an offline pre-check between each), so the last sibling's CRD can
	// land seconds after the first; stamping the expected count lets
	// the controller hold every sibling at Phase 0 until all are
	// present and then flip SuspendIO on the whole group in one pass —
	// bounding the suspend-entry slip under the consistency budget
	// (Bug 046 / Bug-353 atomicity fix).
	//
	// Clamp the count to int32 defensively (gosec G115). A real group
	// has a handful of RDs; the clamp only matters for a pathological
	// request and a saturated denominator still gates correctly (the
	// controller never sees more siblings than were created).
	groupSize := clampInt32(len(body.Snapshots) - s.sharedMultiEntries(r.Context(), body.Snapshots))

	// The batch is all or nothing, as LINSTOR creates it in one
	// transaction: every entry is checked before any is written, and a
	// refused entry leaves no snapshot of the batch.
	snaps, refused := s.prepareMulti(r.Context(), body.Snapshots, groupID, groupSize)
	if len(refused) > 0 {
		writeSnapshotCreateAnswer(w, refused, nil)

		return
	}

	// The shared entries are a batch under an id of their own: a batch
	// sharing the suspend group's id is what a kubectl group mixing pools
	// looks like, which the controller fails (S47).
	setSharedBatch(snaps, groupID+"-shared")

	created, refused := s.createMulti(r.Context(), body.Snapshots, snaps)
	if len(refused) > 0 {
		writeSnapshotCreateAnswer(w, refused, nil)

		return
	}

	for i := range body.Snapshots {
		results = append(results, apiv1.APICallRc{
			RetCode: maskInfo,
			Message: "snapshot created: " + body.Snapshots[i].ResourceName + "/" + body.Snapshots[i].Name,
		})
	}

	// Answer once the takes are over, as LINSTOR does: linstor-csi caches
	// the view it reads right after this call.
	refs := refsOf(created)
	outcomes := s.waitSnapshotsSettled(r.Context(), refs)

	// A shared entry the controller refused before its take's first write
	// refuses the batch, which leaves nothing, as when the door checked it
	// itself (S47).
	if s.answerRefusedMulti(r.Context(), w, created, outcomes) {
		return
	}

	writeSnapshotCreateAnswer(w, results, takeFailureRcs(refs, outcomes))
}

// answerRefusedMulti answers a batch with an entry the controller
// refused (S47), after deleting every snapshot of the batch: a cut this
// phase does not serve with 501, other refusals entry by entry with
// LINSTOR's status for their codes. False when none was refused.
func (s *Server) answerRefusedMulti(ctx context.Context, w http.ResponseWriter, created []writtenSnapshot,
	outcomes map[snapshotRef]takeOutcome,
) bool {
	refs := refsOf(created)
	if _, ok := sharedRefusal(refs, outcomes); !ok {
		return false
	}

	undo := s.dropRefused(ctx, created)

	var refused []apiv1.APICallRc

	for _, ref := range refs {
		outcome := outcomes[ref]
		if outcome.end != takeFailed || !crdv1alpha1.IsSnapshotRefusalReason(outcome.code) {
			continue
		}

		if cutNotServed(outcome.code) {
			writeError(w, http.StatusNotImplemented, "snapshot refused: "+outcome.reason)

			return true
		}

		_, rc := sharedRefusalRc(ref.rd, ref.rd+"/"+ref.name+": "+outcome.reason, outcome.code)
		refused = append(refused, rc)
	}

	writeSnapshotCreateAnswer(w, append(refused, undo...), nil)

	return true
}

// sharedMultiEntries counts the entries of a batch on definitions in a
// shared qcow2 pool: they are taken outside the suspend group, so the
// group assembles without them. An entry whose pool cannot be read
// counts in the group; it fails on its own create.
func (s *Server) sharedMultiEntries(ctx context.Context, entries []multiSnapshotCreateEntry) int {
	count := 0

	for i := range entries {
		space, err := s.sharedSnapshotSpace(ctx, entries[i].ResourceName)
		if err == nil && space != "" {
			count++
		}
	}

	return count
}

// refuseMixedMulti answers 501 to a batch with a running qcow2 volume
// beside entries of other pools (S24), and a read that failed as such;
// otherwise it returns the definitions of the batch's shared entries,
// and true.
func (s *Server) refuseMixedMulti(ctx context.Context, w http.ResponseWriter, entries []multiSnapshotCreateEntry) bool {
	mixed, err := s.mixedRunningMulti(ctx, entries)
	if err != nil {
		writeStoreError(w, err)

		return false
	}

	if mixed {
		writeError(w, http.StatusNotImplemented, take.ErrMixedRunning.Error())

		return false
	}

	return true
}

// mixedRunningMulti reports whether a batch has a running qcow2 volume
// beside entries of other pools (S24), which the door refuses before
// anything of the batch is written: the suspend group of the others
// would freeze them while the volume goes on writing (S47).
func (s *Server) mixedRunningMulti(ctx context.Context, entries []multiSnapshotCreateEntry) (bool, error) {
	rds, mixed, err := s.sharedQcow2Entries(ctx, entries)
	if err != nil || !mixed || len(rds) == 0 {
		return false, err
	}

	shared, ok := s.Store.(store.SharedStore)
	if !ok {
		return false, nil
	}

	running, err := take.RunningVolumes(ctx, shared, rds)

	return running > 0, err //nolint:wrapcheck // the store's read, answered as such
}

// setSharedBatch is store.SetSharedBatch.
func setSharedBatch(snaps []apiv1.Snapshot, groupID string) {
	store.SetSharedBatch(snaps, groupID)
}

// prepareMulti checks every entry of a batch and builds its snapshot
// without writing anything: the snapshots in the entries' order, or the
// refusal of every entry that cannot be created.
func (s *Server) prepareMulti(ctx context.Context, entries []multiSnapshotCreateEntry, groupID string, groupSize int32,
) ([]apiv1.Snapshot, []apiv1.APICallRc) {
	snaps := make([]apiv1.Snapshot, 0, len(entries))

	var refused []apiv1.APICallRc

	seen := map[snapshotRef]bool{}

	for i := range entries {
		snap, refusal := s.prepareOneFromMulti(ctx, &entries[i], groupID, groupSize)
		if refusal == nil {
			ref := snapshotRef{rd: naming.Key(snap.ResourceName), name: naming.Key(snap.Name)}
			if seen[ref] {
				refusal = &apiv1.APICallRc{
					RetCode: apiCallRcError | apiCallRcFailExistsSnapshotDfn,
					Message: entries[i].ResourceName + "/" + entries[i].Name + ": named twice in the batch",
				}
			}

			seen[ref] = true
		}

		if refusal != nil {
			refused = append(refused, *refusal)

			continue
		}

		snaps = append(snaps, snap)
	}

	return snaps, refused
}

// writtenSnapshot is a snapshot a batch wrote, or may have written, and
// the owner that names it for the undo.
type writtenSnapshot struct {
	snapshotRef

	owner store.SnapshotOwner
}

// refsOf is the snapshots of written, in order.
func refsOf(written []writtenSnapshot) []snapshotRef {
	refs := make([]snapshotRef, 0, len(written))
	for i := range written {
		refs = append(refs, written[i].snapshotRef)
	}

	return refs
}

// createMulti writes the checked snapshots of a batch. A write refused
// by the store, a snapshot created meanwhile under the same name or a
// store error, deletes the snapshots this batch already wrote, so the
// batch still leaves none.
//
// The shared entries are written last: the controller starts the take
// of a shared snapshot as soon as it is written (S24), and a rollback
// would delete it under a live take. Written after every other entry,
// only a failed write of another shared entry can roll one back.
func (s *Server) createMulti(ctx context.Context, entries []multiSnapshotCreateEntry, snaps []apiv1.Snapshot,
) ([]writtenSnapshot, []apiv1.APICallRc) {
	written := make([]writtenSnapshot, 0, len(snaps))

	order := make([]int, 0, len(snaps))
	for i := range snaps {
		if snaps[i].SharedSpaceID == "" {
			order = append(order, i)
		}
	}

	for i := range snaps {
		if snaps[i].SharedSpaceID != "" {
			order = append(order, i)
		}
	}

	for _, i := range order {
		ref := snapshotRef{rd: snaps[i].ResourceName, name: snaps[i].Name}

		err := s.Store.Snapshots().Create(ctx, &snaps[i])
		if err == nil {
			written = append(written, writtenSnapshot{ref, store.SnapshotOwner{UID: snaps[i].UUID, GroupID: snaps[i].GroupID}})

			continue
		}

		// A write whose answer was lost (a timeout, a dropped connection,
		// a cancelled request) may have landed, and goes with the rest.
		// Its UID is unknown: the undo takes it by the batch's group id,
		// which nobody else writes.
		if !snapshotWriteRefused(err) {
			written = append(written, writtenSnapshot{ref, store.SnapshotOwner{GroupID: snaps[i].GroupID}})
		}

		return nil, append([]apiv1.APICallRc{multiSnapshotEntryErr(&entries[i], err)}, s.undoMulti(ctx, written)...)
	}

	return written, nil
}

// undoMulti deletes the snapshots a refused batch wrote and answers the
// ones it could not. It runs on a context the request cannot cancel: a
// caller that went away mid-batch is when the undo is needed most, and on
// its context every delete would fail and leave the snapshot the retry is
// then refused over.
//
// A snapshot is undone as an operator's delete would take it: one a restore
// that is not finished reads from is kept, and answered, and so is one
// another delete is already under way on. The undo issues every delete
// before it waits for any, then waits for them all at once under the one
// budget, as the name stays taken until the satellite lets go of the
// snapshot; one snapshot held long so neither keeps the next from being
// deleted nor has it answered as still being deleted once it is gone. One
// still being deleted when the budget ran out is answered.
//
// It deletes a snapshot only while it is the one the batch wrote: one
// deleted and created again under the name by another request since, or
// one another request took the name with before a write whose answer was
// lost, stays. A snapshot with nothing that would tell it from another
// request's, a shared entry whose write's answer was lost, is left, and
// answered.
func (s *Server) undoMulti(ctx context.Context, written []writtenSnapshot) []apiv1.APICallRc {
	budget := s.snapshotUndoBudget
	if budget <= 0 {
		budget = detachedRollbackBudget
	}

	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), budget)
	defer cancel()

	var (
		failed  []apiv1.APICallRc
		pending []*store.PendingSnapshotDelete
		refs    []snapshotRef
	)

	undoFailed := func(ref snapshotRef, err error) {
		if err != nil && !errors.Is(err, store.ErrNotFound) && !errors.Is(err, store.ErrNotOwned) {
			failed = append(failed, apiv1.APICallRc{
				RetCode: apiCallRcError,
				Message: ref.rd + "/" + ref.name + ": undo of the batch: " + scrubImplDetails(err.Error()),
			})
		}
	}

	for i := range written {
		ref, owner := written[i].snapshotRef, written[i].owner
		if owner == (store.SnapshotOwner{}) {
			failed = append(failed, apiv1.APICallRc{
				RetCode: apiCallRcError,
				Message: ref.rd + "/" + ref.name + ": undo of the batch: the snapshot cannot be told " +
					"from one another request wrote; it was left in place",
			})

			continue
		}

		undo, err := store.StartSnapshotUndo(ctx, s.Store, ref.rd, ref.name, owner)
		undoFailed(ref, err)

		if undo != nil {
			pending = append(pending, undo)
			refs = append(refs, ref)
		}
	}

	// The waits run side by side under the one budget: one after the
	// other, a snapshot held long would leave the next one read on an
	// expired context and answered as pending although it is gone.
	waited := make([]error, len(pending))

	var wg sync.WaitGroup

	for i := range pending {
		wg.Go(func() { waited[i] = pending[i].Wait(ctx, s.Store, snapshotTakePollInterval) })
	}

	wg.Wait()

	for i := range pending {
		undoFailed(refs[i], waited[i])
	}

	return failed
}

// snapshotWriteRefused reports whether a snapshot create was answered with
// a refusal, so nothing of it was written: the name taken, or the API
// server turning the request down (4xx). A timeout, a throttle, a server
// error or a transport failure leaves the outcome unknown.
func snapshotWriteRefused(err error) bool {
	if errors.Is(err, store.ErrAlreadyExists) {
		return true
	}

	var status apierrors.APIStatus
	if !errors.As(err, &status) {
		return false
	}

	code := status.Status().Code

	return code >= http.StatusBadRequest && code < http.StatusInternalServerError &&
		code != http.StatusRequestTimeout && code != http.StatusTooManyRequests
}

// clampInt32 narrows a non-negative count to int32, saturating at
// math.MaxInt32 rather than wrapping (gosec G115). The multi-snapshot
// batch size is always a small positive number in practice; the clamp
// only guards the pathological case and never produces a negative
// denominator the controller's group-assembled gate could misread.
func clampInt32(n int) int32 {
	if n > math.MaxInt32 {
		return math.MaxInt32
	}

	if n < 0 {
		return 0
	}

	return int32(n)
}

// newSnapshotGroupID returns a 128-bit hex group identifier
// produced from crypto/rand. The value is opaque to the
// controller (it only does string equality), so any
// collision-resistant random encoding works — hex keeps the label
// value DNS-1123-friendly (kubernetes label values reject `+/=`
// that base64 would emit).
func newSnapshotGroupID() (string, error) {
	var buf [16]byte

	_, err := rand.Read(buf[:])
	if err != nil {
		return "", errors.Wrap(err, "read crypto/rand")
	}

	return hex.EncodeToString(buf[:]), nil
}

// multiSharedRefusal is the answer to an entry of a definition the
// snapshot path does not take for its shared volumes, and true; false
// when the entry may go on.
func (s *Server) multiSharedRefusal(ctx context.Context, entry *multiSnapshotCreateEntry) (apiv1.APICallRc, bool) {
	sharedErr := s.sharedSnapshotRefusal(ctx, entry.ResourceName)
	if errors.Is(sharedErr, validate.ErrSharedSnapshot) {
		return apiv1.APICallRc{
			RetCode: apiCallRcError | apiCallRcFailSnapshotsNotSupported,
			Message: entry.ResourceName + "/" + entry.Name + ": " + sharedErr.Error(),
		}, true
	}

	if sharedErr != nil {
		return multiSnapshotEntryErr(entry, sharedErr), true
	}

	return apiv1.APICallRc{}, false
}

// prepareOneFromMulti checks one multi-entry and builds its snapshot,
// or returns its refusal; it writes nothing.
//
// `groupID` is the crypto/rand-generated transactional-batch
// handle stamped onto every entry's apiv1.Snapshot.GroupID. The
// store-side wireToCRDSnapshot mirrors it onto the CRD's
// Spec.GroupID + a metadata.label so the controller-side
// SnapshotReconciler can list same-Group siblings via a label
// selector. b353.
func (s *Server) prepareOneFromMulti(
	ctx context.Context, entry *multiSnapshotCreateEntry, groupID string, groupSize int32,
) (apiv1.Snapshot, *apiv1.APICallRc) {
	if entry.ResourceName == "" || entry.Name == "" {
		return apiv1.Snapshot{}, &apiv1.APICallRc{
			RetCode: apiCallRcError,
			Message: "snapshot create-multiple entry needs resource_name + name",
		}
	}

	snap := apiv1.Snapshot{
		Name:              entry.Name,
		ResourceName:      entry.ResourceName,
		Nodes:             entry.Nodes,
		Props:             entry.Props,
		Flags:             entry.Flags,
		VolumeDefinitions: entry.VolumeDefs,
		GroupID:           groupID,
		GroupSize:         groupSize,
	}

	// The snapshot goes under the spelling the definition was registered
	// with, whatever spelling the entry names it by: the store writes it
	// there, and the batch's own reads, its undo and its wait for the take
	// have to address it where it is.
	rd, err := getRDWithCacheRetry(ctx, s.Store, entry.ResourceName)
	if err == nil {
		snap.ResourceName = rd.Name
		err = s.hydrateSnapshotFromRD(ctx, &snap, rd.Name)
	}

	if err != nil {
		rc := multiSnapshotDefinitionErr(entry, err)

		return apiv1.Snapshot{}, &rc
	}

	space, err := s.sharedSnapshotSpace(ctx, entry.ResourceName)
	if err != nil {
		rc := multiSnapshotEntryErr(entry, err)

		return apiv1.Snapshot{}, &rc
	}

	if rc := s.checkPoolFromMulti(ctx, entry, &snap, space); rc != nil {
		return apiv1.Snapshot{}, rc
	}

	// A snapshot of that name refuses the entry before anything of the
	// batch is written; one created meanwhile is caught by the write.
	_, err = s.Store.Snapshots().Get(ctx, snap.ResourceName, snap.Name)
	if err == nil {
		return apiv1.Snapshot{}, &apiv1.APICallRc{
			RetCode: apiCallRcError | apiCallRcFailExistsSnapshotDfn,
			Message: entry.ResourceName + "/" + entry.Name + ": snapshot already exists",
		}
	}

	if !errors.Is(err, store.ErrNotFound) {
		rc := multiSnapshotEntryErr(entry, err)

		return apiv1.Snapshot{}, &rc
	}

	return snap, nil
}

// checkPoolFromMulti checks an entry against its pool: a shared entry is
// made a shared snapshot, and refused when its volumes cannot be taken
// now; any other entry is refused on a shared pool without snapshots
// and when a node it targets is offline. Nil when the entry may go on.
func (s *Server) checkPoolFromMulti(ctx context.Context, entry *multiSnapshotCreateEntry, snap *apiv1.Snapshot,
	space string,
) *apiv1.APICallRc {
	if space != "" {
		// Its checks are the controller's, which fails the batch when
		// one refuses it (S47).
		prepareSharedFromMulti(snap, space)

		return nil
	}

	if rc, refused := s.multiSharedRefusal(ctx, entry); refused {
		return &rc
	}

	// Fail-fast offline pre-check, same contract as the per-RD create
	// path: refuse before stamping SuspendIO so a snapshot that can
	// never complete doesn't freeze the reachable replicas. In a
	// multi-RD batch the refusal of one entry refuses the batch.
	if offline := s.offlineTargetNodes(ctx, snap.Nodes); len(offline) > 0 {
		return &apiv1.APICallRc{
			RetCode: apiCallRcError,
			Message: entry.ResourceName + "/" + entry.Name +
				": targeted node(s) " + strings.Join(offline, ", ") +
				" are offline; retry once they reconnect",
		}
	}

	return nil
}

// multiSnapshotEntryErr packages a per-entry failure into an ApiCallRc
// envelope, routing the underlying error string through
// `scrubImplDetails` so backend identifiers (etcd / apimachinery /
// k8s.io / `*.blockstor.org`) never reach the wire. Bug 199 wrapped
// `writeError` at the envelope-emission seam, but `createOneFromMulti`
// returns its envelopes to `handleSnapshotCreateMulti` which calls
// `writeJSON` directly — that path bypasses the writeError-level
// scrub. Bug 200 plugs the multi-create batch path by centralising
// the inline `APICallRc{Message: ...err.Error()}` construction here:
// every multi-create failure goes through this single seam, every
// future addition to `createOneFromMulti` reuses it for free.
//
// The "rd/snap: " per-entry prefix is operator context and is NOT
// scrubbed — only the underlying err string is rewritten, so an
// already-scrubbed literal ("snapshot already exists") passes
// through byte-for-byte.
// multiSnapshotDefinitionErr is multiSnapshotEntryErr for the read of the
// entry's definition: a missing one is LINSTOR's FAIL_NOT_FOUND_RSC_DFN,
// which it answers with 404, as the single snapshot create answers it.
func multiSnapshotDefinitionErr(entry *multiSnapshotCreateEntry, err error) apiv1.APICallRc {
	callRc := multiSnapshotEntryErr(entry, err)
	if errors.Is(err, store.ErrNotFound) {
		callRc.RetCode |= apiCallRcFailNotFoundRscDfn
	}

	return callRc
}

func multiSnapshotEntryErr(entry *multiSnapshotCreateEntry, err error) apiv1.APICallRc {
	return apiv1.APICallRc{
		RetCode: apiCallRcError,
		Message: entry.ResourceName + "/" + entry.Name + ": " + scrubImplDetails(err.Error()),
	}
}
