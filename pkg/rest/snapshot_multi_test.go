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
	"encoding/json"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"

	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/store"
)

// TestSnapshotCreateMultiFansOut pins the upstream LINSTOR
// `linstor snapshot create-multiple` contract: one POST against
// /v1/actions/snapshot/multi takes per-RD snapshots and returns one
// ApiCallRc per entry. The CLI uses this for consistency-group-
// style operator flows; the per-RD POST loop replaces the previous
// 501 stub.
func TestSnapshotCreateMultiFansOut(t *testing.T) {
	st := store.NewInMemory()
	ctx := context.Background()

	// Two RDs, one diskful replica each — the multi-create batch
	// will fan out one snapshot per RD.
	for _, rd := range []string{"pvc-a", "pvc-b"} {
		if err := st.ResourceDefinitions().Create(ctx, &apiv1.ResourceDefinition{Name: rd}); err != nil {
			t.Fatalf("seed rd %s: %v", rd, err)
		}

		if err := st.Resources().Create(ctx, &apiv1.Resource{Name: rd, NodeName: "n1"}); err != nil {
			t.Fatalf("seed resource %s: %v", rd, err)
		}
	}

	base, stop := startServerWithStore(t, st)
	defer stop()

	body := []byte(`{"snapshots":[
		{"resource_name":"pvc-a","name":"snap-a"},
		{"resource_name":"pvc-b","name":"snap-b"}
	]}`)

	resp := httpPost(t, base+"/v1/actions/snapshot/multi", body)
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusCreated {
		t.Errorf("status: got %d, want 201", resp.StatusCode)
	}

	if got := resp.Header.Get("Content-Type"); !strings.HasPrefix(got, "application/json") {
		t.Errorf("Content-Type: got %q, want application/json prefix", got)
	}

	var rcs []apiv1.APICallRc

	err := json.NewDecoder(resp.Body).Decode(&rcs)
	if err != nil {
		t.Fatalf("decode body: %v", err)
	}

	if len(rcs) != 2 {
		t.Fatalf("ApiCallRc count: got %d, want 2", len(rcs))
	}

	for i, rc := range rcs {
		if rc.RetCode&maskInfo == 0 {
			t.Errorf("rc[%d] not info-marked: %#v", i, rc)
		}
	}

	// Per-RD store side-effect: both snapshots ended up in the
	// store. Pin both since the handler must hit both entries.
	//
	// Bug 046 / Bug-353: every entry of one batch must carry the SAME
	// non-empty GroupID + GroupSize == batch length so the controller-
	// side suspend barrier knows when the group is fully assembled and
	// opens suspend on every sibling in one pass.
	var groupID string

	for _, rd := range []string{"pvc-a", "pvc-b"} {
		snaps, sErr := st.Snapshots().ListByDefinition(ctx, rd)
		if sErr != nil {
			t.Fatalf("list snapshots %s: %v", rd, sErr)
		}

		if len(snaps) != 1 {
			t.Errorf("snapshots for %s: got %d, want 1", rd, len(snaps))

			continue
		}

		got := snaps[0]
		if got.GroupID == "" {
			t.Errorf("snapshot %s: empty GroupID, want shared batch handle", rd)
		}

		if got.GroupSize != 2 {
			t.Errorf("snapshot %s: GroupSize=%d, want 2 (batch length)", rd, got.GroupSize)
		}

		if groupID == "" {
			groupID = got.GroupID
		} else if got.GroupID != groupID {
			t.Errorf("snapshot %s: GroupID=%q, want shared %q across the batch",
				rd, got.GroupID, groupID)
		}
	}
}

// TestSnapshotCreateMultiPartialFailure pins the batch as LINSTOR's
// transaction: an invalid entry refuses the whole batch, no entry is
// created, and the answer is LINSTOR's status for the error rc, naming
// the refused entry: FAIL_NOT_FOUND_RSC_DFN and 404 for an entry naming no
// definition.
func TestSnapshotCreateMultiPartialFailure(t *testing.T) {
	st := store.NewInMemory()
	ctx := context.Background()

	err := st.ResourceDefinitions().Create(ctx, &apiv1.ResourceDefinition{Name: "pvc-ok"})
	if err != nil {
		t.Fatalf("seed rd: %v", err)
	}

	err = st.Resources().Create(ctx, &apiv1.Resource{Name: "pvc-ok", NodeName: "n1"})
	if err != nil {
		t.Fatalf("seed resource: %v", err)
	}

	base, stop := startServerWithStore(t, st)
	defer stop()

	// Entry 1 is good; entry 2 names no resource definition.
	body := []byte(`{"snapshots":[
		{"resource_name":"pvc-ok","name":"snap-ok"},
		{"resource_name":"pvc-gone","name":"snap-gone"}
	]}`)

	resp := httpPost(t, base+"/v1/actions/snapshot/multi", body)
	defer func() { _ = resp.Body.Close() }()

	// LINSTOR answers a batch with an error entry by the status of that
	// error, not 201: golinstor reads only the status.
	if resp.StatusCode != http.StatusNotFound {
		t.Errorf("status %d, want 404", resp.StatusCode)
	}

	var rcs []apiv1.APICallRc

	err = json.NewDecoder(resp.Body).Decode(&rcs)
	if err != nil {
		t.Fatalf("decode body: %v", err)
	}

	if len(rcs) != 1 || rcs[0].RetCode != apiCallRcError|apiCallRcFailNotFoundRscDfn ||
		!strings.Contains(rcs[0].Message, "pvc-gone/snap-gone") {
		t.Fatalf("want one FAIL_NOT_FOUND_RSC_DFN rc naming the refused entry, got %#v", rcs)
	}

	if _, err := st.Snapshots().Get(ctx, "pvc-ok", "snap-ok"); err == nil {
		t.Error("the accepted entry of a refused batch was created")
	}
}

// refusingSnapshotWrites fails the create of one snapshot, as a snapshot of
// that name created between the batch's check and its write would.
type refusingSnapshotWrites struct {
	store.SnapshotStore

	fail string
}

func (f refusingSnapshotWrites) Create(ctx context.Context, snap *apiv1.Snapshot) error {
	if snap.ResourceName == f.fail {
		return store.ErrAlreadyExists
	}

	return f.SnapshotStore.Create(ctx, snap) //nolint:wrapcheck // the store's own answer
}

type refusingSnapshotWritesStore struct {
	*store.InMemory

	fail string
}

func (f refusingSnapshotWritesStore) Snapshots() store.SnapshotStore {
	return refusingSnapshotWrites{SnapshotStore: f.InMemory.Snapshots(), fail: f.fail}
}

// A write refused after the batch's check, a snapshot of the same name
// created meanwhile, deletes what the batch already wrote: the batch
// still leaves no snapshot.
func TestSnapshotCreateMultiUndoesARefusedWrite(t *testing.T) {
	st := store.NewInMemory()
	ctx := context.Background()

	for _, rd := range []string{"pvc-a", "pvc-b"} {
		if err := st.ResourceDefinitions().Create(ctx, &apiv1.ResourceDefinition{Name: rd}); err != nil {
			t.Fatal(err)
		}
	}

	base, stop := startServerWithStore(t, refusingSnapshotWritesStore{InMemory: st, fail: "pvc-b"})
	defer stop()

	resp := httpPost(t, base+"/v1/actions/snapshot/multi", []byte(`{"snapshots":[
		{"resource_name":"pvc-a","name":"s1"},
		{"resource_name":"pvc-b","name":"s1"}
	]}`))
	defer func() { _ = resp.Body.Close() }()

	var rcs []apiv1.APICallRc
	if err := json.NewDecoder(resp.Body).Decode(&rcs); err != nil {
		t.Fatal(err)
	}

	if resp.StatusCode < http.StatusBadRequest || len(rcs) == 0 || !strings.Contains(rcs[0].Message, "pvc-b/s1") {
		t.Fatalf("%d %#v", resp.StatusCode, rcs)
	}

	if _, err := st.Snapshots().Get(ctx, "pvc-a", "s1"); err == nil {
		t.Error("the batch left the snapshot it wrote before the refused write")
	}
}

// rcErrorStatus maps the first error rc as LINSTOR's
// ApiCallRcRestUtils.toResponse does.
func TestRcErrorStatusFollowsLinstor(t *testing.T) {
	t.Parallel()

	info := apiv1.APICallRc{RetCode: maskInfo}

	for name, tc := range map[string]struct {
		rcs  []apiv1.APICallRc
		want int
	}{
		"no error":  {rcs: []apiv1.APICallRc{info}, want: http.StatusCreated},
		"not found": {rcs: []apiv1.APICallRc{info, {RetCode: apiCallRcError | 301}}, want: http.StatusNotFound},
		"denied":    {rcs: []apiv1.APICallRc{{RetCode: apiCallRcError | 414}}, want: http.StatusForbidden},
		"in use":    {rcs: []apiv1.APICallRc{{RetCode: apiCallRcError | apiCallRcFailInUse}}, want: http.StatusInternalServerError},
		"first error wins": {
			rcs:  []apiv1.APICallRc{{RetCode: apiCallRcError | 218}, {RetCode: apiCallRcError | 301}},
			want: http.StatusInternalServerError,
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			if got := rcErrorStatus(tc.rcs, http.StatusCreated); got != tc.want {
				t.Fatalf("status %d, want %d", got, tc.want)
			}
		})
	}
}

// countingSnapshots counts the creates of snapshots.
type countingSnapshots struct {
	store.SnapshotStore

	creates *atomic.Int32
}

func (c countingSnapshots) Create(ctx context.Context, snap *apiv1.Snapshot) error {
	c.creates.Add(1)

	return c.SnapshotStore.Create(ctx, snap) //nolint:wrapcheck // the store's own answer
}

type countingSnapshotsStore struct {
	*store.InMemory

	creates *atomic.Int32
}

func (c countingSnapshotsStore) Snapshots() store.SnapshotStore {
	return countingSnapshots{SnapshotStore: c.InMemory.Snapshots(), creates: c.creates}
}

// A batch whose entry names a snapshot that exists, or names one twice,
// is refused before anything of it is written.
func TestSnapshotCreateMultiChecksNamesBeforeWriting(t *testing.T) {
	for name, entries := range map[string]string{
		"exists":      `{"resource_name":"pvc-a","name":"s1"},{"resource_name":"pvc-b","name":"old"}`,
		"named twice": `{"resource_name":"pvc-a","name":"s1"},{"resource_name":"PVC-A","name":"S1"}`,
	} {
		t.Run(name, func(t *testing.T) {
			st := store.NewInMemory()
			ctx := context.Background()

			for _, rd := range []string{"pvc-a", "pvc-b"} {
				if err := st.ResourceDefinitions().Create(ctx, &apiv1.ResourceDefinition{Name: rd}); err != nil {
					t.Fatal(err)
				}
			}

			if err := st.Snapshots().Create(ctx, &apiv1.Snapshot{Name: "old", ResourceName: "pvc-b"}); err != nil {
				t.Fatal(err)
			}

			creates := &atomic.Int32{}

			base, stop := startServerWithStore(t, countingSnapshotsStore{InMemory: st, creates: creates})
			defer stop()

			resp := httpPost(t, base+"/v1/actions/snapshot/multi", []byte(`{"snapshots":[`+entries+`]}`))
			defer func() { _ = resp.Body.Close() }()

			if resp.StatusCode < http.StatusBadRequest || creates.Load() != 0 {
				t.Fatalf("status %d after %d creates", resp.StatusCode, creates.Load())
			}
		})
	}
}

// contextBoundSnapshots refuses the create of one snapshot, as
// refusingSnapshotWrites does, and fails a delete on a context that has
// ended, as the API client does.
type contextBoundSnapshots struct {
	refusingSnapshotWrites
}

func (c contextBoundSnapshots) DeleteOwned(ctx context.Context, rdName, snapName string, owner store.SnapshotOwner) error {
	if err := ctx.Err(); err != nil {
		return err //nolint:wrapcheck // the API client's own answer
	}

	return c.SnapshotStore.DeleteOwned(ctx, rdName, snapName, owner) //nolint:wrapcheck // the store's own answer
}

type contextBoundSnapshotsStore struct {
	*store.InMemory

	fail string
}

func (c contextBoundSnapshotsStore) Snapshots() store.SnapshotStore {
	return contextBoundSnapshots{refusingSnapshotWrites{SnapshotStore: c.InMemory.Snapshots(), fail: c.fail}}
}

// A batch whose caller went away before a write was refused still deletes
// what it wrote: the undo does not run on the request's context.
func TestSnapshotCreateMultiUndoOutlivesTheRequest(t *testing.T) {
	st := store.NewInMemory()
	ctx := context.Background()

	for _, rd := range []string{"pvc-a", "pvc-b"} {
		if err := st.ResourceDefinitions().Create(ctx, &apiv1.ResourceDefinition{Name: rd}); err != nil {
			t.Fatal(err)
		}
	}

	entries := []multiSnapshotCreateEntry{{ResourceName: "pvc-a", Name: "s1"}, {ResourceName: "pvc-b", Name: "s1"}}
	snaps := []apiv1.Snapshot{
		{ResourceName: "pvc-a", Name: "s1", GroupID: "batch"},
		{ResourceName: "pvc-b", Name: "s1", GroupID: "batch"},
	}

	gone, cancel := context.WithCancel(ctx)
	cancel()

	s := &Server{Store: contextBoundSnapshotsStore{InMemory: st, fail: "pvc-b"}}

	created, refused := s.createMulti(gone, entries, snaps)
	if created != nil || len(refused) != 1 {
		t.Fatalf("want the refused write alone, got %v %#v", created, refused)
	}

	if _, err := st.Snapshots().Get(ctx, "pvc-a", "s1"); err == nil {
		t.Error("the batch left the snapshot it wrote once its caller had gone")
	}
}

// A write whose answer was lost and that carries nothing to tell it from
// another request's snapshot is left in place, and the undo says so.
func TestSnapshotUndoLeavesASnapshotItCannotTellApart(t *testing.T) {
	st := store.NewInMemory()
	ctx := context.Background()

	if err := st.Snapshots().Create(ctx, &apiv1.Snapshot{ResourceName: "pvc-a", Name: "s1"}); err != nil {
		t.Fatal(err)
	}

	failed := (&Server{Store: st}).undoMulti(ctx, []writtenSnapshot{{snapshotRef: snapshotRef{rd: "pvc-a", name: "s1"}}})
	if len(failed) != 1 || !strings.Contains(failed[0].Message, "pvc-a/s1") {
		t.Fatalf("want the snapshot left answered, got %#v", failed)
	}

	if _, err := st.Snapshots().Get(ctx, "pvc-a", "s1"); err != nil {
		t.Errorf("a snapshot the undo could not tell apart was deleted: %v", err)
	}
}

// restoringSnapshots starts a restore from the batch's first snapshot
// before it refuses the write of the second, as a restore that read the
// snapshot while the batch was still being written would.
type restoringSnapshots struct {
	refusingSnapshotWrites

	st *store.InMemory
}

func (r restoringSnapshots) Create(ctx context.Context, snap *apiv1.Snapshot) error {
	if snap.ResourceName == r.fail {
		err := r.st.ResourceDefinitions().Create(ctx, &apiv1.ResourceDefinition{
			Name: "pvc-restored", Props: map[string]string{store.RestoreFromSnapshotProp: "pvc-a:s1"},
		})
		if err != nil {
			return err //nolint:wrapcheck // the store's own answer
		}
	}

	return r.refusingSnapshotWrites.Create(ctx, snap)
}

type restoringSnapshotsStore struct {
	*store.InMemory
}

func (r restoringSnapshotsStore) Snapshots() store.SnapshotStore {
	return restoringSnapshots{
		refusingSnapshotWrites: refusingSnapshotWrites{SnapshotStore: r.InMemory.Snapshots(), fail: "pvc-b"},
		st:                     r.InMemory,
	}
}

// The undo of a refused batch keeps a snapshot a restore that is not
// finished reads from, as an operator's delete would, and names it.
func TestSnapshotCreateMultiUndoKeepsARestoreSource(t *testing.T) {
	st := store.NewInMemory()
	ctx := context.Background()

	for _, rd := range []string{"pvc-a", "pvc-b"} {
		if err := st.ResourceDefinitions().Create(ctx, &apiv1.ResourceDefinition{Name: rd}); err != nil {
			t.Fatal(err)
		}
	}

	base, stop := startServerWithStore(t, restoringSnapshotsStore{InMemory: st})
	defer stop()

	resp := httpPost(t, base+"/v1/actions/snapshot/multi", []byte(`{"snapshots":[
		{"resource_name":"pvc-a","name":"s1"},
		{"resource_name":"pvc-b","name":"s1"}
	]}`))
	defer func() { _ = resp.Body.Close() }()

	var rcs []apiv1.APICallRc
	if err := json.NewDecoder(resp.Body).Decode(&rcs); err != nil {
		t.Fatal(err)
	}

	if _, err := st.Snapshots().Get(ctx, "pvc-a", "s1"); err != nil {
		t.Fatalf("the undo deleted a snapshot an unfinished restore reads from: %v", err)
	}

	if len(rcs) != 2 || !strings.Contains(rcs[1].Message, "pvc-a/s1") || rcs[1].RetCode&apiCallRcError == 0 {
		t.Fatalf("want the kept snapshot named after the refusal, got %#v", rcs)
	}
}
