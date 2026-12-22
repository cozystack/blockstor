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
	"errors"
	"testing"
	"time"

	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
)

// UndoSnapshot deletes the snapshot it names, keeps one an unfinished
// restore reads from without leaving its mark on it, and touches nothing
// of a snapshot it does not name.
func TestUndoSnapshot(t *testing.T) {
	t.Parallel()

	st := NewInMemory()
	ctx := t.Context()

	if err := st.ResourceDefinitions().Create(ctx, &apiv1.ResourceDefinition{Name: "src"}); err != nil {
		t.Fatal(err)
	}

	snaps := map[string]*apiv1.Snapshot{}

	for _, name := range []string{"mine", "theirs", "restored"} {
		snap := apiv1.Snapshot{ResourceName: "src", Name: name}
		if err := st.Snapshots().Create(ctx, &snap); err != nil {
			t.Fatal(err)
		}

		snaps[name] = &snap
	}

	seedRestoredFrom(t, st, "dst", "src:restored")

	if err := UndoSnapshot(ctx, st, "src", "mine", SnapshotOwner{UID: snaps["mine"].UUID}, time.Millisecond); err != nil {
		t.Errorf("undo of the caller's snapshot: %v", err)
	}

	if _, err := st.Snapshots().Get(ctx, "src", "mine"); !errors.Is(err, ErrNotFound) {
		t.Errorf("the caller's snapshot is still there: %v", err)
	}

	err := UndoSnapshot(ctx, st, "src", "theirs", SnapshotOwner{UID: "another"}, time.Millisecond)
	if !errors.Is(err, ErrNotOwned) {
		t.Errorf("undo of another's snapshot: got %v, want ErrNotOwned", err)
	}

	err = UndoSnapshot(ctx, st, "src", "restored", SnapshotOwner{UID: snaps["restored"].UUID}, time.Millisecond)
	if !errors.Is(err, ErrRestoreSourceInUse) {
		t.Errorf("undo of a restore source: got %v, want ErrRestoreSourceInUse", err)
	}

	for _, name := range []string{"theirs", "restored"} {
		got, err := st.Snapshots().Get(ctx, "src", name)
		if err != nil {
			t.Fatalf("%s was deleted: %v", name, err)
		}

		if _, marked := got.Props[SnapshotDeletingProp]; marked {
			t.Errorf("%s kept a deleting mark", name)
		}
	}
}

// An undo leaves a snapshot another delete has a live mark on to that
// delete, mark and all: the delete's protocol relies on the mark staying
// until it finishes. A mark past its TTL is a dead delete's, and the undo
// goes ahead over it.
func TestUndoSnapshotLeavesALiveDeleteItsMark(t *testing.T) {
	t.Parallel()

	st := NewInMemory()
	ctx := t.Context()

	live := "operator@" + time.Now().UTC().Format(time.RFC3339)
	dead := "operator@" + time.Now().Add(-2*snapshotDeletingMarkTTL).UTC().Format(time.RFC3339)

	owners := map[string]SnapshotOwner{}

	for name, mark := range map[string]string{"live": live, "dead": dead} {
		snap := apiv1.Snapshot{ResourceName: "src", Name: name, Props: map[string]string{SnapshotDeletingProp: mark}}
		if err := st.Snapshots().Create(ctx, &snap); err != nil {
			t.Fatal(err)
		}

		owners[name] = SnapshotOwner{UID: snap.UUID}
	}

	err := UndoSnapshot(ctx, st, "src", "live", owners["live"], time.Millisecond)
	if !errors.Is(err, ErrSnapshotDeleteInProgress) {
		t.Errorf("undo under another delete's live mark: got %v, want ErrSnapshotDeleteInProgress", err)
	}

	got, err := st.Snapshots().Get(ctx, "src", "live")
	if err != nil {
		t.Fatalf("the snapshot under a live delete was deleted by the undo: %v", err)
	}

	if mark := got.Props[SnapshotDeletingProp]; mark != live {
		t.Errorf("the live delete's mark is %q, want it kept as %q", mark, live)
	}

	if err := UndoSnapshot(ctx, st, "src", "dead", owners["dead"], time.Millisecond); err != nil {
		t.Errorf("undo over an expired mark: %v", err)
	}

	if _, err := st.Snapshots().Get(ctx, "src", "dead"); !errors.Is(err, ErrNotFound) {
		t.Errorf("the snapshot under an expired mark is still there: %v", err)
	}
}

// markWatchingSnapshots records whether a deleting mark was ever written.
type markWatchingSnapshots struct {
	SnapshotStore

	marked *bool
}

func (m markWatchingSnapshots) PatchSnapshotProps(
	ctx context.Context, rdName, snapName string, mutate func(map[string]string) error,
) error {
	return m.SnapshotStore.PatchSnapshotProps(ctx, rdName, snapName, m.watch(mutate)) //nolint:wrapcheck // test double
}

func (m markWatchingSnapshots) PatchOwnedSnapshotProps(
	ctx context.Context, rdName, snapName string, owner SnapshotOwner, mutate func(map[string]string) error,
) (string, error) {
	//nolint:wrapcheck // test double
	return m.SnapshotStore.PatchOwnedSnapshotProps(ctx, rdName, snapName, owner, m.watch(mutate))
}

func (m markWatchingSnapshots) watch(mutate func(map[string]string) error) func(map[string]string) error {
	return func(props map[string]string) error {
		err := mutate(props)
		if err == nil && props[SnapshotDeletingProp] != "" {
			*m.marked = true
		}

		return err
	}
}

type markWatchingStore struct {
	Store

	snaps markWatchingSnapshots
}

func (m markWatchingStore) Snapshots() SnapshotStore { return m.snaps }

// An undo by group id writes no mark on a snapshot of another group under
// the name, even for a moment: a restore that saw it would withdraw.
func TestUndoSnapshotByGroupMarksOnlyItsOwn(t *testing.T) {
	t.Parallel()

	inner := NewInMemory()
	ctx := t.Context()

	snap := apiv1.Snapshot{ResourceName: "src", Name: "s1", GroupID: "theirs"}
	if err := inner.Snapshots().Create(ctx, &snap); err != nil {
		t.Fatal(err)
	}

	var marked bool

	st := markWatchingStore{Store: inner, snaps: markWatchingSnapshots{SnapshotStore: inner.Snapshots(), marked: &marked}}

	err := UndoSnapshot(ctx, st, "src", "s1", SnapshotOwner{GroupID: "mine"}, time.Millisecond)
	if !errors.Is(err, ErrNotOwned) {
		t.Errorf("undo of another group's snapshot: got %v, want ErrNotOwned", err)
	}

	if marked {
		t.Error("the undo marked another group's snapshot as being deleted")
	}

	if _, err := inner.Snapshots().Get(ctx, "src", "s1"); err != nil {
		t.Errorf("another group's snapshot was deleted: %v", err)
	}
}
