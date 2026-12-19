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
