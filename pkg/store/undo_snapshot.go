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
	"errors"
	"fmt"
	"slices"
	"time"

	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
)

// ErrSnapshotDeletePending is an undo whose delete was issued but had not
// finished when its budget ran out: a satellite still holds the snapshot.
var ErrSnapshotDeletePending = errors.New("the snapshot's delete was issued and has not finished")

// ErrSnapshotDeleteInProgress is an undo that found another delete under
// way on the snapshot: its deleting mark is live, and that delete decides.
var ErrSnapshotDeleteInProgress = errors.New("another delete of the snapshot is in progress")

// PendingSnapshotDelete is a snapshot an undo issued the delete of, which
// is gone once its satellite lets go of it (Wait).
type PendingSnapshotDelete struct {
	rdName, snapName, uid string
}

// UndoSnapshot deletes the snapshot owner names for a request that wrote it
// and is taking it back, and returns once it is gone: StartSnapshotUndo,
// then Wait.
func UndoSnapshot(ctx context.Context, st Store, rdName, snapName string, owner SnapshotOwner, poll time.Duration) error {
	pending, err := StartSnapshotUndo(ctx, st, rdName, snapName, owner)
	if err != nil || pending == nil {
		return err
	}

	return pending.Wait(ctx, st, poll)
}

// StartSnapshotUndo issues the delete of the snapshot owner names for a
// request that wrote it and is taking it back, and answers the snapshot to
// wait for, or nil when it was already gone.
//
// It holds the snapshot to the same rule as DeleteSnapshot: a restore that is
// not finished keeps it (ErrRestoreSourceInUse), and the deleting mark goes
// on first so a restore between the check and the delete withdraws. Unlike
// DeleteSnapshot it writes on and deletes only the snapshot owner names
// (PatchOwnedSnapshotProps, DeleteOwned), so one another request put under
// the name is left untouched (ErrNotOwned). And it never takes over the
// live mark of a delete already under way, whose protocol relies on the
// mark staying until it finishes: that snapshot is left to it and answered
// (ErrSnapshotDeleteInProgress).
//
// A delete only stamps a deletion while the satellite's finalizer holds the
// snapshot, and the name stays taken until the satellite lets go; a caller
// undoing several snapshots starts every delete before it waits for any,
// so one held long does not spend the budget the next one needed to be
// issued at all.
func StartSnapshotUndo(
	ctx context.Context, st Store, rdName, snapName string, owner SnapshotOwner,
) (*PendingSnapshotDelete, error) {
	snap, err := UncachedSnapshot(ctx, st, rdName, snapName)
	if errors.Is(err, ErrNotFound) {
		return nil, nil //nolint:nilnil // gone already: nothing to wait for
	}

	if err != nil {
		return nil, err
	}

	rdName, snapName = snap.ResourceName, snap.Name

	mark := rand.Text() + "@" + time.Now().UTC().Format(time.RFC3339)

	// From the mark on, the undo goes by the snapshot the mark went on: an
	// owner named by group id names any snapshot of the group, and one
	// replaced by another of it in between is not the one marked.
	uid, err := setOwnedDeletingMark(ctx, st, rdName, snapName, owner, mark)
	if errors.Is(err, ErrNotFound) {
		return nil, nil //nolint:nilnil // gone already: nothing to wait for
	}

	if err != nil {
		return nil, fmt.Errorf("mark snapshot %s of %s as being deleted: %w", snapName, rdName, err)
	}

	err = releaseRestoreSource(ctx, st, rdName, snapName, snap.SharedSpaceID != "")
	if err != nil {
		return nil, keepSnapshot(ctx, st, rdName, snapName, mark, err)
	}

	err = st.Snapshots().DeleteOwned(ctx, rdName, snapName, SnapshotOwner{UID: uid})
	if errors.Is(err, ErrNotFound) {
		return nil, nil //nolint:nilnil // gone already: nothing to wait for
	}

	if err != nil {
		return nil, keepSnapshot(ctx, st, rdName, snapName, mark,
			fmt.Errorf("delete snapshot %s of %s: %w", snapName, rdName, err))
	}

	return &PendingSnapshotDelete{rdName: rdName, snapName: snapName, uid: uid}, nil
}

// Wait returns once the snapshot is gone, polling every poll, as long as ctx
// lasts, and answers ErrSnapshotDeletePending if it did not see it; a
// snapshot under the name that is not the one deleted ends the wait.
func (p *PendingSnapshotDelete) Wait(ctx context.Context, st Store, poll time.Duration) error {
	return waitSnapshotGone(ctx, st, p.rdName, p.snapName, p.uid, poll)
}

// setOwnedDeletingMark writes mark as the deleting mark on the snapshot owner
// names, deciding and writing in one patch: over another snapshot under the
// name it answers ErrNotOwned, and over the live mark of another delete
// ErrSnapshotDeleteInProgress, writing nothing. A mark past its TTL belongs
// to a delete that can no longer issue one and is replaced.
// It answers the UID of the snapshot it marked.
func setOwnedDeletingMark(
	ctx context.Context, st Store, rdName, snapName string, owner SnapshotOwner, mark string,
) (string, error) {
	//nolint:wrapcheck // the caller wraps with the snapshot it names
	return st.Snapshots().PatchOwnedSnapshotProps(ctx, rdName, snapName, owner, func(props map[string]string) error {
		if deletingMarkIsLive(props[SnapshotDeletingProp], time.Now()) {
			return ErrSnapshotDeleteInProgress
		}

		props[SnapshotDeletingProp] = mark

		return nil
	})
}

// waitSnapshotGone waits until snapshot rdName:snapName with UUID uid is
// gone: no snapshot under the name, or one that is not it.
func waitSnapshotGone(ctx context.Context, st Store, rdName, snapName, uid string, poll time.Duration) error {
	ticker := time.NewTicker(poll)
	defer ticker.Stop()

	for {
		snap, err := UncachedSnapshot(ctx, st, rdName, snapName)
		if errors.Is(err, ErrNotFound) {
			return nil
		}

		if err == nil && (snap.UUID != uid || !slices.Contains(snap.Flags, apiv1.SnapshotFlagDelete)) {
			return nil
		}

		select {
		case <-ctx.Done():
			if err != nil {
				return fmt.Errorf("snapshot %s of %s: %w: %w", snapName, rdName, ErrSnapshotDeletePending, err)
			}

			return fmt.Errorf("snapshot %s of %s: %w", snapName, rdName, ErrSnapshotDeletePending)
		case <-ticker.C:
		}
	}
}
