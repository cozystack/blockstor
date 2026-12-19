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

// UndoSnapshot deletes the snapshot owner names for a request that wrote it
// and is taking it back, and returns once it is gone.
//
// It holds the snapshot to the same rule as DeleteSnapshot: a restore that is
// not finished keeps it (ErrRestoreSourceInUse), and the deleting mark goes
// on first so a restore between the check and the delete withdraws. Unlike
// DeleteSnapshot it deletes only the snapshot owner names (DeleteOwned), so
// one another request put under the name is left (ErrNotOwned).
//
// A delete only stamps a deletion while the satellite's finalizer holds the
// snapshot, and the name stays taken until the satellite lets go. The undo
// waits for that, polling every poll, as long as ctx lasts, and answers
// ErrSnapshotDeletePending if it did not see it; a snapshot under the name
// that is not the one deleted ends the wait.
//
// ctx bounds the whole undo; the caller detaches it from its request.
func UndoSnapshot(ctx context.Context, st Store, rdName, snapName string, owner SnapshotOwner, poll time.Duration) error {
	snap, err := UncachedSnapshot(ctx, st, rdName, snapName)
	if err != nil {
		return err
	}

	// A snapshot that is not the owner's is left before anything is
	// written on it. Only a UID can be checked on what a read answers; a
	// group is checked by the delete itself.
	if owner.UID != "" && snap.UUID != owner.UID {
		return fmt.Errorf("snapshot %s of %s: %w", snapName, rdName, ErrNotOwned)
	}

	mark := rand.Text() + "@" + time.Now().UTC().Format(time.RFC3339)

	err = setDeletingMark(ctx, st, &snap, mark)
	if err != nil {
		return fmt.Errorf("mark snapshot %s of %s as being deleted: %w", snapName, rdName, err)
	}

	rdName, snapName = snap.ResourceName, snap.Name

	err = releaseRestoreSource(ctx, st, rdName, snapName, snap.SharedSpaceID != "")
	if err != nil {
		return keepSnapshot(ctx, st, rdName, snapName, mark, err)
	}

	err = st.Snapshots().DeleteOwned(ctx, rdName, snapName, owner)
	if errors.Is(err, ErrNotFound) {
		return nil
	}

	if err != nil {
		return keepSnapshot(ctx, st, rdName, snapName, mark,
			fmt.Errorf("delete snapshot %s of %s: %w", snapName, rdName, err))
	}

	// The delete took the snapshot the owner names, so the one read above
	// was it whenever the owner had no UID to check.
	return waitSnapshotGone(ctx, st, rdName, snapName, snap.UUID, poll)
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
