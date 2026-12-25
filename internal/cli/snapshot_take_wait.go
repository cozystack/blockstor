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

package cli

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/store"
)

// SnapshotTakeWait is how long a clone or a restore waits for the take of the
// snapshot it reads. It sits past the controller's suspend deadline, after
// which the controller records the snapshot failed, as the REST door's does.
const SnapshotTakeWait = 150 * time.Second

// snapshotTakePollInterval is how often the wait reads the snapshot back. Each
// read is an API server round trip here.
const snapshotTakePollInterval = 500 * time.Millisecond

// errSnapshotNotTaken refuses restoring from a snapshot that holds no data:
// its take was refused, failed, or did not end within the wait.
var errSnapshotNotTaken = errors.New("the snapshot was not taken")

// awaitSnapshotTaken returns once the take of snap succeeded, before anything
// is written from it. A definition restored from a snapshot that was never
// taken gets a blank volume on every node, and no replica to sync from.
func awaitSnapshotTaken(ctx context.Context, run *runContext, snap *apiv1.Snapshot) error {
	if run.SnapshotTakeWait <= 0 {
		return nil
	}

	ctx, cancel := context.WithTimeout(ctx, run.SnapshotTakeWait)
	defer cancel()

	for {
		current, err := store.UncachedSnapshot(ctx, run.Store, snap.ResourceName, snap.Name)

		switch {
		case errors.Is(err, store.ErrNotFound):
			return fmt.Errorf("%w: %s of %s was deleted before its take ended, "+
				"as one refused on a replica that is not UpToDate is",
				errSnapshotNotTaken, snap.Name, snap.ResourceName)
		case ctx.Err() != nil:
			return fmt.Errorf("%w: the take of %s of %s has not ended yet: %w",
				errSnapshotNotTaken, snap.Name, snap.ResourceName, ctx.Err())
		case err != nil:
			return fmt.Errorf("read the take of snapshot %s of %s: %w", snap.Name, snap.ResourceName, err)
		case slices.Contains(current.Flags, apiv1.SnapshotFlagSuccessful),
			slices.Contains(current.Flags, apiv1.SnapshotFlagDelete) && !store.SnapshotTakeFailed(&current):
			// One being deleted is refused by store.RestoreSourceWithdrawn.
			return nil
		case store.SnapshotTakeFailed(&current):
			return fmt.Errorf("%w: %s of %s: %s", errSnapshotNotTaken, snap.Name, snap.ResourceName,
				takeFailureReason(&current))
		}

		select {
		case <-ctx.Done():
		case <-time.After(snapshotTakePollInterval):
		}
	}
}

// takeFailureReason is what the controller recorded about a failed take.
func takeFailureReason(snap *apiv1.Snapshot) string {
	if snap.AbortReason != "" {
		return snap.AbortReason
	}

	return "its take failed"
}
