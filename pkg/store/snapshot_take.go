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
	"slices"

	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/naming"
)

// SnapshotFlagFailed is the controller's terminal failure flag, the CRD's
// SnapshotStatusFlagFailed, served as stored.
const SnapshotFlagFailed = "FAILED"

// IsFailedSnapshotFlag reports whether a served flag records a failed take.
func IsFailedSnapshotFlag(flag string) bool {
	switch flag {
	case apiv1.SnapshotFlagFailedDeployment,
		apiv1.SnapshotFlagFailedDisconnect,
		SnapshotFlagFailed:
		return true
	}

	return false
}

// SnapshotTakeFailed reports whether the take of snap ended without a
// snapshot. SUCCESSFUL outranks a failure marker that trails it.
func SnapshotTakeFailed(snap *apiv1.Snapshot) bool {
	return !slices.Contains(snap.Flags, apiv1.SnapshotFlagSuccessful) &&
		slices.ContainsFunc(snap.Flags, IsFailedSnapshotFlag)
}

// DropFailedCloneSnapshot deletes the internal snapshot of clone when its take
// failed, so the next attempt at the clone takes a new one: its name is
// derived from the clone's, and a failed one left under it would be found and
// refused by every retry. It reports whether the snapshot is out of the way.
//
// Only a snapshot the clone path took for this clone is dropped; one an
// operator made under the same name is theirs. A snapshot some definition was
// already restored from is kept too, with ErrCloneSnapshotInUse; see
// ReapClonedSnapshot.
func DropFailedCloneSnapshot(ctx context.Context, st Store, source, snapName, clone string) (bool, error) {
	snap, err := UncachedSnapshot(ctx, st, source, snapName)
	if errors.Is(err, ErrNotFound) {
		return true, nil
	}

	if err != nil {
		return false, err
	}

	if !SnapshotTakeFailed(&snap) || !naming.Same(snap.Props[CloneSnapshotOwnerProp], clone) {
		return false, nil
	}

	err = ReapClonedSnapshot(ctx, st, ClonedSnapshotRef{Source: snap.ResourceName, Snapshot: snap.Name, Clone: clone})
	if err != nil {
		return false, err
	}

	return true, nil
}
