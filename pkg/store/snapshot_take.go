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
	"fmt"
	"slices"
	"strings"
	"time"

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

// CloneSnapshotRetryWindow is how long the internal snapshot of a clone waits
// for the clone to be issued again. A caller that times out waiting for the
// take comes back for the same snapshot: linstor-csi's requests are cut after
// a minute and repeated by the provisioner at most five minutes apart. One
// that is not back by then gave the clone up.
const CloneSnapshotRetryWindow = 15 * time.Minute

// DropAbandonedCloneSnapshot deletes the internal snapshot of clone when an
// earlier attempt took it and never came back: it was taken longer than
// CloneSnapshotRetryWindow ago and there is no definition named clone. The
// name is derived from the clone's, so a later clone of that name would
// otherwise be made of the source as it was then, with nothing to say so. It
// reports whether the snapshot was dropped.
//
// A cancelled request cannot drop it on its way out instead: a provisioner
// that timed out and a caller that gave up look the same from here, and the
// first needs the snapshot kept.
//
// ErrCloneSnapshotInUse means another definition was restored from it.
func DropAbandonedCloneSnapshot(ctx context.Context, st Store, snap *apiv1.Snapshot, clone string) (bool, error) {
	if !slices.Contains(snap.Flags, apiv1.SnapshotFlagSuccessful) ||
		!naming.Same(snap.Props[CloneSnapshotOwnerProp], clone) {
		return false, nil
	}

	var takenMs int64
	for i := range snap.Snapshots {
		takenMs = max(takenMs, snap.Snapshots[i].CreateTimestamp)
	}

	if takenMs == 0 || time.Since(time.UnixMilli(takenMs)) < CloneSnapshotRetryWindow {
		return false, nil
	}

	_, err := st.ResourceDefinitions().GetUncached(ctx, clone)
	if err == nil {
		return false, nil
	}

	if !errors.Is(err, ErrNotFound) {
		return false, fmt.Errorf("read %s to tell whether its snapshot was abandoned: %w", clone, err)
	}

	err = ReapClonedSnapshot(ctx, st, ClonedSnapshotRef{Source: snap.ResourceName, Snapshot: snap.Name, Clone: clone})
	if err != nil {
		return false, err
	}

	return true, nil
}

// ReplicaNotUpToDate names the first of nodes whose replica of rdName reports
// a volume that is not UpToDate, and the state it reports; both are empty when
// there is none. The controller refuses a take over such a replica, but only
// once I/O on the source is suspended, so a clone asks first: a caller that
// retries all through a resync would freeze the source on every attempt. A
// volume with no state reported does not count, as in the controller's check,
// which stays the one that decides.
func ReplicaNotUpToDate(ctx context.Context, st Store, rdName string, nodes []string) (string, string, error) {
	replicas, err := st.Resources().ListByDefinition(ctx, rdName)
	if err != nil {
		return "", "", fmt.Errorf("list replicas of %s: %w", rdName, err)
	}

	for i := range replicas {
		if !slices.ContainsFunc(nodes, func(n string) bool { return naming.Same(n, replicas[i].NodeName) }) ||
			slices.Contains(replicas[i].Flags, apiv1.ResourceFlagDiskless) ||
			slices.Contains(replicas[i].Flags, apiv1.ResourceFlagTieBreaker) {
			continue
		}

		for j := range replicas[i].Volumes {
			state := replicas[i].Volumes[j].State.DiskState
			if state != "" && state != diskStateUpToDate && !strings.HasPrefix(state, diskStateUpToDate+"(") {
				return replicas[i].NodeName, state, nil
			}
		}
	}

	return "", "", nil
}
