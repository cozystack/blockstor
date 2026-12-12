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

package controller

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/sharedlun/take"
)

// sharedBatch is the multi-snapshot request a shared snapshot was taken
// in with other shared snapshots (S46).
type sharedBatch struct {
	id   string
	size int
}

// sharedBatchOf reads the batch of snap; false when it records none, or
// one it cannot read, which leaves the snapshot to its own take.
func sharedBatchOf(snap *blockstoriov1alpha1.Snapshot) (sharedBatch, bool) {
	id, size, ok := strings.Cut(snap.Annotations[blockstoriov1alpha1.SnapshotAnnotationSharedBatch], ":")
	if !ok || id == "" {
		return sharedBatch{}, false
	}

	n, err := strconv.Atoi(size)
	if err != nil || n < 2 {
		return sharedBatch{}, false
	}

	return sharedBatch{id: id, size: n}, true
}

// batchSiblings are the snapshots of snap's batch, snap among them.
func (r *SharedSnapshotReconciler) batchSiblings(ctx context.Context, batch sharedBatch,
) ([]blockstoriov1alpha1.Snapshot, error) {
	var list blockstoriov1alpha1.SnapshotList

	err := r.List(ctx, &list)
	if err != nil {
		return nil, fmt.Errorf("list the snapshots of the batch %s: %w", batch.id, err)
	}

	return slices.DeleteFunc(list.Items, func(other blockstoriov1alpha1.Snapshot) bool {
		theirs, ok := sharedBatchOf(&other)

		return !ok || theirs.id != batch.id
	}), nil
}

// batchFailed fails a take another snapshot of whose batch failed: the
// batch is all or nothing (S46), so the take need not go on.
func (r *SharedSnapshotReconciler) batchFailed(ctx context.Context, snap *blockstoriov1alpha1.Snapshot) error {
	batch, ok := sharedBatchOf(snap)
	if !ok {
		return nil
	}

	siblings, err := r.batchSiblings(ctx, batch)
	if err != nil {
		return err
	}

	return siblingFailed(snap, siblings, batch, r.now())
}

// sharedBatchAssembly is how long after the newest snapshot of a batch
// one missing from it counts as deleted. REST writes the snapshots of a
// request one after the other in the request (S46), so a snapshot of the
// batch may run before the last of them is written, or before the cache
// shows it.
const sharedBatchAssembly = 10 * time.Second

// siblingFailed fails snap when another snapshot of its batch failed or
// was deleted before the batch was SUCCESSFUL: the batch can no longer
// be whole, so snap need not wait for the take's deadline. A shared
// snapshot has no finalizer, so a deleted one is one missing from the
// batch once every one of them has had the time to be written.
func siblingFailed(snap *blockstoriov1alpha1.Snapshot, siblings []blockstoriov1alpha1.Snapshot, batch sharedBatch,
	now time.Time,
) error {
	newest := snap.CreationTimestamp.Time

	for i := range siblings {
		other := &siblings[i]
		if other.Name == snap.Name {
			continue
		}

		name := other.Spec.SnapshotName + " of " + other.Spec.ResourceDefinitionName

		switch {
		case slices.ContainsFunc(other.Status.Flags, isSnapshotFailureFlag):
			return fmt.Errorf("%w: the snapshot %s of the same request %s failed", take.ErrFailed, name, batch.id)
		case !other.DeletionTimestamp.IsZero() &&
			!slices.Contains(other.Status.Flags, blockstoriov1alpha1.SnapshotStatusFlagSuccessful):
			return fmt.Errorf("%w: the snapshot %s of the same request %s is being deleted", take.ErrFailed, name, batch.id)
		}

		if other.CreationTimestamp.After(newest) {
			newest = other.CreationTimestamp.Time
		}
	}

	if len(siblings) < batch.size && now.After(newest.Add(sharedBatchAssembly)) {
		return fmt.Errorf("%w: %d of the %d snapshots of the request %s are left: the others were deleted",
			take.ErrFailed, len(siblings), batch.size, batch.id)
	}

	return nil
}

// batchReady reports whether every snapshot of snap's batch names its
// layers, so that snap may be marked SUCCESSFUL (S46); a snapshot not in
// a batch is ready at once. A failed sibling fails snap, and so does a
// batch that is not ready by the take's deadline.
func (r *SharedSnapshotReconciler) batchReady(ctx context.Context, snap *blockstoriov1alpha1.Snapshot) (bool, error) {
	batch, ok := sharedBatchOf(snap)
	if !ok {
		return true, nil
	}

	siblings, err := r.batchSiblings(ctx, batch)
	if err != nil {
		return false, err
	}

	err = siblingFailed(snap, siblings, batch, r.now())
	if err != nil {
		return false, err
	}

	named := 0

	for i := range siblings {
		if len(siblings[i].Spec.SharedLayers) > 0 {
			named++
		}
	}

	if named >= batch.size {
		return true, nil
	}

	if r.now().After(snap.CreationTimestamp.Add(sharedTakeDeadline)) {
		return false, fmt.Errorf("%w: %d of the %d snapshots of the request %s were taken in %s", take.ErrFailed,
			named, batch.size, batch.id, sharedTakeDeadline)
	}

	return false, nil
}
