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

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/sharedlun/take"
	"github.com/cozystack/blockstor/pkg/store"
)

// failMixedGroup fails every snapshot of the group written with the
// generic group fields as id, when it mixes definitions in a qcow2 shared
// pool, classified into a shared batch of id, with definitions in other
// pools (S47). The doors take such a request as two: the qcow2 snapshots
// as a batch of their own, outside the suspend group of the others.
// Written with kubectl, neither half would ever assemble, the shared one
// counting the group's size and the other missing the members that left
// it. The members fail with the reason MixedBatch and the message a door
// answers. It reports whether it failed them.
func (r *SnapshotReconciler) failMixedGroup(ctx context.Context, id string) (bool, error) {
	if id == "" || r.Store == nil {
		return false, nil
	}

	var list blockstoriov1alpha1.SnapshotList

	err := r.List(ctx, &list)
	if err != nil {
		return false, fmt.Errorf("list the snapshots of group %s: %w", id, err)
	}

	shared, others, err := r.groupHalves(ctx, list.Items, id)
	if err != nil || len(shared) == 0 || len(others) == 0 {
		return false, err
	}

	message, err := r.mixedGroupMessage(ctx, shared)
	if err != nil {
		return false, err
	}

	for _, snap := range append(shared, others...) {
		err = r.stampSnapshotOutcome(ctx, snap, blockstoriov1alpha1.SnapshotStatusFlagFailed,
			blockstoriov1alpha1.SnapshotReasonMixedBatch, message)
		if err != nil {
			return true, err
		}
	}

	return true, nil
}

// groupHalves splits the live, unfinished snapshots of group id into the
// shared ones, of its batch, and the ones of definitions outside a qcow2
// shared pool. A member not classified yet whose definition is in such a
// pool counts as shared: it joins that half once classified, and the
// group fails before the per-node barrier suspends anything for it.
func (r *SnapshotReconciler) groupHalves(ctx context.Context, items []blockstoriov1alpha1.Snapshot, id string,
) ([]*blockstoriov1alpha1.Snapshot, []*blockstoriov1alpha1.Snapshot, error) {
	var shared, others []*blockstoriov1alpha1.Snapshot

	for i := range items {
		snap := &items[i]
		if !snap.DeletionTimestamp.IsZero() || takeEnded(snap) {
			continue
		}

		if IsSharedSnapshot(snap) {
			if batch, ok := sharedBatchOf(snap); ok && batch.id == id {
				shared = append(shared, snap)
			}

			continue
		}

		if snap.Spec.GroupID != id {
			continue
		}

		space, _, err := r.definitionSharedSpace(ctx, snap.Spec.ResourceDefinitionName)
		if err != nil {
			return nil, nil, err
		}

		if space == "" {
			others = append(others, snap)
		} else {
			shared = append(shared, snap)
		}
	}

	return shared, others, nil
}

// mixedGroupMessage is what a door answers for the group: the refusal of
// a running qcow2 volume beside other pools when one runs, the mix
// itself otherwise.
func (r *SnapshotReconciler) mixedGroupMessage(ctx context.Context, shared []*blockstoriov1alpha1.Snapshot) (string, error) {
	sharedStore, ok := r.Store.(store.SharedStore)
	if !ok {
		return "snapshot refused: " + take.ErrMixedBatch.Error(), nil
	}

	rds := make([]string, 0, len(shared))
	for _, snap := range shared {
		rds = append(rds, snap.Spec.ResourceDefinitionName)
	}

	running, err := take.RunningVolumes(ctx, sharedStore, rds)
	if err != nil {
		return "", fmt.Errorf("read the shared volumes of the group: %w", err)
	}

	if running > 0 {
		return "snapshot refused: " + take.ErrMixedRunning.Error(), nil
	}

	return "snapshot refused: " + take.ErrMixedBatch.Error(), nil
}
