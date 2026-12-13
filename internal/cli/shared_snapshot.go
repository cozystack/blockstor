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
	"github.com/cozystack/blockstor/pkg/naming"
	"github.com/cozystack/blockstor/pkg/sharedlun/take"
	"github.com/cozystack/blockstor/pkg/store"
)

// A snapshot of a definition in a qcow2 shared pool is a layer on the LUN
// (docs/shared-lun-snapshots.md 13.1). The native verbs write it like any
// other snapshot, as a Snapshot object with the definition's shared space
// and no nodes, and the controllers check it, decide its cut and take it
// (S47). A restore from it declares its shared volumes on the volume
// definitions it writes, and the controller restores them before any
// replica of the target is placed.

// sharedTakeWait bounds how long a clone waits for the take of its
// internal snapshot, as the REST door's does.
const sharedTakeWait = 150 * time.Second

// sharedTakePoll is how often a clone waiting for its take reads the
// snapshot.
const sharedTakePoll = 100 * time.Millisecond

// errSharedSnapshotRefused is a shared snapshot the controller refused or
// whose take failed.
var errSharedSnapshotRefused = errors.New("the snapshot was not taken")

// errSpaceLost refuses a restore or clone from a shared space declared
// lost: its layers are on a LUN nothing reads again.
var errSpaceLost = errors.New("StorageLost")

// refuseLostSpace refuses what when space was declared lost by `sp lost`,
// as the REST door refuses it.
func refuseLostSpace(ctx context.Context, run *runContext, space, what string) error {
	shared, ok := run.Store.(store.SharedStore)
	if !ok || space == "" {
		return nil
	}

	obj, err := shared.SharedSpaces().Get(ctx, space)
	if isNotFound(err) {
		return nil
	}

	if err != nil {
		return fmt.Errorf("read shared space %s: %w", space, err)
	}

	if obj.Spec.Lost == nil {
		return nil
	}

	return fmt.Errorf("%s refused: %w: shared space %s was declared lost at %s (%s); "+
		"delete the snapshot and restore the data from a backup into a pool on working storage",
		what, errSpaceLost, space, obj.Spec.Lost.At.UTC().Format(time.RFC3339), obj.Spec.Lost.Pool)
}

// errSharedTakeOpen is a take that did not end within sharedTakeWait.
var errSharedTakeOpen = errors.New("the snapshot is not taken yet")

// prepareSharedCreate makes snap a shared snapshot of space, and says on
// stderr that the nodes the operator named are ignored: the snapshot is
// one copy on the LUN (S40).
func prepareSharedCreate(run *runContext, snap *apiv1.Snapshot, space string, asked bool) {
	store.PrepareSharedSnapshot(snap, space)

	if asked {
		fmt.Fprintf(run.Err, "the node list was ignored: a snapshot of a shared pool is one copy on the LUN, "+
			"listed on every node of shared space %s that is not fenced\n", space)
	}
}

// refuseMixedBatch refuses a batch with a running qcow2 volume beside
// entries of other pools (S24), as the REST door does: the suspend group
// of the others would freeze them while the volume goes on writing.
func refuseMixedBatch(ctx context.Context, run *runContext, sharedRDs []string, mixed bool) error {
	shared, ok := run.Store.(store.SharedStore)
	if !mixed || len(sharedRDs) == 0 || !ok {
		return nil
	}

	running, err := take.RunningVolumes(ctx, shared, sharedRDs)
	if err != nil {
		return fmt.Errorf("read the shared volumes of the batch: %w", err)
	}

	if running > 0 {
		return fmt.Errorf("snapshot refused: %w; a running qcow2 volume is not cut beside the suspend group of other pools",
			take.ErrGroupAcrossNodes)
	}

	return nil
}

// showSharedNodes fills the nodes a shared snapshot is restorable on, and
// the space's pool on each, the way every reader sees them (S12).
func showSharedNodes(ctx context.Context, run *runContext, snap *apiv1.Snapshot) error {
	one := []apiv1.Snapshot{*snap}

	err := store.ShowSharedSnapshotNodes(ctx, run.Store, one)
	if err != nil {
		return fmt.Errorf("read the nodes of shared snapshot %s: %w", snap.Name, err)
	}

	*snap = one[0]

	return nil
}

// awaitSharedRestore waits for the controller to restore the shared
// volumes rdName declares from snap, when snap is shared.
func awaitSharedRestore(ctx context.Context, run *runContext, rdName string, snap *apiv1.Snapshot) error {
	if snap.SharedSpaceID == "" {
		return nil
	}

	err := take.AwaitRestore(ctx, run.Store, rdName, 0)
	if err != nil {
		return fmt.Errorf("restore %s onto %s: %w", snap.Name, rdName, err)
	}

	return nil
}

// awaitSharedTake waits for the take of a shared snapshot to end: nil
// once it is SUCCESSFUL, or the refusal or failure of the controller.
func awaitSharedTake(ctx context.Context, run *runContext, rdName, snapName string) error {
	ctx, cancel := context.WithTimeout(ctx, sharedTakeWait)
	defer cancel()

	for {
		snap, err := run.Store.Snapshots().Get(ctx, rdName, snapName)

		switch {
		case err != nil && ctx.Err() == nil:
			return fmt.Errorf("read snapshot %s of %s: %w", snapName, rdName, err)
		case err != nil:
		case slices.Contains(snap.Flags, apiv1.SnapshotFlagSuccessful):
			return nil
		case snap.AbortReason != "":
			return fmt.Errorf("%w: %s", errSharedSnapshotRefused, snap.AbortReason)
		case slices.Contains(snap.Flags, apiv1.SnapshotFlagFailedDeployment):
			return fmt.Errorf("%w: the take failed", errSharedSnapshotRefused)
		}

		select {
		case <-ctx.Done():
			return fmt.Errorf("%w: its take did not end in %s", errSharedTakeOpen, sharedTakeWait)
		case <-time.After(sharedTakePoll):
		}
	}
}

// sharedClonePlacement returns the nodes of snap, a shared snapshot of
// src with its nodes shown, that hold a replica of src: a clone is
// placed where its source is, in its shared space.
func sharedClonePlacement(ctx context.Context, run *runContext, srcName string, snap *apiv1.Snapshot) ([]string, error) {
	replicas, err := run.Store.Resources().ListByDefinition(ctx, srcName)
	if err != nil {
		return nil, fmt.Errorf("list replicas of %s: %w", srcName, err)
	}

	var nodes []string

	for _, node := range snap.Nodes {
		if slices.ContainsFunc(replicas, func(res apiv1.Resource) bool { return naming.Same(res.NodeName, node) }) {
			nodes = append(nodes, node)
		}
	}

	return nodes, nil
}
