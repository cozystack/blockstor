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
	"strings"
	"time"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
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
		return fmt.Errorf("snapshot refused: %w", take.ErrMixedRunning)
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

// sharedTake is how the take of one shared snapshot ended.
type sharedTake struct {
	pair   snapshotPair
	ended  bool
	failed bool
	flag   string
	reason string
	code   string
}

// refused reports a take the controller refused before its first write
// (S47), which leaves nothing, as when a door checked it itself.
func (t *sharedTake) refused() bool {
	return t.failed && crdv1alpha1.IsSnapshotRefusalReason(t.code)
}

// awaitSharedTakes waits, within sharedTakeWait, for the takes of the
// shared snapshots pairs to end, as the REST door waits before it
// answers.
func awaitSharedTakes(ctx context.Context, run *runContext, pairs []snapshotPair) ([]sharedTake, error) {
	ctx, cancel := context.WithTimeout(ctx, sharedTakeWait)
	defer cancel()

	takes := make([]sharedTake, len(pairs))
	for i := range pairs {
		takes[i].pair = pairs[i]
	}

	for {
		open := 0

		for i := range takes {
			if takes[i].ended {
				continue
			}

			err := readSharedTake(ctx, run, &takes[i])
			if err != nil && ctx.Err() == nil {
				return nil, err
			}

			if !takes[i].ended {
				open++
			}
		}

		if open == 0 {
			return takes, nil
		}

		select {
		case <-ctx.Done():
			return takes, nil
		case <-time.After(sharedTakePoll):
		}
	}
}

// readSharedTake records in take how its snapshot's take ended, if it
// did.
func readSharedTake(ctx context.Context, run *runContext, shot *sharedTake) error {
	snap, err := run.Store.Snapshots().Get(ctx, shot.pair.resource, shot.pair.snapshot)
	if err != nil {
		return fmt.Errorf("read snapshot %s of %s: %w", shot.pair.snapshot, shot.pair.resource, err)
	}

	if slices.Contains(snap.Flags, apiv1.SnapshotFlagSuccessful) {
		shot.ended = true

		return nil
	}

	if i := slices.IndexFunc(snap.Flags, isFailedTakeFlag); i >= 0 {
		shot.ended, shot.failed = true, true
		shot.flag, shot.reason, shot.code = snap.Flags[i], snap.AbortReason, snap.AbortCode
	}

	return nil
}

// isFailedTakeFlag reports a flag that records a failed take.
func isFailedTakeFlag(flag string) bool {
	return flag == apiv1.SnapshotFlagFailedDeployment || flag == apiv1.SnapshotFlagFailedDisconnect ||
		flag == crdv1alpha1.SnapshotStatusFlagFailed
}

// sharedRefusedError is a shared snapshot request the controller refused,
// with the message the REST door answers.
type sharedRefusedError struct{ message string }

func (e sharedRefusedError) Error() string { return e.message }

func (sharedRefusedError) Unwrap() error { return errSharedSnapshotRefused }

// sharedTakesOutcome is the end of a snapshot request with the shared
// takes takes, as the REST door answers it: a refusal deletes every
// snapshot of the request and fails it with the refusal; a failed take
// fails it with the take's abort; a take still running is said on stderr.
// what names a request of one snapshot; empty names a batch.
func sharedTakesOutcome(ctx context.Context, run *runContext, takes []sharedTake, created []snapshotPair, what string) error {
	refused := slices.IndexFunc(takes, func(t sharedTake) bool { return t.refused() })
	if refused >= 0 {
		rollbackSnapshots(ctx, run, created)

		return sharedRefusedError{message: refusalMessage(takes, what)}
	}

	var failures []error

	for i := range takes {
		shot := &takes[i]

		switch {
		case shot.failed:
			message := "snapshot " + shot.pair.resource + "/" + shot.pair.snapshot + " aborted (" + shot.flag + ")"
			if shot.reason != "" {
				message += ": " + shot.reason
			}

			failures = append(failures, fmt.Errorf("%w: %s", errSharedSnapshotRefused, message))
		case !shot.ended:
			fmt.Fprintf(run.Err, "snapshot %s/%s is still being taken; `snapshot list` shows how it ends\n",
				shot.pair.resource, shot.pair.snapshot)
		}
	}

	return errors.Join(failures...)
}

// awaitSharedCreate waits for the takes of the shared snapshots pairs a
// request created and ends the request as the REST door answers it.
func awaitSharedCreate(ctx context.Context, run *runContext, pairs []snapshotPair, what string) error {
	takes, err := awaitSharedTakes(ctx, run, pairs)
	if err != nil {
		return err
	}

	return sharedTakesOutcome(ctx, run, takes, pairs, what)
}

// refusalMessage is the REST door's message for the refused takes.
func refusalMessage(takes []sharedTake, what string) string {
	var parts []string

	for i := range takes {
		shot := &takes[i]
		if !shot.refused() {
			continue
		}

		if what != "" {
			return what + " refused: " + shot.reason
		}

		if shot.code == crdv1alpha1.SnapshotReasonGroupAcrossNodes || shot.code == crdv1alpha1.SnapshotReasonMixedBatch {
			return "snapshot refused: " + shot.reason
		}

		parts = append(parts, shot.pair.resource+"/"+shot.pair.snapshot+": "+shot.reason)
	}

	return strings.Join(parts, "; ")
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
