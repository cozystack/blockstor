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
	"errors"
	"fmt"
	"slices"
	"strconv"

	"sigs.k8s.io/controller-runtime/pkg/client"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/finalizers"
	"github.com/cozystack/blockstor/pkg/naming"
	"github.com/cozystack/blockstor/pkg/store"
	"github.com/cozystack/blockstor/pkg/validate"
)

// classifyShared makes snap, written without the shared label, a shared
// snapshot when its definition's replicas are in a qcow2 shared pool
// (docs/shared-lun-snapshots.md S47): a door that read the pools wrote
// the label itself, kubectl or an older client did not. The snapshot is
// given the label, loses its node list, its per-node finalizers and its
// group, and gets its volume definitions when it has none. A snapshot of
// a definition in a raw shared pool is refused (S20). It reports true
// when the snapshot is no longer the per-node path's.
//
// A snapshot the per-node path has started on is left to it: the take
// it began must end there.
func (r *SnapshotReconciler) classifyShared(ctx context.Context, snap *blockstoriov1alpha1.Snapshot) (bool, error) {
	if r.Store == nil || IsSharedSnapshot(snap) || perNodeStarted(snap) {
		return false, nil
	}

	rd := snap.Spec.ResourceDefinitionName

	space, refusal, err := r.definitionSharedSpace(ctx, rd)
	if err != nil {
		return false, err
	}

	if refusal != "" {
		return true, r.stampSnapshotOutcome(ctx, snap, blockstoriov1alpha1.SnapshotStatusFlagFailed,
			blockstoriov1alpha1.SnapshotReasonNotSupported, "resource definition "+rd+": "+refusal)
	}

	if space == "" {
		return false, nil
	}

	group := snap.Spec.GroupID

	err = r.markShared(ctx, snap, space)
	if err != nil {
		return true, err
	}

	// A group written with the generic fields across this pool and others
	// fails whole (S47): its members cannot share one suspend group.
	_, err = r.failMixedGroup(ctx, group)

	return true, err
}

// definitionSharedSpace returns the shared space of rd when its replicas
// are in a qcow2 shared pool, empty for any other definition, and the
// refusal of a snapshot of one in a raw shared pool (S20).
func (r *SnapshotReconciler) definitionSharedSpace(ctx context.Context, rd string) (string, string, error) {
	replicas, err := r.Store.Resources().ListByDefinition(ctx, rd)
	if err != nil && !errors.Is(err, store.ErrNotFound) {
		return "", "", fmt.Errorf("list the replicas of %s: %w", rd, err)
	}

	pools, err := r.Store.StoragePools().List(ctx)
	if err != nil {
		return "", "", fmt.Errorf("list storage pools: %w", err)
	}

	pool, ok := validate.DefinitionSharedPool(replicas, pools)
	if !ok {
		return "", "", nil
	}

	if pool.ProviderKind != apiv1.StoragePoolKindSharedLVMQcow2 {
		return "", rawSnapshotRefusal(replicas, pools), nil
	}

	return pool.SharedSpaceID, "", nil
}

// rawSnapshotRefusal is the refusal of a snapshot of a definition in a raw
// shared pool, empty when there is none.
func rawSnapshotRefusal(replicas []apiv1.Resource, pools []apiv1.StoragePool) string {
	refusal := validate.SharedSnapshot(replicas, pools)
	if refusal == nil {
		return ""
	}

	return refusal.Error()
}

// perNodeStarted reports whether the per-node path has started a take
// of snap.
func perNodeStarted(snap *blockstoriov1alpha1.Snapshot) bool {
	return snap.Spec.SuspendIO || snap.Spec.TakeSnapshot || len(snap.Status.NodeStatus) > 0 ||
		len(snap.Status.Flags) > 0
}

// markShared writes what makes snap a shared snapshot of space.
func (r *SnapshotReconciler) markShared(ctx context.Context, snap *blockstoriov1alpha1.Snapshot, space string) error {
	if snap.Labels == nil {
		snap.Labels = map[string]string{}
	}

	snap.Labels[blockstoriov1alpha1.SnapshotLabelSharedSpace] = space
	delete(snap.Labels, snapshotGroupIDLabel)

	// A group written with the generic fields is a group of shared
	// snapshots (S46): its count is the group's.
	if _, ok := snap.Annotations[blockstoriov1alpha1.SnapshotAnnotationSharedBatch]; !ok &&
		snap.Spec.GroupID != "" && snap.Spec.GroupSize > 1 {
		if snap.Annotations == nil {
			snap.Annotations = map[string]string{}
		}

		snap.Annotations[blockstoriov1alpha1.SnapshotAnnotationSharedBatch] = snap.Spec.GroupID + ":" +
			strconv.Itoa(int(snap.Spec.GroupSize))
	}

	// A satellite of a listed node may have put its finalizer on the
	// snapshot before this write. Nothing of the snapshot is on that node,
	// the per-node path not having started (perNodeStarted), and once the
	// node list is cleared below the satellite ignores the snapshot for
	// good, its delete included, so it would never drop the key itself:
	// the keys of exactly the nodes unlisted here are dropped by name,
	// never anything else (tests/safety allowlist).
	snap.Finalizers = slices.DeleteFunc(snap.Finalizers, func(f string) bool {
		return f == finalizers.SharedSatelliteSnapshot ||
			slices.ContainsFunc(snap.Spec.Nodes, func(node string) bool { return f == finalizers.SnapshotNode(node) })
	})

	snap.Spec.Nodes, snap.Spec.GroupID, snap.Spec.GroupSize = nil, "", 0

	if len(snap.Spec.VolumeDefinitions) == 0 {
		var rd blockstoriov1alpha1.ResourceDefinition

		err := r.Get(ctx, client.ObjectKey{Name: naming.Key(snap.Spec.ResourceDefinitionName)}, &rd)
		if err != nil {
			return fmt.Errorf("read the definition of %s: %w", snap.Name, err)
		}

		for _, vd := range rd.Spec.VolumeDefinitions {
			snap.Spec.VolumeDefinitions = append(snap.Spec.VolumeDefinitions,
				blockstoriov1alpha1.SnapshotVolumeRef{VolumeNumber: vd.VolumeNumber, SizeKib: vd.SizeKib, Props: vd.Props})
		}
	}

	err := r.Update(ctx, snap)
	if err != nil {
		return fmt.Errorf("make %s a shared snapshot: %w", snap.Name, err)
	}

	return nil
}

// notPerNode reports whether snap is not the per-node path's: one being
// deleted, whose tear-down the satellites own, or one of a shared pool,
// which has no per-node copies and is SharedSnapshotReconciler's
// (docs/shared-lun-snapshots.md C15). A snapshot of a shared qcow2
// definition written without its label is classified first, before
// anything of the per-node path touches it (S47).
func (r *SnapshotReconciler) notPerNode(ctx context.Context, snap *blockstoriov1alpha1.Snapshot) (bool, error) {
	if !snap.DeletionTimestamp.IsZero() || IsSharedSnapshot(snap) {
		return true, nil
	}

	shared, err := r.classifyShared(ctx, snap)
	if shared || err != nil || snap.Spec.GroupID == "" || takeEnded(snap) {
		return shared, err
	}

	// A member of its group classified into a shared batch left the
	// group: the group mixes a qcow2 shared pool with others and fails
	// whole rather than wait for a member that never comes (S47).
	return r.failMixedGroup(ctx, snap.Spec.GroupID)
}
