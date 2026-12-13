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
	"strconv"
	"strings"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/naming"
)

// PrepareSharedSnapshot makes snap a shared snapshot of space, the way
// every door writes one (docs/shared-lun-snapshots.md S47): no nodes and
// no group of the per-node path, and none of the annotations the
// controller decides, the cut and the plans of the take, nor a batch,
// which the door sets afterwards when it writes one.
func PrepareSharedSnapshot(snap *apiv1.Snapshot, space string) {
	for key := range snap.Annotations {
		if key == crdv1alpha1.SnapshotAnnotationSharedCut || key == crdv1alpha1.SnapshotAnnotationSharedBatch ||
			strings.HasPrefix(key, crdv1alpha1.SnapshotAnnotationSharedTakePrefix) {
			delete(snap.Annotations, key)
		}
	}

	snap.SharedSpaceID, snap.Nodes = space, nil
	snap.GroupID, snap.GroupSize = "", 0
}

// SetSharedBatch records on the shared snapshots of a checked batch with
// more than one of them the batch they are taken in (S46): the batch is
// all or nothing after its write too, so none of them is SUCCESSFUL
// unless every one of them is, and a failed one takes the others down.
// A batch with one shared entry needs no record: its take is the
// snapshot's own.
func SetSharedBatch(snaps []apiv1.Snapshot, groupID string) {
	shared := 0

	for i := range snaps {
		if snaps[i].SharedSpaceID != "" {
			shared++
		}
	}

	for i := range snaps {
		if snaps[i].SharedSpaceID == "" {
			continue
		}

		delete(snaps[i].Annotations, crdv1alpha1.SnapshotAnnotationSharedBatch)

		if shared < 2 {
			continue
		}

		if snaps[i].Annotations == nil {
			snaps[i].Annotations = map[string]string{}
		}

		snaps[i].Annotations[crdv1alpha1.SnapshotAnnotationSharedBatch] = groupID + ":" + strconv.Itoa(shared)
	}
}

// ShowSharedSnapshotNodes fills the nodes of every shared snapshot in
// snaps, computed when read (S12): the nodes of its space that have a
// pool of it and are not fenced, each with the space's pool there. The
// data is on the LUN, so any of them can restore it, and a restore
// stays in the space (S10).
func ShowSharedSnapshotNodes(ctx context.Context, st Store, snaps []apiv1.Snapshot) error {
	nodes := map[string][]string{}
	pools := map[string]map[string]string{}

	for i := range snaps {
		snap := &snaps[i]

		space := snap.SharedSpaceID
		if space == "" {
			continue
		}

		if _, ok := nodes[space]; !ok {
			members, byNode, err := SharedSpaceNodes(ctx, st, space)
			if err != nil {
				return err
			}

			nodes[space], pools[space] = members, byNode
		}

		snap.Nodes = slices.Clone(nodes[space])
		perNode := make([]apiv1.SnapshotPerNode, 0, len(snap.Nodes))

		for _, entry := range SnapshotPerNode(snap.Name, snap.Nodes, snap.VolumeDefinitions) {
			entry.StoragePool = pools[space][naming.Key(entry.NodeName)]
			perNode = append(perNode, entry)
		}

		snap.Snapshots = perNode
	}

	return nil
}

// SharedSpaceNodes returns the nodes with a SHARED_LVM_QCOW2 pool of
// space that are not fenced, sorted, and the pool of each by node key;
// none for a lost space.
func SharedSpaceNodes(ctx context.Context, st Store, space string) ([]string, map[string]string, error) {
	pools, err := st.StoragePools().List(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("list storage pools: %w", err)
	}

	fenced := map[string]bool{}

	if shared, ok := st.(SharedStore); ok {
		obj, err := shared.SharedSpaces().Get(ctx, space)
		if err != nil && !errors.Is(err, ErrNotFound) {
			return nil, nil, fmt.Errorf("read shared space %s: %w", space, err)
		}

		// A lost space's snapshots are on no node: nothing reads its LUN
		// (docs/shared-lun-snapshots.md, the lost space).
		if obj.Spec.Lost != nil {
			return nil, map[string]string{}, nil
		}

		for _, member := range obj.Spec.Members {
			fenced[naming.Key(member.Node)] = member.Fenced
		}
	}

	var out []string

	byNode := map[string]string{}

	for i := range pools {
		pool := &pools[i]

		key := naming.Key(pool.NodeName)
		if pool.SharedSpaceID != space || pool.ProviderKind != apiv1.StoragePoolKindSharedLVMQcow2 || fenced[key] || byNode[key] != "" {
			continue
		}

		byNode[key] = pool.StoragePoolName
		out = append(out, pool.NodeName)
	}

	slices.Sort(out)

	return out, byNode, nil
}

// SnapshotPerNode builds the per-node entries of a snapshot on nodes,
// one SnapshotVolume per volume definition each, so a reader sees what
// a satellite took on every node.
func SnapshotPerNode(name string, nodes []string, vds []apiv1.SnapshotVolumeDef) []apiv1.SnapshotPerNode {
	out := make([]apiv1.SnapshotPerNode, 0, len(nodes))

	vols := make([]apiv1.SnapshotVolume, 0, len(vds))
	for i := range vds {
		vols = append(vols, apiv1.SnapshotVolume{VolumeNumber: vds[i].VolumeNumber})
	}

	for _, node := range nodes {
		entry := apiv1.SnapshotPerNode{SnapshotName: name, NodeName: node}

		if len(vols) > 0 {
			// Per-node entries must not share one backing array.
			entry.SnapshotVolumes = append([]apiv1.SnapshotVolume(nil), vols...)
		}

		out = append(out, entry)
	}

	return out
}
