// SPDX-License-Identifier: Apache-2.0

package linstormigrate

import (
	"bytes"
	"cmp"
	"fmt"
	"maps"
	"slices"
	"strings"

	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/storage/zfs"
	"github.com/cozystack/blockstor/pkg/validate"
)

type orphanSnapshotKey struct {
	rd, snap string
}

type orphanSnapshot struct {
	rd, name     string
	pathInferred bool
	locations    map[string][]string // node display name → backing storage from the dump
}

// An offline dump can locate recorded storage but cannot confirm that it
// still exists or measure how much disk space its snapshots retain.
func (c *converter) orphanSnapshotReport() []orphanSnapshot {
	if len(c.orphanSnapshots) == 0 {
		return nil
	}

	for _, row := range c.dump.Resources {
		key := orphanSnapshotKey{rd: row.ResourceName, snap: row.SnapshotName}
		if snap := c.orphanSnapshots[key]; snap != nil {
			snap.locations[c.displayNode(row.NodeName)] = nil
		}
	}

	layers := map[int32]*LayerResourceIDRow{}

	for i := range c.dump.LayerResourceIDs {
		layer := &c.dump.LayerResourceIDs[i]

		key := orphanSnapshotKey{rd: layer.ResourceName, snap: layer.SnapshotName}
		if layer.LayerResourceKind == apiv1.LayerKindStorage && c.orphanSnapshots[key] != nil {
			layers[layer.LayerResourceID] = layer
		}
	}

	for i := range c.dump.LayerStorageVolumes {
		volume := &c.dump.LayerStorageVolumes[i]

		layer := layers[volume.LayerResourceID]
		if layer == nil || volume.ProviderKind == apiv1.StoragePoolKindDiskless {
			continue
		}

		snap := c.orphanSnapshots[orphanSnapshotKey{rd: layer.ResourceName, snap: layer.SnapshotName}]
		node := c.displayNode(layer.NodeName)
		snap.locations[node] = append(snap.locations[node], c.orphanSnapshotLocation(snap, layer, volume))
	}

	report := make([]orphanSnapshot, 0, len(c.orphanSnapshots))
	for _, snap := range c.orphanSnapshots {
		report = append(report, *snap)
	}

	slices.SortFunc(report, func(a, b orphanSnapshot) int {
		if byRD := cmp.Compare(a.rd, b.rd); byRD != 0 {
			return byRD
		}

		return cmp.Compare(a.name, b.name)
	})

	return report
}

func (c *converter) orphanSnapshotLocation(snap *orphanSnapshot, layer *LayerResourceIDRow, volume *LayerStorageVolumeRow) string {
	props := c.props.StorPool(layer.NodeName, volume.StorPoolName)

	pool := zfsSnapshotPool(volume.ProviderKind, props)
	if pool == "" {
		return fmt.Sprintf("volume %d, storage pool %s (%s), snapshot path unknown",
			volume.VlmNr, displayName(c.poolDsp[volume.StorPoolName], volume.StorPoolName), volume.ProviderKind)
	}

	dataset := fmt.Sprintf("%s%s_%05d", snap.rd, layer.LayerResourceSuffix, volume.VlmNr)

	suffix := c.props.Snapshot(layer.NodeName, layer.ResourceName, layer.SnapshotName)[zfs.RenameSuffixProp]
	if suffix != "" {
		dataset = "_deleted_" + dataset + "_" + suffix
	}

	path := fmt.Sprintf("%s/%s@%s", strings.TrimRight(pool, "/"), dataset, snap.name)
	if snap.pathInferred {
		path += " (inferred from a dump key; verify display spelling)"
	}

	return path
}

func zfsSnapshotPool(kind string, props map[string]string) string {
	var keys []string

	switch kind {
	case providerKindZFS:
		keys = []string{validate.PropZPool, validate.PropZPoolThin, validate.PropStorPoolName}
	case providerKindZFSThin:
		keys = []string{validate.PropZPoolThin, validate.PropZPool, validate.PropStorPoolName}
	}

	for _, key := range keys {
		if value := props[key]; value != "" {
			return value
		}
	}

	return ""
}

func writeOrphanSnapshots(buf *bytes.Buffer, snapshots []orphanSnapshot) {
	if len(snapshots) == 0 {
		return
	}

	fmt.Fprintln(buf, "orphan snapshots (parent definitions have no live volumes):")

	for _, snap := range snapshots {
		fmt.Fprintf(buf, "  %s/%s\n", snap.rd, snap.name)
		nodes := slices.Sorted(maps.Keys(snap.locations))

		if len(nodes) == 0 {
			fmt.Fprintln(buf, "    no placement recorded in the dump")
		}

		for _, node := range nodes {
			locations := snap.locations[node]
			if len(locations) == 0 {
				fmt.Fprintf(buf, "    %s: snapshot path unknown\n", node)

				continue
			}

			for _, location := range slices.Compact(slices.Sorted(slices.Values(locations))) {
				fmt.Fprintf(buf, "    %s: %s\n", node, location)
			}
		}
	}

	fmt.Fprintln(buf, "  Verify these snapshots in LINSTOR or on their storage nodes before cleanup. See docs/linstor-migration.md.")
}
