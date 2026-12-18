// SPDX-License-Identifier: Apache-2.0

package linstormigrate

import (
	"bytes"
	"strings"
	"testing"

	"github.com/cozystack/blockstor/pkg/storage/zfs"
	"github.com/cozystack/blockstor/pkg/validate"
)

func TestReportOrphanSnapshotBackingStorage(t *testing.T) {
	const resource, snapshot, pool = "PVC-ORPHAN", "DAILY", "DATA"

	dump := &Dump{
		ResourceDefinitions: []ResourceDefinitionRow{
			{ResourceName: resource, ResourceDspName: "Backup_DB"},
			{ResourceName: resource, SnapshotName: snapshot, SnapshotDspName: "Nightly", ResourceFlags: snapDfnFlagSuccessful},
			{ResourceName: "UNRELATED", SnapshotName: "OTHER", ResourceFlags: snapDfnFlagSuccessful},
		},
		VolumeDefinitions: []VolumeDefinitionRow{
			{ResourceName: resource, SnapshotName: snapshot, VlmNr: 2, VlmSize: 65536},
		},
		Resources: []ResourceRow{
			{ResourceName: resource, SnapshotName: snapshot, NodeName: "NODE-B"},
			{ResourceName: resource, SnapshotName: snapshot, NodeName: "NODE-C"},
		},
		LayerResourceIDs: []LayerResourceIDRow{
			{LayerResourceID: 1, LayerResourceKind: "STORAGE", NodeName: "NODE-A", ResourceName: resource, SnapshotName: snapshot},
			{LayerResourceID: 2, LayerResourceKind: "STORAGE", NodeName: "NODE-B", ResourceName: resource, SnapshotName: snapshot},
		},
		LayerStorageVolumes: []LayerStorageVolumeRow{
			{LayerResourceID: 1, VlmNr: 2, StorPoolName: pool, ProviderKind: providerKindZFSThin},
			{LayerResourceID: 2, VlmNr: 2, StorPoolName: pool, ProviderKind: providerKindZFS},
		},
		PropsContainers: []PropsContainerRow{
			{PropsInstance: "/STOR_POOLS/NODE-A/DATA", PropKey: validate.PropStorPoolName, PropValue: "tank/volumes"},
			{PropsInstance: "/SNAPS/NODE-A/PVC-ORPHAN/DAILY", PropKey: zfs.RenameSuffixProp, PropValue: "renamed"},
		},
	}

	res, err := Convert(dump)
	if err != nil {
		t.Fatalf("convert dump: %v", err)
	}

	if len(res.Snapshots) != 0 || len(res.orphanSnapshots) != 1 {
		t.Fatalf("got %d converted snapshots and %d orphans, want 0 and 1", len(res.Snapshots), len(res.orphanSnapshots))
	}

	var report bytes.Buffer
	if err := WriteReport(&report, res); err != nil {
		t.Fatalf("write report: %v", err)
	}

	for _, line := range []string{
		"orphan snapshots (parent definitions have no live volumes):",
		"  Backup_DB/Nightly",
		"NODE-A: tank/volumes/_deleted_Backup_DB_00002_renamed@Nightly",
		"NODE-B: volume 2, storage pool DATA (ZFS), snapshot path unknown",
		"NODE-C: snapshot path unknown",
	} {
		if !strings.Contains(report.String(), line) {
			t.Errorf("missing %q in report:\n%s", line, report.String())
		}
	}
}
