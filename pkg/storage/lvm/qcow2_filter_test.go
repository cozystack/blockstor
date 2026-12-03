// SPDX-License-Identifier: Apache-2.0

package lvm_test

import (
	"testing"

	"github.com/cozystack/blockstor/pkg/storage/lvm"
)

// docs/shared-lun-qcow2.md 9.2, R1: on a node with qcow2 volumes, LVM
// does not scan their consumer devices nor their VDUSE disks and the
// partitions of those; a host's own virtio disks stay scanned. A node
// without them keeps the filter every other test pins.
func TestFilterForQcow2Devices(t *testing.T) {
	t.Parallel()

	if got := lvm.FilterFor(nil, false); got != lvm.ConfigFilter {
		t.Fatalf("without devices: %s", got)
	}

	want := `devices { filter=['r|^/dev/drbd|','r|^/dev/zd|','r|^/dev/mapper/bs-|','r|^/dev/vdc[0-9]*$|','r|^/dev/vde[0-9]*$|'] }`
	if got := lvm.FilterFor([]string{"vdc", "vde"}, true); got != want {
		t.Fatalf("with devices:\n got %s\nwant %s", got, want)
	}

	want = `devices { filter=['r|^/dev/drbd|','r|^/dev/zd|','r|^/dev/mapper/bs-|'] }`
	if got := lvm.FilterFor(nil, true); got != want {
		t.Fatalf("with consumer devices only: %s", got)
	}
}
