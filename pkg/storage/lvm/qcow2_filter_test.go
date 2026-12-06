// SPDX-License-Identifier: Apache-2.0

package lvm_test

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/cozystack/blockstor/pkg/qsd/hostdev"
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

// filterPattern is one entry of an LVM filter: 'a|regex|' or 'r|regex|'.
var filterPattern = regexp.MustCompile(`'([ar])\|([^|]*)\|'`)

// accepts applies an LVM device filter to a device path as LVM does: the
// first pattern that matches decides, and a path no pattern matches is
// accepted.
func accepts(t *testing.T, filter, path string) bool {
	t.Helper()

	for _, entry := range filterPattern.FindAllStringSubmatch(filter, -1) {
		re, err := regexp.Compile(entry[2])
		if err != nil {
			t.Fatalf("pattern %q: %v", entry[2], err)
		}

		if re.MatchString(path) {
			return entry[1] == "a"
		}
	}

	return true
}

// X12: the filter blockstor's own LVM commands run with, built from the
// VDUSE disks a node's sysfs lists, rejects those disks and their
// partitions, every consumer device, DRBD and zvols, and nothing else:
// a host's own virtio disk with the next letter, its partitions, SCSI
// disks, multipath maps and LVs stay visible.
func TestTheFilterRejectsEveryVolumeDevice(t *testing.T) {
	t.Parallel()

	sys := t.TempDir()

	for _, dev := range []string{hostdev.VDUSEPrefix + "pvc-1/virtio3/block/vdc", hostdev.VDUSEPrefix + "pvc-2/virtio5/block/vdf"} {
		err := os.MkdirAll(filepath.Join(sys, "bus", "vdpa", "devices", dev), 0o755)
		if err != nil {
			t.Fatal(err)
		}
	}

	filter := lvm.FilterFor(hostdev.Disks(sys), true)

	for _, path := range []string{
		"/dev/vdc", "/dev/vdc1", "/dev/vdc15", "/dev/vdf", "/dev/vdf2",
		"/dev/mapper/" + hostdev.DMPrefix + "pvc-1", "/dev/mapper/" + hostdev.DMPrefix + "pvc-2-0",
		"/dev/drbd1000", "/dev/zd0",
	} {
		if accepts(t, filter, path) {
			t.Errorf("%s is scanned under %s", path, filter)
		}
	}

	for _, path := range []string{
		"/dev/vda", "/dev/vda1", "/dev/vdb", "/dev/vdd", "/dev/vdcc", "/dev/vdcc1", "/dev/vde",
		"/dev/sdb", "/dev/sdb1", "/dev/nvme0n1", "/dev/mapper/mpatha", "/dev/mapper/vg-lv", "/dev/dm-3",
	} {
		if !accepts(t, filter, path) {
			t.Errorf("%s is not scanned under %s", path, filter)
		}
	}

	if strings.Contains(filter, "'r|^/dev/vd|'") || strings.Contains(filter, "'r|^/dev/vd[") {
		t.Fatalf("the filter hides every virtio disk: %s", filter)
	}
}
