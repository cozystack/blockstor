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

// vduseSys is a sysfs root that lists VDUSE disks, each given as
// <volume>/<virtio device>/<disk>.
func vduseSys(t *testing.T, disks ...string) string {
	t.Helper()

	sys := t.TempDir()

	for _, disk := range disks {
		vol, rest, _ := strings.Cut(disk, "/")
		virtio, name, _ := strings.Cut(rest, "/")

		err := os.MkdirAll(filepath.Join(sys, "bus", "vdpa", "devices", hostdev.VDUSEPrefix+vol, virtio, "block", name), 0o755)
		if err != nil {
			t.Fatal(err)
		}
	}

	return sys
}

// mapperDir is a /dev/mapper with the given device names.
func mapperDir(t *testing.T, names ...string) string {
	t.Helper()

	dir := t.TempDir()

	for _, name := range names {
		err := os.WriteFile(filepath.Join(dir, name), nil, 0o600)
		if err != nil {
			t.Fatal(err)
		}
	}

	return dir
}

// sysBlock is a /sys/block whose loop devices are backed by the given
// files, by device name.
func sysBlock(t *testing.T, loops map[string]string) string {
	t.Helper()

	dir := t.TempDir()

	for name, backing := range loops {
		err := os.MkdirAll(filepath.Join(dir, name, "loop"), 0o755)
		if err != nil {
			t.Fatal(err)
		}

		err = os.WriteFile(filepath.Join(dir, name, "loop", "backing_file"), []byte(backing+"\n"), 0o600)
		if err != nil {
			t.Fatal(err)
		}
	}

	return dir
}

// docs/shared-lun-qcow2.md 9.2, R1: on a node with qcow2 volumes, LVM
// does not scan their consumer devices nor their VDUSE disks and the
// partitions of those; a host's own virtio disks stay scanned. A node
// without them keeps the filter every other test pins.
func TestFilterForQcow2Devices(t *testing.T) {
	t.Parallel()

	if got := lvm.FilterIn(t.TempDir(), vduseSys(t), mapperDir(t)); got != lvm.ConfigFilter {
		t.Fatalf("without devices: %s", got)
	}

	want := `devices { filter=['r|^/dev/mapper/bs-|','r|^/dev/vdc[0-9]*$|','r|^/dev/vde[0-9]*$|',` +
		`'r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 }`
	if got := lvm.FilterIn(t.TempDir(), vduseSys(t, "pvc-1/virtio3/vdc", "pvc-2/virtio5/vde"),
		mapperDir(t, hostdev.DMPrefix+"pvc-1")); got != want {
		t.Fatalf("with devices:\n got %s\nwant %s", got, want)
	}

	want = `devices { filter=['r|^/dev/mapper/bs-|','r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 }`
	if got := lvm.FilterIn(t.TempDir(), vduseSys(t), mapperDir(t, hostdev.DMPrefix+"pvc-1")); got != want {
		t.Fatalf("with consumer devices only: %s", got)
	}
}

// The filter of a node with kubelet block-volume loops and qcow2
// volumes rejects both, and the base devices, in one filter that turns
// the devices file off once: neither kind of reject is lost to the
// other.
func TestTheFilterRejectsKubeletLoopsAndQcow2DevicesTogether(t *testing.T) {
	t.Parallel()

	filter := lvm.FilterIn(
		sysBlock(t, map[string]string{
			"loop18": "/var/lib/kubelet/plugins/kubernetes.io/csi/volumeDevices/pvc-x/dev/uuid",
			"loop0":  "/var/tmp/pool.img",
		}),
		vduseSys(t, "pvc-1/virtio3/vdc"),
		mapperDir(t, hostdev.DMPrefix+"pvc-1"),
	)

	want := `devices { filter=['r|^/dev/loop18$|','r|^/dev/mapper/bs-|','r|^/dev/vdc[0-9]*$|',` +
		`'r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 }`
	if filter != want {
		t.Fatalf("filter:\n got %s\nwant %s", filter, want)
	}

	for _, path := range []string{
		"/dev/loop18", "/dev/mapper/" + hostdev.DMPrefix + "pvc-1", "/dev/vdc", "/dev/vdc1", "/dev/drbd1000", "/dev/zd0",
	} {
		if accepts(t, filter, path) {
			t.Errorf("%s is scanned under %s", path, filter)
		}
	}

	for _, path := range []string{"/dev/loop0", "/dev/vda", "/dev/sdb", "/dev/mapper/vg-lv"} {
		if !accepts(t, filter, path) {
			t.Errorf("%s is not scanned under %s", path, filter)
		}
	}

	if n := strings.Count(filter, "use_devicesfile=0"); n != 1 {
		t.Fatalf("use_devicesfile=0 %d times in %s", n, filter)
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

	filter := lvm.FilterIn(t.TempDir(), vduseSys(t, "pvc-1/virtio3/vdc", "pvc-2/virtio5/vdf"),
		mapperDir(t, hostdev.DMPrefix+"pvc-1"))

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
