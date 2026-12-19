// SPDX-License-Identifier: Apache-2.0

package hostdev_test

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/cozystack/blockstor/pkg/qsd/hostdev"
)

func TestInstallUdevRules(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()

	for range 2 {
		err := hostdev.InstallUdevRules(dir)
		if err != nil {
			t.Fatal(err)
		}
	}

	got, err := os.ReadFile(filepath.Join(dir, hostdev.UdevRulesName))
	if err != nil || string(got) != hostdev.UdevRules {
		t.Fatalf("installed %q, %v", got, err)
	}

	for _, want := range []string{`DEVPATH=="*/bsq-*"`, `ATTR{dm/name}=="bs-*"`, `OPTIONS+="nowatch"`} {
		if !strings.Contains(hostdev.UdevRules, want) {
			t.Errorf("the rules lack %s", want)
		}
	}

	if hostdev.InstallUdevRules(filepath.Join(dir, "missing")) == nil {
		t.Fatal("rules were written into a directory the host does not have")
	}
}

// sysfs builds a sysfs with the vDPA devices bsq-a (disk vdc) and other
// (disk vdd, not ours), and the dm devices dm-0 bs-pvc_00000 and dm-1
// vg-lv.
func sysfs(t *testing.T) string {
	t.Helper()

	root := t.TempDir()

	for _, dir := range []string{
		"bus/vdpa/devices/bsq-a/virtio3/block/vdc",
		"bus/vdpa/devices/other/virtio4/block/vdd",
		"class/block/dm-0/dm",
		"class/block/dm-1/dm",
	} {
		err := os.MkdirAll(filepath.Join(root, dir), 0o755)
		if err != nil {
			t.Fatal(err)
		}
	}

	for dm, name := range map[string]string{"dm-0": "bs-pvc_00000\n", "dm-1": "vg-lv\n"} {
		err := os.WriteFile(filepath.Join(root, "class/block", dm, "dm/name"), []byte(name), 0o644)
		if err != nil {
			t.Fatal(err)
		}
	}

	return root
}

func TestDisks(t *testing.T) {
	t.Parallel()

	if got := hostdev.Disks(sysfs(t)); !slices.Equal(got, []string{"vdc"}) {
		t.Fatalf("disks %v", got)
	}

	if got := hostdev.Disks(t.TempDir()); len(got) != 0 {
		t.Fatalf("disks without a vDPA bus %v", got)
	}
}

func TestIsVolumeDevice(t *testing.T) {
	t.Parallel()

	root := sysfs(t)

	for kname, want := range map[string]bool{
		"vdc": true, "vdc1": true, "vdc12": true,
		"vdca": false, "vdd": false, "vda": false, "sda": false,
		"dm-0": true, "dm-1": false, "dm-9": false, "": false,
	} {
		if got := hostdev.IsVolumeDevice(root, kname); got != want {
			t.Errorf("%q: %v, want %v", kname, got, want)
		}
	}
}

func TestIsVolumeDevpath(t *testing.T) {
	t.Parallel()

	if !hostdev.IsVolumeDevpath("/devices/virtual/vduse/bsq-a/bsq-a/virtio3/block/vdc") {
		t.Fatal("a VDUSE disk of a volume is not recognised")
	}

	if hostdev.IsVolumeDevpath("/devices/pci0000:00/0000:00:04.0/virtio1/block/vda") {
		t.Fatal("a host virtio disk is taken for a volume")
	}
}
