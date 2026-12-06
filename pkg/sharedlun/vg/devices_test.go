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

package vg_test

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/cozystack/blockstor/pkg/qsd/hostdev"
	"github.com/cozystack/blockstor/pkg/sharedlun/vg"
	"github.com/cozystack/blockstor/pkg/storage"
)

// sysBlock builds a /sys/class/block with the given entries; a non-empty
// target makes the entry a link to it.
func sysBlock(t *testing.T, entries map[string]string) string {
	t.Helper()

	dir := t.TempDir()

	for name, target := range entries {
		var err error
		if target == "" {
			err = os.WriteFile(filepath.Join(dir, name), nil, 0o600)
		} else {
			err = os.Symlink(target, filepath.Join(dir, name))
		}

		if err != nil {
			t.Fatal(err)
		}
	}

	return dir
}

func label(fx *storage.FakeExec, dev, uuid string) {
	fx.Responses["blkid -p -o export /dev/"+dev] = storage.FakeResponse{
		Stdout: []byte("DEVNAME=/dev/" + dev + "\nUUID=" + uuid + "\nTYPE=LVM2_member\n"),
	}
}

// D8: the PV is found by its UUID on a disk; the same label inside an
// active LV (dm-*) or a VDUSE export is a guest's and is not looked at.
func TestResolveSkipsConsumerDevices(t *testing.T) {
	t.Parallel()

	fx := storage.NewFakeExec()
	label(fx, "sdb", "pv-a")
	label(fx, "dm-3", "pv-a")
	label(fx, "vda", "pv-a")

	devices := &vg.SysfsDevices{Exec: fx, SysBlock: sysBlock(t, map[string]string{
		"sda": "", "sdb": "", "dm-3": "",
		"vda": "../../devices/virtual/vduse/bsvol/vdpa0/virtio1/block/vda",
	})}

	devs, err := devices.Resolve(t.Context(), []string{"pv-a"})
	if err != nil || !slices.Equal(devs, []string{"/dev/sdb"}) {
		t.Fatalf("got %v, %v", devs, err)
	}

	for _, call := range fx.CallsSnapshot() {
		if slices.Contains(call.Args, "/dev/dm-3") || slices.Contains(call.Args, "/dev/vda") {
			t.Fatalf("probed %v", call.Args)
		}
	}
}

// R1 (stand p2/m2): only devices that may be a LUN's PV are read. The
// device-mapper device of a qcow2 volume (bs-*, an empty dm UUID) and a
// VDUSE export are a consumer's: a read of them blocks behind the VM's
// I/O on an armed standby device and takes the image from the VM. Nor
// are loop devices, LVs, or dm devices that are not multipath maps.
func TestScanReadsOnlyCandidateDevices(t *testing.T) {
	t.Parallel()

	fx := storage.NewFakeExec()
	sys := t.TempDir()

	// entry adds a device: a link to target, or a directory with the dm
	// UUID dmUUID ("-" for none).
	entry := func(name, target, dmUUID string) {
		t.Helper()

		var err error

		switch {
		case target != "":
			err = os.Symlink(target, filepath.Join(sys, name))
		case dmUUID == "-":
			err = os.MkdirAll(filepath.Join(sys, name), 0o755)
		default:
			err = os.MkdirAll(filepath.Join(sys, name, "dm"), 0o755)
			if err == nil {
				err = os.WriteFile(filepath.Join(sys, name, "dm", "uuid"), []byte(dmUUID+"\n"), 0o600)
			}
		}

		if err != nil {
			t.Fatal(err)
		}

		label(fx, name, "pv-"+name)
	}

	allowed := []string{"sdb", "sdc1", "vdb", "nvme0n1", "nvme0n1p2", "dm-1", "dm-2"}
	entry("sdb", "../../devices/pci0000:00/0000:00:05.0/host2/target2:0:0/2:0:0:1/block/sdb", "-")
	entry("sdc1", "", "-")
	entry("vdb", "../../devices/pci0000:00/0000:00:04.0/virtio2/block/vdb", "-")
	entry("nvme0n1", "", "-")
	entry("nvme0n1p2", "", "-")
	entry("dm-1", "", "mpath-3600140512345")
	entry("dm-2", "", "part1-mpath-3600140512345")

	// The bs-* device of a qcow2 volume: a dm device with an empty UUID.
	entry("dm-5", "", "")
	// An LV, a crypt mapping, a dm device whose UUID cannot be read.
	entry("dm-6", "", "LVM-abcdef")
	entry("dm-7", "", "CRYPT-LUKS2-abc")
	entry("dm-8", "", "-")
	// A VDUSE export, which is a vd disk on the vdpa bus.
	entry("vdc", "../../devices/virtual/vduse/bs-pvc-1/vdpa0/virtio3/block/vdc", "-")
	entry("vde", "../../devices/virtual/vduse/bs-pvc-2/bs-pvc-2/virtio5/block/vde", "-")
	// Their partitions, and those of a disk under the VDUSE prefix.
	entry("vdc1", "../../devices/virtual/vduse/bs-pvc-1/vdpa0/virtio3/block/vdc/vdc1", "-")
	entry("vde12", "../../devices/virtual/vduse/bs-pvc-2/bs-pvc-2/virtio5/block/vde/vde12", "-")
	entry("vdf", "../../devices/virtual/vduse/"+hostdev.VDUSEPrefix+"pvc-3/vdpa2/virtio6/block/vdf", "-")
	entry("vdf2", "../../devices/virtual/vduse/"+hostdev.VDUSEPrefix+"pvc-3/vdpa2/virtio6/block/vdf/vdf2", "-")
	// A disk of a vDPA device in hardware, which is a consumer's too.
	entry("vdd", "../../devices/pci0000:00/0000:00:06.0/vdpa1/virtio4/block/vdd", "-")
	entry("loop0", "../../devices/virtual/block/loop0", "-")
	entry("drbd1000", "", "-")
	entry("zd0", "", "-")
	entry("sr0", "", "-")

	devices := &vg.SysfsDevices{Exec: fx, SysBlock: sys}

	found, err := devices.Scan(t.Context())
	if err != nil {
		t.Fatal(err)
	}

	probed := make([]string, 0, len(allowed))

	for _, call := range fx.CallsSnapshot() {
		probed = append(probed, filepath.Base(call.Args[len(call.Args)-1]))
	}

	slices.Sort(probed)
	slices.Sort(allowed)

	if !slices.Equal(probed, allowed) {
		t.Fatalf("probed %v, want %v", probed, allowed)
	}

	if len(found) != len(allowed) {
		t.Fatalf("found %v", found)
	}
}

// sysTree builds a /sys/class/block of directories: holders lists, per
// device, the devices stacked on it, and dmUUID the dm UUID of a dm
// device.
func sysTree(t *testing.T, holders map[string][]string, dmUUID map[string]string) string {
	t.Helper()

	dir := t.TempDir()

	mk := func(path string, data []byte) {
		err := os.MkdirAll(filepath.Dir(path), 0o755)
		if err == nil {
			err = os.WriteFile(path, data, 0o600)
		}

		if err != nil {
			t.Fatal(err)
		}
	}

	for dev, hs := range holders {
		err := os.MkdirAll(filepath.Join(dir, dev, "holders"), 0o755)
		if err != nil {
			t.Fatal(err)
		}

		for _, h := range hs {
			mk(filepath.Join(dir, dev, "holders", h), nil)
		}
	}

	for dev, uuid := range dmUUID {
		mk(filepath.Join(dir, dev, "dm", "uuid"), []byte(uuid+"\n"))
	}

	return dir
}

// D8 with an opaque device: a multipath LUN shows its label on both paths
// and on the map; the map, which no other labelled device is stacked on,
// is the PV. The VG's LVs active on it do not hide it, and a guest's copy
// of the label inside an LV is not looked at.
func TestResolveTakesTheTopmostDevice(t *testing.T) {
	t.Parallel()

	fx := storage.NewFakeExec()
	for _, dev := range []string{"sda", "sdb", "dm-3", "dm-7"} {
		label(fx, dev, "pv-a")
	}

	sys := sysTree(t, map[string][]string{
		"sda": {"dm-3"}, "sdb": {"dm-3"}, "dm-3": {"dm-7"}, "dm-7": nil,
	}, map[string]string{"dm-3": "mpath-3600140512345", "dm-7": "LVM-abcdef"})

	devs, err := (&vg.SysfsDevices{Exec: fx, SysBlock: sys}).Resolve(t.Context(), []string{"pv-a"})
	if err != nil || !slices.Equal(devs, []string{"/dev/dm-3"}) {
		t.Fatalf("got %v, %v", devs, err)
	}

	// A single disk with the VG's LVs active on it.
	fx = storage.NewFakeExec()
	label(fx, "sdb", "pv-a")

	sys = sysTree(t, map[string][]string{"sdb": {"dm-1", "dm-2"}, "dm-1": nil, "dm-2": nil},
		map[string]string{"dm-1": "LVM-a", "dm-2": "LVM-b"})

	devs, err = (&vg.SysfsDevices{Exec: fx, SysBlock: sys}).Resolve(t.Context(), []string{"pv-a"})
	if err != nil || !slices.Equal(devs, []string{"/dev/sdb"}) {
		t.Fatalf("single disk: got %v, %v", devs, err)
	}
}

func TestResolveRefusesAmbiguityAndAbsence(t *testing.T) {
	t.Parallel()

	fx := storage.NewFakeExec()
	label(fx, "sdb", "pv-a")
	label(fx, "sdc", "pv-a")

	devices := &vg.SysfsDevices{Exec: fx, SysBlock: sysBlock(t, map[string]string{"sdb": "", "sdc": ""})}

	_, err := devices.Resolve(t.Context(), []string{"pv-a"})
	if !errors.Is(err, vg.ErrAmbiguousDevice) {
		t.Fatalf("two labels: %v", err)
	}

	_, err = devices.Resolve(t.Context(), []string{"pv-b"})
	if !errors.Is(err, vg.ErrDeviceNotFound) {
		t.Fatalf("no label: %v", err)
	}
}

// A remembered device is re-checked: when its label changed, the scan runs
// again rather than handing out a device that is no longer the PV.
func TestResolveRechecksTheCache(t *testing.T) {
	t.Parallel()

	fx := storage.NewFakeExec()
	label(fx, "sdb", "pv-a")

	devices := &vg.SysfsDevices{Exec: fx, SysBlock: sysBlock(t, map[string]string{"sdb": "", "sdc": ""})}

	_, err := devices.Resolve(t.Context(), []string{"pv-a"})
	if err != nil {
		t.Fatal(err)
	}

	label(fx, "sdb", "other")
	label(fx, "sdc", "pv-a")

	devs, err := devices.Resolve(t.Context(), []string{"pv-a"})
	if err != nil || !slices.Equal(devs, []string{"/dev/sdc"}) {
		t.Fatalf("got %v, %v", devs, err)
	}
}

// Scenario S2 on the stand: a LUN that stopped answering fails its I/O
// once the transport gives up, and the kernel answers ENXIO, not EIO: an
// sd device that went transport-offline refuses the open. A fresh scan
// for `sp lost` takes either as a device whose label is not read, neither
// a PV found nor a read that hangs, so the two decide the same way.
func TestAFreshScanTakesENXIOAsEIO(t *testing.T) {
	t.Parallel()

	for name, failure := range map[string]string{
		"EIO":   "blkid: error: /dev/sdg: Input/output error",
		"ENXIO": "blkid: error: /dev/sdg: No such device or address",
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			fx := storage.NewFakeExec()
			label(fx, "sdb", "pv-other")
			fx.Responses["blkid -p -o export /dev/sdg"] = storage.FakeResponse{
				Err: fmt.Errorf("%s: %w", failure, storage.FakeExitError{Code: 2}),
			}

			devices := &vg.SysfsDevices{Exec: fx, SysBlock: sysBlock(t, map[string]string{"sdb": "", "sdg": ""})}

			found, stuck, err := devices.ScanFresh(t.Context())
			if err != nil || len(stuck) != 0 {
				t.Fatalf("scan: stuck %v, err %v", stuck, err)
			}

			if len(found) != 1 || !slices.Equal(found["pv-other"], []string{"/dev/sdb"}) {
				t.Fatalf("found %v", found)
			}
		})
	}
}
