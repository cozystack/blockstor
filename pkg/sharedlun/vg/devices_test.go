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
	"os"
	"path/filepath"
	"slices"
	"testing"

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
