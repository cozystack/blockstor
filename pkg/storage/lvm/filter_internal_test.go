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

package lvm

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// loopDevice writes a loop device into a fake sysfs, backed by backing
// ("" for a loop with no backing file).
func loopDevice(t *testing.T, sysBlockDir, name, backing string) {
	t.Helper()

	dir := filepath.Join(sysBlockDir, name, "loop")
	if err := os.MkdirAll(dir, 0o750); err != nil {
		t.Fatal(err)
	}

	if backing == "" {
		return
	}

	if err := os.WriteFile(filepath.Join(dir, "backing_file"), []byte(backing+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
}

// loopFilter is the filter of a node whose sysfs lists the loop devices
// of sysBlockDir and no qcow2 device.
func loopFilter(t *testing.T, sysBlockDir string) string {
	t.Helper()

	return filterIn(sysBlockDir, t.TempDir(), t.TempDir())
}

// A loop device kubelet attached for a block volume is rejected by the
// filter; one backing a loop-backed pool is still scanned, and so is a
// disk.
func TestTheFilterRejectsKubeletBlockVolumeLoops(t *testing.T) {
	t.Parallel()

	sysBlockDir := t.TempDir()
	loopDevice(t, sysBlockDir, "loop18",
		"/var/lib/kubelet/plugins/kubernetes.io/csi/volumeDevices/pvc-x/dev/0b7c1e2a-5f1d-4c2e-9f0a-3d1e6b2c4a10")
	loopDevice(t, sysBlockDir, "loop0", "/var/tmp/pool.img")
	loopDevice(t, sysBlockDir, "loop1", "")

	if err := os.MkdirAll(filepath.Join(sysBlockDir, "sda"), 0o750); err != nil {
		t.Fatal(err)
	}

	filter := loopFilter(t, sysBlockDir)

	for pattern, rejected := range map[string]bool{
		"'r|^/dev/loop18$|'": true,
		"'r|^/dev/loop0$|'":  false,
		"'r|^/dev/loop1$|'":  false,
		"sda":                false,
		"'r|^/dev/drbd|'":    true,
		"'r|^/dev/zd|'":      true,
		"use_devicesfile=0":  true,
	} {
		if strings.Contains(filter, pattern) != rejected {
			t.Errorf("%q in %s: %v, want %v", pattern, filter, !rejected, rejected)
		}
	}
}

// With no kubelet loop the filter is ConfigFilter, which turns the
// devices file off.
func TestTheFilterWithoutKubeletLoopsIsConfigFilter(t *testing.T) {
	t.Parallel()

	sysBlockDir := t.TempDir()
	loopDevice(t, sysBlockDir, "loop0", "/var/tmp/pool.img")

	if got := loopFilter(t, sysBlockDir); got != ConfigFilter || !strings.Contains(got, "use_devicesfile=0") {
		t.Fatalf("filter %s", got)
	}

	if got := loopFilter(t, filepath.Join(sysBlockDir, "missing")); got != ConfigFilter {
		t.Fatalf("filter without sysfs %s", got)
	}

	if got := filter(nil); got != ConfigFilter {
		t.Fatalf("filter without rejects %s", got)
	}
}

// Every LVM command carries the filter with the kubelet loops, in its
// one --config.
func TestArgsCarryTheKubeletLoopRejects(t *testing.T) {
	t.Parallel()

	sysBlockDir := t.TempDir()
	loopDevice(t, sysBlockDir, "loop18", "/var/lib/kubelet/plugins/kubernetes.io/csi/volumeDevices/pvc-x/dev/uuid")

	want := loopFilter(t, sysBlockDir)
	if got := argsIn(want, "", "vgs", "-o", "vg_name"); len(got) != 5 ||
		got[0] != "--config" || got[1] != want || got[2] != "vgs" {
		t.Errorf("args %q, want --config %s vgs -o vg_name", got, want)
	}

	udevless := " " + activationUdevless
	if got := argsIn(want, udevless, "lvcreate"); len(got) != 3 || got[1] != want+udevless {
		t.Errorf("udevless args %q, want --config %s lvcreate", got, want+udevless)
	}
}
