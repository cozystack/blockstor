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

package reservation

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"
)

func mkdirs(t *testing.T, dirs ...string) {
	t.Helper()

	for _, dir := range dirs {
		err := os.MkdirAll(dir, 0o755)
		if err != nil {
			t.Fatal(err)
		}
	}
}

func writeFile(t *testing.T, path, content string) {
	t.Helper()

	mkdirs(t, filepath.Dir(path))

	err := os.WriteFile(path, []byte(content), 0o600)
	if err != nil {
		t.Fatal(err)
	}
}

// D52: a multipath map is routed through its paths, found by its sysfs
// entry through any symlink; any other device-mapper device is refused
// (A1 of review r2); a SCSI disk is used directly.
func TestRouteSendsAMultipathMapThroughItsPaths(t *testing.T) {
	t.Parallel()

	root := t.TempDir()
	sysBlock := filepath.Join(root, "sys", "block")
	dev := filepath.Join(root, "dev")

	writeFile(t, filepath.Join(sysBlock, "dm-3", "dm", "uuid"), "mpath-36001405abcdef\n")
	writeFile(t, filepath.Join(sysBlock, "dm-4", "dm", "uuid"), "CRYPT-LUKS2-abc\n")
	mkdirs(t, filepath.Join(sysBlock, "dm-3", "slaves", "sdd"), filepath.Join(sysBlock, "dm-3", "slaves", "sdc"),
		filepath.Join(sysBlock, "sdb"), filepath.Join(dev, "mapper"))

	for _, name := range []string{"dm-3", "dm-4", "sdb"} {
		writeFile(t, filepath.Join(dev, name), "")
	}

	err := os.Symlink(filepath.Join(dev, "dm-3"), filepath.Join(dev, "mapper", "mpatha"))
	if err != nil {
		t.Fatal(err)
	}

	for _, path := range []string{filepath.Join(dev, "dm-3"), filepath.Join(dev, "mapper", "mpatha")} {
		paths, err := Route(sysBlock, path)
		if err != nil || !slices.Equal(paths, []string{"sdc", "sdd"}) {
			t.Errorf("%s: want the paths sdc, sdd, got %v %v", path, paths, err)
		}
	}

	_, err = Route(sysBlock, filepath.Join(dev, "dm-4"))
	if !errors.Is(err, ErrDeviceMapper) || DeviceReason(err) != ReasonDeviceMapper || !DeviceUnsupported(DeviceReason(err)) {
		t.Errorf("a crypt map must be refused with ReasonDeviceMapper, got %v", err)
	}

	paths, err := Route(sysBlock, filepath.Join(dev, "sdb"))
	if err != nil || paths != nil {
		t.Errorf("a SCSI disk must be used directly: %v %v", paths, err)
	}
}

func TestPathLiveReadsTheSCSIDeviceState(t *testing.T) {
	t.Parallel()

	sysBlock := t.TempDir()
	writeFile(t, filepath.Join(sysBlock, "sdc", "device", "state"), "running\n")
	writeFile(t, filepath.Join(sysBlock, "sdd", "device", "state"), "offline\n")

	if !PathLive(sysBlock, "sdc") || PathLive(sysBlock, "sdd") || PathLive(sysBlock, "sde") {
		t.Fatal("only a running SCSI device is a live path")
	}
}

// D52: multipathd that manages reservation keys itself would register and
// remove keys behind blockstor's back; a host whose configuration cannot
// be read is refused too.
func TestMultipathdKeysAreFound(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		files map[string]string
		want  string // "" for none
	}{
		"no configuration": {files: map[string]string{}},
		"commented out": {files: map[string]string{
			"multipath.conf": "defaults {\n  # reservation_key 0x1\n  user_friendly_names yes\n}\n",
		}},
		"in multipath.conf": {
			files: map[string]string{"multipath.conf": "defaults {\n\treservation_key file\n}\n"},
			want:  ReasonMultipathdKeys,
		},
		"in conf.d": {
			files: map[string]string{"multipath/conf.d/pr.conf": "multipaths {\n multipath {\n  reservation_key 0xabc\n }\n}\n"},
			want:  ReasonMultipathdKeys,
		},
		"a prkeys file": {
			files: map[string]string{"multipath/prkeys": "# Multipath persistent reservation keys\n0x0000000000000abc 36001405abcdef\n"},
			want:  ReasonMultipathdKeys,
		},
		"an empty prkeys file": {files: map[string]string{"multipath/prkeys": "# Multipath persistent reservation keys\n"}},
		"a file multipathd does not read": {files: map[string]string{
			"multipath/conf.d/pr.conf.rpmsave": "defaults {\n reservation_key 0x1\n}\n",
		}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			etc := t.TempDir()
			for path, content := range tc.files {
				writeFile(t, filepath.Join(etc, path), content)
			}

			err := MultipathdKeys(etc)
			if got := DeviceReason(err); got != tc.want || (tc.want == "" && err != nil) {
				t.Fatalf("want %q, got %v", tc.want, err)
			}
		})
	}

	// Nothing mounted: the host has no multipath configuration.
	err := MultipathdKeys(filepath.Join(t.TempDir(), "absent"))
	if err != nil {
		t.Fatalf("an absent configuration has no keys, got %v", err)
	}

	// The runtime's mount point of a file the host does not have.
	etc := t.TempDir()
	mkdir(t, filepath.Join(etc, "multipath.conf"))

	err = MultipathdKeys(etc)
	if err != nil {
		t.Fatalf("an empty directory in place of multipath.conf has no keys, got %v", err)
	}

	// There but not readable: unknown.
	for name, setup := range map[string]func(etc string){
		"a directory with files in place of multipath.conf": func(etc string) {
			writeFile(t, filepath.Join(etc, "multipath.conf", "x"), "")
		},
		"conf.d not a directory": func(etc string) {
			writeFile(t, filepath.Join(etc, "multipath", "conf.d"), "")
		},
		"prkeys a directory with files": func(etc string) {
			writeFile(t, filepath.Join(etc, "multipath", "prkeys", "x"), "")
		},
	} {
		etc := t.TempDir()
		setup(etc)

		err := MultipathdKeys(etc)
		if DeviceReason(err) != ReasonMultipathConfigUnreadable {
			t.Fatalf("%s: want unreadable, got %v", name, err)
		}
	}
}

func mkdir(t *testing.T, path string) {
	t.Helper()

	err := os.MkdirAll(path, 0o755)
	if err != nil {
		t.Fatal(err)
	}
}
