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
	writeFile(t, filepath.Join(sysBlock, "dm-5", "dm", "uuid"), "mpath-eui.0025385b71b2a1c4\n")
	mkdirs(t, filepath.Join(sysBlock, "dm-3", "slaves", "sdd"), filepath.Join(sysBlock, "dm-3", "slaves", "sdc"),
		filepath.Join(sysBlock, "sdc", "device", "scsi_disk", "2:0:0:1"),
		filepath.Join(sysBlock, "sdd", "device", "scsi_disk", "3:0:0:1"),
		filepath.Join(sysBlock, "dm-5", "slaves", "nvme0n1"), filepath.Join(sysBlock, "nvme0n1", "device"),
		filepath.Join(sysBlock, "sdb"), filepath.Join(dev, "mapper"))

	for _, name := range []string{"dm-3", "dm-4", "dm-5", "sdb"} {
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

	// m5 of review r6: dm-multipath over NVMe is refused for good, not
	// retried as a map without live paths.
	_, err = Route(sysBlock, filepath.Join(dev, "dm-5"))
	if DeviceReason(err) != ReasonMultipathNotSCSI || !DeviceUnsupported(DeviceReason(err)) {
		t.Errorf("a map over NVMe must be refused with ReasonMultipathNotSCSI, got %v", err)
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

	// The satellite deployed without the host's /etc.
	err := MultipathdKeys(filepath.Join(t.TempDir(), "absent"))
	if DeviceReason(err) != ReasonHostEtcNotMounted {
		t.Fatalf("an unmounted /etc must refuse, got %v", err)
	}

	for name, tc := range map[string]struct {
		setup func(etc string)
		want  string
	}{
		"a directory in place of multipath.conf": {func(etc string) {
			mkdir(t, filepath.Join(etc, "multipath.conf"))
		}, ReasonMultipathConfigUnreadable},
		"conf.d not a directory": {func(etc string) {
			writeFile(t, filepath.Join(etc, "multipath", "conf.d"), "")
		}, ReasonMultipathConfigUnreadable},
		"prkeys a directory": {func(etc string) {
			mkdir(t, filepath.Join(etc, "multipath", "prkeys"))
		}, ReasonMultipathConfigUnreadable},
		"config_dir outside /etc/multipath": {func(etc string) {
			writeFile(t, filepath.Join(etc, "multipath.conf"), "defaults {\n config_dir \"/etc/multipath.conf.d\"\n}\n")
		}, ReasonMultipathConfigElsewhere},
		"prkeys_file outside /etc/multipath": {func(etc string) {
			writeFile(t, filepath.Join(etc, "multipath.conf"), "defaults {\n prkeys_file /var/lib/prkeys\n}\n")
		}, ReasonMultipathConfigElsewhere},
		"config_dir climbing out": {func(etc string) {
			writeFile(t, filepath.Join(etc, "multipath.conf"), "defaults {\n config_dir /etc/multipath/../x\n}\n")
		}, ReasonMultipathConfigElsewhere},
		"a key in a config_dir of its own": {func(etc string) {
			writeFile(t, filepath.Join(etc, "multipath.conf"), "defaults {\n config_dir /etc/multipath/local\n}\n")
			writeFile(t, filepath.Join(etc, "multipath", "local", "pr.conf"), "defaults {\n reservation_key 0x1\n}\n")
		}, ReasonMultipathdKeys},
		"a key in a prkeys_file of its own": {func(etc string) {
			writeFile(t, filepath.Join(etc, "multipath.conf"), "defaults {\n prkeys_file \"/etc/multipath/keys\"\n}\n")
			writeFile(t, filepath.Join(etc, "multipath", "keys"), "0x1 36001405abc\n")
		}, ReasonMultipathdKeys},
		"conf.d left aside by config_dir": {func(etc string) {
			writeFile(t, filepath.Join(etc, "multipath.conf"), "defaults {\n config_dir /etc/multipath/local\n}\n")
			writeFile(t, filepath.Join(etc, "multipath", "conf.d", "pr.conf"), "defaults {\n reservation_key 0x1\n}\n")
		}, ""},
	} {
		etc := t.TempDir()
		tc.setup(etc)

		err := MultipathdKeys(etc)
		if got := DeviceReason(err); got != tc.want || (tc.want == "" && err != nil) {
			t.Fatalf("%s: want %q, got %v", name, tc.want, err)
		}
	}
}

// m4 of review r6: symbolic links in the host's /etc are followed as the
// host follows them, an absolute target being a host path; one that
// leaves /etc, which the satellite does not see, refuses instead of
// reading as absent.
func TestMultipathdKeysFollowTheHostsLinks(t *testing.T) {
	t.Parallel()

	key := "defaults {\n reservation_key 0x1\n}\n"

	for name, tc := range map[string]struct {
		files map[string]string
		links map[string]string // link -> target, both relative to etc
		want  string
	}{
		"multipath.conf linked absolutely within /etc": {
			files: map[string]string{"static/multipath.conf": key},
			links: map[string]string{"multipath.conf": "/etc/static/multipath.conf"},
			want:  ReasonMultipathdKeys,
		},
		"a conf.d file linked relatively": {
			files: map[string]string{"shared/pr.conf": key},
			links: map[string]string{"multipath/conf.d/pr.conf": "../../shared/pr.conf"},
			want:  ReasonMultipathdKeys,
		},
		"a conf.d file linked absolutely": {
			files: map[string]string{"shared/pr.conf": key},
			links: map[string]string{"multipath/conf.d/pr.conf": "/etc/shared/pr.conf"},
			want:  ReasonMultipathdKeys,
		},
		"the multipath directory linked": {
			files: map[string]string{"mp/prkeys": "0x1 36001405abc\n"},
			links: map[string]string{"multipath": "/etc/mp"},
			want:  ReasonMultipathdKeys,
		},
		"a link out of /etc": {
			links: map[string]string{"multipath.conf": "/usr/lib/multipath/multipath.conf"},
			want:  ReasonMultipathConfigUnreadable,
		},
		"a relative link out of /etc": {
			links: map[string]string{"multipath.conf": "../usr/multipath.conf"},
			want:  ReasonMultipathConfigUnreadable,
		},
		"a loop": {
			links: map[string]string{"multipath.conf": "/etc/a", "a": "/etc/multipath.conf"},
			want:  ReasonMultipathConfigUnreadable,
		},
		"a link to nothing within /etc": {
			links: map[string]string{"multipath.conf": "/etc/gone.conf"},
		},
	} {
		etc := t.TempDir()

		for path, content := range tc.files {
			writeFile(t, filepath.Join(etc, path), content)
		}

		for link, target := range tc.links {
			mkdir(t, filepath.Dir(filepath.Join(etc, link)))

			err := os.Symlink(target, filepath.Join(etc, link))
			if err != nil {
				t.Fatal(err)
			}
		}

		err := MultipathdKeys(etc)
		if got := DeviceReason(err); got != tc.want || (tc.want == "" && err != nil) {
			t.Errorf("%s: want %q, got %v", name, tc.want, err)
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
