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

// Package hostdev names the block devices of qcow2 volumes on a host so
// that host probes can leave them alone (docs/shared-lun-qcow2.md 9.2,
// R1): the VDUSE disks, /dev/vdX of a vDPA device bsq-*, and the
// consumer's device-mapper devices, /dev/mapper/bs-*. A read of such a
// device on a standby node is a request that takes the image from the
// node that runs the VM. The package reads sysfs only, so the satellite
// can use it without the qsd packages.
package hostdev

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
)

// UdevRulesName is the file the rules are installed as. 11 orders them
// after 10-dm.rules, which sets DM_NAME, and before the rules they
// switch off: 13-dm-disk, 60-persistent-storage, 69-dm-lvm.
const UdevRulesName = "11-blockstor-qsd.rules"

// DefaultUdevRulesDir is udev's runtime rules directory: writable on
// every host, Talos included, and gone after a reboot like the devices.
const DefaultUdevRulesDir = "/run/udev/rules.d"

// UdevRules keep udev from reading the devices of qcow2 volumes (9.2,
// R1): blkid of 60-persistent-storage, the device-mapper disk rules,
// LVM's pvscan on a guest's PV, and the inotify watch that turns a
// close after a write into a change event. On a standby node each of
// those reads is a request that takes the image from the VM.
const UdevRules = `# Installed by blockstor-qsd (docs/shared-lun-qcow2.md 9.2, R1).
ACTION=="remove", GOTO="blockstor_qsd_end"
SUBSYSTEM!="block", GOTO="blockstor_qsd_end"
KERNEL=="vd*", DEVPATH=="*/` + VDUSEPrefix + `*", GOTO="blockstor_qsd_hide"
KERNEL=="dm-*", ENV{DM_NAME}=="` + DMPrefix + `*", GOTO="blockstor_qsd_hide"
KERNEL=="dm-*", ATTR{dm/name}=="` + DMPrefix + `*", GOTO="blockstor_qsd_hide"
GOTO="blockstor_qsd_end"
LABEL="blockstor_qsd_hide"
OPTIONS+="nowatch"
ENV{UDEV_DISABLE_PERSISTENT_STORAGE_RULES_FLAG}="1"
ENV{DM_UDEV_DISABLE_DISK_RULES_FLAG}="1"
ENV{DM_UDEV_DISABLE_OTHER_RULES_FLAG}="1"
ENV{SYSTEMD_READY}="0"
LABEL="blockstor_qsd_end"
`

// ErrNotDir: the udev rules path is not a directory.
var ErrNotDir = errors.New("not a directory")

const rulesMode = 0o644

// InstallUdevRules writes UdevRules into dir unless they are there
// already. dir must exist: a directory created inside a container that
// does not have the host's mounted would hide nothing.
func InstallUdevRules(dir string) error {
	if dir == "" {
		dir = DefaultUdevRulesDir
	}

	info, err := os.Stat(dir)
	if err != nil {
		return fmt.Errorf("udev rules directory: %w", err)
	}

	if !info.IsDir() {
		return fmt.Errorf("udev rules directory %s: %w", dir, ErrNotDir)
	}

	path := filepath.Join(dir, UdevRulesName)

	have, err := os.ReadFile(path)
	if err == nil && string(have) == UdevRules {
		return nil
	}

	tmp := path + ".tmp"

	err = os.WriteFile(tmp, []byte(UdevRules), rulesMode)
	if err != nil {
		return fmt.Errorf("write udev rules: %w", err)
	}

	err = os.Rename(tmp, path)
	if err != nil {
		return fmt.Errorf("install udev rules: %w", err)
	}

	return nil
}

// VDUSEPrefix starts the VDUSE (vDPA) name of every qcow2 volume.
const VDUSEPrefix = "bsq-"

// DMPrefix starts the device-mapper name of every consumer device.
const DMPrefix = "bs-"

// MapperPattern is an LVM filter regex for the consumer devices.
const MapperPattern = "^/dev/mapper/" + DMPrefix

// DefaultSysRoot is where sysfs is mounted.
const DefaultSysRoot = "/sys"

func root(sysRoot string) string {
	if sysRoot == "" {
		return DefaultSysRoot
	}

	return sysRoot
}

// Disks returns the kernel names of the VDUSE disks of qcow2 volumes,
// sorted. A sysfs without a vDPA bus has none.
func Disks(sysRoot string) []string {
	matches, _ := filepath.Glob(filepath.Join(root(sysRoot), "bus", "vdpa", "devices", VDUSEPrefix+"*", "virtio*", "block", "*"))

	out := make([]string, 0, len(matches))
	for _, m := range matches {
		out = append(out, filepath.Base(m))
	}

	slices.Sort(out)

	return out
}

// IsVolumeDevice reports whether the block device kname (vdb, vdb1,
// dm-3) is a VDUSE disk of a qcow2 volume, a partition of one, or a
// consumer's device-mapper device.
func IsVolumeDevice(sysRoot, kname string) bool {
	if kname == "" {
		return false
	}

	if strings.HasPrefix(kname, "dm-") {
		name, err := os.ReadFile(filepath.Join(root(sysRoot), "class", "block", kname, "dm", "name"))
		if err != nil {
			return false
		}

		return strings.HasPrefix(strings.TrimSpace(string(name)), DMPrefix)
	}

	for _, disk := range Disks(sysRoot) {
		if kname == disk || isPartitionOf(kname, disk) {
			return true
		}
	}

	return false
}

// IsVolumeDevpath reports whether a uevent's DEVPATH is below a VDUSE
// device of a qcow2 volume, which the vDPA device's name tells.
func IsVolumeDevpath(devpath string) bool {
	return strings.Contains(devpath, "/"+VDUSEPrefix)
}

// isPartitionOf: vdb1 is a partition of vdb, vdba is another disk.
func isPartitionOf(kname, disk string) bool {
	rest, ok := strings.CutPrefix(kname, disk)

	return ok && rest != "" && strings.Trim(rest, "0123456789") == ""
}
