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

package vdpa

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/cockroachdb/errors"
)

// ErrBadSysfs is returned when a sysfs attribute holds something
// unexpected.
var ErrBadSysfs = errors.New("vdpa: unexpected sysfs value")

// NoMsgTimeout is the msg_timeout that makes a control message of a
// VDUSE device wait for a daemon instead of breaking the device.
const NoMsgTimeout = 0

const sysfsRWMode = 0o600

// SetMsgTimeout writes msg_timeout of the VDUSE device name, in seconds.
// The kernel gives a daemon that long to answer a control message and
// then marks the device broken for good, refusing every daemon that
// reconnects (drivers/vdpa/vdpa_user/vduse_dev.c, Linux v6.18). With
// NoMsgTimeout a control message waits until a daemon is back
// (docs/shared-lun-qcow2.md 5.4).
func (b *Bus) SetMsgTimeout(name string, seconds int) error {
	err := checkName(name)
	if err != nil {
		return err
	}

	path := b.root("class", "vduse", name, "msg_timeout")

	err = os.WriteFile(path, []byte(strconv.Itoa(seconds)), sysfsRWMode)
	if err != nil {
		return errors.Wrapf(err, "vdpa: set msg_timeout of %s", name)
	}

	return nil
}

// MsgTimeout reads msg_timeout of the VDUSE device name, in seconds.
func (b *Bus) MsgTimeout(name string) (int64, error) {
	err := checkName(name)
	if err != nil {
		return 0, err
	}

	return b.readInt("class", "vduse", name, "msg_timeout")
}

// Flushes returns the number of flush requests the driver of disk holds
// and has not completed, from debugfs (docs/shared-lun-qcow2.md 9.2,
// R3). Inflight leaves flushes out, and on a VDUSE disk without a
// daemon a flush waits like any other request: a kubelet's losetup
// waited on one for 8 minutes on the stand. ErrNoDebugfs when debugfs
// is not mounted.
func (b *Bus) Flushes(disk string) (int64, error) {
	dir := b.root("kernel", "debug", "block", filepath.Base(disk))

	_, err := os.Stat(dir)
	if err != nil {
		return 0, errors.Wrapf(ErrNoDebugfs, "%s: %v", dir, err)
	}

	busy, err := filepath.Glob(filepath.Join(dir, "hctx*", "busy"))
	if err != nil {
		return 0, errors.Wrap(err, "vdpa: glob")
	}

	var total int64

	for _, path := range busy {
		raw, err := os.ReadFile(path)
		if err != nil {
			return 0, errors.Wrapf(err, "vdpa: read %s", path)
		}

		total += int64(strings.Count(string(raw), ".op=FLUSH,"))
	}

	return total, nil
}

// Inflight returns the number of requests the block layer has issued to
// disk (a /dev path) and that are not complete: requests waiting in the
// virtqueue of a VDUSE disk without a daemon included.
func (b *Bus) Inflight(disk string) (int64, error) {
	path := b.root("block", filepath.Base(disk), "inflight")

	raw, err := os.ReadFile(path)
	if err != nil {
		return 0, errors.Wrapf(err, "vdpa: read %s", path)
	}

	fields := strings.Fields(string(raw))
	if len(fields) == 0 {
		return 0, errors.Wrapf(ErrBadSysfs, "%s: %q", path, raw)
	}

	var total int64

	for _, field := range fields {
		n, err := strconv.ParseInt(field, 10, 64)
		if err != nil {
			return 0, errors.Wrapf(ErrBadSysfs, "%s: %q", path, raw)
		}

		total += n
	}

	return total, nil
}

// sectorBytes is the unit of /sys/block/<disk>/size, whatever the
// disk's logical block size.
const sectorBytes = 512

// DiskBytes reads the size of disk (a /dev path) in bytes.
func (b *Bus) DiskBytes(disk string) (int64, error) {
	sectors, err := b.readInt("block", filepath.Base(disk), "size")

	return sectors * sectorBytes, err
}

// MaxSectorsKiB reads the largest request the block layer builds for
// disk, in KiB.
func (b *Bus) MaxSectorsKiB(disk string) (int64, error) {
	return b.readInt("block", filepath.Base(disk), "queue", "max_sectors_kb")
}

// SetMaxSectorsKiB lowers the largest request the block layer may build
// for disk, in KiB.
func (b *Bus) SetMaxSectorsKiB(disk string, kib int64) error {
	path := b.root("block", filepath.Base(disk), "queue", "max_sectors_kb")

	err := os.WriteFile(path, []byte(strconv.FormatInt(kib, 10)), sysfsRWMode)
	if err != nil {
		return errors.Wrapf(err, "vdpa: limit the requests of %s", disk)
	}

	return nil
}

func (b *Bus) readInt(parts ...string) (int64, error) {
	path := b.root(parts...)

	raw, err := os.ReadFile(path)
	if err != nil {
		return 0, errors.Wrapf(err, "vdpa: read %s", path)
	}

	val, err := strconv.ParseInt(strings.TrimSpace(string(raw)), 10, 64)
	if err != nil {
		return 0, errors.Wrapf(ErrBadSysfs, "%s: %q", path, raw)
	}

	return val, nil
}

// root is a path under /sys outside the vDPA bus.
func (b *Bus) root(parts ...string) string {
	root := b.SysRoot
	if root == "" {
		root = "/sys"
	}

	return filepath.Join(append([]string{root}, parts...)...)
}
