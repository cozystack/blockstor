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

// Package dm drives the device-mapper device a thin volume is presented
// through (docs/shared-lun.md, D19): a dm-linear over the VDUSE disk,
// which gives the consumer a stable path, an open count, and suspend
// and resume. Everything goes through dmsetup, run without udev
// synchronisation because the satellite has no udev daemon; the device
// node is created with `dmsetup mknodes`.
package dm

import (
	"context"
	"strconv"
	"strings"

	"github.com/cockroachdb/errors"

	"github.com/cozystack/blockstor/pkg/qsd/holders"
	"github.com/cozystack/blockstor/pkg/storage"
)

const (
	dmsetup     = "dmsetup"
	noUdevSync  = "--noudevsync"
	noLockFS    = "--nolockfs"
	sectorShift = 9
)

var (
	// ErrNotFound is returned for a device-mapper device that does not exist.
	ErrNotFound = errors.New("dm: device does not exist")
	// ErrBadInfo is returned when dmsetup info prints something unexpected.
	ErrBadInfo = errors.New("dm: unexpected dmsetup info output")
	// ErrBadTable is returned for a table blockstor did not write.
	ErrBadTable = errors.New("dm: unexpected table")
)

// Info is the state of one device.
type Info struct {
	Suspended bool
	OpenCount int
	// UUID is the device's dm UUID, empty when it has none.
	UUID string
}

// DM runs dmsetup.
type DM struct {
	Exec storage.Exec
}

// LinearTable is the table of a dm-linear over all of dev.
func LinearTable(dev string, sizeBytes int64) string {
	return "0 " + strconv.FormatInt(sizeBytes>>sectorShift, 10) + " linear " + dev + " 0"
}

// The split of a device number into major and minor (glibc's
// gnu_dev_major and gnu_dev_minor): the low 8 bits of the minor, then
// 12 bits of the major, then 24 more bits of the minor, then 20 more
// bits of the major.
const (
	minorLow   = 0xff
	majorLow   = 0xfff
	majorShift = 8
	minorShift = 12
	majorHigh  = 32
	majorRest  = 0xfffff000
	minorRest  = 0xffffff00
)

// DeviceNumber is rdev as "major:minor", the way the kernel prints the
// device of a table back: a table written with it reads back the same.
// The encoding is Linux's, whatever the build's OS.
func DeviceNumber(rdev uint64) string {
	major := (rdev>>majorShift)&majorLow | (rdev>>majorHigh)&majorRest
	minor := rdev&minorLow | (rdev>>minorShift)&minorRest

	return strconv.FormatUint(major, 10) + ":" + strconv.FormatUint(minor, 10)
}

// DeviceNumber is the block device path as DeviceNumber prints it.
func (*DM) DeviceNumber(path string) (string, error) {
	rdev, err := holders.Rdev(path)
	if err != nil {
		return "", errors.Wrap(err, "dm: device number")
	}

	return DeviceNumber(rdev), nil
}

// ErrorTable is a table of the same length that fails every request.
func ErrorTable(sectors int64) string {
	return "0 " + strconv.FormatInt(sectors, 10) + " error"
}

// Create creates name with table and its node under /dev/mapper.
func (d *DM) Create(ctx context.Context, name, table string) error {
	_, err := d.Exec.Run(ctx, dmsetup, "create", name, noUdevSync, "--table", table)
	if err != nil {
		return errors.Wrapf(err, "dm: create %s", name)
	}

	_, err = d.Exec.Run(ctx, dmsetup, "mknodes", name)
	if err != nil {
		return errors.Wrapf(err, "dm: mknodes %s", name)
	}

	return nil
}

// Remove removes name. A device that does not exist is not an error.
func (d *DM) Remove(ctx context.Context, name string) error {
	_, err := d.Info(ctx, name)
	if errors.Is(err, ErrNotFound) {
		return nil
	}

	if err != nil {
		return err
	}

	_, err = d.Exec.Run(ctx, dmsetup, "remove", noUdevSync, name)
	if err != nil {
		return errors.Wrapf(err, "dm: remove %s", name)
	}

	return nil
}

// Suspend suspends name without freezing a filesystem on it: new I/O
// queues in the kernel, I/O already below the device completes.
// --nolockfs keeps the freeze from writing back dirty pages into a
// volume that is out of space; --noflush is not used, so the call waits
// for the requests already in flight (docs/shared-lun.md, 6.4).
func (d *DM) Suspend(ctx context.Context, name string) error {
	_, err := d.Exec.Run(ctx, dmsetup, "suspend", noLockFS, name)
	if err != nil {
		return errors.Wrapf(err, "dm: suspend %s", name)
	}

	return nil
}

// Resume resumes name, swapping in a table loaded with Reload. A device
// that is not suspended is suspended first to swap the table; without
// --nolockfs that suspend freezes a filesystem on the device, which
// waits for its journal to commit through a daemon that may be gone:
// the consumer's filesystem is never frozen from below.
func (d *DM) Resume(ctx context.Context, name string) error {
	_, err := d.Exec.Run(ctx, dmsetup, "resume", noUdevSync, noLockFS, name)
	if err != nil {
		return errors.Wrapf(err, "dm: resume %s", name)
	}

	return nil
}

// Reload loads table as the inactive table of name; Resume activates it.
func (d *DM) Reload(ctx context.Context, name, table string) error {
	_, err := d.Exec.Run(ctx, dmsetup, "reload", name, "--table", table)
	if err != nil {
		return errors.Wrapf(err, "dm: reload %s", name)
	}

	return nil
}

// Table returns the live table of name.
func (d *DM) Table(ctx context.Context, name string) (string, error) {
	out, err := d.Exec.Run(ctx, dmsetup, "table", name)
	if err != nil {
		return "", notFound(err, "table", name)
	}

	return strings.TrimSpace(string(out)), nil
}

// Info returns whether name is suspended, how often it is open, and its
// dm UUID. dmsetup prints an empty UUID as nothing after the separator.
func (d *DM) Info(ctx context.Context, name string) (Info, error) {
	out, err := d.Exec.Run(ctx, dmsetup, "info", "-c", "--noheadings", "--separator", " ",
		"-o", "suspended,open,uuid", name)
	if err != nil {
		return Info{}, notFound(err, "info", name)
	}

	const withUUID = 3 // suspended, open, uuid

	fields := strings.Fields(string(out))

	var uuid string
	if len(fields) == withUUID {
		uuid, fields = fields[withUUID-1], fields[:withUUID-1]
	}

	if len(fields) != 2 {
		return Info{}, errors.Wrapf(ErrBadInfo, "%s: %q", name, out)
	}

	open, err := strconv.Atoi(fields[1])
	if err != nil {
		return Info{}, errors.Wrapf(ErrBadInfo, "%s: %q", name, out)
	}

	return Info{Suspended: fields[0] == "Suspended", OpenCount: open, UUID: uuid}, nil
}

// SetUUID gives name, a device without a dm UUID, the UUID uuid. The
// kernel sets a UUID only once.
func (d *DM) SetUUID(ctx context.Context, name, uuid string) error {
	_, err := d.Exec.Run(ctx, dmsetup, "rename", name, noUdevSync, "--setuuid", uuid)
	if err != nil {
		return errors.Wrapf(err, "dm: set the uuid of %s", name)
	}

	return nil
}

// Resize reloads a dm-linear with a new length over the same disk and
// resumes it. Used after a virtual resize of the image (6.3).
func (d *DM) Resize(ctx context.Context, name, dev string, sizeBytes int64) error {
	err := d.Reload(ctx, name, LinearTable(dev, sizeBytes))
	if err != nil {
		return err
	}

	return d.Resume(ctx, name)
}

// ReplaceWithError swaps the table of name for the error target of the
// same length, so that every request fails instead of waiting for a
// storage daemon that is gone. It is the fallback of D33: a consumer
// that gets I/O errors restarts; one whose writes were acknowledged
// from a lost write cache would not know.
//
// The swap suspends without flushing and without freezing a
// filesystem, but device-mapper still waits for the requests already
// below the device; while they hang in a dead VDUSE device the call
// blocks until ctx ends.
func (d *DM) ReplaceWithError(ctx context.Context, name string) error {
	table, err := d.Table(ctx, name)
	if err != nil {
		return err
	}

	fields := strings.Fields(table)
	if len(fields) < 2 || fields[0] != "0" {
		return errors.Wrapf(ErrBadTable, "%s: %q", name, table)
	}

	sectors, err := strconv.ParseInt(fields[1], 10, 64)
	if err != nil {
		return errors.Wrapf(ErrBadTable, "%s: %q", name, table)
	}

	err = d.Reload(ctx, name, ErrorTable(sectors))
	if err != nil {
		return err
	}

	_, err = d.Exec.Run(ctx, dmsetup, "resume", noUdevSync, "--noflush", noLockFS, name)
	if err != nil {
		return errors.Wrapf(err, "dm: resume %s with the error table", name)
	}

	return nil
}

// Device is one device-mapper device of the node.
type Device struct {
	Name      string
	OpenCount int
	// UUID is the device's dm UUID, empty when it has none.
	UUID string
}

// noDevices is what dmsetup prints when the node has no device.
const noDevices = "No devices found"

// List returns every device-mapper device of the node with its open
// count and dm UUID. It reads the kernel's list of devices and nothing
// below them.
func (d *DM) List(ctx context.Context) ([]Device, error) {
	out, err := d.Exec.Run(ctx, dmsetup, "info", "-c", "--noheadings", "--separator", " ",
		"-o", "name,open,uuid")
	if err != nil {
		return nil, errors.Wrap(err, "dm: list the devices")
	}

	var devices []Device

	for line := range strings.Lines(string(out)) {
		line = strings.TrimSpace(line)
		if line == "" || line == noDevices {
			continue
		}

		dev, ok := parseDevice(strings.Fields(line))
		if !ok {
			return nil, errors.Wrapf(ErrBadInfo, "%q", line)
		}

		devices = append(devices, dev)
	}

	return devices, nil
}

// parseDevice reads one line of List: the name, which may hold spaces,
// the open count, and the UUID when there is one.
func parseDevice(fields []string) (Device, bool) {
	const minFields = 2 // name, open

	if len(fields) < minFields {
		return Device{}, false
	}

	last := len(fields) - 1

	open, err := strconv.Atoi(fields[last])
	if err == nil {
		return Device{Name: strings.Join(fields[:last], " "), OpenCount: open}, true
	}

	if len(fields) == minFields {
		return Device{}, false
	}

	open, err = strconv.Atoi(fields[last-1])
	if err != nil {
		return Device{}, false
	}

	return Device{Name: strings.Join(fields[:last-1], " "), OpenCount: open, UUID: fields[last]}, true
}

// WipeTable replaces the table of name with the error target, as the
// orphan kill of an LV does (docs/shared-lun.md D23).
func (d *DM) WipeTable(ctx context.Context, name string) error {
	_, err := d.Exec.Run(ctx, dmsetup, "wipe_table", name)
	if err != nil {
		return errors.Wrapf(err, "dm: wipe the table of %s", name)
	}

	return nil
}

func notFound(err error, action, name string) error {
	msg := strings.ToLower(err.Error())
	if strings.Contains(msg, "no such device or address") || strings.Contains(msg, "device does not exist") {
		return errors.Wrapf(ErrNotFound, "%s %s", action, name)
	}

	return errors.Wrapf(err, "dm: %s %s", action, name)
}
