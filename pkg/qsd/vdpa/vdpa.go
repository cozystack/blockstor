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

// Package vdpa controls VDUSE devices on the vDPA bus: it adds and
// removes them with the iproute2 `vdpa` tool, binds them to the
// virtio_vdpa bus driver through sysfs, and finds the block device the
// kernel creates for them.
//
// The vdpa netlink family is reachable only from the host network
// namespace, so the process using this package needs host networking
// (docs/shared-lun.md, section 7.1).
package vdpa

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/cockroachdb/errors"

	"github.com/cozystack/blockstor/pkg/storage"
)

// Names on the vDPA bus.
const (
	// MgmtDevVDUSE is the management device of VDUSE.
	MgmtDevVDUSE = "vduse"
	// DriverVirtio is the bus driver that turns a device into a
	// virtio-blk disk of the host.
	DriverVirtio = "virtio_vdpa"

	vdpaTool      = "vdpa"
	vduseControl  = "control"
	defaultPoll   = 50 * time.Millisecond
	sysfsFileMode = 0o200
)

var (
	// ErrNotFound is returned for a device that is not on the bus.
	ErrNotFound = errors.New("vdpa: device not found")
	// ErrNoDisk is returned while the device has no block device yet.
	ErrNoDisk = errors.New("vdpa: no block device")
	// ErrNoDebugfs: debugfs is not mounted, so flushes cannot be
	// counted.
	ErrNoDebugfs = errors.New("vdpa: debugfs is not mounted")
	// ErrBadName is returned for a name the kernel or sysfs would not take.
	ErrBadName = errors.New("vdpa: invalid device name")
)

// Device is one device on the vDPA bus, from `vdpa -j dev show`.
type Device struct {
	Name    string `json:"-"`
	Type    string `json:"type"`
	MgmtDev string `json:"mgmtdev"`
}

// Bus is the vDPA bus of one host. The zero value is not usable; set
// Exec and leave the roots empty for the real /sys and /dev.
type Bus struct {
	// Exec runs the vdpa tool.
	Exec storage.Exec
	// SysRoot replaces "/sys" (tests use a temporary directory).
	SysRoot string
	// DevRoot replaces "/dev".
	DevRoot string
	// HostRoot is where the host's files outside /dev and /sys are
	// visible, for the backing files of loop devices; "/" when empty.
	HostRoot string
	// Poll is the interval of WaitBlockDevice; zero means 50 ms.
	Poll time.Duration
}

// checkName refuses names that would escape a sysfs path or that the
// kernel truncates.
func checkName(name string) error {
	if name == "" || name == "." || name == ".." || strings.ContainsAny(name, "/\x00 \n") ||
		len(name) > MaxNameLen {
		return errors.Wrapf(ErrBadName, "%q", name)
	}

	return nil
}

// Exists reports whether name is on the vDPA bus.
func (b *Bus) Exists(name string) (bool, error) {
	err := checkName(name)
	if err != nil {
		return false, err
	}

	_, err = os.Stat(b.sys("devices", name))
	if err == nil {
		return true, nil
	}

	if os.IsNotExist(err) {
		return false, nil
	}

	return false, errors.Wrapf(err, "vdpa: stat %s", name)
}

// Add creates the vDPA device for the VDUSE device name, which the
// storage daemon must already have created. A device already on the bus
// is left as it is.
func (b *Bus) Add(ctx context.Context, name string) error {
	exists, err := b.Exists(name)
	if err != nil || exists {
		return err
	}

	_, err = b.Exec.Run(ctx, vdpaTool, "dev", "add", "name", name, "mgmtdev", MgmtDevVDUSE)
	if err != nil {
		return errors.Wrapf(err, "vdpa: add %s", name)
	}

	return nil
}

// Del removes name from the vDPA bus. The kernel then removes the
// virtio disk; the VDUSE device itself stays until its daemon destroys
// it. A device not on the bus is not an error.
func (b *Bus) Del(ctx context.Context, name string) error {
	exists, err := b.Exists(name)
	if err != nil || !exists {
		return err
	}

	_, err = b.Exec.Run(ctx, vdpaTool, "dev", "del", name)
	if err != nil {
		return errors.Wrapf(err, "vdpa: del %s", name)
	}

	return nil
}

// Driver returns the bus driver name is bound to, or "" when unbound.
func (b *Bus) Driver(name string) (string, error) {
	err := checkName(name)
	if err != nil {
		return "", err
	}

	target, err := os.Readlink(b.sys("devices", name, "driver"))
	if os.IsNotExist(err) {
		return "", nil
	}

	if err != nil {
		return "", errors.Wrapf(err, "vdpa: driver of %s", name)
	}

	return filepath.Base(target), nil
}

// BindVirtio makes virtio_vdpa the driver of name: it writes
// driver_override so that no other bus driver (vhost_vdpa) takes the
// device, unbinds it from another driver and binds it to virtio_vdpa.
// On the stand a device added while vhost_vdpa was loaded bound to
// vhost_vdpa and produced no disk (docs/shared-lun.md, section 7.2).
func (b *Bus) BindVirtio(name string) error {
	exists, err := b.Exists(name)
	if err != nil {
		return err
	}

	if !exists {
		return errors.Wrap(ErrNotFound, name)
	}

	err = writeSysfs(b.sys("devices", name, "driver_override"), DriverVirtio)
	if err != nil {
		return err
	}

	current, err := b.Driver(name)
	if err != nil || current == DriverVirtio {
		return err
	}

	if current != "" {
		err = writeSysfs(b.sys("drivers", current, "unbind"), name)
		if err != nil {
			return err
		}
	}

	return writeSysfs(b.sys("drivers", DriverVirtio, "bind"), name)
}

func writeSysfs(path, value string) error {
	err := os.WriteFile(path, []byte(value), sysfsFileMode)
	if err != nil {
		return errors.Wrapf(err, "vdpa: write %q to %s", value, path)
	}

	return nil
}

// BlockDevice returns the /dev path of the disk virtio_vdpa created for
// name, or ErrNoDisk while there is none.
func (b *Bus) BlockDevice(name string) (string, error) {
	err := checkName(name)
	if err != nil {
		return "", err
	}

	matches, err := filepath.Glob(b.sys("devices", name, "virtio*", "block", "*"))
	if err != nil {
		return "", errors.Wrap(err, "vdpa: glob")
	}

	if len(matches) == 0 {
		return "", errors.Wrap(ErrNoDisk, name)
	}

	sort.Strings(matches)

	return b.dev(filepath.Base(matches[0])), nil
}

// WaitBlockDevice polls BlockDevice until the disk appears or ctx ends.
func (b *Bus) WaitBlockDevice(ctx context.Context, name string) (string, error) {
	poll := b.Poll
	if poll <= 0 {
		poll = defaultPoll
	}

	ticker := time.NewTicker(poll)
	defer ticker.Stop()

	for {
		dev, err := b.BlockDevice(name)
		if !errors.Is(err, ErrNoDisk) {
			return dev, err
		}

		select {
		case <-ctx.Done():
			return "", errors.Wrapf(ctx.Err(), "vdpa: wait for the disk of %s", name)
		case <-ticker.C:
		}
	}
}

// List returns the devices on the vDPA bus, sorted by name.
func (b *Bus) List(ctx context.Context) ([]Device, error) {
	out, err := b.Exec.Run(ctx, vdpaTool, "-j", "dev", "show")
	if err != nil {
		return nil, errors.Wrap(err, "vdpa: list")
	}

	var parsed struct {
		Dev map[string]Device `json:"dev"`
	}

	err = json.Unmarshal(out, &parsed)
	if err != nil {
		return nil, errors.Wrapf(err, "vdpa: parse %q", out)
	}

	devices := make([]Device, 0, len(parsed.Dev))

	for name, dev := range parsed.Dev {
		dev.Name = name
		devices = append(devices, dev)
	}

	sort.Slice(devices, func(i, j int) bool { return devices[i].Name < devices[j].Name })

	return devices, nil
}

// VDUSEDevices returns the names of the VDUSE devices of the kernel,
// from /dev/vduse, sorted. A device stays there after its daemon died
// until someone destroys it.
func (b *Bus) VDUSEDevices() ([]string, error) {
	entries, err := os.ReadDir(b.dev("vduse"))
	if os.IsNotExist(err) {
		return nil, nil
	}

	if err != nil {
		return nil, errors.Wrap(err, "vdpa: read /dev/vduse")
	}

	names := make([]string, 0, len(entries))

	for _, entry := range entries {
		if entry.Name() != vduseControl {
			names = append(names, entry.Name())
		}
	}

	return names, nil
}

// Leftovers returns the VDUSE devices with prefix that are not on the
// vDPA bus: devices whose daemon went away without destroying them, or
// that were never added. Names without the prefix belong to someone
// else and are not reported.
func (b *Bus) Leftovers(prefix string) ([]string, error) {
	names, err := b.VDUSEDevices()
	if err != nil {
		return nil, err
	}

	var out []string

	for _, name := range names {
		if !strings.HasPrefix(name, prefix) {
			continue
		}

		exists, err := b.Exists(name)
		if err != nil {
			return nil, err
		}

		if !exists {
			out = append(out, name)
		}
	}

	return out, nil
}

func (b *Bus) sys(parts ...string) string {
	return b.root(append([]string{"bus", "vdpa"}, parts...)...)
}

func (b *Bus) dev(parts ...string) string {
	root := b.DevRoot
	if root == "" {
		root = "/dev"
	}

	return filepath.Join(append([]string{root}, parts...)...)
}
