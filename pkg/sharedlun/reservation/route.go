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
	"bufio"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
)

// deviceMapperPrefix starts every reason of a node whose device takes no
// reservation commands from blockstor; DeviceUnsupported tests for it.
const deviceMapperPrefix = "device-mapper device: "

// Reasons of a node's entry, or of a space, whose device was refused.
const (
	// ReasonDeviceMapper: a device-mapper device that is not a multipath
	// map (A1 of review r2): a crypt or linear map has no paths of its
	// own to send reservation commands through.
	ReasonDeviceMapper = deviceMapperPrefix + "only the paths of a multipath map take reservation commands, and " +
		"this device is another kind of map; the node takes no part in the reservation"
	// ReasonMultipathdKeys: multipathd on the node manages reservation
	// keys itself (reservation_key, or a prkeys file). It registers and
	// removes keys on the paths behind blockstor's back.
	ReasonMultipathdKeys = deviceMapperPrefix + "multipathd on this node manages reservation keys " +
		"(reservation_key in its configuration, or a prkeys file); it would register and remove keys behind " +
		"blockstor's back, so the node takes no part in the reservation"
	// ReasonMultipathConfigUnreadable: whether multipathd manages keys
	// cannot be told: the host's configuration is there but cannot be
	// read.
	ReasonMultipathConfigUnreadable = deviceMapperPrefix + "the host's multipath configuration " +
		"(/etc/multipath.conf, /etc/multipath) is there but cannot be read, so whether multipathd " +
		"manages reservation keys is unknown; the node takes no part in the reservation"
)

// HostEtc is where the satellite sees the host's multipath configuration:
// /etc/multipath.conf and /etc/multipath are mounted read-only below it
// with the same names.
const HostEtc = "/host/etc"

// ErrDeviceMapper: reservation commands are not issued through this
// device. An error that matches it carries the reason of the node's
// entry (DeviceReason).
var ErrDeviceMapper = errors.New("the device takes no reservation commands from blockstor")

// deviceError is a refusal of a device: the entry reason and what was
// found.
type deviceError struct {
	reason string
	detail string
}

func (e *deviceError) Error() string { return e.detail + ": " + e.reason }

func (e *deviceError) Is(target error) bool { return target == ErrDeviceMapper }

// DeviceReason is the reason of a node's entry for an error that matches
// ErrDeviceMapper, and "" for any other error.
func DeviceReason(err error) string {
	var de *deviceError
	if errors.As(err, &de) {
		return de.reason
	}

	return ""
}

// RefusedDevice is an error that matches ErrDeviceMapper with reason,
// for openers outside this package's tree walk (tests).
func RefusedDevice(reason, detail string) error {
	return &deviceError{reason: reason, detail: detail}
}

// DeviceUnsupported reports whether a node's entry reason says its device
// takes no reservation commands. It is the one test of a device kind
// outside Route, so the two change together.
func DeviceUnsupported(reason string) bool {
	return strings.HasPrefix(reason, deviceMapperPrefix)
}

// multipathUUIDPrefix starts the dm uuid of a map dm-multipath owns.
const multipathUUIDPrefix = "mpath-"

// Route is the one place that decides how reservation commands reach the
// LUN through dev: through the device itself (no paths), through each
// path of a multipath map (the names of its slaves under sysBlock, such
// as sdc), or not at all (ErrDeviceMapper) for any other device-mapper
// device. A SCSI registration belongs to an I_T nexus, which is a path,
// not the map: dm-multipath would register on every path and, when a
// register fails on any path for any reason, a dead one included,
// unregister the key on all of them. sysBlock is /sys/block, or a fake
// tree in tests.
func Route(sysBlock, dev string) ([]string, error) {
	target, err := filepath.EvalSymlinks(dev)
	if err != nil {
		return nil, fmt.Errorf("resolve %s: %w", dev, err)
	}

	entry := filepath.Join(sysBlock, filepath.Base(target))

	_, err = os.Stat(filepath.Join(entry, "dm"))
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}

	if err != nil {
		return nil, fmt.Errorf("read the sysfs entry of %s: %w", dev, err)
	}

	raw, err := os.ReadFile(filepath.Join(entry, "dm", "uuid"))
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("read the dm uuid of %s: %w", dev, err)
	}

	uuid := strings.TrimSpace(string(raw))
	if !strings.HasPrefix(uuid, multipathUUIDPrefix) {
		return nil, &deviceError{reason: ReasonDeviceMapper, detail: fmt.Sprintf("%s: dm uuid %q", dev, uuid)}
	}

	slaves, err := os.ReadDir(filepath.Join(entry, "slaves"))
	if err != nil {
		return nil, fmt.Errorf("list the paths of %s: %w", dev, err)
	}

	paths := make([]string, 0, len(slaves))
	for _, s := range slaves {
		paths = append(paths, s.Name())
	}

	slices.Sort(paths)

	if len(paths) == 0 {
		return nil, fmt.Errorf("%w: multipath map %s has no paths", ErrTransient, dev)
	}

	return paths, nil
}

// PathLive reports whether the SCSI device of a path is running: a path
// whose device is offline, blocked or being deleted takes no command, and
// its registration is left as it is.
func PathLive(sysBlock, name string) bool {
	state, err := os.ReadFile(filepath.Join(sysBlock, name, "device", "state"))

	return err == nil && strings.TrimSpace(string(state)) == "running"
}

// MultipathdKeys checks the host's multipath configuration under etc for
// reservation keys multipathd manages itself: a reservation_key setting
// in multipath.conf or a file of multipath/conf.d, or a key in
// multipath/prkeys. A file or directory that is not there has no keys,
// and neither has an empty directory where a file is expected (what a
// container runtime leaves at the mount point of a file the host does
// not have); one that is there but cannot be read refuses: the answer is
// unknown.
func MultipathdKeys(etc string) error {
	confs, err := confFiles(filepath.Join(etc, "multipath", "conf.d"))
	if err != nil {
		return err
	}

	for _, conf := range append([]string{filepath.Join(etc, "multipath.conf")}, confs...) {
		found, err := hasLine(conf, func(line string) bool {
			fields := strings.Fields(line)

			return len(fields) > 1 && fields[0] == "reservation_key"
		})
		if err != nil {
			return err
		}

		if found {
			return &deviceError{reason: ReasonMultipathdKeys, detail: conf + " sets reservation_key"}
		}
	}

	prkeys := filepath.Join(etc, "multipath", "prkeys")

	found, err := hasLine(prkeys, func(string) bool { return true })
	if err != nil {
		return err
	}

	if found {
		return &deviceError{reason: ReasonMultipathdKeys, detail: prkeys + " lists keys"}
	}

	return nil
}

// confFiles lists the *.conf files of dir; a dir that is not there has
// none.
func confFiles(dir string) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}

	if err != nil {
		return nil, &deviceError{reason: ReasonMultipathConfigUnreadable, detail: err.Error()}
	}

	var confs []string

	for _, entry := range entries {
		if !entry.IsDir() && strings.HasSuffix(entry.Name(), ".conf") {
			confs = append(confs, filepath.Join(dir, entry.Name()))
		}
	}

	return confs, nil
}

// hasLine reports whether a line of the file, trimmed and outside
// comments, matches; a file that does not exist has none, and neither
// has an empty directory in its place.
func hasLine(path string, match func(string) bool) (bool, error) {
	info, err := os.Stat(path)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}

	if err == nil && info.IsDir() {
		entries, err := os.ReadDir(path)
		if err == nil && len(entries) == 0 {
			return false, nil
		}

		return false, &deviceError{reason: ReasonMultipathConfigUnreadable, detail: path + " is a directory"}
	}

	file, err := os.Open(path)
	if err != nil {
		return false, &deviceError{reason: ReasonMultipathConfigUnreadable, detail: err.Error()}
	}

	defer func() { _ = file.Close() }()

	scan := bufio.NewScanner(file)
	for scan.Scan() {
		line, _, _ := strings.Cut(scan.Text(), "#")
		line = strings.TrimSpace(line)

		if line != "" && match(line) {
			return true, nil
		}
	}

	err = scan.Err()
	if err != nil {
		return false, &deviceError{reason: ReasonMultipathConfigUnreadable, detail: err.Error()}
	}

	return false, nil
}
