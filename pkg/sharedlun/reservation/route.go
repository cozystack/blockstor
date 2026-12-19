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
	// ReasonMultipathNotSCSI: a multipath map whose paths are not SCSI
	// disks (NVMe namespaces under dm-multipath): an NVMe registration
	// belongs to the host, not to a path, which D52 does not cover.
	ReasonMultipathNotSCSI = deviceMapperPrefix + "the paths of this multipath map are not SCSI disks " +
		"(NVMe namespaces register per host, not per path); multipath over NVMe is not supported, and the " +
		"node takes no part in the reservation"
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
	// ReasonHostEtcNotMounted: the satellite was deployed without the
	// host's /etc, so the multipath configuration cannot be looked at.
	ReasonHostEtcNotMounted = deviceMapperPrefix + "the host's /etc is not mounted in the satellite at " +
		HostEtc + ", so whether multipathd manages reservation keys is unknown; the node takes no part " +
		"in the reservation"
	// ReasonMultipathConfigElsewhere: multipath.conf moves config_dir or
	// prkeys_file out of /etc/multipath, where the satellite does not
	// look.
	ReasonMultipathConfigElsewhere = deviceMapperPrefix + "multipath.conf keeps configuration or keys " +
		"outside /etc/multipath (config_dir, prkeys_file), where blockstor does not read; the node takes no " +
		"part in the reservation"
)

// HostEtc is where the satellite sees the host's /etc, mounted read-only.
// Only multipath.conf and multipath/ are read from it.
const HostEtc = "/host/etc"

// multipathDir is multipathd's directory on the host: the default
// config_dir (multipathDir/conf.d) and prkeys_file (multipathDir/prkeys)
// are in it.
const multipathDir = hostEtcRoot + "/multipath"

// hostEtcRoot is the host's /etc, mounted at HostEtc.
const hostEtcRoot = "/etc"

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
		// A SCSI disk has the scsi_disk class under its device.
		_, err := os.Stat(filepath.Join(sysBlock, s.Name(), "device", "scsi_disk"))
		if errors.Is(err, os.ErrNotExist) {
			return nil, &deviceError{reason: ReasonMultipathNotSCSI, detail: fmt.Sprintf("%s: path %s", dev, s.Name())}
		}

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

// MultipathdKeys checks the host's multipath configuration under etc (the
// host's /etc) for reservation keys multipathd manages itself: a
// reservation_key setting in multipath.conf or a *.conf file of its
// config_dir, or a key in its prkeys_file. A configuration that is not
// there has no keys; one that is there but cannot be read, an etc that
// is not mounted, or a config_dir or prkeys_file outside /etc/multipath
// refuses: the answer is unknown.
func MultipathdKeys(etc string) error {
	info, err := os.Stat(etc)
	if err != nil || !info.IsDir() {
		return &deviceError{reason: ReasonHostEtcNotMounted, detail: fmt.Sprintf("%s: %v", etc, err)}
	}

	main, err := hostFile(etc, hostEtcRoot+"/multipath.conf")
	if err != nil {
		return err
	}

	settings, err := readSettings(main)
	if err != nil {
		return err
	}

	confDir, err := onHost(etc, settings["config_dir"], multipathDir+"/conf.d")
	if err != nil {
		return err
	}

	prkeys, err := onHost(etc, settings["prkeys_file"], multipathDir+"/prkeys")
	if err != nil {
		return err
	}

	confs, err := confFiles(etc, confDir)
	if err != nil {
		return err
	}

	if _, set := settings["reservation_key"]; set {
		return &deviceError{reason: ReasonMultipathdKeys, detail: main + " sets reservation_key"}
	}

	for _, conf := range confs {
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

	found, err := hasLine(prkeys, func(string) bool { return true })
	if err != nil {
		return err
	}

	if found {
		return &deviceError{reason: ReasonMultipathdKeys, detail: prkeys + " lists keys"}
	}

	return nil
}

// readSettings returns the first value of each setting in a multipath
// configuration file, quotes removed; a file that is not there has none.
func readSettings(path string) (map[string]string, error) {
	settings := map[string]string{}

	_, err := hasLine(path, func(line string) bool {
		fields := strings.Fields(line)
		if len(fields) > 1 {
			if _, seen := settings[fields[0]]; !seen {
				settings[fields[0]] = strings.Trim(fields[1], `"`)
			}
		}

		return false
	})

	return settings, err
}

// onHost maps a path multipathd uses on the host to where it is under
// etc; value empty means the default. A path outside /etc/multipath is
// refused.
func onHost(etc, value, fallback string) (string, error) {
	if value == "" {
		value = fallback
	}

	clean := filepath.Clean(value)
	if clean != multipathDir && !strings.HasPrefix(clean, multipathDir+"/") {
		return "", &deviceError{reason: ReasonMultipathConfigElsewhere, detail: value}
	}

	return hostFile(etc, clean)
}

// symlinkHops bounds the symbolic links followed for one path.
const symlinkHops = 16

// hostFile returns where the host's path, under /etc, is seen below etc
// (the host's /etc as mounted). Symbolic links are followed as the host
// follows them: an absolute target is a path on the host, not in the
// container, and a relative one is taken from the link's directory. A
// link that leads out of /etc, which is not mounted, refuses: what
// multipathd reads there is unknown. A path that does not exist is
// returned as it is, and reads as absent.
func hostFile(etc, path string) (string, error) {
	hops := 0
	rest := strings.Split(strings.TrimPrefix(filepath.Clean(path), hostEtcRoot+"/"), "/")
	host := hostEtcRoot

	for len(rest) > 0 {
		next := filepath.Join(host, rest[0])
		local := filepath.Join(etc, strings.TrimPrefix(next, hostEtcRoot))

		info, err := os.Lstat(local)
		if err != nil || info.Mode()&os.ModeSymlink == 0 {
			host, rest = next, rest[1:]

			continue
		}

		hops++

		target, err := os.Readlink(local)
		if err != nil || hops > symlinkHops {
			return "", &deviceError{reason: ReasonMultipathConfigUnreadable, detail: fmt.Sprintf("%s: %v", next, err)}
		}

		if !filepath.IsAbs(target) {
			target = filepath.Join(host, target)
		}

		target = filepath.Clean(target)
		if !strings.HasPrefix(target, hostEtcRoot+"/") {
			return "", &deviceError{
				reason: ReasonMultipathConfigUnreadable,
				detail: fmt.Sprintf("%s links to %s, outside the host's /etc that the satellite sees", next, target),
			}
		}

		rest = append(strings.Split(strings.TrimPrefix(target, hostEtcRoot+"/"), "/"), rest[1:]...)
		host = hostEtcRoot
	}

	return filepath.Join(etc, strings.TrimPrefix(host, hostEtcRoot)), nil
}

// confFiles lists the *.conf files of the host's dir, as seen below etc;
// a dir that is not there has none.
func confFiles(etc, dir string) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}

	if err != nil {
		return nil, &deviceError{reason: ReasonMultipathConfigUnreadable, detail: err.Error()}
	}

	var confs []string

	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".conf") {
			continue
		}

		conf, err := hostFile(etc, hostEtcRoot+strings.TrimPrefix(filepath.Join(dir, entry.Name()), etc))
		if err != nil {
			return nil, err
		}

		confs = append(confs, conf)
	}

	return confs, nil
}

// hasLine reports whether a line of the file, trimmed and outside
// comments, matches; a file that does not exist has none.
func hasLine(path string, match func(string) bool) (bool, error) {
	file, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}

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
