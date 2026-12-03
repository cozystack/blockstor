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

package vg

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"

	"github.com/cozystack/blockstor/pkg/storage"
)

// Errors of device resolution.
var (
	// ErrDeviceNotFound: no device on this node carries a recorded PV.
	ErrDeviceNotFound = errors.New("no device on this node carries the PV")
	// ErrAmbiguousDevice: two devices carry one PV UUID and neither is
	// stacked on the other, which is what a copied label looks like; it
	// is not guessed at.
	ErrAmbiguousDevice = errors.New("more than one device carries the PV")
)

// skippedPrefixes are block devices that are never a shared LUN's PV:
// DRBD, ZFS volumes, NBD and RAM disks. A PV label inside one of them is a
// guest's, or a copy, and must not be taken for the LUN's.
//
//nolint:gochecknoglobals // a fixed table
var skippedPrefixes = []string{"drbd", "zd", "nbd", "ram", "zram", "sr", "fd"}

// lvUUIDPrefix starts the device-mapper UUID of an LVM logical volume.
// An active LV holds a consumer's data, so a label in it is a guest's.
const lvUUIDPrefix = "LVM-"

// SysfsDevices finds the devices of a space's PVs among this node's block
// devices (D8): it reads PV labels with blkid and matches their UUIDs.
// The device is taken as the node presents it: when the label is seen on
// several devices stacked on one another (the paths of a multipath map
// and the map), the topmost one is the PV. It does not look inside LVM
// logical volumes or VDUSE exports, which hold consumers' data.
type SysfsDevices struct {
	Exec storage.Exec
	// SysBlock is /sys/class/block; tests point it elsewhere.
	SysBlock string
	// DevDir is /dev.
	DevDir string

	mu    sync.Mutex
	cache map[string]string
}

// Resolve returns the device of each PV UUID, in order. A remembered
// device is checked to still carry its UUID before it is returned.
func (s *SysfsDevices) Resolve(ctx context.Context, pvUUIDs []string) ([]string, error) {
	if len(pvUUIDs) == 0 {
		return nil, fmt.Errorf("resolve: %w", ErrDeviceNotFound)
	}

	devs, ok := s.cached(ctx, pvUUIDs)
	if ok {
		return devs, nil
	}

	found, err := s.Scan(ctx)
	if err != nil {
		return nil, err
	}

	devs = make([]string, 0, len(pvUUIDs))

	for _, uuid := range pvUUIDs {
		matches := s.topmost(found[uuid])

		switch len(matches) {
		case 0:
			return nil, fmt.Errorf("PV %s: %w", uuid, ErrDeviceNotFound)
		case 1:
			devs = append(devs, matches[0])
		default:
			return nil, fmt.Errorf("PV %s on %v: %w", uuid, matches, ErrAmbiguousDevice)
		}
	}

	s.mu.Lock()
	s.cache = map[string]string{}

	for i, uuid := range pvUUIDs {
		s.cache[uuid] = devs[i]
	}
	s.mu.Unlock()

	return devs, nil
}

// Scan returns, by PV UUID, the devices that carry a PV label.
func (s *SysfsDevices) Scan(ctx context.Context) (map[string][]string, error) {
	sysBlock := s.sysBlock()

	entries, err := os.ReadDir(sysBlock)
	if err != nil {
		return nil, fmt.Errorf("list block devices: %w", err)
	}

	found := map[string][]string{}

	for _, entry := range entries {
		name := entry.Name()
		if skipped(sysBlock, name) {
			continue
		}

		dev := filepath.Join(s.devDir(), name)

		kind, uuid, err := s.probe(ctx, dev)
		if err != nil || kind != lvmLabel || uuid == "" {
			continue
		}

		found[uuid] = append(found[uuid], dev)
	}

	return found, nil
}

// topmost keeps the devices of matches that no other device of matches
// is stacked on: of a multipath map's paths and the map, the map. Holders
// that are not among matches (the LVs of the VG, active on the PV) do not
// count, so the PV is found while its LVs are active.
func (s *SysfsDevices) topmost(matches []string) []string {
	if len(matches) < 2 {
		return matches
	}

	names := map[string]bool{}
	for _, dev := range matches {
		names[filepath.Base(dev)] = true
	}

	var top []string

	for _, dev := range matches {
		holders, _ := os.ReadDir(filepath.Join(s.sysBlock(), filepath.Base(dev), "holders"))
		if !slices.ContainsFunc(holders, func(h os.DirEntry) bool { return names[h.Name()] }) {
			top = append(top, dev)
		}
	}

	return top
}

// cached returns the remembered devices when every one still carries its
// UUID.
func (s *SysfsDevices) cached(ctx context.Context, pvUUIDs []string) ([]string, bool) {
	s.mu.Lock()
	cache := s.cache
	s.mu.Unlock()

	devs := make([]string, 0, len(pvUUIDs))

	for _, uuid := range pvUUIDs {
		dev, ok := cache[uuid]
		if !ok {
			return nil, false
		}

		kind, got, err := s.probe(ctx, dev)
		if err != nil || kind != lvmLabel || got != uuid {
			return nil, false
		}

		devs = append(devs, dev)
	}

	return devs, true
}

func (s *SysfsDevices) sysBlock() string {
	if s.SysBlock == "" {
		return "/sys/class/block"
	}

	return s.SysBlock
}

func (s *SysfsDevices) devDir() string {
	if s.DevDir == "" {
		return "/dev"
	}

	return s.DevDir
}

// probe reads a device's signature type and UUID with blkid -p, which
// reads the device and not blkid's cache.
func (s *SysfsDevices) probe(ctx context.Context, dev string) (string, string, error) {
	out, err := s.Exec.Run(ctx, "blkid", "-p", "-o", "export", dev)
	if err != nil {
		return "", "", fmt.Errorf("blkid %s: %w", dev, err)
	}

	var kind, uuid string

	for line := range strings.SplitSeq(string(out), "\n") {
		key, value, _ := strings.Cut(strings.TrimSpace(line), "=")

		switch key {
		case "TYPE":
			kind = value
		case "UUID":
			uuid = value
		}
	}

	return kind, uuid, nil
}

// skipped reports a device that is never probed: one of skippedPrefixes,
// an LVM logical volume or a device-mapper device whose UUID cannot be
// read, or a VDUSE export, whose sysfs path runs through the vdpa bus.
func skipped(sysBlock, name string) bool {
	if slices.ContainsFunc(skippedPrefixes, func(prefix string) bool { return strings.HasPrefix(name, prefix) }) {
		return true
	}

	if strings.HasPrefix(name, "dm-") {
		uuid, err := os.ReadFile(filepath.Join(sysBlock, name, "dm", "uuid"))
		if err != nil || strings.HasPrefix(string(uuid), lvUUIDPrefix) {
			return true
		}
	}

	target, err := os.Readlink(filepath.Join(sysBlock, name))

	return err == nil && (strings.Contains(target, "/vduse") || strings.Contains(target, "/vdpa"))
}

// lvmLabel is blkid's type of a PV label.
const lvmLabel = "LVM2_member"
