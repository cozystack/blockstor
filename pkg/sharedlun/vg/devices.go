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
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/cozystack/blockstor/pkg/storage"
)

// ProbeWait is how long a caller waits for one blkid read of a device. A
// read of a multipath map queued on a path in recovery waits for that
// path, up to its recovery_tmo, and the blkid process cannot be killed
// meanwhile; the caller goes on without it (stand E15(d)).
const ProbeWait = 10 * time.Second

// Recheck is how often a remembered device whose sysfs identity did not
// change is read again to confirm its PV label.
const Recheck = 5 * time.Minute

// Errors of device resolution.
var (
	// ErrDeviceNotFound: no device on this node carries a recorded PV.
	ErrDeviceNotFound = errors.New("no device on this node carries the PV")
	// ErrAmbiguousDevice: two devices carry one PV UUID and neither is
	// stacked on the other, which is what a copied label looks like; it
	// is not guessed at.
	ErrAmbiguousDevice = errors.New("more than one device carries the PV")
	// ErrProbeStuck: a read of the device did not return within
	// ProbeWait; it goes on in the background and is not started again
	// while it runs.
	ErrProbeStuck = errors.New("a read of the device does not return")
	// ErrNotCandidate: the device is not one a shared LUN's PV can be,
	// and is never read.
	ErrNotCandidate = errors.New("not a candidate PV device")
)

// diskName is a whole disk or a partition of the kinds a LUN reaches a
// node as: SCSI (sd), virtio (vd), Xen (xvd) and NVMe namespaces.
var diskName = regexp.MustCompile(`^(sd[a-z]+|vd[a-z]+|xvd[a-z]+|nvme\d+n\d+)(p?\d+)?$`)

// multipathUUID is the device-mapper UUID of a multipath map, or of a
// partition of one (kpartx names it partN-mpath-...).
var multipathUUID = regexp.MustCompile(`^(part\d+-)?mpath-`)

// SysfsDevices finds the devices of a space's PVs among this node's block
// devices (D8): it reads PV labels with blkid and matches their UUIDs.
// The device is taken as the node presents it: when the label is seen on
// several devices stacked on one another (the paths of a multipath map
// and the map), the topmost one is the PV. It does not look inside LVM
// logical volumes or VDUSE exports, which hold consumers' data.
//
// A device found is remembered with its sysfs identity (its diskseq, its
// device-mapper UUID, its SCSI WWID) and returned again without reading
// it while that identity holds; the label is read again every Recheck.
// One SysfsDevices serves every space of the node, and each space keeps
// its own devices: resolving one space never makes another scan.
//
// Every read runs under a guard: a caller waits ProbeWait at most, and a
// device whose read is still in flight is not read a second time. A scan
// reads its devices side by side, so it waits ProbeWait at most however
// many of them hang, and it does not read a device whose identity holds
// and whose last read, within Recheck, showed another PV's label: that
// device cannot be one of the PVs looked for, as when it is another
// space's (stand E15(d)).
type SysfsDevices struct {
	Exec storage.Exec
	// SysBlock is /sys/class/block; tests point it elsewhere.
	SysBlock string
	// DevDir is /dev.
	DevDir string
	// ProbeWait replaces ProbeWait; zero is ProbeWait.
	ProbeWait time.Duration

	mu       sync.Mutex
	cache    map[string]cachedDevice
	inflight map[string]*probeCall
	// labels is, by device, the PV label its last read showed, kept
	// only for a device with a sysfs identity.
	labels map[string]seenLabel
	// now replaces time.Now in tests.
	now func() time.Time
}

// cachedDevice is a device found for a PV UUID: its sysfs identity when
// it has one, and when its label was last read.
type cachedDevice struct {
	dev      string
	identity string
	verified time.Time
}

// seenLabel is the PV label a read of a device showed, with the device's
// identity when the read started and when it started.
type seenLabel struct {
	identity, uuid string
	read           time.Time
}

// probeCall is one blkid read of a device, maybe still running.
type probeCall struct {
	started    time.Time
	done       chan struct{}
	kind, uuid string
	err        error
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

	found, stuck, err := s.scan(ctx, pvUUIDs)
	if err != nil {
		return nil, err
	}

	devs = make([]string, 0, len(pvUUIDs))

	for _, uuid := range pvUUIDs {
		matches := s.topmost(found[uuid], stuck)

		switch {
		case len(matches) == 0 && len(stuck) > 0:
			return nil, fmt.Errorf("PV %s, with %v not answering: %w", uuid, stuck, ErrProbeStuck)
		case len(matches) == 0:
			return nil, fmt.Errorf("PV %s: %w", uuid, ErrDeviceNotFound)
		case len(matches) == 1:
			devs = append(devs, matches[0])
		default:
			return nil, fmt.Errorf("PV %s on %v: %w", uuid, matches, ErrAmbiguousDevice)
		}
	}

	now := s.clock()

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.cache == nil {
		s.cache = map[string]cachedDevice{}
	}

	// Only this resolution's PVs are written: another space's stay, and
	// one whose device now carries another label fails its own re-check.
	for i, uuid := range pvUUIDs {
		s.cache[uuid] = cachedDevice{dev: devs[i], identity: s.identity(devs[i]), verified: now}
	}

	return devs, nil
}

// Scan returns, by PV UUID, the devices that carry a PV label. A device
// whose read does not return within ProbeWait is left out; with one left
// out, a device stacked under it may be a path of a map whose label the
// read would have shown, so Scan fails with ErrProbeStuck rather than
// report a path for the PV.
func (s *SysfsDevices) Scan(ctx context.Context) (map[string][]string, error) {
	found, stuck, err := s.scan(ctx, nil)
	if err != nil {
		return nil, err
	}

	for uuid, devs := range found {
		top := s.topmost(devs, stuck)
		if len(top) == 0 {
			return nil, fmt.Errorf("PV %s, with %v not answering: %w", uuid, stuck, ErrProbeStuck)
		}

		found[uuid] = top
	}

	return found, nil
}

// ScanFresh reads the label of every candidate device now, past every
// remembered device, and returns by PV UUID the topmost devices that
// carry one, with the devices whose read did not return within ProbeWait
// (docs/storage-pool-lost.md 4.4). Nothing is remembered from it.
func (s *SysfsDevices) ScanFresh(ctx context.Context) (map[string][]string, []string, error) {
	found, stuck, err := s.scan(ctx, nil)
	if err != nil {
		return nil, nil, err
	}

	for uuid, devs := range found {
		found[uuid] = s.topmost(devs, stuck)
	}

	return found, stuck, nil
}

// scan reads the label of every candidate device, all side by side, and
// names the devices whose read did not return. With want set it looks for
// those PV UUIDs only and skips a device known to carry another PV
// (otherPV); with want nil it reads every candidate.
func (s *SysfsDevices) scan(ctx context.Context, want []string) (map[string][]string, []string, error) {
	sysBlock := s.sysBlock()

	entries, err := os.ReadDir(sysBlock)
	if err != nil {
		return nil, nil, fmt.Errorf("list block devices: %w", err)
	}

	type read struct {
		dev, kind, uuid string
		err             error
	}

	reads := make([]read, len(entries))

	var wg sync.WaitGroup

	for i, entry := range entries {
		dev := filepath.Join(s.devDir(), entry.Name())
		if want != nil && s.otherPV(dev, want) {
			continue
		}

		// probe reads only candidates.
		wg.Go(func() {
			kind, uuid, err := s.probe(ctx, dev)
			reads[i] = read{dev: dev, kind: kind, uuid: uuid, err: err}
		})
	}

	wg.Wait()

	found := map[string][]string{}

	var stuck []string

	for _, got := range reads {
		if errors.Is(got.err, ErrProbeStuck) {
			stuck = append(stuck, got.dev)

			continue
		}

		if got.dev == "" || got.err != nil || got.kind != lvmLabel || got.uuid == "" {
			continue
		}

		found[got.uuid] = append(found[got.uuid], got.dev)
	}

	err = ctx.Err()
	if err != nil {
		return nil, nil, fmt.Errorf("scan block devices: %w", err)
	}

	return found, stuck, nil
}

// topmost keeps the devices of matches that no other device of matches,
// nor a device whose read did not return, is stacked on: of a multipath
// map's paths and the map, the map, also when the map's read hangs.
// Holders that are not among them (the LVs of the VG, active on the PV)
// do not count, so the PV is found while its LVs are active.
func (s *SysfsDevices) topmost(matches, stuck []string) []string {
	if len(matches) == 0 || len(matches) < 2 && len(stuck) == 0 {
		return matches
	}

	names := map[string]bool{}
	for _, dev := range append(slices.Clone(matches), stuck...) {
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

// otherPV reports whether dev is known to carry the label of a PV not in
// want: its last read, within Recheck, showed that label, and its sysfs
// identity is the one it had then. Such a device is not read again for
// want, so a device that hangs and is not one of want's PVs holds nobody
// who looks for want; a device never read is read.
func (s *SysfsDevices) otherPV(dev string, want []string) bool {
	s.mu.Lock()
	seen, ok := s.labels[dev]
	s.mu.Unlock()

	return ok && !slices.Contains(want, seen.uuid) && s.clock().Sub(seen.read) < Recheck &&
		s.identity(dev) == seen.identity
}

// remember keeps what a read of dev that started with identity showed:
// a PV label is kept for a device with an identity, anything else drops
// what was kept.
func (s *SysfsDevices) remember(dev, identity string, started time.Time, kind, uuid string, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if err != nil || kind != lvmLabel || uuid == "" || identity == "" {
		delete(s.labels, dev)

		return
	}

	if s.labels == nil {
		s.labels = map[string]seenLabel{}
	}

	s.labels[dev] = seenLabel{identity: identity, uuid: uuid, read: started}
}

// cached returns the remembered devices when every one is still the
// device it was: its sysfs identity is unchanged, read without any I/O
// to the device, and its label was read within Recheck. A device without
// an identity, or due, is read again; a read that does not return keeps
// a device whose identity holds, since a hanging read says nothing
// against it.
func (s *SysfsDevices) cached(ctx context.Context, pvUUIDs []string) ([]string, bool) {
	s.mu.Lock()
	cache := s.cache
	s.mu.Unlock()

	devs := make([]string, 0, len(pvUUIDs))
	now := s.clock()

	for _, uuid := range pvUUIDs {
		entry, ok := cache[uuid]
		if !ok {
			return nil, false
		}

		same := entry.identity != "" && s.identity(entry.dev) == entry.identity
		if same && now.Sub(entry.verified) < Recheck {
			devs = append(devs, entry.dev)

			continue
		}

		kind, got, err := s.probe(ctx, entry.dev)

		switch {
		case same && errors.Is(err, ErrProbeStuck):
		case err != nil || kind != lvmLabel || got != uuid:
			return nil, false
		default:
			s.mu.Lock()
			if current, ok := s.cache[uuid]; ok && current.dev == entry.dev {
				current.verified = now
				s.cache[uuid] = current
			}
			s.mu.Unlock()
		}

		devs = append(devs, entry.dev)
	}

	return devs, true
}

// identity is what sysfs says about which device dev is, without reading
// it: its diskseq, which the kernel raises whenever a device number is
// given to another disk, its device-mapper UUID (a multipath map's names
// the LUN) and its SCSI WWID. Empty when sysfs has none of them.
func (s *SysfsDevices) identity(dev string) string {
	dir := filepath.Join(s.sysBlock(), filepath.Base(dev))

	var parts []string

	for _, attr := range []string{"diskseq", "dm/uuid", "device/wwid"} {
		value, err := os.ReadFile(filepath.Join(dir, attr))
		if err == nil && strings.TrimSpace(string(value)) != "" {
			parts = append(parts, attr+"="+strings.TrimSpace(string(value)))
		}
	}

	if len(parts) == 0 {
		return ""
	}

	devNum, _ := os.ReadFile(filepath.Join(dir, "dev"))

	return strings.TrimSpace(string(devNum)) + " " + strings.Join(parts, " ")
}

func (s *SysfsDevices) clock() time.Time {
	if s.now != nil {
		return s.now()
	}

	return time.Now()
}

func (s *SysfsDevices) probeWait() time.Duration {
	if s.ProbeWait > 0 {
		return s.ProbeWait
	}

	return ProbeWait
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

// probe reads a device's signature type and UUID with blkid -p, under the
// guard: the read runs on its own, the caller waits at most until
// ProbeWait after the read started, and a device whose read is still in
// flight is not read again; a caller that finds one joins it.
func (s *SysfsDevices) probe(ctx context.Context, dev string) (string, string, error) {
	// The one door to blkid: a remembered device is checked again too,
	// in case its name now belongs to another device.
	if !candidate(s.sysBlock(), filepath.Base(dev)) {
		return "", "", fmt.Errorf("%s: %w", dev, ErrNotCandidate)
	}

	s.mu.Lock()

	if s.inflight == nil {
		s.inflight = map[string]*probeCall{}
	}

	call, busy := s.inflight[dev]
	if !busy {
		call = &probeCall{started: s.clock(), done: make(chan struct{})}
		s.inflight[dev] = call

		// The read outlives a caller that gave up on it.
		go func() {
			identity := s.identity(dev)

			call.kind, call.uuid, call.err = s.blkid(context.WithoutCancel(ctx), dev)
			s.remember(dev, identity, call.started, call.kind, call.uuid, call.err)

			s.mu.Lock()
			delete(s.inflight, dev)
			s.mu.Unlock()
			close(call.done)
		}()
	}

	s.mu.Unlock()

	timer := time.NewTimer(max(0, s.probeWait()-s.clock().Sub(call.started)))
	defer timer.Stop()

	select {
	case <-call.done:
		return call.kind, call.uuid, call.err
	case <-timer.C:
		return "", "", fmt.Errorf("blkid %s: %w", dev, ErrProbeStuck)
	case <-ctx.Done():
		return "", "", fmt.Errorf("blkid %s: %w", dev, ctx.Err())
	}
}

// blkid reads a device's signature type and UUID with blkid -p, which
// reads the device and not blkid's cache.
func (s *SysfsDevices) blkid(ctx context.Context, dev string) (string, string, error) {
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

// candidate reports whether a device may be a shared LUN's PV and so
// may be read; nothing else is. It is a list of what may, not of what may
// not: every other device, an LV, the device-mapper device of a qcow2
// volume (whose UUID is empty), a loop device, DRBD, a VDUSE export, is
// never read, since a read of a consumer's device can block behind its
// I/O and take a standby device's image from the VM that runs on it
// (docs/shared-lun-qcow2.md 9.2, R1). Allowed are whole disks and
// partitions of the kinds of diskName that are not virtual devices (a
// VDUSE export is a vd disk on the vdpa bus), and multipath maps.
func candidate(sysBlock, name string) bool {
	if strings.HasPrefix(name, "dm-") {
		uuid, err := os.ReadFile(filepath.Join(sysBlock, name, "dm", "uuid"))

		return err == nil && multipathUUID.Match(uuid)
	}

	if !diskName.MatchString(name) {
		return false
	}

	// In sysfs every entry is a link into /sys/devices; a test's tree may
	// use plain entries. An entry that cannot be read is not read past.
	entry := filepath.Join(sysBlock, name)

	info, err := os.Lstat(entry)
	if err != nil {
		return false
	}

	if info.Mode()&os.ModeSymlink == 0 {
		return true
	}

	target, err := os.Readlink(entry)

	return err == nil && !strings.Contains(target, "/virtual/") && !strings.Contains(target, "/vdpa")
}

// lvmLabel is blkid's type of a PV label.
const lvmLabel = "LVM2_member"
