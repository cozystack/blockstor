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

package satellite

import (
	"context"
	"os"
	"path/filepath"
	"strings"

	"github.com/cockroachdb/errors"

	"github.com/cozystack/blockstor/pkg/storage"
)

// Backing is what a probe of a local pool's backing found
// (docs/storage-pool-lost.md 4.4).
type Backing struct {
	// Present is true when the VG, the thin pool, the zpool or the
	// directory answers.
	Present bool
	// Unknown is why the probe could not tell; set, the pool counts as
	// present.
	Unknown string
	// Active names what of the backing is still in use on the node: its
	// device-mapper devices, zvols and loop devices.
	Active []string
}

// DMDevice is one device-mapper device of the host.
type DMDevice struct {
	Name string
	UUID string
}

// HostView is what a probe reads of the host besides the pool itself.
// None of it does I/O on the backing: it lists what the kernel holds.
type HostView interface {
	// DMDevices lists the device-mapper devices.
	DMDevices(ctx context.Context) ([]DMDevice, error)
	// ZVols lists the zvol device nodes under the zpool or dataset.
	ZVols(ctx context.Context, pool string) ([]string, error)
	// LoopFiles lists the files loop devices are attached to.
	LoopFiles(ctx context.Context) ([]string, error)
}

// ExecHostView reads the host with dmsetup, losetup and /dev/zvol.
type ExecHostView struct {
	Exec storage.Exec
	// ZVolDir is where the zvol device nodes are; empty means
	// /dev/zvol.
	ZVolDir string
}

// DMDevices implements HostView.
func (h ExecHostView) DMDevices(ctx context.Context) ([]DMDevice, error) {
	out, err := h.Exec.Run(ctx, "dmsetup", "info", "-c", "--noheadings", "--separator", " ", "-o", "name,uuid")
	if err != nil {
		if strings.Contains(string(out), "No devices found") {
			return nil, nil
		}

		return nil, errors.Wrap(err, "dmsetup info")
	}

	return ParseDMDevices(string(out)), nil
}

// ParseDMDevices reads `dmsetup info -c --noheadings --separator ' '
// -o name,uuid`.
func ParseDMDevices(out string) []DMDevice {
	var devs []DMDevice

	for line := range strings.Lines(out) {
		fields := strings.Fields(line)
		if len(fields) == 0 || line == "No devices found\n" {
			continue
		}

		dev := DMDevice{Name: fields[0], UUID: ""}
		if len(fields) > 1 {
			dev.UUID = fields[1]
		}

		devs = append(devs, dev)
	}

	return devs
}

// ZVols implements HostView.
func (h ExecHostView) ZVols(_ context.Context, pool string) ([]string, error) {
	dir := h.ZVolDir
	if dir == "" {
		dir = "/dev/zvol"
	}

	var vols []string

	err := filepath.WalkDir(filepath.Join(dir, pool), func(path string, entry os.DirEntry, err error) error {
		if err != nil {
			return err
		}

		if !entry.IsDir() {
			vols = append(vols, path)
		}

		return nil
	})
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}

	return vols, errors.Wrap(err, "list zvols")
}

// LoopFiles implements HostView.
func (h ExecHostView) LoopFiles(ctx context.Context) ([]string, error) {
	out, err := h.Exec.Run(ctx, "losetup", "--list", "--noheadings", "--output", "BACK-FILE")
	if err != nil {
		return nil, errors.Wrap(err, "losetup --list")
	}

	var files []string

	for line := range strings.Lines(string(out)) {
		if file := strings.TrimSpace(line); file != "" {
			files = append(files, file)
		}
	}

	return files, nil
}

// ProbeLocalBacking looks at a local pool's backing afresh: whether it
// answers, and what of it is still active on the node
// (docs/storage-pool-lost.md 4.4). Commands that do not return before
// ctx ends make the answer unknown.
func ProbeLocalBacking(ctx context.Context, kind string, props map[string]string, exec storage.Exec, host HostView) Backing {
	var backing Backing

	provider, err := NewProviderFromKind(kind, props, exec)
	if err != nil || provider == nil {
		backing.Unknown = "the pool has no backing to probe"
		if err != nil {
			backing.Unknown = err.Error()
		}

		return backing
	}

	// As writeCapacity reads it: a probe that did not return says
	// nothing, every other failure is a backing that is not there.
	_, err = provider.PoolStatus(ctx)
	backing.Present = err == nil

	if ctx.Err() != nil {
		err = ctx.Err()
	}

	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		backing.Unknown = "the probe of the backing did not return: " + err.Error()

		return backing
	}

	active, err := activeOf(ctx, kind, props, host)
	if err != nil {
		backing.Unknown = err.Error()
	}

	backing.Active = active

	return backing
}

func activeOf(ctx context.Context, kind string, props map[string]string, host HostView) ([]string, error) {
	switch kind {
	case ProviderKindLVM, ProviderKindLVMThin:
		vg, _ := fillLVMThinFromGeneric(props[propLvmVG], props[propThinPool], props[propStorPoolName])

		return activeDMOfVG(ctx, vg, host)
	case ProviderKindZFS, ProviderKindZFSThin:
		return activeZVols(ctx, zpoolOf(kind, props), host)
	case ProviderKindFile, ProviderKindFileThin:
		return activeLoops(ctx, props[propFileDir], host)
	}

	return nil, nil
}

// activeDMOfVG names the device-mapper devices of the VG's LVs: LVM
// names them <vg>-<lv> with every dash of either doubled.
func activeDMOfVG(ctx context.Context, vg string, host HostView) ([]string, error) {
	devs, err := host.DMDevices(ctx)
	if err != nil {
		return nil, errors.Wrap(err, "list device-mapper devices")
	}

	prefix := strings.ReplaceAll(vg, "-", "--") + "-"

	var active []string

	for _, dev := range devs {
		if strings.HasPrefix(dev.Name, prefix) && !strings.HasPrefix(dev.Name[len(prefix):], "-") {
			active = append(active, "device-mapper device "+dev.Name)
		}
	}

	return active, nil
}

func zpoolOf(kind string, props map[string]string) string {
	primary, secondary := propZPool, propZPoolThin
	if kind == ProviderKindZFSThin {
		primary, secondary = propZPoolThin, propZPool
	}

	for _, key := range []string{primary, secondary, propStorPoolName} {
		if props[key] != "" {
			return props[key]
		}
	}

	return ""
}

func activeZVols(ctx context.Context, pool string, host HostView) ([]string, error) {
	vols, err := host.ZVols(ctx, pool)
	if err != nil {
		return nil, errors.Wrap(err, "list zvols")
	}

	active := make([]string, 0, len(vols))
	for _, vol := range vols {
		active = append(active, "zvol "+vol)
	}

	return active, nil
}

func activeLoops(ctx context.Context, dir string, host HostView) ([]string, error) {
	files, err := host.LoopFiles(ctx)
	if err != nil {
		return nil, errors.Wrap(err, "list loop devices")
	}

	dir = filepath.Clean(dir) + string(filepath.Separator)

	var active []string

	for _, file := range files {
		if strings.HasPrefix(file, dir) {
			active = append(active, "loop device of "+file)
		}
	}

	return active, nil
}
