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

// Package thin is the writer node's data path of a thin (qcow2) volume
// (docs/shared-lun.md 7.3, 6.3, 6.4): a storage daemon in the
// blockstor-qsd pod opens the image on the LV and exports it through
// VDUSE, and a dm-linear over the VDUSE disk is the consumer's device.
// The order of the steps against the attach gate is the attacher's;
// this package only performs them.
package thin

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/cozystack/blockstor/pkg/qsd/daemon"
	"github.com/cozystack/blockstor/pkg/qsd/dm"
	"github.com/cozystack/blockstor/pkg/qsd/supervisor"
	"github.com/cozystack/blockstor/pkg/sharedlun/vg"
	"github.com/cozystack/blockstor/pkg/storage"
)

// Poll is how often an active thin volume is looked at on its writer
// node: the poll of the highest written offset of 6.3.
const Poll = supervisor.DefaultPoll

// KillTimeout bounds the swap to the error target of a kill. The swap
// waits for the requests below the device, which a live daemon answers
// at once; it hangs only behind a dead one (daemon.FailConsumer).
const KillTimeout = 10 * time.Second

const (
	devPrefix   = "bs-"
	mapperDir   = "/dev/mapper/"
	sectorShift = 9
)

// DMName is the consumer device of a volume, bs-<definition>_<number>
// (7.3).
func DMName(rdName string, vn int32) string { return devPrefix + vg.LVName(rdName, vn) }

// DevicePath is the path the consumer opens.
func DevicePath(rdName string, vn int32) string { return mapperDir + DMName(rdName, vn) }

// VDUSEName is the name of the volume's daemon and VDUSE device.
func VDUSEName(rdName string, vn int32) string {
	return daemon.VDUSEName(daemon.DefaultPrefix, vg.LVName(rdName, vn))
}

// QSD is the blockstor-qsd pod of this node (pkg/qsd/client).
type QSD interface {
	Start(ctx context.Context, spec *daemon.Spec) (string, error)
	Stop(ctx context.Context, name string) error
	Kill(ctx context.Context, name string) error
	Highest(ctx context.Context, name string) (int64, error)
	Resize(ctx context.Context, name string, size int64) error
}

// Sizes reads the size of a block device.
type Sizes interface {
	Size(ctx context.Context, dev string) (int64, error)
}

// BlockDev reads sizes with blockdev.
type BlockDev struct {
	Exec storage.Exec
}

// Size implements Sizes.
func (b BlockDev) Size(ctx context.Context, dev string) (int64, error) {
	out, err := b.Exec.Run(ctx, "blockdev", "--getsize64", dev)
	if err != nil {
		return 0, fmt.Errorf("size of %s: %w", dev, err)
	}

	size, err := strconv.ParseInt(strings.TrimSpace(string(out)), 10, 64)
	if err != nil {
		return 0, fmt.Errorf("size of %s: %w", dev, err)
	}

	return size, nil
}

// Volume is one thin volume on its writer node.
type Volume struct {
	Definition string
	Number     int32
	// Image is the LV's path.
	Image string
	// LVBytes is the LV's current size.
	LVBytes int64
	// VirtualBytes is the size the consumer sees (spec.virtualSizeKib).
	VirtualBytes int64
	// Policy is the size policy of D14.
	Policy supervisor.Policy
}

// Device is the state of a volume's consumer device on this node.
type Device struct {
	Exists bool
	Open   bool
}

// Exporter performs the thin data path's steps on this node.
type Exporter struct {
	QSD QSD
	// Suspender owns the device-mapper devices and their suspend
	// reasons (6.4).
	Suspender *dm.Suspender
	Sizes     Sizes

	mu sync.Mutex
	// synced holds the devices whose suspend reasons this process has
	// recomputed: the set is lost on a restart, a suspension is not.
	synced map[string]bool
}

// Attach starts the daemon, or finds it running, grows the image to the
// volume's virtual size, and creates the consumer device over the VDUSE
// disk, or brings an existing one to the disk's length. It returns the
// device's path. The LV must be active and the image open permission
// recorded (imageOpenEpoch) before.
func (e *Exporter) Attach(ctx context.Context, vol *Volume) (string, error) {
	name := VDUSEName(vol.Definition, vol.Number)

	disk, err := e.QSD.Start(ctx, &daemon.Spec{Name: name, Image: vol.Image, Driver: daemon.DriverHostDevice})
	if err != nil {
		return "", fmt.Errorf("start the daemon of %s: %w", vol.Image, err)
	}

	size, err := e.Sizes.Size(ctx, disk)
	if err != nil {
		return "", fmt.Errorf("the disk of %s: %w", name, err)
	}

	if size < vol.VirtualBytes {
		err = e.QSD.Resize(ctx, name, vol.VirtualBytes)
		if err != nil {
			return "", fmt.Errorf("grow the image of %s: %w", vol.Image, err)
		}

		size, err = e.Sizes.Size(ctx, disk)
		if err != nil {
			return "", fmt.Errorf("the disk of %s: %w", name, err)
		}
	}

	dmName := DMName(vol.Definition, vol.Number)

	info, err := e.Suspender.DM.Info(ctx, dmName)
	if errors.Is(err, dm.ErrNotFound) {
		err = e.Suspender.DM.Create(ctx, dmName, dm.LinearTable(disk, size))
		if err != nil {
			return "", fmt.Errorf("create %s: %w", dmName, err)
		}

		e.Suspender.Forget(dmName)
		e.setSynced(dmName, true)

		return DevicePath(vol.Definition, vol.Number), nil
	}

	if err != nil {
		return "", fmt.Errorf("inspect %s: %w", dmName, err)
	}

	err = e.fitLength(ctx, dmName, disk, size, info.Suspended)
	if err != nil {
		return "", err
	}

	return DevicePath(vol.Definition, vol.Number), nil
}

// Observe applies the size policy to the highest written offset: it
// returns the physical size to ask the coordinator for, zero when the LV
// is large enough, and holds or releases the device's growth suspend
// reason (6.3, 6.4).
func (e *Exporter) Observe(ctx context.Context, vol *Volume) (int64, error) {
	highest, err := e.QSD.Highest(ctx, VDUSEName(vol.Definition, vol.Number))
	if err != nil {
		return 0, fmt.Errorf("read the highest written offset of %s: %w", vol.Image, err)
	}

	want, ok := vol.Policy.Request(supervisor.Sample{}, supervisor.Sample{Highest: highest}, vol.LVBytes)
	if !ok {
		want = 0
	}

	suspend := vol.Policy.ShouldSuspend(highest, vol.LVBytes)
	dmName := DMName(vol.Definition, vol.Number)

	switch {
	case !e.isSynced(dmName):
		var reasons []dm.Reason
		if suspend {
			reasons = append(reasons, dm.ReasonGrowth)
		}

		err = e.Suspender.Sync(ctx, dmName, reasons...)
		if err == nil {
			e.setSynced(dmName, true)
		}
	case suspend:
		err = e.Suspender.Hold(ctx, dmName, dm.ReasonGrowth)
	default:
		err = e.Suspender.Release(ctx, dmName, dm.ReasonGrowth)
	}

	if err != nil {
		return want, fmt.Errorf("growth suspend of %s: %w", dmName, err)
	}

	return want, nil
}

// Device reports whether the consumer device exists and is open.
func (e *Exporter) Device(ctx context.Context, rdName string, vn int32) (Device, error) {
	info, err := e.Suspender.DM.Info(ctx, DMName(rdName, vn))
	if errors.Is(err, dm.ErrNotFound) {
		return Device{}, nil
	}

	if err != nil {
		return Device{}, fmt.Errorf("inspect %s: %w", DMName(rdName, vn), err)
	}

	return Device{Exists: true, Open: info.OpenCount > 0}, nil
}

// Detach is the graceful close of 7.3: the consumer device goes, then
// the daemon flushes, closes the image and exits. The caller checked the
// device is not open and deactivates the LV afterwards.
func (e *Exporter) Detach(ctx context.Context, rdName string, vn int32) error {
	dmName := DMName(rdName, vn)

	err := e.Suspender.DM.Remove(ctx, dmName)
	if err != nil && !errors.Is(err, dm.ErrNotFound) {
		return fmt.Errorf("remove %s: %w", dmName, err)
	}

	e.Suspender.Forget(dmName)
	e.setSynced(dmName, false)

	err = e.QSD.Stop(ctx, VDUSEName(rdName, vn))
	if err != nil {
		return fmt.Errorf("stop the daemon of %s: %w", dmName, err)
	}

	return nil
}

// Kill takes the image away from an overruled node at once (D23): the
// consumer device fails every request, the daemon is killed without a
// flush, and the device goes once nobody holds it. It reports whether
// the device is still open; the daemon is gone either way.
func (e *Exporter) Kill(ctx context.Context, rdName string, vn int32) (bool, error) {
	dmName := DMName(rdName, vn)

	dev, err := e.Device(ctx, rdName, vn)
	if err != nil {
		return false, err
	}

	if dev.Exists {
		err = e.fail(ctx, dmName)
		if err != nil {
			return true, err
		}
	}

	err = e.QSD.Kill(ctx, VDUSEName(rdName, vn))
	if err != nil {
		return dev.Open, fmt.Errorf("kill the daemon of %s: %w", dmName, err)
	}

	if !dev.Exists || dev.Open {
		return dev.Open, nil
	}

	err = e.Suspender.DM.Remove(ctx, dmName)
	if err != nil && !errors.Is(err, dm.ErrNotFound) {
		return false, fmt.Errorf("remove %s: %w", dmName, err)
	}

	e.setSynced(dmName, false)

	return false, nil
}

// fitLength reloads the device with the disk's length after a virtual
// resize. A suspended device takes the new table when its last suspend
// reason ends; resuming it here would end the suspension early.
func (e *Exporter) fitLength(ctx context.Context, dmName, disk string, size int64, suspended bool) error {
	table, err := e.Suspender.DM.Table(ctx, dmName)
	if err != nil {
		return fmt.Errorf("read the table of %s: %w", dmName, err)
	}

	fields := strings.Fields(table)
	if len(fields) < 3 || fields[2] != "linear" {
		// The error target of a kill, or not ours: leave it.
		return nil
	}

	if fields[1] == strconv.FormatInt(size>>sectorShift, 10) {
		return nil
	}

	err = e.Suspender.DM.Reload(ctx, dmName, dm.LinearTable(disk, size))
	if err != nil {
		return fmt.Errorf("resize %s: %w", dmName, err)
	}

	if suspended {
		return nil
	}

	err = e.Suspender.DM.Resume(ctx, dmName)
	if err != nil {
		return fmt.Errorf("resize %s: %w", dmName, err)
	}

	return nil
}

// fail puts the error target under a device that does not have it yet.
func (e *Exporter) fail(ctx context.Context, dmName string) error {
	table, err := e.Suspender.DM.Table(ctx, dmName)
	if err != nil {
		return fmt.Errorf("read the table of %s: %w", dmName, err)
	}

	if fields := strings.Fields(table); len(fields) >= 3 && fields[2] == "error" {
		return nil
	}

	failCtx, cancel := context.WithTimeout(ctx, KillTimeout)
	defer cancel()

	return daemon.FailConsumer(failCtx, e.Suspender, dmName) //nolint:wrapcheck // names the device
}

func (e *Exporter) isSynced(dmName string) bool {
	e.mu.Lock()
	defer e.mu.Unlock()

	return e.synced[dmName]
}

func (e *Exporter) setSynced(dmName string, synced bool) {
	e.mu.Lock()
	defer e.mu.Unlock()

	if e.synced == nil {
		e.synced = map[string]bool{}
	}

	if synced {
		e.synced[dmName] = true
	} else {
		delete(e.synced, dmName)
	}
}
