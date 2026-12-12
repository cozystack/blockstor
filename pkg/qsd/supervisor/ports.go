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

package supervisor

import (
	"context"
	"io"
	"os"
	"slices"

	"github.com/cockroachdb/errors"

	"github.com/cozystack/blockstor/pkg/qsd/daemon"
	"github.com/cozystack/blockstor/pkg/qsd/dm"
	"github.com/cozystack/blockstor/pkg/qsd/owner"
	"github.com/cozystack/blockstor/pkg/qsd/qmp"
	"github.com/cozystack/blockstor/pkg/qsd/vdpa"
)

// ErrForeignHandle is returned for a handle another Daemons made.
var ErrForeignHandle = errors.New("qsd: handle is not a daemon")

// Jobs are the block-job commands of a daemon's monitor that run a
// merge (docs/shared-lun-snapshots.md 8.2).
type Jobs interface {
	BlockStream(ctx context.Context, job *qmp.StreamJob) error
	BlockCommit(ctx context.Context, job *qmp.CommitJob) error
	QueryBlockJobs(ctx context.Context) ([]qmp.BlockJobInfo, error)
	BlockJobPause(ctx context.Context, id string) error
	BlockJobResume(ctx context.Context, id string) error
	BlockJobCancel(ctx context.Context, id string) error
	BlockJobDismiss(ctx context.Context, id string) error
}

// QMP is the part of a daemon's monitor the supervisor uses.
type QMP interface {
	Monitor
	Jobs
	BlockResize(ctx context.Context, node string, size int64) error
	BlockdevAdd(ctx context.Context, opts any) error
	BlockdevSnapshot(ctx context.Context, node, overlay string) error
	BlockdevDel(ctx context.Context, node string) error
	BlockdevReopen(ctx context.Context, options []map[string]any) error
	QueryBlockExports(ctx context.Context) ([]qmp.BlockExportInfo, error)
	QueryNamedBlockNodes(ctx context.Context) ([]qmp.BlockNode, error)
}

// Handle is a running daemon.
type Handle interface {
	Exited() <-chan struct{}
	// ExitErr is how the daemon exited: nil once it ended by its own
	// quit. It waits for the exit.
	ExitErr() error
	QMP() QMP
	Subscribe() (<-chan qmp.Event, func())
}

// Owners is which supervisor of the node serves a volume (pkg/qsd/owner,
// 5.6): TryLock returns owner.ErrHeld while another holds it, and the
// volume is given up when the returned closer is closed or the process
// ends.
type Owners interface {
	TryLock(name string) (io.Closer, error)
}

// OwnerDir is Owners on a pkg/qsd/owner directory.
type OwnerDir owner.Dir

// TryLock implements Owners.
func (d OwnerDir) TryLock(name string) (io.Closer, error) {
	lock, err := owner.Dir(d).TryLock(name)
	if err != nil {
		return nil, err //nolint:wrapcheck // owner.ErrHeld is checked by the caller
	}

	return lock, nil
}

// Peers are the other supervisors of the node during an update of the
// DaemonSet (5.6). HandOver asks each of them to give name up and
// returns once none serves it; a peer that does not know it is no
// error.
type Peers interface {
	HandOver(ctx context.Context, name string) error
}

// Daemons starts and stops storage daemons (pkg/qsd/daemon).
type Daemons interface {
	// Attach starts a daemon and makes its disk appear; it returns the
	// disk.
	Attach(ctx context.Context, spec *daemon.Spec) (Handle, string, error)
	// Detach tears the device down and stops the daemon; a dead daemon
	// is replaced by a drain daemon first.
	Detach(ctx context.Context, handle Handle) error
	// Quit stops the daemon and keeps its kernel device.
	Quit(ctx context.Context, handle Handle) error
	// Kill sends SIGKILL and waits for the exit.
	Kill(handle Handle)
}

// Host reads and sets what the kernel shows of the devices.
type Host interface {
	// VDUSEExists reports whether the kernel has the VDUSE device name.
	VDUSEExists(name string) (bool, error)
	// Disk is the host disk of the device name; vdpa.ErrNoDisk when it
	// has none.
	Disk(name string) (string, error)
	Inflight(disk string) (int64, error)
	// Flushes is the number of flushes the disk holds, which Inflight
	// leaves out (9.2, R3).
	Flushes(disk string) (int64, error)
	DiskBytes(disk string) (int64, error)
	MaxSectorsKiB(disk string) (int64, error)
	SetMaxSectorsKiB(disk string, kib int64) error
	// DeviceBytes is the size of a block device or file, without an
	// LVM call.
	DeviceBytes(path string) (int64, error)
	// Loops counts the loop devices backed by the block device path:
	// the kubelet's, which keep a mapped block volume open (9.2).
	Loops(path string) (int, error)
	// FlushBuffers drops the page cache of the block device path.
	FlushBuffers(path string) error
}

// Mapper drives the consumer's device-mapper device (pkg/qsd/dm).
type Mapper interface {
	Create(ctx context.Context, name, table string) error
	Remove(ctx context.Context, name string) error
	Info(ctx context.Context, name string) (dm.Info, error)
	// SetUUID gives a device without a dm UUID its UUID.
	SetUUID(ctx context.Context, name, uuid string) error
	Table(ctx context.Context, name string) (string, error)
	Reload(ctx context.Context, name, table string) error
	Suspend(ctx context.Context, name string) error
	Resume(ctx context.Context, name string) error
	ReplaceWithError(ctx context.Context, name string) error
	// DeviceNumber is the block device path as "major:minor", the way
	// the kernel prints the device of a table back.
	DeviceNumber(path string) (string, error)
}

// ManagerDaemons is Daemons on a daemon.Manager.
type ManagerDaemons struct {
	Manager *daemon.Manager
}

// managed is a daemon.Daemon as a Handle.
type managed struct {
	*daemon.Daemon
}

func (m managed) QMP() QMP { return m.Daemon.QMP() }

// Attach implements Daemons.
func (d ManagerDaemons) Attach(ctx context.Context, spec *daemon.Spec) (Handle, string, error) {
	started, disk, err := d.Manager.Attach(ctx, spec)
	if err != nil {
		return nil, "", errors.WithStack(err)
	}

	return managed{started}, disk, nil
}

// Detach implements Daemons.
func (d ManagerDaemons) Detach(ctx context.Context, handle Handle) error {
	running, err := unwrap(handle)
	if err != nil {
		return err
	}

	return errors.WithStack(d.Manager.Detach(ctx, running))
}

// Quit implements Daemons.
func (d ManagerDaemons) Quit(ctx context.Context, handle Handle) error {
	running, err := unwrap(handle)
	if err != nil {
		return err
	}

	return errors.WithStack(d.Manager.Quit(ctx, running))
}

// Kill implements Daemons.
func (d ManagerDaemons) Kill(handle Handle) {
	running, err := unwrap(handle)
	if err == nil {
		d.Manager.Kill(running)
	}
}

func unwrap(handle Handle) (*daemon.Daemon, error) {
	if drain, ok := handle.(drainHandle); ok {
		handle = drain.Unwrap()
	}

	running, ok := handle.(managed)
	if !ok {
		return nil, errors.Wrapf(ErrForeignHandle, "%T", handle)
	}

	return running.Daemon, nil
}

// SysHost is Host on sysfs and /dev.
type SysHost struct {
	Bus *vdpa.Bus
}

// VDUSEExists implements Host.
func (h SysHost) VDUSEExists(name string) (bool, error) {
	names, err := h.Bus.VDUSEDevices()

	return slices.Contains(names, name), errors.WithStack(err)
}

// Disk implements Host.
func (h SysHost) Disk(name string) (string, error) {
	disk, err := h.Bus.BlockDevice(name)

	return disk, errors.WithStack(err)
}

// Flushes implements Host.
func (h SysHost) Flushes(disk string) (int64, error) {
	n, err := h.Bus.Flushes(disk)

	return n, errors.WithStack(err)
}

// Inflight implements Host.
func (h SysHost) Inflight(disk string) (int64, error) {
	n, err := h.Bus.Inflight(disk)

	return n, errors.WithStack(err)
}

// DiskBytes implements Host.
func (h SysHost) DiskBytes(disk string) (int64, error) {
	n, err := h.Bus.DiskBytes(disk)

	return n, errors.WithStack(err)
}

// MaxSectorsKiB implements Host.
func (h SysHost) MaxSectorsKiB(disk string) (int64, error) {
	n, err := h.Bus.MaxSectorsKiB(disk)

	return n, errors.WithStack(err)
}

// SetMaxSectorsKiB implements Host.
func (h SysHost) SetMaxSectorsKiB(disk string, kib int64) error {
	return errors.WithStack(h.Bus.SetMaxSectorsKiB(disk, kib))
}

// FlushBuffers implements Host.
func (SysHost) FlushBuffers(path string) error {
	return errors.WithStack(vdpa.FlushBuffers(path))
}

// Loops implements Host.
func (h SysHost) Loops(path string) (int, error) {
	n, err := h.Bus.LoopsBackedBy(path)

	return n, errors.WithStack(err)
}

// DeviceBytes implements Host: the end of the device, which for a block
// device is its size as BLKGETSIZE64 gives it.
func (SysHost) DeviceBytes(path string) (int64, error) {
	file, err := os.Open(path)
	if err != nil {
		return 0, errors.Wrapf(err, "qsd: open %s", path)
	}

	defer func() { _ = file.Close() }()

	size, err := file.Seek(0, io.SeekEnd)

	return size, errors.Wrapf(err, "qsd: the size of %s", path)
}
