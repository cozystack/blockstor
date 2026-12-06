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

// Package daemon runs one qemu-storage-daemon per attached thin volume
// (docs/shared-lun.md, D17): it builds the daemon's command line, starts
// it, connects to its QMP socket, exposes the VDUSE disk through the
// vDPA bus, reattaches a restarted daemon to the kernel device of its
// predecessor, and tears everything down in order.
package daemon

import (
	"context"
	"encoding/json"
	"os"
	"slices"
	"sync"
	"syscall"
	"time"

	"github.com/cockroachdb/errors"

	"github.com/cozystack/blockstor/pkg/qsd/qmp"
	"github.com/cozystack/blockstor/pkg/qsd/vdpa"
)

const (
	dirMode         = 0o700
	specFileMode    = 0o600
	defaultStart    = 10 * time.Second
	defaultStop     = 10 * time.Second
	dialRetry       = 20 * time.Millisecond
	subscriberDepth = 16
)

var (
	// ErrRunning is returned by Start when a daemon already answers on
	// the volume's socket.
	ErrRunning = errors.New("qsd: a daemon already serves this volume")
	// ErrExited is returned when the daemon exits before it is ready.
	ErrExited = errors.New("qsd: daemon exited during start")
	// ErrNoExport is returned when a started daemon lacks its export.
	ErrNoExport = errors.New("qsd: export missing")
)

// Manager starts and stops the daemons of one host.
type Manager struct {
	Layout   Layout
	Launcher Launcher
	Bus      *vdpa.Bus
	// Binary is the storage daemon; empty means DefaultBinary.
	Binary string
	// StartTimeout bounds the wait for the QMP socket; zero means 10 s.
	StartTimeout time.Duration
	// StopTimeout bounds the wait for an exit after quit, after which
	// the daemon is killed; zero means 10 s.
	StopTimeout time.Duration
}

// Daemon is one running storage daemon.
type Daemon struct {
	Spec Spec

	proc   Process
	client *qmp.Client

	exited  chan struct{}
	exitErr error

	mu   sync.Mutex
	subs []chan qmp.Event
}

// Start launches the daemon of spec and returns once its QMP socket
// answers and its export exists. If the VDUSE device of spec.Name still
// exists in the kernel (a predecessor died), the export reattaches to it
// and the requests that were in flight are submitted again (7.4).
func (m *Manager) Start(ctx context.Context, spec *Spec) (*Daemon, error) {
	args, err := spec.Args(m.Layout)
	if err != nil {
		return nil, err
	}

	err = m.prepare(ctx, spec)
	if err != nil {
		return nil, err
	}

	binary := m.Binary
	if binary == "" {
		binary = DefaultBinary
	}

	proc, err := m.Launcher.Launch(&Command{
		Path:    binary,
		Args:    args,
		Env:     []string{"TMPDIR=" + m.Layout.TmpDir(spec.Name)},
		LogFile: m.Layout.LogFile(spec.Name),
	})
	if err != nil {
		return nil, errors.Wrapf(err, "qsd: launch %s", spec.Name)
	}

	daemon := &Daemon{Spec: *spec, proc: proc, exited: make(chan struct{})}

	go func() {
		daemon.exitErr = proc.Wait()
		close(daemon.exited)
	}()

	err = m.connect(ctx, daemon)
	if err != nil {
		m.kill(daemon)

		return nil, err
	}

	return daemon, nil
}

// Attach starts the daemon and makes its disk appear on the host: the
// device goes on the vDPA bus, is bound to virtio_vdpa, and the call
// returns the disk's path. When the device is already on the bus, which
// is the reattach after a daemon's death, nothing is added; the disk
// path is returned once it exists. On failure everything this call
// created is removed again.
func (m *Manager) Attach(ctx context.Context, spec *Spec) (*Daemon, string, error) {
	onBus, err := m.Bus.Exists(spec.Name)
	if err != nil {
		return nil, "", errors.WithStack(err)
	}

	daemon, err := m.Start(ctx, spec)
	if err != nil {
		return nil, "", err
	}

	disk, err := m.expose(ctx, spec.Name, onBus)
	if err != nil {
		// A device this call put on the bus is taken off again. One that
		// was there before keeps waiting for a daemon, as it did before
		// the call: the daemon is killed, not left running unknown to
		// the caller, where it would refuse the next start.
		if onBus {
			m.kill(daemon)
		} else {
			_ = m.Detach(context.WithoutCancel(ctx), daemon)
		}

		return nil, "", err
	}

	return daemon, disk, nil
}

// Detach tears the volume down in the order that lets the kernel let go
// of the device: off the vDPA bus first (the host disk disappears), then
// the export is deleted (the daemon destroys the VDUSE device, which the
// kernel refuses while it is on the bus), then quit flushes and closes
// the image. The device-mapper device above the disk must be gone
// before; that is the caller's (7.3). A daemon that does not exit in
// time is killed.
//
// A daemon that died is replaced by a drain daemon first (revive), under the same name, and
// then torn down the same way. Removing the vDPA device of a dead
// daemon hangs: the kernel waits for requests in flight to the device,
// which only a daemon completes, and while `vdpa dev del` hangs the vdpa
// netlink of the whole host is blocked (seen on the stand).
func (m *Manager) Detach(ctx context.Context, daemon *Daemon) error {
	select {
	case <-daemon.exited:
		live, err := m.revive(ctx, daemon)
		if err != nil || live == nil {
			return err
		}

		daemon = live
	default:
	}

	err := m.Bus.Del(ctx, daemon.Spec.Name)
	if err != nil {
		return errors.WithStack(err)
	}

	err = m.deleteExport(ctx, daemon)
	if err == nil {
		err = m.Quit(ctx, daemon)
	}

	if err != nil {
		return err
	}

	return m.forget(daemon.Spec.Name)
}

// Quit stops the daemon without touching the vDPA bus: QMP quit, which
// flushes and closes the image, then a kill if it has not exited within
// StopTimeout. With the device still on the bus the kernel device
// survives, which is what the handover of 8.4 needs between the
// forwarding daemon and the local one.
func (m *Manager) Quit(ctx context.Context, daemon *Daemon) error {
	timeout := m.StopTimeout
	if timeout <= 0 {
		timeout = defaultStop
	}

	quitCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	quitErr := daemon.client.Quit(quitCtx)

	select {
	case <-daemon.exited:
	case <-quitCtx.Done():
		m.kill(daemon)
	}

	_ = daemon.client.Close()

	return errors.Wrapf(quitErr, "qsd: quit %s", daemon.Spec.Name)
}

// Kill sends SIGKILL and waits for the exit. It is what a crash looks
// like, and the last resort of Quit.
func (m *Manager) Kill(daemon *Daemon) {
	m.kill(daemon)
}

// prepare creates the state directories, refuses to start a second
// daemon on a live socket, removes a stale one and records the spec.
func (m *Manager) prepare(ctx context.Context, spec *Spec) error {
	err := os.MkdirAll(m.Layout.TmpDir(spec.Name), dirMode)
	if err != nil {
		return errors.Wrap(err, "qsd: create state directory")
	}

	sock := m.Layout.Socket(spec.Name)

	probeCtx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()

	live, err := qmp.Dial(probeCtx, sock)
	if err == nil {
		_ = live.Close()

		return errors.Wrap(ErrRunning, spec.Name)
	}

	err = os.Remove(sock)
	if err != nil && !os.IsNotExist(err) {
		return errors.Wrap(err, "qsd: remove stale socket")
	}

	buf, err := json.MarshalIndent(spec, "", "  ")
	if err != nil {
		return errors.Wrap(err, "qsd: encode spec")
	}

	err = os.WriteFile(m.Layout.SpecFile(spec.Name), buf, specFileMode)
	if err != nil {
		return errors.Wrap(err, "qsd: write spec")
	}

	return nil
}

// connect waits for the socket, then checks the export.
func (m *Manager) connect(ctx context.Context, daemon *Daemon) error {
	timeout := m.StartTimeout
	if timeout <= 0 {
		timeout = defaultStart
	}

	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	sock := m.Layout.Socket(daemon.Spec.Name)

	for {
		client, err := qmp.Dial(ctx, sock)
		if err == nil {
			daemon.client = client

			break
		}

		select {
		case <-daemon.exited:
			return errors.Wrapf(ErrExited, "%s: %v (see %s)", daemon.Spec.Name, daemon.exitErr,
				m.Layout.LogFile(daemon.Spec.Name))
		case <-ctx.Done():
			return errors.Wrapf(ctx.Err(), "qsd: wait for %s", sock)
		case <-time.After(dialRetry):
		}
	}

	go daemon.pumpEvents()

	exports, err := daemon.client.QueryBlockExports(ctx)
	if err != nil {
		return errors.Wrapf(err, "qsd: query the exports of %s", daemon.Spec.Name)
	}

	for _, exp := range exports {
		if exp.ID == ExportID && exp.NodeName == NodeFormat && !exp.ShuttingDown {
			return nil
		}
	}

	return errors.Wrapf(ErrNoExport, "%s: %+v", daemon.Spec.Name, exports)
}

// expose puts the device on the vDPA bus and waits for its disk. Before
// anything can send the device a control message, its msg_timeout is
// set to 0: with the kernel's default the device is broken for good
// when a control message finds no daemon for 30 s, and a reattach is
// refused (5.4). It is set on every attach, the reattach included,
// because the device may have been created by a supervisor that did
// not set it.
func (m *Manager) expose(ctx context.Context, name string, onBus bool) (string, error) {
	err := m.Bus.SetMsgTimeout(name, vdpa.NoMsgTimeout)
	if err != nil {
		return "", errors.WithStack(err)
	}

	if !onBus {
		err = m.Bus.Add(ctx, name)
		if err != nil {
			return "", errors.WithStack(err)
		}
	}

	err = m.Bus.BindVirtio(name)
	if err != nil {
		return "", errors.WithStack(err)
	}

	timeout := m.StartTimeout
	if timeout <= 0 {
		timeout = defaultStart
	}

	waitCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	disk, err := m.Bus.WaitBlockDevice(waitCtx, name)

	return disk, errors.WithStack(err)
}

func (m *Manager) deleteExport(ctx context.Context, daemon *Daemon) error {
	events, unsubscribe := daemon.Subscribe()
	defer unsubscribe()

	err := daemon.client.BlockExportDel(ctx, ExportID, qmp.ExportModeSafe)
	if err != nil {
		return errors.Wrapf(err, "qsd: delete the export of %s", daemon.Spec.Name)
	}

	timeout := m.StopTimeout
	if timeout <= 0 {
		timeout = defaultStop
	}

	deadline := time.NewTimer(timeout)
	defer deadline.Stop()

	for {
		select {
		case ev, ok := <-events:
			if !ok {
				return nil
			}

			var data qmp.ExportDeletedEvent
			if ev.Name == qmp.EventBlockExportDeleted && qmp.DecodeEvent(ev, &data) == nil && data.ID == ExportID {
				return nil
			}
		case <-deadline.C:
			return errors.Wrapf(ErrNoExport, "%s: no BLOCK_EXPORT_DELETED within %s", daemon.Spec.Name, timeout)
		case <-ctx.Done():
			return errors.Wrap(ctx.Err(), "qsd: wait for export deletion")
		}
	}
}

// revive starts a drain daemon in place of one that died, so that its
// kernel device can be torn down: it answers the requests in flight with
// an error and the control messages of the teardown, and never opens the
// LV. A dead image daemon is never brought back on the image here. The
// teardown is asked for by a satellite that has already removed the
// volume's permit, or after a kill because the node lost the volume, and
// in both cases the node may no longer open the image (Q15, Q18).
// Without a VDUSE device there is nothing to serve; the state files are
// removed and nil is returned.
func (m *Manager) revive(ctx context.Context, dead *Daemon) (*Daemon, error) {
	names, err := m.Bus.VDUSEDevices()
	if err != nil {
		return nil, errors.WithStack(err)
	}

	if !slices.Contains(names, dead.Spec.Name) {
		return nil, m.forget(dead.Spec.Name)
	}

	drain := dead.Spec.Drain()

	if drain.Size == 0 {
		drain.Size, err = m.diskBytes(dead.Spec.Name)
		if err != nil {
			return nil, err
		}
	}

	return m.Start(ctx, &drain)
}

// diskBytes is the size of the host disk of the device name, which is
// what the device's first daemon exported.
func (m *Manager) diskBytes(name string) (int64, error) {
	disk, err := m.Bus.BlockDevice(name)
	if err != nil {
		return 0, errors.Wrapf(err, "qsd: the size of %s for its drain daemon", name)
	}

	size, err := m.Bus.DiskBytes(disk)

	return size, errors.WithStack(err)
}

// forget removes the files of a volume that is detached, so that the
// supervisor does not bring it back.
func (m *Manager) forget(name string) error {
	for _, path := range []string{m.Layout.SpecFile(name), m.Layout.PIDFile(name), m.Layout.Socket(name)} {
		err := os.Remove(path)
		if err != nil && !os.IsNotExist(err) {
			return errors.Wrap(err, "qsd: remove state")
		}
	}

	// The reconnect log of a daemon that died stays in TMPDIR; with the
	// device destroyed it describes nothing.
	return errors.Wrap(os.RemoveAll(m.Layout.TmpDir(name)), "qsd: remove TMPDIR")
}

func (*Manager) kill(daemon *Daemon) {
	_ = daemon.proc.Signal(syscall.SIGKILL)
	<-daemon.exited

	if daemon.client != nil {
		_ = daemon.client.Close()
	}
}

// QMP returns the daemon's control connection.
func (d *Daemon) QMP() *qmp.Client { return d.client }

// Pid returns the daemon's process id.
func (d *Daemon) Pid() int { return d.proc.Pid() }

// Exited is closed when the process has exited; this is how a crash is
// detected.
func (d *Daemon) Exited() <-chan struct{} { return d.exited }

// ExitErr is how the process exited; valid once Exited is closed.
func (d *Daemon) ExitErr() error {
	<-d.exited

	return d.exitErr
}

// Subscribe returns a channel of the daemon's QMP events and a function
// that ends the subscription. A subscriber that falls behind loses
// events rather than blocking the others. The channel is closed when
// the QMP connection ends.
func (d *Daemon) Subscribe() (<-chan qmp.Event, func()) {
	events := make(chan qmp.Event, subscriberDepth)

	d.mu.Lock()
	d.subs = append(d.subs, events)
	d.mu.Unlock()

	return events, func() {
		d.mu.Lock()
		defer d.mu.Unlock()

		idx := slices.Index(d.subs, events)
		if idx >= 0 {
			d.subs = slices.Delete(d.subs, idx, idx+1)

			close(events)
		}
	}
}

func (d *Daemon) pumpEvents() {
	for ev := range d.client.Events() {
		d.mu.Lock()
		for _, sub := range d.subs {
			select {
			case sub <- ev:
			default:
			}
		}
		d.mu.Unlock()
	}

	d.mu.Lock()
	defer d.mu.Unlock()

	for _, sub := range d.subs {
		close(sub)
	}

	d.subs = nil
}
