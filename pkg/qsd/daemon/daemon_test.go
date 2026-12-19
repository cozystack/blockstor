// SPDX-License-Identifier: Apache-2.0

package daemon_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/cozystack/blockstor/pkg/qsd/daemon"
	"github.com/cozystack/blockstor/pkg/qsd/dm"
	"github.com/cozystack/blockstor/pkg/qsd/qmp"
	"github.com/cozystack/blockstor/pkg/qsd/qmp/qmptest"
	"github.com/cozystack/blockstor/pkg/qsd/vdpa"
	"github.com/cozystack/blockstor/pkg/storage"
)

var (
	errKilled     = errors.New("signal: killed")
	errExit1      = errors.New("exit status 1")
	errNoDMDevice = errors.New("dmsetup: Device does not exist")
)

// behaviour scripts the fake daemon.
type behaviour struct {
	dieAtStart    bool // exit before opening the socket
	noExport      bool // query-block-exports returns nothing
	ignoreQuit    bool // reply to quit but keep running
	noDeleteEvent bool // never emit BLOCK_EXPORT_DELETED
}

type fakeProcess struct {
	srv    *qmptest.Server
	exit   chan error
	once   sync.Once
	mu     sync.Mutex
	result error
	done   bool
}

func (p *fakeProcess) Pid() int { return 4242 }

func (p *fakeProcess) Wait() error { return <-p.exit }

func (p *fakeProcess) Signal(sig os.Signal) error {
	if sig == syscall.SIGKILL {
		p.finish(errKilled)
	}

	return nil
}

func (p *fakeProcess) outcome() (bool, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	return p.done, p.result
}

func (p *fakeProcess) finish(err error) {
	p.once.Do(func() {
		if p.srv != nil {
			p.srv.Close()
		}

		p.mu.Lock()
		p.done, p.result = true, err
		p.mu.Unlock()

		p.exit <- err
	})
}

type fakeLauncher struct {
	t        *testing.T
	sys      string // the fake sysfs root, where the daemon's VDUSE device appears
	behave   behaviour
	mu       sync.Mutex
	commands []daemon.Command
	procs    []*fakeProcess
}

func (l *fakeLauncher) Launch(cmd *daemon.Command) (daemon.Process, error) {
	l.mu.Lock()
	l.commands = append(l.commands, *cmd)
	l.mu.Unlock()

	proc := &fakeProcess{exit: make(chan error, 1)}

	l.mu.Lock()
	l.procs = append(l.procs, proc)
	l.mu.Unlock()

	if l.behave.dieAtStart {
		proc.finish(errExit1)

		return proc, nil
	}

	var sock string

	for i, arg := range cmd.Args {
		if arg == "--chardev" {
			for _, kv := range strings.Split(cmd.Args[i+1], ",") {
				if after, ok := strings.CutPrefix(kv, "path="); ok {
					sock = after
				}
			}
		}
	}

	l.createVDUSE(cmd.Args)

	srv, err := qmptest.Listen(context.Background(), sock)
	if err != nil {
		l.t.Fatal(err)
	}

	proc.srv = srv

	srv.Handle("query-block-exports", func(json.RawMessage) (any, *qmp.Error) {
		if l.behave.noExport {
			return []any{}, nil
		}

		return []map[string]any{{"type": "vduse-blk", "id": "exp", "node-name": "fmt", "shutting-down": false}}, nil
	})
	srv.Handle("block-export-del", func(json.RawMessage) (any, *qmp.Error) {
		if !l.behave.noDeleteEvent {
			go func() {
				time.Sleep(5 * time.Millisecond)
				srv.Emit(qmp.EventBlockExportDeleted, map[string]string{"id": "exp"})
			}()
		}

		return nil, nil
	})

	if !l.behave.ignoreQuit {
		srv.OnQuit = func() { go proc.finish(nil) }
	}

	return proc, nil
}

// createVDUSE plays the kernel's side of a vduse-blk export: the device
// appears in the vduse class with the default msg_timeout, unless it is
// already there from an earlier daemon.
func (l *fakeLauncher) createVDUSE(args []string) {
	for i, arg := range args {
		if arg != "--export" {
			continue
		}

		var export struct {
			Name string `json:"name"`
		}

		if err := json.Unmarshal([]byte(args[i+1]), &export); err != nil {
			l.t.Fatal(err)
		}

		dir := filepath.Join(l.sys, "class", "vduse", export.Name)
		if _, err := os.Stat(dir); err == nil {
			return
		}

		_ = os.MkdirAll(dir, 0o755)
		_ = os.WriteFile(filepath.Join(dir, "msg_timeout"), []byte("30\n"), 0o644)
	}
}

// graph is the drivers of the --blockdev options of a command.
func graph(t *testing.T, cmd *daemon.Command) []string {
	t.Helper()

	var out []string

	for i, arg := range cmd.Args {
		if arg != "--blockdev" {
			continue
		}

		var node struct {
			Driver   string `json:"driver"`
			Filename string `json:"filename"`
		}

		mustJSON(t, cmd.Args[i+1], &node)
		out = append(out, node.Driver+node.Filename)
	}

	return out
}

func (l *fakeLauncher) lastCommand() daemon.Command {
	l.mu.Lock()
	defer l.mu.Unlock()

	return l.commands[len(l.commands)-1]
}

func (l *fakeLauncher) lastServer() *qmptest.Server {
	l.mu.Lock()
	defer l.mu.Unlock()

	return l.procs[len(l.procs)-1].srv
}

// busExec plays the vdpa tool against a fake sysfs.
type busExec struct {
	sys   string
	mu    sync.Mutex
	calls []string
	disk  bool
	// onAdd runs after a device is put on the bus.
	onAdd func()
}

func (b *busExec) Run(_ context.Context, name string, args ...string) ([]byte, error) {
	b.mu.Lock()
	b.calls = append(b.calls, name+" "+strings.Join(args, " "))
	b.mu.Unlock()

	dev := filepath.Join(b.sys, "bus", "vdpa", "devices")

	switch {
	case len(args) == 6 && args[1] == "add":
		addBusDevice(dev, args[3], b.disk)

		if b.onAdd != nil {
			b.onAdd()
		}
	case len(args) == 3 && args[1] == "del":
		_ = os.RemoveAll(filepath.Join(dev, args[2]))
	}

	return nil, nil
}

func (b *busExec) RunWithStdin(ctx context.Context, _ io.Reader, name string, args ...string) ([]byte, error) {
	return b.Run(ctx, name, args...)
}

func addBusDevice(devices, name string, disk bool) {
	_ = os.MkdirAll(filepath.Join(devices, name), 0o755)
	_ = os.WriteFile(filepath.Join(devices, name, "driver_override"), nil, 0o644)
	_ = os.Symlink("../../drivers/virtio_vdpa", filepath.Join(devices, name, "driver"))

	if disk {
		_ = os.MkdirAll(filepath.Join(devices, name, "virtio0", "block", "vdz"), 0o755)
	}
}

type harness struct {
	mgr      *daemon.Manager
	launcher *fakeLauncher
	exec     *busExec
	root     string
	sys      string
	dev      string
	spec     daemon.Spec
}

func newHarness(t *testing.T, behave behaviour) *harness {
	t.Helper()

	root, err := qmptest.ShortTempDir()
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() { _ = os.RemoveAll(root) })

	h := &harness{root: root, sys: filepath.Join(root, "sys"), dev: filepath.Join(root, "dev")}
	for _, drv := range []string{"virtio_vdpa", "vhost_vdpa"} {
		_ = os.MkdirAll(filepath.Join(h.sys, "bus", "vdpa", "drivers", drv), 0o755)
	}

	_ = os.MkdirAll(filepath.Join(h.sys, "bus", "vdpa", "devices"), 0o755)

	h.exec = &busExec{sys: h.sys, disk: true}
	h.launcher = &fakeLauncher{t: t, sys: h.sys, behave: behave}
	h.mgr = &daemon.Manager{
		Layout:       daemon.Layout{Root: filepath.Join(root, "s")},
		Launcher:     h.launcher,
		Bus:          &vdpa.Bus{Exec: h.exec, SysRoot: h.sys, DevRoot: h.dev, Poll: time.Millisecond},
		StartTimeout: 2 * time.Second,
	}

	// Only a daemon that withholds its exit or the export's deletion
	// waits out the bound; every other one is answered, and a short
	// bound would fail a slow run before the answer arrives.
	if behave.ignoreQuit || behave.noDeleteEvent {
		h.mgr.StopTimeout = 200 * time.Millisecond
	}
	h.spec = daemon.Spec{Name: "bsq-v", Image: "/dev/vg/lv", Size: 1 << 30}

	return h
}

func (h *harness) busCalls() []string {
	h.exec.mu.Lock()
	defer h.exec.mu.Unlock()

	return slices.Clone(h.exec.calls)
}

func TestAttachAndDetach(t *testing.T) {
	h := newHarness(t, behaviour{})
	ctx := context.Background()

	d, disk, err := h.mgr.Attach(ctx, &h.spec)
	if err != nil {
		t.Fatal(err)
	}

	if disk != filepath.Join(h.dev, "vdz") {
		t.Fatalf("disk = %q", disk)
	}

	cmd := h.launcher.commands[0]
	if cmd.Path != daemon.DefaultBinary || !slices.Contains(cmd.Env, "TMPDIR="+h.mgr.Layout.TmpDir("bsq-v")) {
		t.Fatalf("command = %+v", cmd)
	}

	if _, err := os.Stat(h.mgr.Layout.SpecFile("bsq-v")); err != nil {
		t.Fatalf("spec file: %v", err)
	}

	srv := h.launcher.lastServer()

	if err := h.mgr.Detach(ctx, d); err != nil {
		t.Fatal(err)
	}

	if got := h.busCalls(); strings.Join(got, "|") != "vdpa dev add name bsq-v mgmtdev vduse|vdpa dev del bsq-v" {
		t.Fatalf("bus calls = %q", got)
	}

	// The export goes before quit, and only after the bus let go.
	if got := srv.Commands(); strings.Join(got, ",") != "qmp_capabilities,query-block-exports,block-export-del,quit" {
		t.Fatalf("qmp = %v", got)
	}

	if err := d.ExitErr(); err != nil {
		t.Fatalf("exit = %v", err)
	}

	for _, path := range []string{h.mgr.Layout.SpecFile("bsq-v"), h.mgr.Layout.TmpDir("bsq-v")} {
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			t.Fatalf("%s left behind: %v", path, err)
		}
	}
}

func TestReattachAfterCrash(t *testing.T) {
	h := newHarness(t, behaviour{})
	ctx := context.Background()

	d, _, err := h.mgr.Attach(ctx, &h.spec)
	if err != nil {
		t.Fatal(err)
	}

	h.mgr.Kill(d)

	select {
	case <-d.Exited():
	case <-time.After(time.Second):
		t.Fatal("crash not detected")
	}

	if !errors.Is(d.ExitErr(), errKilled) {
		t.Fatalf("exit = %v", d.ExitErr())
	}

	// The VDUSE device stays on the bus; the new daemon must not add it.
	d2, disk, err := h.mgr.Attach(ctx, &h.spec)
	if err != nil {
		t.Fatal(err)
	}

	if disk == "" || strings.Count(strings.Join(h.busCalls(), "|"), "dev add") != 1 {
		t.Fatalf("disk = %q, bus calls = %q", disk, h.busCalls())
	}

	if err := h.mgr.Detach(ctx, d2); err != nil {
		t.Fatal(err)
	}
}

func TestDetachOfDeadDaemonRevivesIt(t *testing.T) {
	h := newHarness(t, behaviour{})
	ctx := context.Background()

	d, _, err := h.mgr.Attach(ctx, &h.spec)
	if err != nil {
		t.Fatal(err)
	}

	// The kernel keeps the VDUSE device of a daemon that died.
	if err := os.MkdirAll(filepath.Join(h.dev, "vduse"), 0o755); err != nil {
		t.Fatal(err)
	}

	if err := os.WriteFile(filepath.Join(h.dev, "vduse", "bsq-v"), nil, 0o600); err != nil {
		t.Fatal(err)
	}

	dead := h.launcher.lastServer()
	h.mgr.Kill(d)

	if err := h.mgr.Detach(ctx, d); err != nil {
		t.Fatal(err)
	}

	if slices.Contains(dead.Commands(), "block-export-del") {
		t.Fatal("talked to a dead daemon")
	}

	// A drain daemon was started in its place, never on the image, and
	// torn down in order.
	if got := graph(t, &h.launcher.commands[len(h.launcher.commands)-1]); strings.Join(got, ",") !=
		"null-co,blkdebug,raw" {
		t.Fatalf("revived graph = %v", got)
	}

	if got := h.launcher.lastServer().Commands(); strings.Join(got, ",") !=
		"qmp_capabilities,query-block-exports,block-export-del,quit" {
		t.Fatalf("revived daemon got %v", got)
	}

	if exists, _ := h.mgr.Bus.Exists("bsq-v"); exists {
		t.Fatal("device left on the bus")
	}
}

func TestDrainTakesTheSizeOfTheDisk(t *testing.T) {
	h := newHarness(t, behaviour{})
	h.spec.Size = 0
	ctx := context.Background()

	d, _, err := h.mgr.Attach(ctx, &h.spec)
	if err != nil {
		t.Fatal(err)
	}

	_ = os.MkdirAll(filepath.Join(h.dev, "vduse"), 0o755)
	_ = os.WriteFile(filepath.Join(h.dev, "vduse", "bsq-v"), nil, 0o600)
	_ = os.MkdirAll(filepath.Join(h.sys, "block", "vdz"), 0o755)
	_ = os.WriteFile(filepath.Join(h.sys, "block", "vdz", "size"), []byte("4096\n"), 0o644)

	h.mgr.Kill(d)

	if err := h.mgr.Detach(ctx, d); err != nil {
		t.Fatal(err)
	}

	cmd := h.launcher.lastCommand()
	if !strings.Contains(strings.Join(cmd.Args, " "), `"size":2097152`) {
		t.Fatalf("drain args = %v", cmd.Args)
	}
}

func TestAttachSetsMsgTimeout(t *testing.T) {
	h := newHarness(t, behaviour{})
	ctx := context.Background()

	d, _, err := h.mgr.Attach(ctx, &h.spec)
	if err != nil {
		t.Fatal(err)
	}

	if got, err := h.mgr.Bus.MsgTimeout("bsq-v"); err != nil || got != 0 {
		t.Fatalf("msg_timeout = %d, %v", got, err)
	}

	// A reattach sets it again: the device may come from a supervisor
	// that did not.
	h.mgr.Kill(d)
	_ = os.WriteFile(filepath.Join(h.sys, "class", "vduse", "bsq-v", "msg_timeout"), []byte("30\n"), 0o644)

	d, _, err = h.mgr.Attach(ctx, &h.spec)
	if err != nil {
		t.Fatal(err)
	}

	defer h.mgr.Kill(d)

	if got, err := h.mgr.Bus.MsgTimeout("bsq-v"); err != nil || got != 0 {
		t.Fatalf("msg_timeout after reattach = %d, %v", got, err)
	}
}

func TestAttachWithoutMsgTimeoutRollsBack(t *testing.T) {
	h := newHarness(t, behaviour{})
	// A device without the attribute: a kernel this cannot be made safe
	// on. Nothing may be put on the bus.
	_ = os.MkdirAll(filepath.Join(h.sys, "class", "vduse"), 0o755)
	_ = os.WriteFile(filepath.Join(h.sys, "class", "vduse", "bsq-v"), nil, 0o644)

	if _, _, err := h.mgr.Attach(context.Background(), &h.spec); err == nil {
		t.Fatal("attach without msg_timeout succeeded")
	}

	if got := h.busCalls(); slices.ContainsFunc(got, func(c string) bool { return strings.Contains(c, "dev add") }) {
		t.Fatalf("bus calls = %q", got)
	}
}

func TestDetachOfDeadDaemonWithoutDevice(t *testing.T) {
	h := newHarness(t, behaviour{})
	ctx := context.Background()

	d, err := h.mgr.Start(ctx, &h.spec)
	if err != nil {
		t.Fatal(err)
	}

	h.mgr.Kill(d)

	if err := h.mgr.Detach(ctx, d); err != nil {
		t.Fatal(err)
	}

	if len(h.launcher.commands) != 1 {
		t.Fatal("revived a daemon without a device")
	}

	if _, err := os.Stat(h.mgr.Layout.SpecFile("bsq-v")); !os.IsNotExist(err) {
		t.Fatalf("spec file left: %v", err)
	}
}

func TestStartFailures(t *testing.T) {
	ctx := context.Background()

	h := newHarness(t, behaviour{dieAtStart: true})
	if _, err := h.mgr.Start(ctx, &h.spec); !errors.Is(err, daemon.ErrExited) {
		t.Fatalf("die at start: err = %v", err)
	}

	h = newHarness(t, behaviour{noExport: true})
	if _, err := h.mgr.Start(ctx, &h.spec); !errors.Is(err, daemon.ErrNoExport) {
		t.Fatalf("no export: err = %v", err)
	}

	if done, err := h.launcher.procs[0].outcome(); !done || !errors.Is(err, errKilled) {
		t.Fatalf("daemon without export not killed: %v %v", done, err)
	}

	bad := daemon.Spec{Name: "x/y", Image: "/dev/x"}
	if _, err := h.mgr.Start(ctx, &bad); !errors.Is(err, daemon.ErrInvalidSpec) {
		t.Fatalf("bad spec: err = %v", err)
	}
}

func TestStartRefusesSecondDaemon(t *testing.T) {
	h := newHarness(t, behaviour{})
	ctx := context.Background()

	d, err := h.mgr.Start(ctx, &h.spec)
	if err != nil {
		t.Fatal(err)
	}

	defer h.mgr.Kill(d)

	if _, err := h.mgr.Start(ctx, &h.spec); !errors.Is(err, daemon.ErrRunning) {
		t.Fatalf("err = %v, want ErrRunning", err)
	}
}

func TestStaleSocketIsReplaced(t *testing.T) {
	h := newHarness(t, behaviour{})
	ctx := context.Background()

	if err := os.MkdirAll(h.mgr.Layout.Root, 0o700); err != nil {
		t.Fatal(err)
	}

	if err := os.WriteFile(h.mgr.Layout.Socket("bsq-v"), nil, 0o600); err != nil {
		t.Fatal(err)
	}

	d, err := h.mgr.Start(ctx, &h.spec)
	if err != nil {
		t.Fatal(err)
	}

	h.mgr.Kill(d)
}

// A device put on the bus whose disk does not appear is taken off
// again and the daemon stopped. The wait for the disk ends when the
// caller's context ends, cancelled once the device is on the bus, as a
// start timeout would end it: no timer races the daemon's start on a
// loaded machine.
func TestAttachRollsBackWhenNoDiskAppears(t *testing.T) {
	h := newHarness(t, behaviour{})
	h.exec.disk = false

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	h.exec.onAdd = cancel

	_, _, err := h.mgr.Attach(ctx, &h.spec)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v", err)
	}

	if got := h.busCalls(); len(got) != 2 || !strings.HasPrefix(got[1], "vdpa dev del") {
		t.Fatalf("bus calls = %q", got)
	}

	if got := h.launcher.lastServer().Commands(); !slices.Contains(got, "quit") {
		t.Fatalf("daemon not stopped: %v", got)
	}
}

func TestQuitTimeoutKills(t *testing.T) {
	h := newHarness(t, behaviour{ignoreQuit: true})

	d, err := h.mgr.Start(context.Background(), &h.spec)
	if err != nil {
		t.Fatal(err)
	}

	_ = h.mgr.Quit(context.Background(), d)

	if !errors.Is(d.ExitErr(), errKilled) {
		t.Fatalf("exit = %v, want killed", d.ExitErr())
	}
}

func TestExportDeletionTimeout(t *testing.T) {
	h := newHarness(t, behaviour{noDeleteEvent: true})

	d, _, err := h.mgr.Attach(context.Background(), &h.spec)
	if err != nil {
		t.Fatal(err)
	}

	defer h.mgr.Kill(d)

	if err := h.mgr.Detach(context.Background(), d); !errors.Is(err, daemon.ErrNoExport) {
		t.Fatalf("err = %v", err)
	}
}

func TestSubscribe(t *testing.T) {
	h := newHarness(t, behaviour{})

	d, err := h.mgr.Start(context.Background(), &h.spec)
	if err != nil {
		t.Fatal(err)
	}

	events, unsubscribe := d.Subscribe()
	other, unsubscribeOther := d.Subscribe()

	unsubscribeOther()
	unsubscribeOther()

	if _, ok := <-other; ok {
		t.Fatal("unsubscribed channel still open")
	}

	h.launcher.lastServer().Emit(qmp.EventBlockWriteThreshold, map[string]any{"node-name": "proto"})

	select {
	case ev := <-events:
		if ev.Name != qmp.EventBlockWriteThreshold {
			t.Fatalf("event = %+v", ev)
		}
	case <-time.After(time.Second):
		t.Fatal("no event")
	}

	h.mgr.Kill(d)

	select {
	case _, ok := <-events:
		if ok {
			t.Fatal("unexpected event")
		}
	case <-time.After(time.Second):
		t.Fatal("events not closed after the daemon died")
	}

	unsubscribe()

	if d.Pid() != 4242 || d.QMP() == nil {
		t.Fatal("accessors")
	}
}

func TestFailConsumer(t *testing.T) {
	f := storage.NewFakeExec()
	f.Responses["dmsetup table bs-v"] = storage.FakeResponse{Stdout: []byte("0 2048 linear 252:0 0")}
	s := &dm.Suspender{DM: &dm.DM{Exec: f}}

	if err := s.Hold(context.Background(), "bs-v", dm.ReasonGrowth); err != nil {
		t.Fatal(err)
	}

	if err := daemon.FailConsumer(context.Background(), s, "bs-v"); err != nil {
		t.Fatal(err)
	}

	if len(s.Reasons("bs-v")) != 0 {
		t.Fatal("reasons kept")
	}

	f.Responses["dmsetup table bs-x"] = storage.FakeResponse{Err: errNoDMDevice}
	if err := daemon.FailConsumer(context.Background(), s, "bs-x"); !errors.Is(err, dm.ErrNotFound) {
		t.Fatalf("err = %v", err)
	}
}
