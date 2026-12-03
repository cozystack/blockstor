// SPDX-License-Identifier: Apache-2.0

//go:build linux && qsde2e

// The stand test of the QSD groundwork: a real qemu-storage-daemon on a
// file-backed qcow2, exported through VDUSE, with a dm-linear on top.
// It needs root, the vdpa/vduse/virtio_vdpa modules, host networking,
// qemu-storage-daemon, qemu-img, vdpa, dmsetup, dd and cmp. Build with
//
//	GOOS=linux GOARCH=amd64 go test -c -tags qsde2e ./pkg/qsd/daemon -o qsd-e2e.test
//
// and run as root with QSD_E2E_DIR set to a scratch directory.
package daemon_test

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/cozystack/blockstor/pkg/qsd/daemon"
	"github.com/cozystack/blockstor/pkg/qsd/dm"
	"github.com/cozystack/blockstor/pkg/qsd/qmp"
	"github.com/cozystack/blockstor/pkg/qsd/vdpa"
	"github.com/cozystack/blockstor/pkg/storage"
)

const (
	e2ePrefix = "bsqsdt-"
	mib       = int64(1) << 20
)

type stand struct {
	t      *testing.T
	dir    string
	mgr    *daemon.Manager
	dm     *dm.DM
	susp   *dm.Suspender
	spec   daemon.Spec
	dmName string
}

func newStand(t *testing.T, volume string) *stand {
	t.Helper()

	dir := os.Getenv("QSD_E2E_DIR")
	if dir == "" {
		t.Skip("QSD_E2E_DIR not set")
	}

	exe := storage.RealExec{}
	s := &stand{
		t:   t,
		dir: dir,
		mgr: &daemon.Manager{
			Layout:       daemon.Layout{Root: "/run/bsqsdt"},
			Launcher:     daemon.ExecLauncher{},
			Bus:          &vdpa.Bus{Exec: exe},
			StartTimeout: 15 * time.Second,
			StopTimeout:  15 * time.Second,
		},
		dm: &dm.DM{Exec: exe},
	}
	s.susp = &dm.Suspender{DM: s.dm}
	name := daemon.VDUSEName(e2ePrefix, volume)
	s.spec = daemon.Spec{Name: name, Image: filepath.Join(dir, volume+".qcow2"), Driver: daemon.DriverFile, Queues: 2}
	s.dmName = name

	_ = os.Remove(s.spec.Image)
	s.run("qemu-img", "create", "-q", "-f", "qcow2", "-o", "cluster_size=64k,lazy_refcounts=off", s.spec.Image, "1G")

	t.Cleanup(s.cleanup)

	return s
}

func (s *stand) run(name string, args ...string) string {
	s.t.Helper()

	out, err := exec.CommandContext(context.Background(), name, args...).CombinedOutput()
	if err != nil {
		s.t.Fatalf("%s %s: %v\n%s", name, strings.Join(args, " "), err, out)
	}

	return string(out)
}

// cleanup removes whatever a failed test left behind, by this test's
// names only.
func (s *stand) cleanup() {
	ctx := context.Background()
	_ = s.dm.Remove(ctx, s.dmName)

	// Whatever daemon is left is replaced by one this process controls,
	// which Detach then tears down in order. A bare `vdpa dev del` under
	// a dead daemon hangs.
	if pid, err := os.ReadFile(s.mgr.Layout.PIDFile(s.spec.Name)); err == nil {
		_ = exec.CommandContext(context.Background(), "kill", "-9", strings.TrimSpace(string(pid))).Run()
		time.Sleep(200 * time.Millisecond)
	}

	if names, _ := s.mgr.Bus.VDUSEDevices(); contains(names, s.spec.Name) {
		d, err := s.mgr.Start(ctx, &s.spec)
		if err == nil {
			err = s.mgr.Detach(ctx, d)
		}

		if err != nil {
			s.t.Logf("cleanup of %s: %v", s.spec.Name, err)
		}
	}

	_ = os.Remove(s.spec.Image)
}

func contains(list []string, v string) bool {
	for _, x := range list {
		if x == v {
			return true
		}
	}

	return false
}

func sectors(t *testing.T, disk string) int64 {
	t.Helper()

	buf, err := os.ReadFile(filepath.Join("/sys/block", filepath.Base(disk), "size"))
	if err != nil {
		t.Fatal(err)
	}

	n, err := strconv.ParseInt(strings.TrimSpace(string(buf)), 10, 64)
	if err != nil {
		t.Fatal(err)
	}

	return n
}

func (s *stand) mapper() string { return "/dev/mapper/" + s.dmName }

// writePattern writes size MiB of random data at offset MiB with
// O_DIRECT and no flush, keeping a copy to compare against.
func (s *stand) writePattern(tag string, offsetMiB, sizeMiB int) string {
	s.t.Helper()

	pattern := filepath.Join(s.dir, s.dmName+"-"+tag+".bin")
	s.run("dd", "if=/dev/urandom", "of="+pattern, "bs=1M", "count="+strconv.Itoa(sizeMiB), "status=none")
	s.run("dd", "if="+pattern, "of="+s.mapper(), "bs=1M", "seek="+strconv.Itoa(offsetMiB), "oflag=direct",
		"conv=notrunc", "status=none")

	return pattern
}

func (s *stand) verifyPattern(pattern string, offsetMiB, sizeMiB int) {
	s.t.Helper()

	readBack := pattern + ".read"
	s.run("dd", "if="+s.mapper(), "of="+readBack, "bs=1M", "skip="+strconv.Itoa(offsetMiB),
		"count="+strconv.Itoa(sizeMiB), "iflag=direct", "status=none")
	s.run("cmp", pattern, readBack)
	_ = os.Remove(readBack)
}

func (s *stand) attach(ctx context.Context) (*daemon.Daemon, string) {
	s.t.Helper()

	start := time.Now()

	d, disk, err := s.mgr.Attach(ctx, &s.spec)
	if err != nil {
		s.t.Fatalf("attach: %v", err)
	}

	s.t.Logf("attach %s: pid %d, disk %s, %d sectors, took %s", s.spec.Name, d.Pid(), disk, sectors(s.t, disk),
		time.Since(start).Round(time.Millisecond))

	return d, disk
}

func waitEvent(t *testing.T, events <-chan qmp.Event, name string, timeout time.Duration) qmp.Event {
	t.Helper()

	deadline := time.After(timeout)

	for {
		select {
		case ev, ok := <-events:
			if !ok {
				t.Fatalf("events closed before %s", name)
			}

			if ev.Name == name {
				return ev
			}
		case <-deadline:
			t.Fatalf("no %s within %s", name, timeout)
		}
	}
}

// TestE2ELifecycle: attach, I/O through dm-linear, write threshold,
// virtual resize, suspend with reasons, SIGKILL and reattach under
// I/O, ordered teardown.
func TestE2ELifecycle(t *testing.T) {
	s := newStand(t, "life")
	ctx := context.Background()

	d, disk := s.attach(ctx)
	if got := sectors(t, disk); got != (1<<30)>>9 {
		t.Fatalf("disk has %d sectors, want 1 GiB", got)
	}

	if err := s.dm.Create(ctx, s.dmName, dm.LinearTable(disk, 1<<30)); err != nil {
		t.Fatal(err)
	}

	p1 := s.writePattern("p1", 0, 32)
	s.verifyPattern(p1, 0, 32)
	t.Log("I/O: 32 MiB O_DIRECT through dm-linear read back identical")

	// Write threshold on the protocol node, then a write that grows the
	// file past it.
	events, unsubscribe := d.Subscribe()
	defer unsubscribe()

	if err := d.QMP().SetWriteThreshold(ctx, daemon.NodeProtocol, 64*mib); err != nil {
		t.Fatal(err)
	}

	p2 := s.writePattern("p2", 512, 40)

	ev := waitEvent(t, events, qmp.EventBlockWriteThreshold, 10*time.Second)

	var wt qmp.WriteThresholdEvent
	if err := qmp.DecodeEvent(ev, &wt); err != nil {
		t.Fatal(err)
	}

	t.Logf("BLOCK_WRITE_THRESHOLD: node %s, threshold %d, exceeded by %d, highest offset %d",
		wt.NodeName, wt.WriteThreshold, wt.AmountExceeded, wt.HighestOffset())

	stats, err := d.QMP().QueryNodeStats(ctx)
	if err != nil {
		t.Fatal(err)
	}

	for _, st := range stats {
		t.Logf("blockstats %s: wr_highest_offset %d", st.NodeName, st.Stats.WrHighestOffset)
	}

	// Virtual resize: the export announces the new size; the dm table
	// is reloaded with it.
	if err := d.QMP().BlockResize(ctx, daemon.NodeFormat, 2<<30); err != nil {
		t.Fatal(err)
	}

	time.Sleep(200 * time.Millisecond)

	if got := sectors(t, disk); got != (2<<30)>>9 {
		t.Fatalf("after resize the disk has %d sectors", got)
	}

	if err := s.dm.Resize(ctx, s.dmName, disk, 2<<30); err != nil {
		t.Fatal(err)
	}

	t.Logf("resize: disk and dm now %d sectors", sectors(t, disk))

	// Suspend with two overlapping reasons; I/O waits and completes on
	// the last release.
	if err := s.susp.Hold(ctx, s.dmName, dm.ReasonGrowth); err != nil {
		t.Fatal(err)
	}

	if err := s.susp.Hold(ctx, s.dmName, dm.Reason("other")); err != nil {
		t.Fatal(err)
	}

	done := make(chan error, 1)

	go func() {
		done <- exec.CommandContext(context.Background(), "dd", "if=/dev/zero", "of="+s.mapper(), "bs=1M", "count=4", "seek=1536",
			"oflag=direct", "conv=notrunc", "status=none").Run()
	}()

	select {
	case err := <-done:
		t.Fatalf("write completed on a suspended device: %v", err)
	case <-time.After(time.Second):
	}

	if err := s.susp.Release(ctx, s.dmName, dm.ReasonGrowth); err != nil {
		t.Fatal(err)
	}

	select {
	case err := <-done:
		t.Fatalf("write completed while one reason still held: %v", err)
	case <-time.After(time.Second):
	}

	if err := s.susp.Release(ctx, s.dmName, dm.Reason("other")); err != nil {
		t.Fatal(err)
	}

	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("write did not complete after resume")
	}

	t.Log("suspend: I/O held across two reasons, completed after the last release")

	// Crash under I/O: a write runs, the daemon is killed, a new one
	// with the same name and TMPDIR reattaches and the write completes.
	p3 := filepath.Join(s.dir, s.dmName+"-p3.bin")
	s.run("dd", "if=/dev/urandom", "of="+p3, "bs=1M", "count=64", "status=none")

	go func() {
		done <- exec.CommandContext(context.Background(), "dd", "if="+p3, "of="+s.mapper(), "bs=1M", "seek=128", "oflag=direct",
			"conv=notrunc", "status=none").Run()
	}()

	time.Sleep(100 * time.Millisecond)

	logs, _ := os.ReadDir(s.mgr.Layout.TmpDir(s.spec.Name))
	t.Logf("TMPDIR before the kill: %v", names(logs))

	killed := time.Now()
	s.mgr.Kill(d)
	t.Logf("SIGKILL: exit %v", d.ExitErr())

	d, _ = s.attach(ctx)
	t.Logf("reattach %s after the kill", time.Since(killed).Round(time.Millisecond))

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("write across the crash failed: %v", err)
		}
	case <-time.After(60 * time.Second):
		t.Fatal("write across the crash did not complete")
	}

	s.verifyPattern(p1, 0, 32)
	s.verifyPattern(p2, 512, 40)
	s.verifyPattern(p3, 128, 64)
	t.Log("crash: write in flight across SIGKILL completed; all three patterns read back identical")

	// Ordered teardown.
	if err := s.dm.Remove(ctx, s.dmName); err != nil {
		t.Fatal(err)
	}

	start := time.Now()
	if err := s.mgr.Detach(ctx, d); err != nil {
		t.Fatal(err)
	}

	t.Logf("detach took %s", time.Since(start).Round(time.Millisecond))
	s.assertGone()

	s.run("qemu-img", "check", s.spec.Image)

	for _, p := range []string{p1, p2, p3} {
		_ = os.Remove(p)
	}
}

func names(entries []os.DirEntry) []string {
	out := make([]string, 0, len(entries))
	for _, e := range entries {
		out = append(out, e.Name())
	}

	return out
}

func (s *stand) assertGone() {
	s.t.Helper()

	if exists, _ := s.mgr.Bus.Exists(s.spec.Name); exists {
		s.t.Fatal("device still on the vDPA bus")
	}

	if all, _ := s.mgr.Bus.VDUSEDevices(); contains(all, s.spec.Name) {
		s.t.Fatal("VDUSE device still exists")
	}

	if _, err := os.Stat(s.mgr.Layout.TmpDir(s.spec.Name)); !os.IsNotExist(err) {
		s.t.Fatalf("TMPDIR left behind: %v", err)
	}
}

// TestE2EQuitKeepsDevice: quit with the device still on the bus (the
// forwarding daemon's exit in 8.4) and a new daemon under the same name.
func TestE2EQuitKeepsDevice(t *testing.T) {
	s := newStand(t, "quit")
	ctx := context.Background()

	d, disk := s.attach(ctx)

	if err := s.dm.Create(ctx, s.dmName, dm.LinearTable(disk, 1<<30)); err != nil {
		t.Fatal(err)
	}

	p1 := s.writePattern("p1", 0, 16)

	if err := s.susp.Hold(ctx, s.dmName, dm.Reason("other")); err != nil {
		t.Fatal(err)
	}

	if err := s.mgr.Quit(ctx, d); err != nil {
		t.Fatal(err)
	}

	all, _ := s.mgr.Bus.VDUSEDevices()
	logs, _ := os.ReadDir(s.mgr.Layout.TmpDir(s.spec.Name))
	t.Logf("after quit: VDUSE device present %v, TMPDIR %v", contains(all, s.spec.Name), names(logs))

	d, disk2 := s.attach(ctx)
	if disk2 != disk {
		t.Logf("disk changed from %s to %s", disk, disk2)
	}

	if err := s.susp.Release(ctx, s.dmName, dm.Reason("other")); err != nil {
		t.Fatal(err)
	}

	s.verifyPattern(p1, 0, 16)
	t.Log("quit with the device on the bus, restart under the same name: data intact")

	if err := s.dm.Remove(ctx, s.dmName); err != nil {
		t.Fatal(err)
	}

	if err := s.mgr.Detach(ctx, d); err != nil {
		t.Fatal(err)
	}

	s.assertGone()
	_ = os.Remove(p1)
}

// TestE2EFallback: D33's fallback. The daemon dies; the consumer's dm
// device is to get the error target. Requests in flight below the dm
// device block the swap until a daemon serves them, so the test first
// tries with the daemon dead and then drains with a restarted daemon.
func TestE2EFallback(t *testing.T) {
	s := newStand(t, "fallback")
	ctx := context.Background()

	d, disk := s.attach(ctx)

	if err := s.dm.Create(ctx, s.dmName, dm.LinearTable(disk, 1<<30)); err != nil {
		t.Fatal(err)
	}

	time.Sleep(2 * time.Second) // let the host's udev probe the new devices

	info, _ := s.dm.Info(ctx, s.dmName)
	t.Logf("before the kill: dm open count %d, %s inflight %q", info.OpenCount, disk, inflight(disk))

	s.mgr.Kill(d)
	t.Logf("after the kill: %s inflight %q", disk, inflight(disk))

	fctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	start := time.Now()
	err := daemon.FailConsumer(fctx, s.susp, s.dmName)
	t.Logf("error swap with the daemon dead: %v after %s", err, time.Since(start).Round(time.Millisecond))

	if err != nil {
		d, err = s.mgr.Start(ctx, &s.spec)
		if err != nil {
			t.Fatalf("restart to drain: %v", err)
		}

		start = time.Now()
		if err := daemon.FailConsumer(ctx, s.susp, s.dmName); err != nil {
			t.Fatal(err)
		}

		t.Logf("error swap after a restart drained the requests: %s", time.Since(start).Round(time.Millisecond))
	}

	t.Logf("table: %s", strings.TrimSpace(s.run("dmsetup", "table", s.dmName)))

	out, err := exec.CommandContext(context.Background(), "dd", "if="+s.mapper(), "of=/dev/null", "bs=4k", "count=1", "iflag=direct").CombinedOutput()
	if err == nil {
		t.Fatal("read from the error target succeeded")
	}

	t.Logf("read fails as expected: %s", strings.TrimSpace(string(out)))

	if err := s.dm.Remove(ctx, s.dmName); err != nil {
		t.Fatal(err)
	}

	// A dead daemon is revived by Detach; a live one is torn down.
	start = time.Now()
	if err := s.mgr.Detach(ctx, d); err != nil {
		t.Fatal(err)
	}

	t.Logf("detach took %s", time.Since(start).Round(time.Millisecond))
	s.assertGone()
}

// TestE2EDeadDaemonDetach: the daemon dies with nothing in flight and
// is never restarted by anyone else; Detach revives it to tear down.
func TestE2EDeadDaemonDetach(t *testing.T) {
	s := newStand(t, "dead")
	ctx := context.Background()

	d, _ := s.attach(ctx)
	time.Sleep(2 * time.Second)
	s.mgr.Kill(d)

	start := time.Now()
	if err := s.mgr.Detach(ctx, d); err != nil {
		t.Fatal(err)
	}

	t.Logf("detach of a dead daemon (revive, then ordered teardown) took %s", time.Since(start).Round(time.Millisecond))
	s.assertGone()
}

func inflight(disk string) string {
	buf, _ := os.ReadFile(filepath.Join("/sys/block", filepath.Base(disk), "inflight"))

	return strings.Join(strings.Fields(string(buf)), " ")
}

// TestE2EFallbackInFlight: the same with a read in flight when the
// daemon dies. The swap cannot complete until a daemon serves the read.
func TestE2EFallbackInFlight(t *testing.T) {
	s := newStand(t, "inflight")
	ctx := context.Background()

	d, disk := s.attach(ctx)

	if err := s.dm.Create(ctx, s.dmName, dm.LinearTable(disk, 1<<30)); err != nil {
		t.Fatal(err)
	}

	time.Sleep(2 * time.Second)
	s.mgr.Kill(d)

	done := make(chan error, 1)

	go func() {
		done <- exec.CommandContext(context.Background(), "dd", "if="+s.mapper(), "of=/dev/null", "bs=1M", "count=1", "skip=7",
			"iflag=direct", "status=none").Run()
	}()

	time.Sleep(500 * time.Millisecond)
	t.Logf("read issued with the daemon dead: %s inflight %q", disk, inflight(disk))

	fctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	if err := daemon.FailConsumer(fctx, s.susp, s.dmName); err == nil {
		t.Fatal("error swap completed with a request in flight to a dead daemon")
	} else {
		t.Logf("error swap with a request in flight: %v", err)
	}

	info, _ := s.dm.Info(ctx, s.dmName)
	t.Logf("dm after the interrupted swap: suspended %v, open %d", info.Suspended, info.OpenCount)

	start := time.Now()

	d, err := s.mgr.Start(ctx, &s.spec)
	if err != nil {
		t.Fatal(err)
	}

	select {
	case err := <-done:
		t.Logf("read completed %s after the restart: %v", time.Since(start).Round(time.Millisecond), err)
	case <-time.After(30 * time.Second):
		t.Fatal("read did not complete after the restart")
	}

	if err := daemon.FailConsumer(ctx, s.susp, s.dmName); err != nil {
		t.Fatal(err)
	}

	t.Logf("error swap after the restart: %s", time.Since(start).Round(time.Millisecond))

	if err := s.dm.Remove(ctx, s.dmName); err != nil {
		t.Fatal(err)
	}

	if err := s.mgr.Detach(ctx, d); err != nil {
		t.Fatal(err)
	}

	s.assertGone()
}
