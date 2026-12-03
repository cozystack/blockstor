// SPDX-License-Identifier: Apache-2.0

package vdpa_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/cozystack/blockstor/pkg/qsd/vdpa"
	"github.com/cozystack/blockstor/pkg/storage"
)

type fakeHost struct {
	sys, dev string
	exec     *storage.FakeExec
	bus      *vdpa.Bus
}

func newHost(t *testing.T) *fakeHost {
	t.Helper()

	root := t.TempDir()
	h := &fakeHost{sys: filepath.Join(root, "sys"), dev: filepath.Join(root, "dev"), exec: storage.NewFakeExec()}

	for _, drv := range []string{"vhost_vdpa", "virtio_vdpa"} {
		mkdir(t, h.sys, "bus", "vdpa", "drivers", drv)
		write(t, "", h.sys, "bus", "vdpa", "drivers", drv, "bind")
		write(t, "", h.sys, "bus", "vdpa", "drivers", drv, "unbind")
	}

	mkdir(t, h.sys, "bus", "vdpa", "devices")
	mkdir(t, h.dev, "vduse")
	write(t, "", h.dev, "vduse", "control")

	h.bus = &vdpa.Bus{Exec: h.exec, SysRoot: h.sys, DevRoot: h.dev, Poll: time.Millisecond}

	return h
}

func mkdir(t *testing.T, parts ...string) {
	t.Helper()

	if err := os.MkdirAll(filepath.Join(parts...), 0o755); err != nil {
		t.Fatal(err)
	}
}

func write(t *testing.T, value string, parts ...string) {
	t.Helper()

	if err := os.WriteFile(filepath.Join(parts...), []byte(value), 0o644); err != nil {
		t.Fatal(err)
	}
}

func read(t *testing.T, parts ...string) string {
	t.Helper()

	buf, err := os.ReadFile(filepath.Join(parts...))
	if err != nil {
		t.Fatal(err)
	}

	return string(buf)
}

// addDevice puts name on the fake bus, bound to drv ("" for unbound).
func (h *fakeHost) addDevice(t *testing.T, name, drv string) {
	t.Helper()

	mkdir(t, h.sys, "bus", "vdpa", "devices", name)
	write(t, "", h.sys, "bus", "vdpa", "devices", name, "driver_override")

	if drv != "" {
		err := os.Symlink(filepath.Join("..", "..", "drivers", drv), filepath.Join(h.sys, "bus", "vdpa", "devices", name, "driver"))
		if err != nil {
			t.Fatal(err)
		}
	}
}

func (h *fakeHost) addDisk(t *testing.T, name, disk string) {
	t.Helper()
	mkdir(t, h.sys, "bus", "vdpa", "devices", name, "virtio3", "block", disk)
}

func TestAddAndDelAreIdempotent(t *testing.T) {
	h := newHost(t)
	ctx := context.Background()

	if err := h.bus.Add(ctx, "bsq-a"); err != nil {
		t.Fatal(err)
	}

	h.addDevice(t, "bsq-a", vdpa.DriverVirtio)

	if err := h.bus.Add(ctx, "bsq-a"); err != nil {
		t.Fatal(err)
	}

	if err := h.bus.Del(ctx, "bsq-a"); err != nil {
		t.Fatal(err)
	}

	if err := h.bus.Del(ctx, "bsq-gone"); err != nil {
		t.Fatal(err)
	}

	got := make([]string, 0, len(h.exec.Calls))
	for _, c := range h.exec.Calls {
		got = append(got, c.Name+" "+strings.Join(c.Args, " "))
	}

	want := []string{"vdpa dev add name bsq-a mgmtdev vduse", "vdpa dev del bsq-a"}
	if strings.Join(got, "|") != strings.Join(want, "|") {
		t.Fatalf("calls = %q, want %q", got, want)
	}
}

func TestAddFailureIsReported(t *testing.T) {
	h := newHost(t)
	h.exec.Responses["vdpa dev add name bsq-a mgmtdev vduse"] = storage.FakeResponse{Err: storage.FakeExitError{Code: 1}}

	if err := h.bus.Add(context.Background(), "bsq-a"); err == nil {
		t.Fatal("failed add reported success")
	}
}

func TestBadNamesAreRefused(t *testing.T) {
	h := newHost(t)

	for _, name := range []string{"", "..", "a/b", strings.Repeat("x", vdpa.MaxNameLen+1)} {
		if err := h.bus.Add(context.Background(), name); !errors.Is(err, vdpa.ErrBadName) {
			t.Fatalf("Add(%q) = %v, want ErrBadName", name, err)
		}
	}

	if len(h.exec.Calls) != 0 {
		t.Fatalf("ran %v for bad names", h.exec.Calls)
	}
}

func TestBindVirtioMovesDeviceFromVhost(t *testing.T) {
	h := newHost(t)
	h.addDevice(t, "bsq-a", "vhost_vdpa")

	if err := h.bus.BindVirtio("bsq-a"); err != nil {
		t.Fatal(err)
	}

	if got := read(t, h.sys, "bus", "vdpa", "devices", "bsq-a", "driver_override"); got != vdpa.DriverVirtio {
		t.Fatalf("driver_override = %q", got)
	}

	if got := read(t, h.sys, "bus", "vdpa", "drivers", "vhost_vdpa", "unbind"); got != "bsq-a" {
		t.Fatalf("vhost unbind = %q", got)
	}

	if got := read(t, h.sys, "bus", "vdpa", "drivers", "virtio_vdpa", "bind"); got != "bsq-a" {
		t.Fatalf("virtio bind = %q", got)
	}
}

func TestBindVirtioUnboundAndAlreadyBound(t *testing.T) {
	h := newHost(t)
	h.addDevice(t, "bsq-u", "")
	h.addDevice(t, "bsq-v", vdpa.DriverVirtio)

	if err := h.bus.BindVirtio("bsq-u"); err != nil {
		t.Fatal(err)
	}

	if got := read(t, h.sys, "bus", "vdpa", "drivers", "virtio_vdpa", "bind"); got != "bsq-u" {
		t.Fatalf("bind = %q", got)
	}

	write(t, "", h.sys, "bus", "vdpa", "drivers", "virtio_vdpa", "bind")

	if err := h.bus.BindVirtio("bsq-v"); err != nil {
		t.Fatal(err)
	}

	if got := read(t, h.sys, "bus", "vdpa", "drivers", "virtio_vdpa", "bind"); got != "" {
		t.Fatalf("rebound a device already on virtio_vdpa: %q", got)
	}

	if err := h.bus.BindVirtio("bsq-none"); !errors.Is(err, vdpa.ErrNotFound) {
		t.Fatalf("err = %v, want ErrNotFound", err)
	}
}

func TestBindVirtioReportsSysfsFailure(t *testing.T) {
	h := newHost(t)
	h.addDevice(t, "bsq-a", "vhost_vdpa")

	if err := os.Remove(filepath.Join(h.sys, "bus", "vdpa", "drivers", "vhost_vdpa", "unbind")); err != nil {
		t.Fatal(err)
	}

	if err := os.Mkdir(filepath.Join(h.sys, "bus", "vdpa", "drivers", "vhost_vdpa", "unbind"), 0o755); err != nil {
		t.Fatal(err)
	}

	if err := h.bus.BindVirtio("bsq-a"); err == nil {
		t.Fatal("unwritable unbind reported success")
	}
}

func TestWaitBlockDevice(t *testing.T) {
	h := newHost(t)
	h.addDevice(t, "bsq-a", vdpa.DriverVirtio)

	if _, err := h.bus.BlockDevice("bsq-a"); !errors.Is(err, vdpa.ErrNoDisk) {
		t.Fatalf("err = %v, want ErrNoDisk", err)
	}

	go func() {
		time.Sleep(20 * time.Millisecond)
		h.addDisk(t, "bsq-a", "vdc")
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	dev, err := h.bus.WaitBlockDevice(ctx, "bsq-a")
	if err != nil || dev != filepath.Join(h.dev, "vdc") {
		t.Fatalf("dev = %q, err = %v", dev, err)
	}
}

func TestWaitBlockDeviceTimesOut(t *testing.T) {
	h := newHost(t)
	h.addDevice(t, "bsq-a", vdpa.DriverVirtio)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()

	if _, err := h.bus.WaitBlockDevice(ctx, "bsq-a"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want deadline exceeded", err)
	}
}

func TestList(t *testing.T) {
	h := newHost(t)
	h.exec.Responses["vdpa -j dev show"] = storage.FakeResponse{Stdout: []byte(
		`{"dev":{"bsq-b":{"type":"block","mgmtdev":"vduse","vendor_id":0},"bsq-a":{"type":"block","mgmtdev":"vduse"}}}`)}

	devs, err := h.bus.List(context.Background())
	if err != nil || len(devs) != 2 || devs[0].Name != "bsq-a" || devs[1].MgmtDev != "vduse" {
		t.Fatalf("devs = %+v, err = %v", devs, err)
	}

	h.exec.Responses["vdpa -j dev show"] = storage.FakeResponse{Stdout: []byte("garbage")}
	if _, err := h.bus.List(context.Background()); err == nil {
		t.Fatal("garbage parsed")
	}
}

func TestLeftovers(t *testing.T) {
	h := newHost(t)

	for _, name := range []string{"bsq-live", "bsq-dead", "other0"} {
		write(t, "", h.dev, "vduse", name)
	}

	h.addDevice(t, "bsq-live", vdpa.DriverVirtio)

	all, err := h.bus.VDUSEDevices()
	if err != nil || strings.Join(all, ",") != "bsq-dead,bsq-live,other0" {
		t.Fatalf("all = %v, err = %v", all, err)
	}

	left, err := h.bus.Leftovers("bsq-")
	if err != nil || strings.Join(left, ",") != "bsq-dead" {
		t.Fatalf("leftovers = %v, err = %v", left, err)
	}
}

func TestNoVDUSEModule(t *testing.T) {
	bus := &vdpa.Bus{DevRoot: t.TempDir()}

	names, err := bus.VDUSEDevices()
	if err != nil || len(names) != 0 {
		t.Fatalf("names = %v, err = %v", names, err)
	}
}
