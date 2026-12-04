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

package vg_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/cozystack/blockstor/pkg/sharedlun/vg"
	"github.com/cozystack/blockstor/pkg/storage"
)

// hangingExec is the fake exec with blkid reads of some devices that do
// not return until released, as a read of a multipath map queued on a
// path in recovery does (stand E15(d)).
type hangingExec struct {
	*storage.FakeExec

	mu      sync.Mutex
	hang    map[string]chan struct{}
	started map[string]int
}

func newHangingExec() *hangingExec {
	return &hangingExec{FakeExec: storage.NewFakeExec(), hang: map[string]chan struct{}{}, started: map[string]int{}}
}

func (h *hangingExec) Run(ctx context.Context, name string, args ...string) ([]byte, error) {
	dev := args[len(args)-1]

	h.mu.Lock()
	h.started[dev]++
	release := h.hang[dev]
	h.mu.Unlock()

	if release != nil {
		<-release // not ctx: a read in D state cannot be cancelled
	}

	return h.FakeExec.Run(ctx, name, args...) //nolint:wrapcheck // the fake's own error
}

// stick makes reads of dev hang until the returned func is called.
func (h *hangingExec) stick(dev string) func() {
	release := make(chan struct{})

	h.mu.Lock()
	h.hang["/dev/"+dev] = release
	h.mu.Unlock()

	return func() {
		h.mu.Lock()
		delete(h.hang, "/dev/"+dev)
		h.mu.Unlock()
		close(release)
	}
}

func (h *hangingExec) reads(dev string) int {
	h.mu.Lock()
	defer h.mu.Unlock()

	return h.started["/dev/"+dev]
}

// multipathTree is a map dm-1 over the paths sda and sdb, every one with
// the label of pv-a, and the map with its device-mapper UUID.
func multipathTree(t *testing.T, fx *hangingExec) string {
	t.Helper()

	for _, dev := range []string{"sda", "sdb", "dm-1"} {
		label(fx.FakeExec, dev, "pv-a")
	}

	return sysTree(t, map[string][]string{"sda": {"dm-1"}, "sdb": {"dm-1"}, "dm-1": nil},
		map[string]string{"dm-1": "mpath-3600140512345"})
}

// A read of the map that hangs holds a caller for ProbeWait once, is
// never started a second time while it runs, and never lets a path of the
// map be taken for the PV: Resolve says the device does not answer.
func TestAHangingReadDoesNotHoldResolve(t *testing.T) {
	t.Parallel()

	fx := newHangingExec()
	sys := multipathTree(t, fx)
	release := fx.stick("dm-1")
	devices := &vg.SysfsDevices{Exec: fx, SysBlock: sys, ProbeWait: 100 * time.Millisecond}

	for range 3 {
		start := time.Now()

		devs, err := devices.Resolve(t.Context(), []string{"pv-a"})
		if !errors.Is(err, vg.ErrProbeStuck) || devs != nil {
			t.Fatalf("got %v, %v", devs, err)
		}

		if waited := time.Since(start); waited > time.Second {
			t.Fatalf("Resolve held for %v", waited)
		}
	}

	if n := fx.reads("dm-1"); n != 1 {
		t.Fatalf("the map was read %d times while its read hung", n)
	}

	_, err := devices.Scan(t.Context())
	if !errors.Is(err, vg.ErrProbeStuck) {
		t.Fatalf("Scan with the map hanging: %v", err)
	}

	release()

	deadline := time.Now().Add(5 * time.Second)

	for {
		devs, err := devices.Resolve(t.Context(), []string{"pv-a"})
		if err == nil {
			if !slices.Equal(devs, []string{"/dev/dm-1"}) {
				t.Fatalf("got %v", devs)
			}

			break
		}

		if time.Now().After(deadline) {
			t.Fatalf("not resolved after the read returned: %v", err)
		}

		time.Sleep(10 * time.Millisecond)
	}
}

// A device found is returned again from its sysfs identity, without a
// read, so a map whose path went into recovery does not hold the pass; a
// read that is due and hangs keeps it too. A changed identity reads the
// devices again.
func TestARememberedDeviceIsNotRead(t *testing.T) {
	t.Parallel()

	fx := newHangingExec()
	sys := multipathTree(t, fx)
	now := time.Now()
	devices := &vg.SysfsDevices{Exec: fx, SysBlock: sys, ProbeWait: 100 * time.Millisecond}
	vg.SetClock(devices, func() time.Time { return now })

	_, err := devices.Resolve(t.Context(), []string{"pv-a"})
	if err != nil {
		t.Fatal(err)
	}

	release := fx.stick("dm-1")
	defer release()

	reads := fx.reads("dm-1")

	devs, err := devices.Resolve(t.Context(), []string{"pv-a"})
	if err != nil || !slices.Equal(devs, []string{"/dev/dm-1"}) || fx.reads("dm-1") != reads {
		t.Fatalf("got %v, %v; reads %d, were %d", devs, err, fx.reads("dm-1"), reads)
	}

	now = now.Add(vg.Recheck + time.Second)

	devs, err = devices.Resolve(t.Context(), []string{"pv-a"})
	if err != nil || !slices.Equal(devs, []string{"/dev/dm-1"}) || fx.reads("dm-1") != reads+1 {
		t.Fatalf("due: got %v, %v; reads %d, were %d", devs, err, fx.reads("dm-1"), reads)
	}

	// Another map got the device number: the identity changed.
	err = os.WriteFile(filepath.Join(sys, "dm-1", "dm", "uuid"), []byte("mpath-other\n"), 0o600)
	if err != nil {
		t.Fatal(err)
	}

	label(fx.FakeExec, "sda", "pv-b")
	label(fx.FakeExec, "sdb", "pv-b")

	_, err = devices.Resolve(t.Context(), []string{"pv-a"})
	if err == nil {
		t.Fatal("a device whose identity changed was taken without a read")
	}
}

// The remembered device is read through the same door as a scan: when
// its device-mapper device stops being a multipath map (its number now
// belongs to a qcow2 volume's bs-* device, with an empty UUID), it is not
// read again, and the scan does not find it either.
func TestARememberedDeviceThatIsNoCandidateIsNotRead(t *testing.T) {
	t.Parallel()

	fx := newHangingExec()
	sys := multipathTree(t, fx)
	devices := &vg.SysfsDevices{Exec: fx, SysBlock: sys, ProbeWait: 100 * time.Millisecond}

	_, err := devices.Resolve(t.Context(), []string{"pv-a"})
	if err != nil {
		t.Fatal(err)
	}

	err = os.WriteFile(filepath.Join(sys, "dm-1", "dm", "uuid"), []byte("\n"), 0o600)
	if err != nil {
		t.Fatal(err)
	}

	reads := fx.reads("dm-1")

	_, _ = devices.Resolve(t.Context(), []string{"pv-a"})

	if n := fx.reads("dm-1"); n != reads {
		t.Fatalf("read the bs-* device %d times", n-reads)
	}
}

// A path that answers is not the PV while the map above it does not: with
// the map and one path hanging, the one path left is not taken.
func TestALonePathUnderAHangingMapIsNotThePV(t *testing.T) {
	t.Parallel()

	fx := newHangingExec()
	sys := multipathTree(t, fx)

	for _, dev := range []string{"dm-1", "sdb"} {
		t.Cleanup(fx.stick(dev))
	}

	devices := &vg.SysfsDevices{Exec: fx, SysBlock: sys, ProbeWait: 50 * time.Millisecond}

	devs, err := devices.Resolve(t.Context(), []string{"pv-a"})
	if !errors.Is(err, vg.ErrProbeStuck) || devs != nil {
		t.Fatalf("got %v, %v", devs, err)
	}
}
