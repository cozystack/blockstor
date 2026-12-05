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

// wwid gives dev a SCSI WWID in the tree, its sysfs identity.
func wwid(t *testing.T, sys, dev, id string) {
	t.Helper()

	dir := filepath.Join(sys, dev, "device")

	err := os.MkdirAll(dir, 0o755)
	if err == nil {
		err = os.WriteFile(filepath.Join(dir, "wwid"), []byte(id+"\n"), 0o600)
	}

	if err != nil {
		t.Fatal(err)
	}
}

// twoSpaces is a node with the LUN of space a on sda and of space b on
// sdb, both resolved once by the one SysfsDevices the node has.
func twoSpaces(t *testing.T, wait time.Duration) (*hangingExec, string, *vg.SysfsDevices) {
	t.Helper()

	fx := newHangingExec()
	label(fx.FakeExec, "sda", "pv-a")
	label(fx.FakeExec, "sdb", "pv-b")

	sys := sysTree(t, map[string][]string{"sda": nil, "sdb": nil}, nil)
	wwid(t, sys, "sda", "naa.a")
	wwid(t, sys, "sdb", "naa.b")

	devices := &vg.SysfsDevices{Exec: fx, SysBlock: sys, ProbeWait: wait}

	for _, uuid := range []string{"pv-a", "pv-b"} {
		_, err := devices.Resolve(t.Context(), []string{uuid})
		if err != nil {
			t.Fatalf("resolve %s: %v", uuid, err)
		}
	}

	return fx, sys, devices
}

// A new device whose read hangs (a multipath map whose path went into
// recovery, stand E15(d)) holds no space that resolved its devices
// already: resolving one space leaves the other's devices remembered, so
// neither scans, and neither reads the new device.
func TestAHangingDeviceHoldsNoOtherSpace(t *testing.T) {
	t.Parallel()

	fx, sys, devices := twoSpaces(t, 2*time.Second)

	err := os.MkdirAll(filepath.Join(sys, "sdc", "holders"), 0o755)
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(fx.stick("sdc"))

	var wg sync.WaitGroup

	for _, want := range [][2]string{{"pv-a", "/dev/sda"}, {"pv-b", "/dev/sdb"}, {"pv-a", "/dev/sda"}} {
		wg.Go(func() {
			start := time.Now()

			devs, err := devices.Resolve(t.Context(), []string{want[0]})
			if err != nil || !slices.Equal(devs, []string{want[1]}) {
				t.Errorf("%s: got %v, %v", want[0], devs, err)
			}

			if waited := time.Since(start); waited > 500*time.Millisecond {
				t.Errorf("%s waited %v on a device that is not its", want[0], waited)
			}
		})
	}

	wg.Wait()

	if n := fx.reads("sdc"); n != 0 {
		t.Errorf("the hanging device was read %d times", n)
	}
}

// A space that has to scan does not read a device whose last read showed
// another space's PV while that device's identity holds, so that
// device's hanging read does not hold it; once the identity changes, the
// device is read again.
func TestAScanSkipsAnotherSpacesDevice(t *testing.T) {
	t.Parallel()

	fx, sys, devices := twoSpaces(t, 2*time.Second)
	release := fx.stick("sdb")

	// Space a's LUN came back as sdc, and sda now names another LUN: its
	// remembered device fails its re-check, and its resolution scans.
	err := os.MkdirAll(filepath.Join(sys, "sdc", "holders"), 0o755)
	if err != nil {
		t.Fatal(err)
	}

	wwid(t, sys, "sdc", "naa.a")
	label(fx.FakeExec, "sdc", "pv-a")
	wwid(t, sys, "sda", "naa.x")
	label(fx.FakeExec, "sda", "pv-other")

	reads := fx.reads("sdb")
	start := time.Now()

	devs, err := devices.Resolve(t.Context(), []string{"pv-a"})
	if err != nil || !slices.Equal(devs, []string{"/dev/sdc"}) {
		t.Fatalf("got %v, %v", devs, err)
	}

	if waited := time.Since(start); waited > 500*time.Millisecond {
		t.Errorf("space a waited %v on space b's device", waited)
	}

	if n := fx.reads("sdb"); n != reads {
		t.Errorf("space b's device was read %d times for space a", n-reads)
	}

	release()

	// Space a's LUN moved to sdb's name, which now names another LUN;
	// sdc names another LUN.
	wwid(t, sys, "sdb", "naa.a")
	label(fx.FakeExec, "sdb", "pv-a")
	wwid(t, sys, "sdc", "naa.y")
	label(fx.FakeExec, "sdc", "pv-other")

	devs, err = devices.Resolve(t.Context(), []string{"pv-a"})
	if err != nil || !slices.Equal(devs, []string{"/dev/sdb"}) {
		t.Fatalf("a device whose identity changed was not read again: %v, %v", devs, err)
	}
}

// A scan reads its devices side by side: with several reads hanging it
// waits ProbeWait once, not once per device.
func TestAScanWaitsOnceForManyHangingDevices(t *testing.T) {
	t.Parallel()

	fx := newHangingExec()
	label(fx.FakeExec, "sda", "pv-a")

	sys := sysTree(t, map[string][]string{"sda": nil, "sdc": nil, "sdd": nil, "sde": nil}, nil)

	for _, dev := range []string{"sdc", "sdd", "sde"} {
		t.Cleanup(fx.stick(dev))
	}

	const wait = 300 * time.Millisecond

	devices := &vg.SysfsDevices{Exec: fx, SysBlock: sys, ProbeWait: wait}
	start := time.Now()

	devs, err := devices.Resolve(t.Context(), []string{"pv-a"})
	if err != nil || !slices.Equal(devs, []string{"/dev/sda"}) {
		t.Fatalf("got %v, %v", devs, err)
	}

	if waited := time.Since(start); waited > 2*wait {
		t.Errorf("the scan waited %v with three reads hanging, ProbeWait is %v", waited, wait)
	}
}

// What a read showed about another space's device is trusted for
// Recheck: after that a scan reads the device again.
func TestAnotherSpacesDeviceIsReadAgainAfterRecheck(t *testing.T) {
	t.Parallel()

	fx, sys, devices := twoSpaces(t, 100*time.Millisecond)
	now := time.Now()
	vg.SetClock(devices, func() time.Time { return now })

	wwid(t, sys, "sda", "naa.a2")
	label(fx.FakeExec, "sda", "pv-other")

	now = now.Add(vg.Recheck + time.Second)
	reads := fx.reads("sdb")

	_, err := devices.Resolve(t.Context(), []string{"pv-a"})
	if !errors.Is(err, vg.ErrDeviceNotFound) {
		t.Fatalf("got %v", err)
	}

	if n := fx.reads("sdb"); n != reads+1 {
		t.Errorf("space b's device was read %d times after Recheck, want once", n-reads)
	}
}

// A device without a sysfs identity cannot be told from another device
// under its name, so what its last read showed is not trusted: it is
// read by every scan.
func TestADeviceWithoutIdentityIsReadByEveryScan(t *testing.T) {
	t.Parallel()

	fx := newHangingExec()
	label(fx.FakeExec, "sda", "pv-a")
	label(fx.FakeExec, "sdb", "pv-b")

	devices := &vg.SysfsDevices{Exec: fx, SysBlock: sysTree(t, map[string][]string{"sda": nil, "sdb": nil}, nil)}

	for _, uuid := range []string{"pv-a", "pv-b"} {
		_, err := devices.Resolve(t.Context(), []string{uuid})
		if err != nil {
			t.Fatalf("resolve %s: %v", uuid, err)
		}
	}

	label(fx.FakeExec, "sda", "pv-other")
	label(fx.FakeExec, "sdb", "pv-a")

	devs, err := devices.Resolve(t.Context(), []string{"pv-a"})
	if err != nil || !slices.Equal(devs, []string{"/dev/sdb"}) {
		t.Fatalf("got %v, %v", devs, err)
	}
}

// Scan, which adoption reads every PV of the node from, reads every
// candidate, also the devices remembered with another PV.
func TestScanReadsEveryDevice(t *testing.T) {
	t.Parallel()

	_, _, devices := twoSpaces(t, 100*time.Millisecond)

	found, err := devices.Scan(t.Context())
	if err != nil || len(found) != 2 || !slices.Equal(found["pv-a"], []string{"/dev/sda"}) ||
		!slices.Equal(found["pv-b"], []string{"/dev/sdb"}) {
		t.Fatalf("got %v, %v", found, err)
	}
}

// Only a PV label is remembered: a device that held a file system when
// it was read and is a PV now is read again by the next scan.
func TestOnlyAPVLabelIsRemembered(t *testing.T) {
	t.Parallel()

	fx, sys, devices := twoSpaces(t, 100*time.Millisecond)

	err := os.MkdirAll(filepath.Join(sys, "sdc", "holders"), 0o755)
	if err != nil {
		t.Fatal(err)
	}

	wwid(t, sys, "sdc", "naa.c")
	fx.Responses["blkid -p -o export /dev/sdc"] = storage.FakeResponse{
		Stdout: []byte("DEVNAME=/dev/sdc\nUUID=fs-1\nTYPE=xfs\n"),
	}

	_, err = devices.Resolve(t.Context(), []string{"pv-c"})
	if !errors.Is(err, vg.ErrDeviceNotFound) {
		t.Fatalf("before pvcreate: %v", err)
	}

	label(fx.FakeExec, "sdc", "pv-c")

	devs, err := devices.Resolve(t.Context(), []string{"pv-c"})
	if err != nil || !slices.Equal(devs, []string{"/dev/sdc"}) {
		t.Fatalf("after pvcreate: %v, %v", devs, err)
	}
}
