// SPDX-License-Identifier: Apache-2.0

package vdpa_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/cozystack/blockstor/pkg/qsd/vdpa"
)

// someBlockDevice finds a block device of the machine, or skips.
func someBlockDevice(t *testing.T) string {
	t.Helper()

	entries, err := os.ReadDir("/dev")
	if err != nil {
		t.Skip(err)
	}

	for _, e := range entries {
		path := filepath.Join("/dev", e.Name())

		info, err := os.Stat(path)
		if err == nil && info.Mode()&os.ModeDevice != 0 && info.Mode()&os.ModeCharDevice == 0 {
			return path
		}
	}

	t.Skip("no block device on this machine")

	return ""
}

func writeLoop(t *testing.T, sys, loop, backing string) {
	t.Helper()

	dir := filepath.Join(sys, "block", loop, "loop")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}

	if err := os.WriteFile(filepath.Join(dir, "backing_file"), []byte(backing+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
}

// The kubelet's loop devices on a volume are counted by the device
// number of their backing file, whatever path the kubelet gave it; a
// loop device on a regular file or on another device is not.
func TestLoopsBackedBy(t *testing.T) {
	t.Parallel()

	dev := someBlockDevice(t)
	sys := t.TempDir()
	host := t.TempDir()

	// The kubelet's path of the device, as a node with the same number.
	kubelet := filepath.Join(host, "var", "lib", "kubelet", "volumeDevices", "pod-1")
	if err := os.MkdirAll(filepath.Dir(kubelet), 0o755); err != nil {
		t.Fatal(err)
	}

	if err := os.Symlink(dev, kubelet); err != nil {
		t.Fatal(err)
	}

	file := filepath.Join(host, "image.raw")
	if err := os.WriteFile(file, nil, 0o600); err != nil {
		t.Fatal(err)
	}

	writeLoop(t, sys, "loop0", "/var/lib/kubelet/volumeDevices/pod-1")
	writeLoop(t, sys, "loop1", "/image.raw")
	writeLoop(t, sys, "loop2", "/var/lib/kubelet/volumeDevices/pod-1 (deleted)")
	writeLoop(t, sys, "loop3", "")

	bus := &vdpa.Bus{SysRoot: sys, HostRoot: host}

	n, err := bus.LoopsBackedBy(dev)
	if err != nil || n != 2 {
		t.Fatalf("loops = %d, %v", n, err)
	}

	// A backing file that is not visible is an error, not "none".
	writeLoop(t, sys, "loop4", "/var/lib/kubelet/gone")

	if _, err := bus.LoopsBackedBy(dev); err == nil {
		t.Fatal("an unreadable backing file was ignored")
	}
}
