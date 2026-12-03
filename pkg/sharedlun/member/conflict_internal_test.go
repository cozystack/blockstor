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

package member

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr"
)

// B1 of review r2: the kernel's reservation-conflict lines for a shared
// device, and only those, wake the runner.
func TestConflictOn(t *testing.T) {
	t.Parallel()

	names := []string{"dm-3", "sda", "7:0:0:0", "sdb", "nvme0n1"}

	for line, want := range map[string]bool{
		"4,1001,1234,-;sd 7:0:0:0: reservation conflict":                                                   true,
		"3,1002,1235,-;reservation conflict error, dev sdb, sector 2048 op 0x1:(WRITE) flags":              true,
		"4,1003,1236,-;sd 8:0:0:0: reservation conflict":                                                   false,
		"3,1004,1237,-;reservation conflict error, dev sdc, sector 0 op 0x1:(WRITE) flags":                 false,
		"6,1005,1238,-;sd 7:0:0:0: [sda] Attached SCSI disk":                                               false,
		"3,1006,1239,-;reservation conflict error, dev sda1, sector 0":                                     false,
		"3,1007,1240,-;Reservation Conflict error, dev sdb, sector 0":                                      true,
		"4,1008,1241,-;nvme0n1: I/O Cmd(0x1) @ LBA 0, 8 blocks, Reservation Conflict (sct 0x0 / sc 0x83) ": true,
		"4,1009,1242,-;nvme1n1: I/O Cmd(0x1) @ LBA 0, 8 blocks, Reservation Conflict (sct 0x0 / sc 0x83) ": false,
	} {
		if got := conflictOn(line, names); got != want {
			t.Errorf("conflictOn(%q) = %v, want %v", line, got, want)
		}
	}
}

// The names of a multipath map: the map, its paths, and their SCSI
// addresses, as sysfs shows them.
func TestKernelNamesFollowTheStack(t *testing.T) {
	t.Parallel()

	sys := t.TempDir()

	for _, dir := range []string{"dm-3/slaves/sda", "dm-3/slaves/sdb", "sda", "sdb", "hosts/7:0:0:0", "hosts/7:0:0:1"} {
		err := os.MkdirAll(filepath.Join(sys, dir), 0o755)
		if err != nil {
			t.Fatal(err)
		}
	}

	for dev, addr := range map[string]string{"sda": "7:0:0:0", "sdb": "7:0:0:1"} {
		err := os.Symlink(filepath.Join(sys, "hosts", addr), filepath.Join(sys, dev, "device"))
		if err != nil {
			t.Fatal(err)
		}
	}

	got := kernelNames(sys, []string{"/dev/dm-3"})
	slices.Sort(got)

	want := []string{"7:0:0:0", "7:0:0:1", "dm-3", "sda", "sdb"}
	if !slices.Equal(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}

func TestTheWatcherWakesOnAConflict(t *testing.T) {
	t.Parallel()

	wake := make(chan struct{}, 1)
	log := "6,1,1,-;unrelated\n4,2,2,-;sd 7:0:0:0: reservation conflict\n"
	w := &ConflictWatcher{
		Open:  func() (io.ReadCloser, error) { return io.NopCloser(strings.NewReader(log)), nil },
		Names: func() []string { return []string{"7:0:0:0"} },
		Wake:  wake,
	}

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)

	go func() { done <- w.Run(ctx) }()

	select {
	case <-wake:
	case <-time.After(time.Second):
		t.Fatal("no wake on a reservation conflict")
	}

	cancel()

	err := <-done
	if err != nil {
		t.Fatal(err)
	}

	// m4 of review r3: a kernel log that cannot be opened is reported.
	var reason string

	unreadable := &ConflictWatcher{
		Open:      func() (io.ReadCloser, error) { return nil, os.ErrPermission },
		Names:     func() []string { return nil },
		Wake:      wake,
		Log:       logr.Discard(),
		Unwatched: func(r string) { reason = r },
	}

	_ = unreadable.Start(t.Context())

	if !strings.Contains(reason, "permission denied") {
		t.Fatalf("want the reason reported, got %q", reason)
	}
}
