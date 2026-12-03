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
	"bufio"
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/go-logr/logr"
)

// conflictText is what the kernel logs when a target refuses a command
// with RESERVATION CONFLICT: "sd 7:0:0:0: reservation conflict" from the
// SCSI disk driver, and "reservation conflict error, dev sdb, ..." from
// the block layer.
const conflictText = "reservation conflict" // matched without case: NVMe logs "Reservation Conflict"

// ConflictWatcher wakes the runner as soon as the kernel logs a
// reservation conflict on a device of a shared space (B1 of review r2),
// so a lost registration is checked at once and not at the next period.
// A wake only runs the check early; a false one costs a check.
type ConflictWatcher struct {
	// Open opens the kernel log at its end; OpenKmsg in production.
	Open func() (io.ReadCloser, error)
	// Names are the kernel's names of the shared spaces' devices.
	Names func() []string
	// Wake is signalled without blocking.
	Wake chan<- struct{}
	// Log tells when the kernel log cannot be read.
	Log logr.Logger
	// Unwatched is told why the kernel log cannot be read; nil tells
	// nobody.
	Unwatched func(reason string)
}

// NeedLeaderElection implements manager.LeaderElectionRunnable: every
// satellite watches its own kernel log.
func (*ConflictWatcher) NeedLeaderElection() bool { return false }

// Start implements manager.Runnable. A kernel log that cannot be read
// leaves the period as the bound and stops nothing else.
func (w *ConflictWatcher) Start(ctx context.Context) error {
	err := w.Run(ctx)
	if err != nil {
		w.Log.Info("reservation conflicts are not watched; the registration check runs on its period", "err", err)

		if w.Unwatched != nil {
			w.Unwatched(err.Error())
		}
	}

	return nil
}

// Run reads the kernel log until ctx ends, opening it again at its end
// when a read fails (records overwritten before they were read). A log
// that cannot be opened leaves the periodic check alone.
func (w *ConflictWatcher) Run(ctx context.Context) error {
	for ctx.Err() == nil {
		log, err := w.Open()
		if err != nil {
			return fmt.Errorf("open the kernel log: %w", err)
		}

		stop := context.AfterFunc(ctx, func() { _ = log.Close() })

		w.scan(log)
		stop()

		_ = log.Close()

		select {
		case <-ctx.Done():
		case <-time.After(time.Second):
		}
	}

	return nil
}

func (w *ConflictWatcher) scan(log io.Reader) {
	lines := bufio.NewScanner(log)
	for lines.Scan() {
		if conflictOn(lines.Text(), w.Names()) {
			select {
			case w.Wake <- struct{}{}:
			default:
			}
		}
	}
}

// conflictOn reports a reservation conflict logged for one of names.
func conflictOn(line string, names []string) bool {
	line = strings.ToLower(line)
	if !strings.Contains(line, conflictText) {
		return false
	}

	return slices.ContainsFunc(names, func(name string) bool {
		name = strings.ToLower(name)
		// ";name:" is a record that starts with the device, as the NVMe
		// driver's nvme_log_error prints it (m4 of review r4).
		for _, form := range []string{";" + name + ":", " " + name + ":", " dev " + name + ",", " " + name + " "} {
			if strings.Contains(line, form) {
				return true
			}
		}

		return false
	})
}

// kernelNames are the names the kernel logs a device under: its own,
// those of the devices it is stacked on (the paths of a multipath map),
// and the SCSI address of each SCSI disk among them.
func kernelNames(sysBlock string, devs []string) []string {
	var names []string

	var add func(name string)

	add = func(name string) {
		if slices.Contains(names, name) {
			return
		}

		names = append(names, name)

		target, err := filepath.EvalSymlinks(filepath.Join(sysBlock, name, "device"))
		if err == nil && strings.Count(filepath.Base(target), ":") == 3 {
			names = append(names, filepath.Base(target))
		}

		slaves, _ := os.ReadDir(filepath.Join(sysBlock, name, "slaves"))
		for _, s := range slaves {
			add(s.Name())
		}
	}

	for _, dev := range devs {
		target, err := filepath.EvalSymlinks(dev)
		if err != nil {
			target = dev
		}

		add(filepath.Base(target))
	}

	return names
}
