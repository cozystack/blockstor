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

package vdpa

import (
	"os"
	"path/filepath"
	"strings"
	"syscall"

	"github.com/cockroachdb/errors"
)

// ErrNotADevice is returned when a path that must be a block device is
// something else.
var ErrNotADevice = errors.New("vdpa: not a block device")

// deletedSuffix is what the kernel appends to backing_file when the
// file was unlinked while the loop device kept it.
const deletedSuffix = " (deleted)"

// LoopsBackedBy counts the loop devices whose backing file is the block
// device device, a /dev path. The kubelet keeps a loop device on every
// block volume a pod has mapped, so that the volume stays open for the
// life of the pod (docs/shared-lun-qcow2.md 9); those openers are not a
// consumer of the device.
//
// A backing file is resolved under HostRoot, where the host's kubelet
// directory must be visible; one that cannot be read is an error, so
// that the caller does not mistake it for a consumer or for nothing.
func (b *Bus) LoopsBackedBy(device string) (int, error) {
	want, err := rdev(device)
	if err != nil {
		return 0, err
	}

	files, err := filepath.Glob(b.root("block", "loop*", "loop", "backing_file"))
	if err != nil {
		return 0, errors.WithStack(err)
	}

	count := 0

	for _, file := range files {
		raw, err := os.ReadFile(file)
		if errors.Is(err, os.ErrNotExist) {
			// The loop device was detached since the listing.
			continue
		}

		if err != nil {
			return 0, errors.Wrapf(err, "vdpa: read %s", file)
		}

		backing := strings.TrimSuffix(strings.TrimSpace(string(raw)), deletedSuffix)
		if backing == "" {
			continue
		}

		got, err := rdev(filepath.Join(b.hostRoot(), backing))
		if errors.Is(err, ErrNotADevice) {
			continue
		}

		if err != nil {
			return 0, err
		}

		if got == want {
			count++
		}
	}

	return count, nil
}

func (b *Bus) hostRoot() string {
	if b.HostRoot == "" {
		return "/"
	}

	return b.HostRoot
}

// rdev is the device number of the block device path.
func rdev(path string) (uint64, error) {
	info, err := os.Stat(path) //nolint:gosec // a backing file the kernel names, under HostRoot
	if err != nil {
		return 0, errors.Wrapf(err, "vdpa: stat %s", path)
	}

	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok || info.Mode()&os.ModeDevice == 0 || info.Mode()&os.ModeCharDevice != 0 {
		return 0, errors.Wrap(ErrNotADevice, path)
	}

	return uint64(st.Rdev), nil //nolint:gosec,unconvert,nolintlint // Rdev is uint64 on linux, int32 on darwin
}
