// SPDX-License-Identifier: Apache-2.0

//go:build linux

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

	"github.com/cockroachdb/errors"
	"golang.org/x/sys/unix"
)

// FlushBuffers drops the host page cache of the block device path
// (BLKFLSBUF), so that a reader without O_DIRECT does not get blocks
// from before another node wrote the image (docs/shared-lun-qcow2.md
// 9.2, step 5).
func FlushBuffers(path string) error {
	file, err := os.Open(path)
	if err != nil {
		return errors.Wrapf(err, "vdpa: open %s", path)
	}

	defer func() { _ = file.Close() }()

	err = unix.IoctlSetInt(int(file.Fd()), unix.BLKFLSBUF, 0) //nolint:gosec // an fd fits an int
	if err != nil {
		return errors.Wrapf(err, "vdpa: flush the buffers of %s", path)
	}

	return nil
}
