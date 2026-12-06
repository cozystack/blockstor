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
	"unsafe"

	"github.com/cockroachdb/errors"
	"golang.org/x/sys/unix"
)

// ioctlDestroyDev is VDUSE_DESTROY_DEV, _IOW(VDUSE_BASE 0x81, 0x03,
// char[VDUSE_NAME_MAX]) from include/uapi/linux/vduse.h.
const ioctlDestroyDev = 0x41008103

// nameMax is VDUSE_NAME_MAX, the size of the ioctl's argument.
const nameMax = MaxNameLen + 1

// Destroy removes the VDUSE device name from the kernel through
// /dev/vduse/control. The kernel refuses (EBUSY) while a daemon has the
// device open or while it is on the vDPA bus; a storage daemon destroys
// its own device when its export is deleted, so this is for devices
// whose daemon died and will not come back.
func (b *Bus) Destroy(name string) error {
	err := checkName(name)
	if err != nil {
		return err
	}

	ctl, err := os.OpenFile(b.dev("vduse", vduseControl), os.O_RDWR, 0)
	if err != nil {
		return errors.Wrap(err, "vdpa: open vduse control")
	}

	defer func() { _ = ctl.Close() }()

	var arg [nameMax]byte

	copy(arg[:], name)

	_, _, errno := unix.Syscall(unix.SYS_IOCTL, ctl.Fd(), ioctlDestroyDev, uintptr(unsafe.Pointer(&arg[0])))
	if errno != 0 {
		return errors.Wrapf(errno, "vdpa: destroy vduse device %s", name)
	}

	return nil
}
