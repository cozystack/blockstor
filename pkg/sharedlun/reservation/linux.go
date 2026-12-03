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

package reservation

import (
	"errors"
	"fmt"
	"os"
	"runtime"
	"unsafe"

	"golang.org/x/sys/unix"
)

// The reservation ioctls of include/uapi/linux/pr.h. The read ioctls
// exist only in kernels newer than 6.18; older ones answer ENOTTY.
const (
	iocPRRegister        = 0x401870C8 // _IOW('p', 200, struct pr_registration)
	iocPRReserve         = 0x401070C9 // _IOW('p', 201, struct pr_reservation)
	iocPRPreemptAbort    = 0x401870CC // _IOW('p', 204, struct pr_preempt)
	iocPRClear           = 0x401070CD // _IOW('p', 205, struct pr_clear)
	iocPRReadKeys        = 0xC01070CE // _IOWR('p', 206, struct pr_read_keys)
	iocPRReadReservation = 0x801070CF // _IOR('p', 207, struct pr_read_reservation)

	// prWriteExclusiveAllRegs is the kernel's number of SCSI type 7.
	prWriteExclusiveAllRegs = 5

	// prStatusReservationConflict is PR_STS_RESERVATION_CONFLICT, which
	// the ioctls return as a positive value.
	prStatusReservationConflict = 0x18

	// sgIO is the SG_IO ioctl; sgDxferFromDev its read direction.
	sgIO           = 0x2285
	sgDxferFromDev = -3
	sgTimeoutMs    = 10000
	senseBufLen    = 32

	// readKeysMax bounds the kernel read of the keys.
	readKeysMax = 8190
)

// struct pr_registration, pr_reservation, pr_preempt, pr_clear,
// pr_read_keys and pr_read_reservation.
type (
	prRegistration struct {
		OldKey uint64
		NewKey uint64
		Flags  uint32
		_      uint32
	}
	prReservation struct {
		Key   uint64
		Type  uint32
		Flags uint32
	}
	prPreempt struct {
		OldKey uint64
		NewKey uint64
		Type   uint32
		Flags  uint32
	}
	prClear struct {
		Key   uint64
		Flags uint32
		_     uint32
	}
	prReadKeys struct {
		Generation uint32
		NumKeys    uint32
		KeysPtr    uint64
	}
	prReadReservation struct {
		Key        uint64
		Generation uint32
		Type       uint32
	}
)

// sgIOHdr is struct sg_io_hdr of <scsi/sg.h> on a 64-bit kernel; Go's
// alignment gives it the C layout.
type sgIOHdr struct {
	InterfaceID    int32
	DxferDirection int32
	CmdLen         uint8
	MxSbLen        uint8
	IovecCount     uint16
	DxferLen       uint32
	Dxferp         uintptr
	Cmdp           uintptr
	Sbp            uintptr
	Timeout        uint32
	Flags          uint32
	PackID         int32
	UsrPtr         uintptr
	Status         uint8
	MaskedStatus   uint8
	MsgStatus      uint8
	SbLenWr        uint8
	HostStatus     uint16
	DriverStatus   uint16
	Resid          int32
	Duration       uint32
	Info           uint32
}

// BlockOpener opens block device nodes.
type BlockOpener struct{}

// Open implements Opener. The device is opened read-only: the
// reservation ioctls need no write access, and nothing here writes data.
func (BlockOpener) Open(path string) (Device, error) {
	f, err := os.OpenFile(path, os.O_RDONLY|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, fmt.Errorf("open %s: %w", path, err)
	}

	return &blockDevice{f: f}, nil
}

type blockDevice struct {
	f *os.File
}

func (d *blockDevice) Close() error {
	return d.f.Close() //nolint:wrapcheck // closing a device node
}

func (d *blockDevice) Register(oldKey, newKey uint64) error {
	arg := prRegistration{OldKey: oldKey, NewKey: newKey}

	return d.ioctl(iocPRRegister, unsafe.Pointer(&arg))
}

func (d *blockDevice) Reserve(key uint64) error {
	arg := prReservation{Key: key, Type: prWriteExclusiveAllRegs}

	return d.ioctl(iocPRReserve, unsafe.Pointer(&arg))
}

func (d *blockDevice) PreemptAbort(key, victim uint64) error {
	arg := prPreempt{OldKey: key, NewKey: victim, Type: prWriteExclusiveAllRegs}

	return d.ioctl(iocPRPreemptAbort, unsafe.Pointer(&arg))
}

func (d *blockDevice) Clear(key uint64) error {
	arg := prClear{Key: key}

	return d.ioctl(iocPRClear, unsafe.Pointer(&arg))
}

// ReadKeys uses the kernel's read ioctl, and SG_IO where the kernel has
// none.
func (d *blockDevice) ReadKeys() ([]uint64, error) {
	keys := make([]uint64, readKeysMax)
	arg := prReadKeys{NumKeys: readKeysMax, KeysPtr: uint64(uintptr(unsafe.Pointer(&keys[0])))}

	err := d.ioctl(iocPRReadKeys, unsafe.Pointer(&arg))

	runtime.KeepAlive(keys)

	if errors.Is(err, ErrNotSupported) {
		return d.scsi().ReadKeys()
	}

	if err != nil {
		return nil, err
	}

	return keys[:min(int(arg.NumKeys), readKeysMax)], nil
}

func (d *blockDevice) ReadReservation() (Reservation, error) {
	var arg prReadReservation

	err := d.ioctl(iocPRReadReservation, unsafe.Pointer(&arg))
	if errors.Is(err, ErrNotSupported) {
		return d.scsi().ReadReservation()
	}

	if err != nil {
		return Reservation{}, err
	}

	if arg.Type == 0 {
		return Reservation{}, nil
	}

	return Reservation{Held: true, Key: arg.Key, Type: scsiType(arg.Type)}, nil
}

// Capabilities exists only through SG_IO.
func (d *blockDevice) Capabilities() (Capabilities, error) {
	return d.scsi().Capabilities()
}

// ioctl runs one reservation ioctl. A positive return is the pr_status
// of the command.
func (d *blockDevice) ioctl(req uintptr, arg unsafe.Pointer) error {
	status, _, errno := unix.Syscall(unix.SYS_IOCTL, d.f.Fd(), req, uintptr(arg))
	runtime.KeepAlive(d.f)

	switch {
	case errno == unix.ENOTTY || errno == unix.EOPNOTSUPP || errno == unix.EINVAL:
		return fmt.Errorf("%w: %w", ErrNotSupported, errno)
	case errno != 0:
		return errno
	case status == prStatusReservationConflict:
		return ErrConflict
	case status != 0:
		return fmt.Errorf("reservation command failed with status 0x%x", status) //nolint:err113 // a device answer
	default:
		return nil
	}
}

func (d *blockDevice) scsi() scsiReader {
	return scsiReader{run: d.sgio}
}

// sgio runs a PERSISTENT RESERVE IN through SG_IO. A device that is not
// SCSI (an NVMe namespace) answers ENOTTY or EINVAL: not supported.
func (d *blockDevice) sgio(cdb, buf []byte) (byte, []byte, int, error) {
	sense := make([]byte, senseBufLen)
	hdr := sgIOHdr{
		InterfaceID:    'S',
		DxferDirection: sgDxferFromDev,
		CmdLen:         uint8(len(cdb)), //nolint:gosec // a 10-byte CDB
		MxSbLen:        senseBufLen,
		DxferLen:       uint32(len(buf)), //nolint:gosec // bounded by prinAllocation
		Dxferp:         uintptr(unsafe.Pointer(&buf[0])),
		Cmdp:           uintptr(unsafe.Pointer(&cdb[0])),
		Sbp:            uintptr(unsafe.Pointer(&sense[0])),
		Timeout:        sgTimeoutMs,
	}

	_, _, errno := unix.Syscall(unix.SYS_IOCTL, d.f.Fd(), sgIO, uintptr(unsafe.Pointer(&hdr)))

	runtime.KeepAlive(buf)
	runtime.KeepAlive(cdb)
	runtime.KeepAlive(sense)
	runtime.KeepAlive(d.f)

	if errno != 0 {
		if errno == unix.ENOTTY || errno == unix.EINVAL || errno == unix.EOPNOTSUPP {
			return 0, nil, 0, fmt.Errorf("%w: SG_IO: %w", ErrNotSupported, errno)
		}

		return 0, nil, 0, fmt.Errorf("SG_IO: %w", errno)
	}

	if hdr.HostStatus != 0 || (hdr.DriverStatus != 0 && hdr.Status == 0) {
		return 0, nil, 0, fmt.Errorf("SG_IO: host status 0x%x, driver status 0x%x", //nolint:err113 // a device answer
			hdr.HostStatus, hdr.DriverStatus)
	}

	return hdr.Status, sense[:hdr.SbLenWr], int(hdr.Resid), nil
}

// scsiType maps the kernel's enum pr_type (1 to 6) to the SCSI type
// code (1, 3, 5, 6, 7, 8).
func scsiType(kernel uint32) uint8 {
	codes := [...]uint8{0, 1, 3, 5, 6, TypeWriteExclusiveAllRegistrants, 8}
	if int(kernel) >= len(codes) {
		return 0
	}

	return codes[kernel]
}
