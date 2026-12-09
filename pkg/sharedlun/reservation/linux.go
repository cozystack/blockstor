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
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"time"
	"unsafe"

	"golang.org/x/sys/unix"
)

// The reservation ioctls of include/uapi/linux/pr.h. The read ioctls
// exist only in kernels newer than 6.18; older ones answer ENOTTY.
const (
	iocPRRegister        = 0x401870C8 // _IOW('p', 200, struct pr_registration)
	iocPRReserve         = 0x401070C9 // _IOW('p', 201, struct pr_reservation)
	iocPRRelease         = 0x401070CA // _IOW('p', 202, struct pr_reservation)
	iocPRPreemptAbort    = 0x401870CC // _IOW('p', 204, struct pr_preempt)
	iocPRClear           = 0x401070CD // _IOW('p', 205, struct pr_clear)
	iocPRReadKeys        = 0xC01070CE // _IOWR('p', 206, struct pr_read_keys)
	iocPRReadReservation = 0x801070CF // _IOR('p', 207, struct pr_read_reservation)

	// sgIO is the SG_IO ioctl; sgDxferFromDev its read direction.
	sgIO           = 0x2285
	sgDxferFromDev = -3
	sgDxferToDev   = -2
	sgTimeoutMs    = 10000
	senseBufLen    = 32

	// readKeysMax bounds the kernel read of the keys.
	readKeysMax = 8190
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
type BlockOpener struct {
	// SysBlock is /sys/block when empty.
	SysBlock string
	// DevDir is /dev when empty: where the paths of a multipath map are.
	DevDir string
	// Etc is the host's /etc as the satellite sees it, HostEtc when
	// empty.
	Etc string
}

// Open implements Opener. The device is opened read-only: the
// reservation ioctls need no write access, and nothing here writes data.
// A device Route refuses is not opened. A multipath map is opened as its
// live paths (D52), unless multipathd on the host manages reservation
// keys itself.
func (o BlockOpener) Open(path string) (Device, error) {
	sysBlock := orDefault(o.SysBlock, "/sys/block")

	paths, err := Route(sysBlock, path)
	if err != nil {
		return nil, err
	}

	if paths == nil {
		dev, err := guardOpen(processPathGuard, singleKey(path), func() (*blockDevice, error) { return openBlock(path) })
		if err != nil {
			return nil, err
		}

		return guardSingle(dev, path, processPathGuard), nil
	}

	err = MultipathdKeys(orDefault(o.Etc, HostEtc))
	if err != nil {
		return nil, err
	}

	var live []Path

	for _, name := range paths {
		if !PathLive(sysBlock, name) {
			continue
		}

		dev, err := guardOpen(processPathGuard, name, func() (*blockDevice, error) {
			return openBlock(filepath.Join(orDefault(o.DevDir, "/dev"), name))
		})
		if err != nil {
			continue // a path that went away since sysfs was read, or whose open hangs
		}

		live = append(live, Path{Name: name, Device: dev})
	}

	mp, err := NewMultipath(live, MapCommandBound(sysBlock, paths), processPathGuard)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}

	return mp, nil
}

func orDefault(v, def string) string {
	if v == "" {
		return def
	}

	return v
}

func openBlock(path string) (*blockDevice, error) {
	f, err := os.OpenFile(path, os.O_RDONLY|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, fmt.Errorf("open %s: %w", path, err)
	}

	return &blockDevice{f: f}, nil
}

type blockDevice struct {
	f *os.File
	// reads is how this device reads keys and the reservation.
	reads readRoute
}

func (d *blockDevice) Close() error {
	return d.f.Close() //nolint:wrapcheck // closing a device node
}

func (d *blockDevice) Register(oldKey, newKey uint64) error {
	arg := registerArg(oldKey, newKey)

	return d.ioctl(iocPRRegister, unsafe.Pointer(&arg))
}

func (d *blockDevice) Replace(newKey uint64) error {
	arg := replaceArg(newKey)

	return d.ioctl(iocPRRegister, unsafe.Pointer(&arg))
}

func (d *blockDevice) Reserve(key uint64) error {
	arg := reserveArg(key)

	return d.ioctl(iocPRReserve, unsafe.Pointer(&arg))
}

func (d *blockDevice) Release(key uint64) error {
	arg := reserveArg(key)

	return d.ioctl(iocPRRelease, unsafe.Pointer(&arg))
}

func (d *blockDevice) PreemptAbort(key, victim uint64) error {
	arg := preemptArg(key, victim)

	return d.ioctl(iocPRPreemptAbort, unsafe.Pointer(&arg))
}

func (d *blockDevice) Clear(key uint64) error {
	arg := clearArg(key)

	return d.ioctl(iocPRClear, unsafe.Pointer(&arg))
}

// ReadKeys uses the kernel's read ioctl, and SG_IO where the kernel has
// none (readRoute).
func (d *blockDevice) ReadKeys() ([]uint64, error) {
	var keys []uint64

	err := d.reads.read(func() error {
		buf := make([]uint64, readKeysMax)
		arg := prReadKeys{NumKeys: readKeysMax, KeysPtr: uint64(uintptr(unsafe.Pointer(&buf[0])))}

		err := d.ioctl(iocPRReadKeys, unsafe.Pointer(&arg))

		runtime.KeepAlive(buf)

		keys = buf[:min(int(arg.NumKeys), readKeysMax)]

		return err
	}, func() error {
		var err error

		keys, err = d.scsi().ReadKeys()

		return err
	})
	if err != nil {
		return nil, err
	}

	return keys, nil
}

func (d *blockDevice) ReadReservation() (Reservation, error) {
	var res Reservation

	err := d.reads.read(func() error {
		var arg prReadReservation

		err := d.ioctl(iocPRReadReservation, unsafe.Pointer(&arg))
		if err == nil && arg.Type != 0 {
			res = Reservation{Held: true, Key: arg.Key, Type: scsiType(arg.Type)}
		}

		return err
	}, func() error {
		var err error

		res, err = d.scsi().ReadReservation()

		return err
	})
	if err != nil {
		return Reservation{}, err
	}

	return res, nil
}

// Capabilities exists only through SG_IO.
func (d *blockDevice) Capabilities() (Capabilities, error) {
	return d.scsi().Capabilities()
}

// RegisterNoRetry sends REGISTER as PERSISTENT RESERVE OUT through SG_IO,
// which the SCSI midlayer runs once, with PathRegisterTimeout (D52, M1 of
// review r7). The generic register ioctl is retried up to the disk's
// max_retries on a disrupted transport, each retry able to wait out a
// new recovery of the session.
func (d *blockDevice) RegisterNoRetry(oldKey, newKey uint64) error {
	return registerNoRetry(d.sgio, oldKey, newKey)
}

// ReplaceNoRetry is Replace through SG_IO, run once (RegisterNoRetry).
func (d *blockDevice) ReplaceNoRetry(newKey uint64) error {
	return replaceNoRetry(d.sgio, newKey)
}

// ioctl runs one reservation ioctl. A positive return is the pr_status
// of the command.
func (d *blockDevice) ioctl(req uintptr, arg unsafe.Pointer) error {
	status, _, errno := unix.Syscall(unix.SYS_IOCTL, d.f.Fd(), req, uintptr(arg))
	runtime.KeepAlive(d.f)

	return result(status, errno)
}

func (d *blockDevice) scsi() scsiReader {
	return scsiReader{run: func(cdb, buf []byte) (byte, []byte, int, error) {
		return d.sgio(cdb, buf, false, sgTimeoutMs*time.Millisecond)
	}}
}

// sgio runs one SCSI command through SG_IO. EINVAL and EOPNOTSUPP say the
// device cannot pass SCSI commands; the errnos and host statuses of a
// path or LU outage are transient (transientErrno, hostResult).
func (d *blockDevice) sgio(cdb, buf []byte, toDevice bool, timeout time.Duration) (byte, []byte, int, error) {
	direction := int32(sgDxferFromDev)
	if toDevice {
		direction = sgDxferToDev
	}

	sense := make([]byte, senseBufLen)
	hdr := sgIOHdr{
		InterfaceID:    'S',
		DxferDirection: direction,
		CmdLen:         uint8(len(cdb)), //nolint:gosec // a 10-byte CDB
		MxSbLen:        senseBufLen,
		DxferLen:       uint32(len(buf)), //nolint:gosec // bounded by prinAllocation
		Dxferp:         uintptr(unsafe.Pointer(&buf[0])),
		Cmdp:           uintptr(unsafe.Pointer(&cdb[0])),
		Sbp:            uintptr(unsafe.Pointer(&sense[0])),
		Timeout:        uint32(timeout.Milliseconds()), //nolint:gosec // seconds
	}

	_, _, errno := unix.Syscall(unix.SYS_IOCTL, d.f.Fd(), sgIO, uintptr(unsafe.Pointer(&hdr)))

	runtime.KeepAlive(buf)
	runtime.KeepAlive(cdb)
	runtime.KeepAlive(sense)
	runtime.KeepAlive(d.f)

	if errno != 0 {
		if errno == unix.EINVAL || errno == unix.EOPNOTSUPP {
			return 0, nil, 0, fmt.Errorf("%w: SG_IO: %w", ErrNotSupported, errno)
		}

		if transientErrno(errno) {
			return 0, nil, 0, fmt.Errorf("%w: SG_IO: %w", ErrTransient, errno)
		}

		return 0, nil, 0, fmt.Errorf("SG_IO: %w", errno)
	}

	err := hostResult(hdr.HostStatus, hdr.DriverStatus, hdr.Status)
	if err != nil {
		return 0, nil, 0, err
	}

	return hdr.Status, sense[:hdr.SbLenWr], int(hdr.Resid), nil
}

// processPathGuard guards the paths BlockOpener opens.
var processPathGuard = &PathGuard{} //nolint:gochecknoglobals // a command outlives its device: one guard per process

// The arguments of the kernel's read ioctls (include/uapi/linux/pr.h).
type (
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

// scsiType maps the kernel's enum pr_type (1 to 6) to the SCSI type
// code (1, 3, 5, 6, 7, 8).
func scsiType(kernel uint32) uint8 {
	codes := [...]uint8{0, 1, 3, 5, 6, TypeWriteExclusiveAllRegistrants, 8}
	if int(kernel) >= len(codes) {
		return 0
	}

	return codes[kernel]
}
