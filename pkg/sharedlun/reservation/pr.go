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

package reservation

import (
	"errors"
	"fmt"
	"slices"
	"sync/atomic"
	"syscall"
)

// The parts of the ioctl path that need no device: the argument of each
// command and the reading of its answer, kept apart so they are pinned
// on every platform (M8 of review r1).

const (
	// prWriteExclusiveAllRegs is the kernel's number of SCSI type 7.
	prWriteExclusiveAllRegs = 5

	// prStatusReservationConflict is PR_STS_RESERVATION_CONFLICT, which
	// the ioctls return as a positive value.
	prStatusReservationConflict = 0x18

	// The pr_status values of a command that did not reach a decision of
	// the target (include/uapi/linux/pr.h; sd_scsi_to_pr_err in
	// drivers/scsi/sd.c maps the host byte to them): PR_STS_IOERR, a
	// BUSY or TASK SET FULL status passed through, PR_STS_PATH_FAILED,
	// PR_STS_RETRY_PATH_FAILURE and PR_STS_PATH_FAST_FAILED.
	prStatusIOErr          = 0x02
	prStatusBusy           = 0x08
	prStatusTaskSetFull    = 0x28
	prStatusPathFailed     = 0x10000
	prStatusRetryPath      = 0xe0000
	prStatusPathFastFailed = 0xf0000

	// prFlagIgnoreKey is PR_FL_IGNORE_KEY. It is never set: a register
	// that ignored the old key would succeed for any initiator, so the
	// registration check would always pass.
	prFlagIgnoreKey = 1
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

// registerArg is the argument of a register. Flags stay zero: no
// PR_FL_IGNORE_KEY, so a register of a key over itself is refused unless
// this initiator holds the key.
func registerArg(oldKey, newKey uint64) prRegistration {
	return prRegistration{OldKey: oldKey, NewKey: newKey}
}

func reserveArg(key uint64) prReservation {
	return prReservation{Key: key, Type: prWriteExclusiveAllRegs}
}

func preemptArg(key, victim uint64) prPreempt {
	return prPreempt{OldKey: key, NewKey: victim, Type: prWriteExclusiveAllRegs}
}

func clearArg(key uint64) prClear {
	return prClear{Key: key}
}

// result reads the answer of a reservation ioctl: an errno saying the
// device cannot do it is ErrNotSupported, RESERVATION CONFLICT is
// ErrConflict, a path or I/O failure is ErrTransient (M3 of review r4),
// and any other positive pr_status is a failure. Only zero is GOOD.
func result(status uintptr, errno syscall.Errno) error {
	switch {
	case errno == syscall.EOPNOTSUPP:
		return fmt.Errorf("%w: %w", ErrNotSupported, errno)
	case errno == syscall.EINVAL:
		return fmt.Errorf("%w: %w", ErrRefused, errno)
	case errno == syscall.ENOTTY || errno == syscall.EAGAIN || errno == syscall.EBUSY ||
		errno == syscall.EIO || errno == syscall.ETIMEDOUT || errno == syscall.ENOLINK:
		return fmt.Errorf("%w: %w", ErrTransient, errno)
	case errno != 0:
		return errno
	case status == prStatusReservationConflict:
		return ErrConflict
	case slices.Contains([]uintptr{
		prStatusIOErr, prStatusBusy, prStatusTaskSetFull, prStatusPathFailed, prStatusRetryPath, prStatusPathFastFailed,
	}, status):
		return fmt.Errorf("%w: %w: the command failed on the path with status 0x%x", ErrTransient, errNotGood, status)
	case status != 0:
		return fmt.Errorf("%w: reservation command failed with status 0x%x", errNotGood, status)
	default:
		return nil
	}
}

// How a device reads keys and the reservation (readRoute).
const (
	readUntried int32 = iota
	readByIoctl
	readBySGIO
)

// readRoute is how one device reads keys and the reservation: through the
// kernel's read ioctls (6.19) or through SG_IO PERSISTENT RESERVE IN. The
// first read decides, and the device keeps the answer: a kernel without
// the read ioctls, or a driver without the read operations, answers the
// first one with an errno (noReadIoctl), and every read goes through
// SG_IO from then on. Once an ioctl read worked, the same errno is a real
// refusal and is returned.
type readRoute struct {
	via atomic.Int32
}

// read runs a read through the route the device was found to take.
func (r *readRoute) read(byIoctl, bySGIO func() error) error {
	if r.via.Load() == readBySGIO {
		return bySGIO()
	}

	err := byIoctl()

	switch {
	case err == nil:
		r.via.Store(readByIoctl)
	case r.via.Load() == readUntried && noReadIoctl(err):
		r.via.Store(readBySGIO)

		return bySGIO()
	}

	return err
}

// noReadIoctl: the kernel has no read ioctl or the driver no read
// operation (B6 of the stand). Before 6.19 a kernel answers ENOTTY where
// the block layer itself does not know the command, but an sd device
// passes it to scsi_ioctl, which answers an unknown command EINVAL; a
// driver without the operation answers EOPNOTSUPP (ErrNotSupported).
func noReadIoctl(err error) bool {
	return errors.Is(err, syscall.ENOTTY) || errors.Is(err, syscall.EINVAL) || errors.Is(err, ErrNotSupported)
}

// errNotGood: the target answered a status other than GOOD and
// RESERVATION CONFLICT.
var errNotGood = errors.New("not GOOD")

// scsiType maps the kernel's enum pr_type (1 to 6) to the SCSI type
// code (1, 3, 5, 6, 7, 8).
func scsiType(kernel uint32) uint8 {
	codes := [...]uint8{0, 1, 3, 5, 6, TypeWriteExclusiveAllRegistrants, 8}
	if int(kernel) >= len(codes) {
		return 0
	}

	return codes[kernel]
}
