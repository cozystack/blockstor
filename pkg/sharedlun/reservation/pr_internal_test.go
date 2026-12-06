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
	"syscall"
	"testing"
)

// M8 of review r1: only Replace sets PR_FL_IGNORE_KEY, so the
// registration check (a register of the key over itself) is refused
// unless this initiator holds the key.
func TestNoCommandIgnoresTheKey(t *testing.T) {
	t.Parallel()

	if registerArg(1, 1).Flags&prFlagIgnoreKey != 0 || registerArg(0, 2).Flags != 0 ||
		reserveArg(1).Flags != 0 || preemptArg(1, 2).Flags != 0 || clearArg(1).Flags != 0 {
		t.Fatal("a reservation command sets a flag")
	}

	if a := replaceArg(2); a.Flags != prFlagIgnoreKey || a.OldKey != 0 || a.NewKey != 2 || prFlagIgnoreKey != 1 {
		t.Fatalf("replace argument %+v", a)
	}

	if a := preemptArg(1, 2); a.OldKey != 1 || a.NewKey != 2 || a.Type != prWriteExclusiveAllRegs {
		t.Fatalf("preempt argument %+v", a)
	}
}

// M2, M8 of review r1: only zero is GOOD; RESERVATION CONFLICT is its own
// answer, and every other positive pr_status is a failure.
func TestOnlyZeroIsGood(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		status uintptr
		errno  syscall.Errno
		want   error
	}{
		{0, 0, nil},
		{prStatusReservationConflict, 0, ErrConflict},
		{0x02, 0, ErrTransient},           // PR_STS_IOERR
		{0x08, 0, ErrTransient},           // BUSY
		{0x28, 0, ErrTransient},           // TASK SET FULL
		{0x10000, 0, ErrTransient},        // PR_STS_PATH_FAILED
		{0xe0000, 0, ErrTransient},        // PR_STS_RETRY_PATH_FAILURE
		{0xf0000, 0, ErrTransient},        // PR_STS_PATH_FAST_FAILED
		{0x02, 0, errNotGood},             // still not GOOD
		{0x40, 0, errNotGood},             // TASK ABORTED
		{0, syscall.ENOTTY, ErrTransient}, // dm without a usable table
		{0, syscall.EAGAIN, ErrTransient}, // dm suspended
		{0, syscall.EIO, ErrTransient},
		{0, syscall.ENXIO, ErrTransient},  // sd device transport-offline (stand S2)
		{0, syscall.ENODEV, ErrTransient}, // sd device set offline
		{0, syscall.EINVAL, ErrRefused},
		{0, syscall.EOPNOTSUPP, ErrNotSupported},
		{0, syscall.EPERM, syscall.EPERM},
	} {
		got := result(tc.status, tc.errno)
		if tc.status == 0x40 && errors.Is(got, ErrTransient) {
			t.Errorf("result(0x40) = %v must not be transient", got)
		}

		if (tc.want == nil) != (got == nil) || (tc.want != nil && !errors.Is(got, tc.want)) {
			t.Errorf("result(0x%x, %v) = %v, want %v", tc.status, tc.errno, got, tc.want)
		}
	}
}

// Stand S2: a LU outage answers SG_IO with a host status of the path or
// the transport (DID_TRANSPORT_DISRUPTED while the iSCSI session
// recovers), and the open or the ioctl with ENXIO once the device went
// transport-offline. Each is transient, as EIO is, so the probe of a
// space is retried and never turns it Unsupported; a host status that
// is not about the path, or a driver status without a SCSI status, is
// still a failure.
func TestAnOutageOfTheLUIsTransient(t *testing.T) {
	t.Parallel()

	const (
		good = iota
		transient
		failure
	)

	for _, tc := range []struct {
		host, driver uint16
		status       byte
		want         int
	}{
		{0, 0, 0, good},
		{0, 0x08, 0x02, good},   // DRIVER_SENSE with CHECK CONDITION: the SCSI status speaks
		{0x0e, 0, 0, transient}, // DID_TRANSPORT_DISRUPTED
		{0x0f, 0, 0, transient}, // DID_TRANSPORT_FAILFAST
		{0x01, 0, 0, transient}, // DID_NO_CONNECT
		{0x02, 0, 0, transient}, // DID_BUS_BUSY
		{0x03, 0, 0, transient}, // DID_TIME_OUT
		{0x05, 0, 0, transient}, // DID_ABORT
		{0x08, 0, 0, transient}, // DID_RESET
		{0x0b, 0, 0, transient}, // DID_SOFT_ERROR
		{0x0c, 0, 0, transient}, // DID_IMM_RETRY
		{0x0d, 0, 0, transient}, // DID_REQUEUE
		{0x14, 0, 0, transient}, // DID_TRANSPORT_MARGINAL
		{0x04, 0, 0, failure},   // DID_BAD_TARGET
		{0x07, 0, 0, failure},   // DID_ERROR
		{0, 0x06, 0, failure},   // a driver status alone
	} {
		err := hostResult(tc.host, tc.driver, tc.status)

		got := good

		switch {
		case errors.Is(err, ErrTransient):
			got = transient
		case err != nil:
			got = failure
		}

		if got != tc.want {
			t.Errorf("hostResult(0x%x, 0x%x, 0x%x) = %v, want class %d", tc.host, tc.driver, tc.status, err, tc.want)
		}
	}
}

// B6 of the stand: the read ioctls' answers, as result maps them, that
// mean the device reads through SG_IO instead, and those that are a
// failure of the read.
func TestTheReadsFallBackToSGIO(t *testing.T) {
	t.Parallel()

	sgioErr := fmt.Errorf("%w: SG_IO: %w", ErrNotSupported, syscall.EINVAL)

	for _, tc := range []struct {
		name  string
		errno syscall.Errno
		sgio  bool
	}{
		{"before 6.19, block layer", syscall.ENOTTY, true},
		{"before 6.19, sd through scsi_ioctl", syscall.EINVAL, true},
		{"driver without the operation", syscall.EOPNOTSUPP, true},
		{"path failure", syscall.EIO, false},
		{"busy", syscall.EBUSY, false},
		{"no permission", syscall.EPERM, false},
	} {
		var route readRoute

		ioctls, sgios := 0, 0
		byIoctl := func() error { ioctls++; return result(0, tc.errno) }
		bySGIO := func() error { sgios++; return nil }

		err := route.read(byIoctl, bySGIO)
		if tc.sgio != (err == nil && sgios == 1) {
			t.Errorf("%s: SG_IO tried %d times, err %v; want fallback %v", tc.name, sgios, err, tc.sgio)
		}

		if !tc.sgio {
			continue
		}

		// The device keeps the answer: the next reads skip the ioctl.
		_ = route.read(byIoctl, bySGIO)
		if ioctls != 1 || sgios != 2 {
			t.Errorf("%s: ioctl %d, SG_IO %d times; want the route kept", tc.name, ioctls, sgios)
		}

		// SG_IO's own EINVAL is the read's failure, not another fallback.
		err = route.read(byIoctl, func() error { return sgioErr })
		if !errors.Is(err, syscall.EINVAL) || ioctls != 1 {
			t.Errorf("%s: SG_IO's EINVAL must be returned, got %v", tc.name, err)
		}
	}

	// Once an ioctl read worked, EINVAL is a refusal of the target.
	var route readRoute

	calls := 0
	_ = route.read(func() error { return nil }, func() error { calls++; return nil })

	err := route.read(func() error { return result(0, syscall.EINVAL) }, func() error { calls++; return nil })
	if !errors.Is(err, ErrRefused) || calls != 0 {
		t.Errorf("an ioctl that worked must not fall back: %v, SG_IO %d", err, calls)
	}
}
