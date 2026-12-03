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
	"syscall"
	"testing"
)

// M8 of review r1: no command sets PR_FL_IGNORE_KEY, so the registration
// check (a register of the key over itself) is refused unless this
// initiator holds the key.
func TestNoCommandIgnoresTheKey(t *testing.T) {
	t.Parallel()

	if registerArg(1, 1).Flags&prFlagIgnoreKey != 0 || registerArg(0, 2).Flags != 0 ||
		reserveArg(1).Flags != 0 || preemptArg(1, 2).Flags != 0 || clearArg(1).Flags != 0 {
		t.Fatal("a reservation command sets a flag")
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
