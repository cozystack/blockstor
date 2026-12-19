// SPDX-License-Identifier: Apache-2.0

//go:build linux

package holders

import (
	"os"
	"path/filepath"
	"testing"

	"golang.org/x/sys/unix"
)

// The kernel's own fdinfo of a descriptor that holds OFD locks as QEMU's
// file-posix driver takes them: one-byte shared locks on 100, 101 and
// 201. Pins ParseLock and the fdinfo reading against the real format.
func TestRealOFDLocks(t *testing.T) {
	t.Parallel()

	file, err := os.Create(filepath.Join(t.TempDir(), "image"))
	if err != nil {
		t.Fatal(err)
	}

	defer func() { _ = file.Close() }()

	for _, off := range []int64{100, 101, 201} {
		lock := unix.Flock_t{Type: unix.F_RDLCK, Whence: 0, Start: off, Len: 1}

		err := unix.FcntlFlock(file.Fd(), unix.F_OFD_SETLK, &lock)
		if err != nil {
			t.Skipf("OFD locks: %v", err)
		}
	}

	locks, err := Proc{}.locks(os.Getpid(), int(file.Fd()))
	if err != nil {
		t.Fatal(err)
	}

	held := FD{Locks: locks}
	if !held.WriteLocked() || !held.Locked() {
		t.Fatalf("locks %+v", locks)
	}

	for _, l := range locks {
		if l.Class != "OFDLCK" || l.Type != "READ" {
			t.Fatalf("lock %+v", l)
		}
	}

	// QEMU's inactivation drops them.
	unlock := unix.Flock_t{Type: unix.F_UNLCK, Whence: 0, Start: 0, Len: 0}

	err = unix.FcntlFlock(file.Fd(), unix.F_OFD_SETLK, &unlock)
	if err != nil {
		t.Fatal(err)
	}

	locks, err = Proc{}.locks(os.Getpid(), int(file.Fd()))
	if err != nil || len(locks) != 0 {
		t.Fatalf("after the unlock: %+v %v", locks, err)
	}
}
