// SPDX-License-Identifier: Apache-2.0

// Package holders finds the processes that hold a block device open and
// the file locks they hold on it (docs/shared-lun-qcow2.md 9.2, QN8).
//
// QEMU's file-posix driver locks one byte per block permission of an
// image it has open: byte 100 + bit for a permission it holds, byte
// 200 + bit for one it refuses to share (block/file-posix.c,
// RAW_LOCK_PERM_BASE and RAW_LOCK_SHARED_BASE; BLK_PERM_WRITE is bit 1).
// A QEMU that runs the guest on the image holds byte 101; an incoming
// migration target holds no lock until the switchover, and a source
// drops its locks once it has flushed and stopped writing (X9, F5). The
// locks are OFD locks on the inode of the device node the process
// opened, which may live in a pod's /dev, so they are found through
// /proc/<pid>/fdinfo rather than /proc/locks.
package holders

import (
	"bufio"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"

	"github.com/pkg/errors"
)

// QEMUWriteByte is the byte QEMU locks while it holds the write
// permission on an image: RAW_LOCK_PERM_BASE (100) + the bit of
// BLK_PERM_WRITE (1).
const QEMUWriteByte = 101

// eof is the end of a lock that runs to the end of the file.
const eof = -1

// Lock is one lock a file descriptor holds.
type Lock struct {
	// Class is OFDLCK, POSIX or FLOCK.
	Class string
	// Type is READ or WRITE.
	Type string
	// Start and End are the locked bytes, both included; End is -1 for
	// a lock to the end of the file.
	Start, End int64
}

// Covers reports whether the lock holds byte off.
func (l Lock) Covers(off int64) bool {
	return l.Start <= off && (l.End == eof || off <= l.End)
}

// FD is one open file descriptor of a process on the device.
type FD struct {
	PID   int
	FD    int
	Comm  string
	Locks []Lock
}

// WriteLocked reports whether the descriptor holds QEMU's write
// permission lock.
func (f *FD) WriteLocked() bool {
	for _, l := range f.Locks {
		if l.Class != "FLOCK" && l.Covers(QEMUWriteByte) {
			return true
		}
	}

	return false
}

// Proc reads a procfs mounted at Root, "/proc" when empty. It has to be
// the host's: a pod sees the processes of other pods only with hostPID.
type Proc struct {
	Root string
}

// Rdev is the device number of the block device at path.
func Rdev(path string) (uint64, error) {
	info, err := os.Stat(path)
	if err != nil {
		return 0, errors.WithStack(err)
	}

	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok || info.Mode()&os.ModeDevice == 0 {
		return 0, errors.Errorf("holders: %s is not a device", path)
	}

	return rdevOf(st), nil
}

// Scan walks every process and returns, by device number, the
// descriptors open on the devices of rdevs.
func (p Proc) Scan(rdevs map[uint64]bool) (map[uint64][]FD, error) {
	entries, err := os.ReadDir(p.root())
	if err != nil {
		return nil, errors.WithStack(err)
	}

	out := map[uint64][]FD{}

	for _, entry := range entries {
		pid, err := strconv.Atoi(entry.Name())
		if err != nil {
			continue
		}

		p.scanProcess(pid, rdevs, out)
	}

	return out, nil
}

// Refresh reads the locks of known descriptors again and leaves out
// those that are closed or now point elsewhere. It is the cheap poll
// between two Scans: the locks of a migration change on descriptors
// opened long before.
func (p Proc) Refresh(rdev uint64, known []FD) []FD {
	out := make([]FD, 0, len(known))

	for _, held := range known {
		got, ok := deviceOf(filepath.Join(p.root(), strconv.Itoa(held.PID), "fd", strconv.Itoa(held.FD)))
		if !ok || got != rdev {
			continue
		}

		locks, err := p.locks(held.PID, held.FD)
		if err != nil {
			continue
		}

		held.Locks = locks
		out = append(out, held)
	}

	return out
}

func (p Proc) root() string {
	if p.Root == "" {
		return "/proc"
	}

	return p.Root
}

func (p Proc) scanProcess(pid int, rdevs map[uint64]bool, out map[uint64][]FD) {
	dir := filepath.Join(p.root(), strconv.Itoa(pid), "fd")

	fds, err := os.ReadDir(dir)
	if err != nil {
		return
	}

	var comm string

	for _, entry := range fds {
		num, err := strconv.Atoi(entry.Name())
		if err != nil {
			continue
		}

		rdev, ok := deviceOf(filepath.Join(dir, entry.Name()))
		if !ok || !rdevs[rdev] {
			continue
		}

		if comm == "" {
			comm = p.comm(pid)
		}

		locks, _ := p.locks(pid, num)
		out[rdev] = append(out[rdev], FD{PID: pid, FD: num, Comm: comm, Locks: locks})
	}
}

func deviceOf(link string) (uint64, bool) {
	info, err := os.Stat(link)
	if err != nil || info.Mode()&os.ModeDevice == 0 || info.Mode()&os.ModeCharDevice != 0 {
		return 0, false
	}

	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return 0, false
	}

	return rdevOf(st), true
}

func (p Proc) comm(pid int) string {
	raw, err := os.ReadFile(filepath.Join(p.root(), strconv.Itoa(pid), "comm"))
	if err != nil {
		return ""
	}

	return strings.TrimSpace(string(raw))
}

func (p Proc) locks(pid, fd int) ([]Lock, error) {
	file, err := os.Open(filepath.Join(p.root(), strconv.Itoa(pid), "fdinfo", strconv.Itoa(fd)))
	if err != nil {
		return nil, errors.WithStack(err)
	}

	defer func() { _ = file.Close() }()

	var out []Lock

	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		if lock, ok := ParseLock(scanner.Text()); ok {
			out = append(out, lock)
		}
	}

	return out, errors.WithStack(scanner.Err())
}

// ParseLock reads one "lock:" line of fdinfo, as the kernel writes it
// (fs/locks.c, lock_get_status):
//
//	lock:	1: OFDLCK  ADVISORY  READ  -1 00:05:1234 100 101
//
// A line for a waiter ("->") is not a held lock.
func ParseLock(line string) (Lock, bool) {
	fields := strings.Fields(line)

	const want = 9 // lock: N: CLASS MODE TYPE PID DEV:INO START END
	if len(fields) != want || fields[0] != "lock:" {
		return Lock{}, false
	}

	start, err := strconv.ParseInt(fields[7], 10, 64)
	if err != nil {
		return Lock{}, false
	}

	end := int64(eof)
	if fields[8] != "EOF" {
		end, err = strconv.ParseInt(fields[8], 10, 64)
		if err != nil {
			return Lock{}, false
		}
	}

	return Lock{Class: fields[2], Type: fields[4], Start: start, End: end}, true
}
