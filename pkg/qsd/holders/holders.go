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
	"io/fs"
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
	// Class is the kernel's: OFDLCK, POSIX, FLOCK, ACCESS, LEASE, DELEG...
	Class string
	// Type is READ or WRITE.
	Type string
	// Start and End are the locked bytes, both included; End is -1 for
	// a lock to the end of the file.
	Start, End int64
}

// QEMU reports whether the lock is of a class QEMU's file-posix driver
// takes: OFD locks, or POSIX locks where OFD locks are not available.
// Any other class (flock, leases, delegations) is not QEMU's.
func (l Lock) QEMU() bool {
	return l.Class == "OFDLCK" || l.Class == "POSIX"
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
	// Unreadable: the descriptor's fdinfo could not be read, so its
	// locks are unknown, not absent.
	Unreadable bool
}

// WriteLocked reports whether the descriptor holds QEMU's write
// permission lock.
func (f *FD) WriteLocked() bool {
	for _, l := range f.Locks {
		if l.QEMU() && l.Covers(QEMUWriteByte) {
			return true
		}
	}

	return false
}

// Locked reports whether the descriptor holds any lock of QEMU's.
func (f *FD) Locked() bool {
	for _, l := range f.Locks {
		if l.QEMU() {
			return true
		}
	}

	return false
}

// Scanned is the result of a walk of every process.
type Scanned struct {
	// FDs are, by device number, the descriptors open on the devices.
	FDs map[uint64][]FD
	// Unreadable: a process's descriptors could not be read (no
	// CAP_SYS_PTRACE, an LSM): what it holds is unknown.
	Unreadable bool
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

// ErrOthersInvisible is the answer of OthersVisible when the reader sees
// no process of another pod: the holders of a device in another pod are
// not visible either.
var ErrOthersInvisible = errors.New("holders: the processes of other pods are not visible (hostPID)")

// initPIDNS is the initial PID namespace: its inode is fixed
// (PROC_PID_INIT_INO, include/linux/proc_ns.h).
const initPIDNS = "pid:[4026531836]"

// OthersVisible checks that the reader sees the processes of other pods,
// as it has to see the QEMU of a virt-launcher pod that holds a device.
// A pod without hostPID sees only its own processes, and every device
// would look unheld.
//
// The initial PID namespace sees every process. A hostPID pod is not
// always in it: Talos runs containerd and the kubelet in a PID namespace
// of their own, and a hostPID pod shares that one, which sees every pod
// just as well. So past the initial namespace the check is what the
// reader sees: a process in a PID namespace other than its own lives in
// one below it, a pod's. A namespace link that cannot be read counts for
// nothing, and a reader that sees no such process is answered no.
func (p Proc) OthersVisible() error {
	self, err := os.Readlink(filepath.Join(p.root(), "self", "ns", "pid"))
	if err != nil {
		return errors.WithStack(err)
	}

	if self == initPIDNS {
		return nil
	}

	entries, err := os.ReadDir(p.root())
	if err != nil {
		return errors.WithStack(err)
	}

	for _, entry := range entries {
		_, err := strconv.Atoi(entry.Name())
		if err != nil {
			continue
		}

		ns, err := os.Readlink(filepath.Join(p.root(), entry.Name(), "ns", "pid"))
		if err == nil && ns != self {
			return nil
		}
	}

	return errors.Wrapf(ErrOthersInvisible, "no process outside %s", self)
}

// Scan walks every process and returns the descriptors open on the
// devices of rdevs. With no devices it walks nothing.
func (p Proc) Scan(rdevs map[uint64]bool) (Scanned, error) {
	out := Scanned{FDs: map[uint64][]FD{}}
	if len(rdevs) == 0 {
		return out, nil
	}

	entries, err := os.ReadDir(p.root())
	if err != nil {
		return out, errors.WithStack(err)
	}

	for _, entry := range entries {
		pid, err := strconv.Atoi(entry.Name())
		if err != nil {
			continue
		}

		if !p.scanProcess(pid, rdevs, out.FDs) {
			out.Unreadable = true
		}
	}

	return out, nil
}

// Refresh reads the locks of known descriptors again and leaves out
// those that are closed or now point elsewhere. It is the cheap poll
// between two Scans: the locks of a migration change on descriptors
// opened long before. A descriptor that cannot be read is kept, marked
// Unreadable.
func (p Proc) Refresh(rdev uint64, known []FD) []FD {
	out := make([]FD, 0, len(known))

	for _, held := range known {
		got, err := deviceOf(filepath.Join(p.root(), strconv.Itoa(held.PID), "fd", strconv.Itoa(held.FD)))
		if gone(err) || (err == nil && got != rdev) {
			continue
		}

		held.Locks, held.Unreadable = nil, err != nil
		if err == nil {
			held.Locks, err = p.locks(held.PID, held.FD)
			if gone(err) {
				continue
			}

			held.Unreadable = err != nil
		}

		out = append(out, held)
	}

	return out
}

// gone reports whether err says the process or the descriptor no longer
// exists, as opposed to it not being readable.
func gone(err error) bool {
	return errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.ESRCH) || errors.Is(err, errNotDevice)
}

// errNotDevice: the descriptor is open on something other than a block
// device.
var errNotDevice = errors.New("holders: not a block device")

func (p Proc) root() string {
	if p.Root == "" {
		return "/proc"
	}

	return p.Root
}

// scanProcess adds the descriptors of pid on the devices of rdevs to
// out. It reports false when the process's descriptors, or one of them,
// could not be read: it may hold a device unseen.
func (p Proc) scanProcess(pid int, rdevs map[uint64]bool, out map[uint64][]FD) bool {
	dir := filepath.Join(p.root(), strconv.Itoa(pid), "fd")

	fds, err := os.ReadDir(dir)
	if err != nil {
		return gone(err)
	}

	readable := true

	var comm string

	for _, entry := range fds {
		num, err := strconv.Atoi(entry.Name())
		if err != nil {
			continue
		}

		rdev, err := deviceOf(filepath.Join(dir, entry.Name()))
		if err != nil {
			readable = readable && gone(err)

			continue
		}

		if !rdevs[rdev] {
			continue
		}

		if comm == "" {
			comm = p.comm(pid)
		}

		locks, err := p.locks(pid, num)
		if gone(err) {
			continue
		}

		out[rdev] = append(out[rdev], FD{PID: pid, FD: num, Comm: comm, Locks: locks, Unreadable: err != nil})
	}

	return readable
}

func deviceOf(link string) (uint64, error) {
	info, err := os.Stat(link)
	if err != nil {
		return 0, errors.WithStack(err)
	}

	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok || info.Mode()&os.ModeDevice == 0 || info.Mode()&os.ModeCharDevice != 0 {
		return 0, errNotDevice
	}

	return rdevOf(st), nil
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
