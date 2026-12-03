// SPDX-License-Identifier: Apache-2.0

package holders_test

import (
	"os"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/cozystack/blockstor/pkg/qsd/holders"
)

func TestParseLock(t *testing.T) {
	t.Parallel()

	for line, want := range map[string]*holders.Lock{
		"lock:\t1: OFDLCK  ADVISORY  READ  -1 00:4cf:16 100 101":    {Class: "OFDLCK", Type: "READ", Start: 100, End: 101},
		"lock:\t2: OFDLCK  ADVISORY  READ  -1 00:4cf:16 201 201":    {Class: "OFDLCK", Type: "READ", Start: 201, End: 201},
		"lock:\t1: POSIX  ADVISORY  WRITE 4242 00:4cf:16 0 EOF":     {Class: "POSIX", Type: "WRITE", Start: 0, End: -1},
		"lock:\t1: -> OFDLCK  ADVISORY  READ  -1 00:4cf:16 100 101": nil,
		"flags:\t0100002": nil,
		"lock:\t1: OFDLCK  ADVISORY  READ  -1 00:4cf:16 x 101": nil,
	} {
		got, ok := holders.ParseLock(line)
		if ok != (want != nil) || (want != nil && got != *want) {
			t.Errorf("%q: %+v %v, want %+v", line, got, ok, want)
		}
	}
}

// X9, F5: a QEMU that runs the guest holds 100-101 and 201; only the
// write-permission byte counts.
func TestWriteLocked(t *testing.T) {
	t.Parallel()

	lock := func(class string, start, end int64) holders.Lock {
		return holders.Lock{Class: class, Type: "READ", Start: start, End: end}
	}

	for name, tc := range map[string]struct {
		locks []holders.Lock
		want  bool
	}{
		"running guest":       {[]holders.Lock{lock("OFDLCK", 100, 101), lock("OFDLCK", 201, 201)}, true},
		"write byte alone":    {[]holders.Lock{lock("OFDLCK", 101, 101)}, true},
		"posix fallback":      {[]holders.Lock{lock("POSIX", 100, 101)}, true},
		"to the end":          {[]holders.Lock{lock("OFDLCK", 0, -1)}, true},
		"read only":           {[]holders.Lock{lock("OFDLCK", 100, 100)}, false},
		"shared bytes only":   {[]holders.Lock{lock("OFDLCK", 201, 201)}, false},
		"flock is not qemu's": {[]holders.Lock{lock("FLOCK", 0, -1)}, false},
		"none":                {nil, false},
	} {
		fd := holders.FD{PID: 1, FD: 3, Comm: "qemu-kvm", Locks: tc.locks}
		if got := fd.WriteLocked(); got != tc.want {
			t.Errorf("%s: %v, want %v", name, got, tc.want)
		}
	}
}

// blockDevice returns a block device of the machine running the test.
func blockDevice(t *testing.T) string {
	t.Helper()

	for _, path := range []string{"/dev/disk0", "/dev/loop0", "/dev/sda", "/dev/vda", "/dev/nvme0n1"} {
		info, err := os.Stat(path)
		if err == nil && info.Mode()&os.ModeDevice != 0 && info.Mode()&os.ModeCharDevice == 0 {
			return path
		}
	}

	t.Skip("no block device to point a descriptor at")

	return ""
}

// process writes a fake /proc/<pid> with one descriptor on target and
// its fdinfo.
func process(t *testing.T, root string, pid, fd int, comm, target, fdinfo string) {
	t.Helper()

	dir := filepath.Join(root, strconv.Itoa(pid))
	for _, sub := range []string{"fd", "fdinfo"} {
		if err := os.MkdirAll(filepath.Join(dir, sub), 0o755); err != nil {
			t.Fatal(err)
		}
	}

	must := func(err error) {
		t.Helper()

		if err != nil {
			t.Fatal(err)
		}
	}

	must(os.WriteFile(filepath.Join(dir, "comm"), []byte(comm+"\n"), 0o600))
	must(os.Symlink(target, filepath.Join(dir, "fd", strconv.Itoa(fd))))
	must(os.WriteFile(filepath.Join(dir, "fdinfo", strconv.Itoa(fd)), []byte(fdinfo), 0o600))
}

func TestScanAndRefresh(t *testing.T) {
	t.Parallel()

	dev := blockDevice(t)

	rdev, err := holders.Rdev(dev)
	if err != nil {
		t.Fatal(err)
	}

	root := t.TempDir()
	process(t, root, 10, 7, "qemu-kvm", dev, "pos:\t0\nlock:\t1: OFDLCK  ADVISORY  READ  -1 00:4cf:16 100 101\n")
	process(t, root, 11, 3, "cat", "/dev/null", "")
	process(t, root, 12, 4, "blkid", dev, "pos:\t0\n")

	if err := os.MkdirAll(filepath.Join(root, "self"), 0o755); err != nil {
		t.Fatal(err)
	}

	proc := holders.Proc{Root: root}

	got, err := proc.Scan(map[uint64]bool{rdev: true})
	if err != nil {
		t.Fatal(err)
	}

	fds := got[rdev]
	if len(got) != 1 || len(fds) != 2 || fds[0].Comm != "qemu-kvm" || !fds[0].WriteLocked() || fds[1].WriteLocked() {
		t.Fatalf("scan %+v", got)
	}

	// The source drops its locks (inactivation), the probe closes.
	if err := os.WriteFile(filepath.Join(root, "10", "fdinfo", "7"), []byte("pos:\t0\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	if err := os.RemoveAll(filepath.Join(root, "12")); err != nil {
		t.Fatal(err)
	}

	again := proc.Refresh(rdev, fds)
	if len(again) != 1 || again[0].PID != 10 || again[0].WriteLocked() {
		t.Fatalf("refresh %+v", again)
	}
}
