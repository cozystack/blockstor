// SPDX-License-Identifier: Apache-2.0

package holders_test

import (
	"errors"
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
		"running guest":         {[]holders.Lock{lock("OFDLCK", 100, 101), lock("OFDLCK", 201, 201)}, true},
		"write byte alone":      {[]holders.Lock{lock("OFDLCK", 101, 101)}, true},
		"posix fallback":        {[]holders.Lock{lock("POSIX", 100, 101)}, true},
		"to the end":            {[]holders.Lock{lock("OFDLCK", 0, -1)}, true},
		"read only":             {[]holders.Lock{lock("OFDLCK", 100, 100)}, false},
		"shared bytes only":     {[]holders.Lock{lock("OFDLCK", 201, 201)}, false},
		"flock is not qemu's":   {[]holders.Lock{lock("FLOCK", 0, -1)}, false},
		"a lease is not qemu's": {[]holders.Lock{lock("LEASE", 0, -1)}, false},
		"a delegation":          {[]holders.Lock{lock("DELEG", 0, -1)}, false},
		"mandatory access":      {[]holders.Lock{lock("ACCESS", 0, -1)}, false},
		"none":                  {nil, false},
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

	fds := got.FDs[rdev]
	if got.Unreadable || len(got.FDs) != 1 || len(fds) != 2 || fds[0].Comm != "qemu-kvm" || !fds[0].WriteLocked() || fds[1].WriteLocked() {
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

// sample is a whole fdinfo of a QEMU's descriptor on its data disk, in
// the kernel's format (fs/proc/fd.c seq_show, fs/locks.c
// lock_get_status: an OFD lock prints pid -1), with the locks X9 saw a
// running QEMU hold: READ 100-101 and READ 201-201.
const sample = "pos:\t0\nflags:\t02140002\nmnt_id:\t1530\nino:\t1066\n" +
	"lock:\t1: OFDLCK  ADVISORY  READ  -1 00:5f:1066 100 101\n" +
	"lock:\t2: OFDLCK  ADVISORY  READ  -1 00:5f:1066 201 201\n"

func TestRealFdinfoSample(t *testing.T) {
	t.Parallel()

	dev := blockDevice(t)

	rdev, err := holders.Rdev(dev)
	if err != nil {
		t.Fatal(err)
	}

	root := t.TempDir()
	process(t, root, 20, 14, "qemu-kvm", dev, sample)

	got, err := holders.Proc{Root: root}.Scan(map[uint64]bool{rdev: true})
	if err != nil {
		t.Fatal(err)
	}

	fds := got.FDs[rdev]
	if len(fds) != 1 || len(fds[0].Locks) != 2 || !fds[0].WriteLocked() || !fds[0].Locked() {
		t.Fatalf("scan %+v", got)
	}
}

// M2: what cannot be read is unknown, not absent.
func TestReadErrors(t *testing.T) {
	t.Parallel()

	if os.Geteuid() == 0 {
		t.Skip("root reads what the modes refuse")
	}

	dev := blockDevice(t)

	rdev, err := holders.Rdev(dev)
	if err != nil {
		t.Fatal(err)
	}

	root := t.TempDir()
	process(t, root, 30, 5, "qemu-kvm", dev, sample)
	process(t, root, 31, 6, "other", dev, sample)

	proc := holders.Proc{Root: root}
	want := map[uint64]bool{rdev: true}

	// fdinfo that cannot be read: the descriptor stays, marked.
	info := filepath.Join(root, "30", "fdinfo", "5")
	if err := os.Chmod(info, 0); err != nil {
		t.Fatal(err)
	}

	got, err := proc.Scan(want)
	if err != nil {
		t.Fatal(err)
	}

	fds := got.FDs[rdev]
	if len(fds) != 2 || !fds[0].Unreadable || fds[0].WriteLocked() || fds[1].Unreadable {
		t.Fatalf("scan with unreadable fdinfo %+v", got)
	}

	if again := proc.Refresh(rdev, fds); len(again) != 2 || !again[0].Unreadable {
		t.Fatalf("refresh with unreadable fdinfo %+v", again)
	}

	// A process whose descriptors cannot be listed: the walk says so.
	dir := filepath.Join(root, "31", "fd")
	if err := os.Chmod(dir, 0); err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() { _ = os.Chmod(dir, 0o755) })

	got, err = proc.Scan(want)
	if err != nil || !got.Unreadable {
		t.Fatalf("scan with an unreadable process %+v %v", got, err)
	}

	// A process or descriptor that is gone is not an error.
	if err := os.Chmod(info, 0o600); err != nil {
		t.Fatal(err)
	}

	if err := os.Remove(filepath.Join(root, "30", "fdinfo", "5")); err != nil {
		t.Fatal(err)
	}

	if again := proc.Refresh(rdev, fds[:1]); len(again) != 0 {
		t.Fatalf("a closed descriptor stayed %+v", again)
	}
}

// M1: with nothing to look for, nothing is walked.
func TestScanWithoutDevices(t *testing.T) {
	t.Parallel()

	got, err := holders.Proc{Root: filepath.Join(t.TempDir(), "absent")}.Scan(nil)
	if err != nil || len(got.FDs) != 0 || got.Unreadable {
		t.Fatalf("%+v %v", got, err)
	}
}

func TestOthersVisible(t *testing.T) {
	t.Parallel()

	ns := func(t *testing.T, root, pid, target string) {
		t.Helper()

		dir := filepath.Join(root, pid, "ns")
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}

		if err := os.Symlink(target, filepath.Join(dir, "pid")); err != nil {
			t.Fatal(err)
		}
	}

	const (
		initNS   = "pid:[4026531836]"
		talosNS  = "pid:[4026532100]" // containerd's own, on Talos
		podNS    = "pid:[4026532999]" // a pod without hostPID
		otherPod = "pid:[4026533111]" // a virt-launcher below talosNS
	)

	host := t.TempDir()
	ns(t, host, "self", initNS)

	if err := (holders.Proc{Root: host}).OthersVisible(); err != nil {
		t.Fatalf("the initial namespace: %v", err)
	}

	// A hostPID pod on Talos shares containerd's namespace, not the
	// initial one, and sees the processes of other pods below it.
	talos := t.TempDir()
	ns(t, talos, "self", talosNS)
	ns(t, talos, "1", talosNS)
	ns(t, talos, "200", talosNS)
	ns(t, talos, "300", otherPod)

	if err := (holders.Proc{Root: talos}).OthersVisible(); err != nil {
		t.Fatalf("a hostPID pod on Talos: %v", err)
	}

	// A pod without hostPID sees only its own namespace.
	pod := t.TempDir()
	ns(t, pod, "self", podNS)
	ns(t, pod, "1", podNS)
	ns(t, pod, "7", podNS)

	if err := (holders.Proc{Root: pod}).OthersVisible(); !errors.Is(err, holders.ErrOthersInvisible) {
		t.Fatalf("a pod's own namespace passed: %v", err)
	}

	// A process whose namespace cannot be read proves nothing.
	unread := t.TempDir()
	ns(t, unread, "self", podNS)

	if err := os.MkdirAll(filepath.Join(unread, "9", "ns"), 0o755); err != nil {
		t.Fatal(err)
	}

	if err := (holders.Proc{Root: unread}).OthersVisible(); !errors.Is(err, holders.ErrOthersInvisible) {
		t.Fatalf("an unreadable process passed: %v", err)
	}

	if err := (holders.Proc{Root: t.TempDir()}).OthersVisible(); err == nil {
		t.Fatal("an unreadable namespace passed")
	}
}
