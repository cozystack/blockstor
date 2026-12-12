// SPDX-License-Identifier: Apache-2.0

package dm_test

import (
	"context"
	"errors"
	"io"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/cozystack/blockstor/pkg/qsd/dm"
	"github.com/cozystack/blockstor/pkg/storage"
)

const infoCmd = "dmsetup info -c --noheadings --separator   -o suspended,open,uuid bs-v"

func calls(f *storage.FakeExec) []string {
	out := make([]string, 0, len(f.Calls))
	for _, c := range f.CallsSnapshot() {
		out = append(out, c.Name+" "+strings.Join(c.Args, " "))
	}

	return out
}

func expectCalls(t *testing.T, f *storage.FakeExec, want ...string) {
	t.Helper()

	if got := calls(f); strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Fatalf("calls:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

func notExist() storage.FakeResponse {
	return storage.FakeResponse{Stdout: []byte("Device does not exist.\nCommand failed.\n"), Err: errDoesNotExist}
}

var (
	errDoesNotExist = errors.New("dmsetup: device does not exist")
	errBusy         = errors.New("device or resource busy")
	errNoSuchDevice = errors.New("dmsetup: No such device or address")
)

func TestTables(t *testing.T) {
	if got := dm.LinearTable("/dev/vdc", 1<<30); got != "0 2097152 linear /dev/vdc 0" {
		t.Fatal(got)
	}

	if got := dm.ErrorTable(2097152); got != "0 2097152 error" {
		t.Fatal(got)
	}
}

// The device number the way `dmsetup table` prints it (Linux's
// new_encode_dev): the low byte of the minor first, then 12 bits of the
// major, then the rest of the minor, and the rest of the major above
// 32 bits.
func TestDeviceNumber(t *testing.T) {
	for _, tc := range []struct {
		rdev uint64
		want string
	}{
		{rdev: 252 << 8, want: "252:0"},
		{rdev: 253<<8 | 3, want: "253:3"},
		{rdev: 300&0xff | 259<<8 | (300&^0xff)<<12, want: "259:300"},
		{rdev: 4097&0xfff<<8 | (4097&^0xfff)<<32 | 5, want: "4097:5"},
	} {
		if got := dm.DeviceNumber(tc.rdev); got != tc.want {
			t.Errorf("DeviceNumber(%#x) = %s, want %s", tc.rdev, got, tc.want)
		}
	}
}

func TestCreateAndRemove(t *testing.T) {
	f := storage.NewFakeExec()
	d := &dm.DM{Exec: f}
	ctx := context.Background()

	if err := d.Create(ctx, "bs-v", dm.LinearTable("/dev/vdc", 1<<20)); err != nil {
		t.Fatal(err)
	}

	f.Responses[infoCmd] = storage.FakeResponse{Stdout: []byte("Active 0\n")}

	if err := d.Remove(ctx, "bs-v"); err != nil {
		t.Fatal(err)
	}

	expectCalls(t, f,
		"dmsetup create bs-v --noudevsync --table 0 2048 linear /dev/vdc 0",
		"dmsetup mknodes bs-v",
		infoCmd,
		"dmsetup remove --noudevsync bs-v",
	)
}

func TestRemoveAbsentIsNoop(t *testing.T) {
	f := storage.NewFakeExec()
	f.Responses[infoCmd] = notExist()

	if err := (&dm.DM{Exec: f}).Remove(context.Background(), "bs-v"); err != nil {
		t.Fatal(err)
	}

	expectCalls(t, f, infoCmd)
}

func TestInfo(t *testing.T) {
	f := storage.NewFakeExec()
	d := &dm.DM{Exec: f}
	ctx := context.Background()

	f.Responses[infoCmd] = storage.FakeResponse{Stdout: []byte("Suspended 2\n")}

	info, err := d.Info(ctx, "bs-v")
	if err != nil || !info.Suspended || info.OpenCount != 2 {
		t.Fatalf("info = %+v, err = %v", info, err)
	}

	f.Responses[infoCmd] = storage.FakeResponse{Stdout: []byte("garbage\n")}
	if _, err := d.Info(ctx, "bs-v"); !errors.Is(err, dm.ErrBadInfo) {
		t.Fatalf("err = %v, want ErrBadInfo", err)
	}

	f.Responses[infoCmd] = storage.FakeResponse{Stdout: []byte("Active x\n")}
	if _, err := d.Info(ctx, "bs-v"); !errors.Is(err, dm.ErrBadInfo) {
		t.Fatalf("err = %v, want ErrBadInfo", err)
	}

	f.Responses[infoCmd] = notExist()
	if _, err := d.Info(ctx, "bs-v"); !errors.Is(err, dm.ErrNotFound) {
		t.Fatalf("err = %v, want ErrNotFound", err)
	}
}

func TestSuspendUsesNoLockFS(t *testing.T) {
	f := storage.NewFakeExec()
	d := &dm.DM{Exec: f}

	if err := d.Suspend(context.Background(), "bs-v"); err != nil {
		t.Fatal(err)
	}

	if err := d.Resize(context.Background(), "bs-v", "/dev/vdc", 2<<20); err != nil {
		t.Fatal(err)
	}

	expectCalls(t, f,
		"dmsetup suspend --nolockfs bs-v",
		"dmsetup reload bs-v --table 0 4096 linear /dev/vdc 0",
		"dmsetup resume --noudevsync --nolockfs bs-v",
	)
}

func TestReplaceWithError(t *testing.T) {
	f := storage.NewFakeExec()
	f.Responses["dmsetup table bs-v"] = storage.FakeResponse{Stdout: []byte("0 2048 linear 252:0 0\n")}

	if err := (&dm.DM{Exec: f}).ReplaceWithError(context.Background(), "bs-v"); err != nil {
		t.Fatal(err)
	}

	expectCalls(t, f,
		"dmsetup table bs-v",
		"dmsetup reload bs-v --table 0 2048 error",
		"dmsetup resume --noudevsync --noflush --nolockfs bs-v",
	)
}

func TestReplaceWithErrorRefusesForeignTables(t *testing.T) {
	for _, table := range []string{"", "0", "0 x linear 252:0 0", "8 2048 linear 252:0 0"} {
		f := storage.NewFakeExec()
		f.Responses["dmsetup table bs-v"] = storage.FakeResponse{Stdout: []byte(table)}

		err := (&dm.DM{Exec: f}).ReplaceWithError(context.Background(), "bs-v")
		if !errors.Is(err, dm.ErrBadTable) {
			t.Fatalf("table %q: err = %v, want ErrBadTable", table, err)
		}

		if len(f.Calls) != 1 {
			t.Fatalf("table %q: ran %v", table, calls(f))
		}
	}
}

func TestReplaceWithErrorMissingDevice(t *testing.T) {
	f := storage.NewFakeExec()
	f.Responses["dmsetup table bs-v"] = storage.FakeResponse{Err: errNoSuchDevice}

	if err := (&dm.DM{Exec: f}).ReplaceWithError(context.Background(), "bs-v"); !errors.Is(err, dm.ErrNotFound) {
		t.Fatalf("err = %v", err)
	}
}

func TestSuspenderOverlappingReasons(t *testing.T) {
	f := storage.NewFakeExec()
	s := &dm.Suspender{DM: &dm.DM{Exec: f}}
	ctx := context.Background()

	steps := []func() error{
		func() error { return s.Hold(ctx, "bs-v", dm.Reason("other")) },
		func() error { return s.Hold(ctx, "bs-v", dm.ReasonGrowth) },
		func() error { return s.Hold(ctx, "bs-v", dm.ReasonGrowth) },
		func() error { return s.Release(ctx, "bs-v", dm.Reason("other")) }, // growth still holds
		func() error { return s.Release(ctx, "bs-v", dm.Reason("other")) },
		func() error { return s.Release(ctx, "bs-v", dm.ReasonGrowth) },
	}

	for i, step := range steps {
		if err := step(); err != nil {
			t.Fatalf("step %d: %v", i, err)
		}
	}

	expectCalls(t, f, "dmsetup suspend --nolockfs bs-v", "dmsetup resume --noudevsync --nolockfs bs-v")

	if got := s.Reasons("bs-v"); len(got) != 0 {
		t.Fatalf("reasons = %v", got)
	}
}

func TestSuspenderFailuresKeepState(t *testing.T) {
	f := storage.NewFakeExec()
	s := &dm.Suspender{DM: &dm.DM{Exec: f}}
	ctx := context.Background()

	f.ExpectSequence("dmsetup suspend --nolockfs bs-v", storage.FakeResponse{Err: errBusy})

	if err := s.Hold(ctx, "bs-v", dm.ReasonGrowth); err == nil {
		t.Fatal("failed suspend reported success")
	}

	if got := s.Reasons("bs-v"); len(got) != 0 {
		t.Fatalf("reason recorded after failed suspend: %v", got)
	}

	if err := s.Hold(ctx, "bs-v", dm.ReasonGrowth); err != nil {
		t.Fatal(err)
	}

	f.ExpectSequence("dmsetup resume --noudevsync --nolockfs bs-v", storage.FakeResponse{Err: errBusy})

	if err := s.Release(ctx, "bs-v", dm.ReasonGrowth); err == nil {
		t.Fatal("failed resume reported success")
	}

	if got := s.Reasons("bs-v"); len(got) != 1 {
		t.Fatalf("reason dropped after failed resume: %v", got)
	}

	if err := s.Release(ctx, "bs-v", dm.ReasonGrowth); err != nil {
		t.Fatal(err)
	}
}

func TestSuspenderSyncAfterRestart(t *testing.T) {
	f := storage.NewFakeExec()
	s := &dm.Suspender{DM: &dm.DM{Exec: f}}
	ctx := context.Background()

	// The device was left suspended; the recomputed set is empty.
	f.Responses[infoCmd] = storage.FakeResponse{Stdout: []byte("Suspended 1\n")}

	if err := s.Sync(ctx, "bs-v"); err != nil {
		t.Fatal(err)
	}

	// Active device, one reason recomputed.
	f.Responses[infoCmd] = storage.FakeResponse{Stdout: []byte("Active 1\n")}

	if err := s.Sync(ctx, "bs-v", dm.Reason("other")); err != nil {
		t.Fatal(err)
	}

	// Already suspended for a reason: nothing to run.
	f.Responses[infoCmd] = storage.FakeResponse{Stdout: []byte("Suspended 1\n")}

	if err := s.Sync(ctx, "bs-v", dm.Reason("other"), dm.ReasonGrowth); err != nil {
		t.Fatal(err)
	}

	expectCalls(t, f,
		infoCmd, "dmsetup resume --noudevsync --nolockfs bs-v",
		infoCmd, "dmsetup suspend --nolockfs bs-v",
		infoCmd,
	)

	if got := s.Reasons("bs-v"); len(got) != 2 || got[0] != dm.ReasonGrowth {
		t.Fatalf("reasons = %v", got)
	}

	s.Forget("bs-v")

	if got := s.Reasons("bs-v"); len(got) != 0 {
		t.Fatalf("reasons after Forget = %v", got)
	}
}

// stuckExec blocks the suspend of one device, as a suspend blocks while
// the device's daemon is dead.
type stuckExec struct {
	stuck   string
	release chan struct{}
}

func (s *stuckExec) Run(ctx context.Context, _ string, args ...string) ([]byte, error) {
	if len(args) > 0 && args[0] == "suspend" && args[len(args)-1] == s.stuck {
		select {
		case <-s.release:
		case <-ctx.Done():
		}
	}

	return nil, nil
}

func (s *stuckExec) RunWithStdin(ctx context.Context, _ io.Reader, name string, args ...string) ([]byte, error) {
	return s.Run(ctx, name, args...)
}

func TestSuspendsDoNotWaitForEachOther(t *testing.T) {
	exec := &stuckExec{stuck: "bs-a", release: make(chan struct{})}
	s := &dm.Suspender{DM: &dm.DM{Exec: exec}}
	ctx := context.Background()

	go func() { _ = s.Hold(ctx, "bs-a", dm.ReasonGrowth) }()

	time.Sleep(10 * time.Millisecond)

	done := make(chan error, 1)

	go func() { done <- s.Hold(ctx, "bs-b", dm.ReasonGrowth) }()

	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("the suspend of bs-b waited for bs-a")
	}

	close(exec.release)
}

// docs/storage-pool-lost.md 4.2: Info reads the dm UUID, empty when the
// device has none, and SetUUID gives one to a device without it.
func TestInfoReadsTheUUIDAndSetUUIDSetsIt(t *testing.T) {
	f := storage.NewFakeExec()
	d := &dm.DM{Exec: f}
	ctx := context.Background()

	f.Responses[infoCmd] = storage.FakeResponse{Stdout: []byte("Active 1 BSQ-vg-lv\n")}

	info, err := d.Info(ctx, "bs-v")
	if err != nil || info.UUID != "BSQ-vg-lv" || info.OpenCount != 1 {
		t.Fatalf("info = %+v, err = %v", info, err)
	}

	f.Responses[infoCmd] = storage.FakeResponse{Stdout: []byte("Active 0 \n")}

	info, err = d.Info(ctx, "bs-v")
	if err != nil || info.UUID != "" {
		t.Fatalf("info without a uuid = %+v, err = %v", info, err)
	}

	f = storage.NewFakeExec()
	d = &dm.DM{Exec: f}

	if err := d.SetUUID(ctx, "bs-v", "BSQ-vg-lv"); err != nil {
		t.Fatal(err)
	}

	expectCalls(t, f, "dmsetup rename bs-v --noudevsync --setuuid BSQ-vg-lv")
}

// docs/storage-pool-lost.md 4.2: List reads every device with its open
// count and dm UUID, a name with a space and a device without a UUID
// included; WipeTable runs the orphan kill's command.
func TestListReadsTheDevicesAndWipeTableFailsOne(t *testing.T) {
	f := storage.NewFakeExec()
	d := &dm.DM{Exec: f}
	ctx := context.Background()
	list := "dmsetup info -c --noheadings --separator   -o name,open,uuid"

	f.Responses[list] = storage.FakeResponse{Stdout: []byte(
		"san_a-pvc--1_00000 1 LVM-vguuidlvuuid\nbs-pvc-1_00000 0\nodd name 2 BSQ-a-b\n")}

	got, err := d.List(ctx)
	if err != nil {
		t.Fatal(err)
	}

	want := []dm.Device{
		{Name: "san_a-pvc--1_00000", OpenCount: 1, UUID: "LVM-vguuidlvuuid"},
		{Name: "bs-pvc-1_00000"},
		{Name: "odd name", OpenCount: 2, UUID: "BSQ-a-b"},
	}
	if !slices.Equal(got, want) {
		t.Fatalf("List = %+v", got)
	}

	f.Responses[list] = storage.FakeResponse{Stdout: []byte("No devices found\n")}

	got, err = d.List(ctx)
	if err != nil || len(got) != 0 {
		t.Fatalf("List of no device = %+v, %v", got, err)
	}

	for _, bad := range []string{"lonely\n", "5 LVM-a\n", "name x LVM-a\n"} {
		f.Responses[list] = storage.FakeResponse{Stdout: []byte(bad)}

		if _, err := d.List(ctx); !errors.Is(err, dm.ErrBadInfo) {
			t.Fatalf("List of %q: %v", bad, err)
		}
	}

	f = storage.NewFakeExec()
	d = &dm.DM{Exec: f}

	if err := d.WipeTable(ctx, "san_a-lv"); err != nil {
		t.Fatal(err)
	}

	expectCalls(t, f, "dmsetup wipe_table san_a-lv")
}
