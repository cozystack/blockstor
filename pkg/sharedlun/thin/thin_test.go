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

package thin_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/cozystack/blockstor/pkg/qsd/daemon"
	"github.com/cozystack/blockstor/pkg/qsd/dm"
	"github.com/cozystack/blockstor/pkg/qsd/supervisor"
	"github.com/cozystack/blockstor/pkg/sharedlun/thin"
)

const (
	gib  = int64(1) << 30
	disk = "/dev/vdb"
)

var (
	// errNoDevice is how dmsetup reports a missing device.
	errNoDevice = errors.New("no such device or address")
	errCommand  = errors.New("unexpected command")
)

func vduse() string { return thin.VDUSEName("pvc-1", 0) }

// device is one fake device-mapper device.
type device struct {
	table     string
	pending   string
	suspended bool
	open      int
}

// dmsetup is a stateful fake of the dmsetup calls pkg/qsd/dm makes.
type dmsetup struct {
	mu      sync.Mutex
	devices map[string]*device
	log     []string
}

func (f *dmsetup) Run(ctx context.Context, name string, args ...string) ([]byte, error) {
	return f.RunWithStdin(ctx, nil, name, args...)
}

func (f *dmsetup) RunWithStdin(_ context.Context, _ io.Reader, name string, args ...string) ([]byte, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	if name != "dmsetup" {
		return nil, fmt.Errorf("%w: %s", errCommand, name)
	}

	verb, dev := args[0], args[len(args)-1]
	if verb == "create" || verb == "reload" {
		dev = args[1]
	}

	if verb != "info" && verb != "table" && verb != "mknodes" {
		f.log = append(f.log, verb+" "+dev)
	}

	if f.devices == nil {
		f.devices = map[string]*device{}
	}

	cur := f.devices[dev]
	if cur == nil && verb != "create" && verb != "mknodes" {
		return nil, errNoDevice
	}

	switch verb {
	case "create":
		f.devices[dev] = &device{table: args[len(args)-1]}
	case "info":
		state := "Active"
		if cur.suspended {
			state = "Suspended"
		}

		return fmt.Appendf(nil, "%s %d\n", state, cur.open), nil
	case "table":
		return []byte(strings.Replace(cur.table, disk, "252:16", 1) + "\n"), nil
	case "reload":
		cur.pending = args[len(args)-1]
	case "suspend":
		cur.suspended = true
	case "resume":
		cur.suspended = false
		if cur.pending != "" {
			cur.table, cur.pending = cur.pending, ""
		}
	case "remove":
		delete(f.devices, dev)
	}

	return nil, nil
}

func (f *dmsetup) dev(name string) *device {
	f.mu.Lock()
	defer f.mu.Unlock()

	return f.devices[name]
}

type qsd struct {
	size    int64
	highest int64
	log     []string
}

func (q *qsd) Start(_ context.Context, spec *daemon.Spec) (string, error) {
	q.log = append(q.log, "start "+spec.Name+" "+spec.Image)

	return disk, nil
}

func (q *qsd) Stop(_ context.Context, name string) error {
	q.log = append(q.log, "stop "+vduse())

	return nil
}

func (q *qsd) Kill(_ context.Context, name string) error {
	q.log = append(q.log, "kill "+vduse())

	return nil
}

func (q *qsd) Highest(context.Context, string) (int64, error) { return q.highest, nil }

func (q *qsd) Resize(_ context.Context, name string, size int64) error {
	q.log = append(q.log, fmt.Sprintf("resize %s %d", name, size))
	q.size = size

	return nil
}

type sizes struct{ q *qsd }

func (s sizes) Size(context.Context, string) (int64, error) { return s.q.size, nil }

func setup() (*thin.Exporter, *dmsetup, *qsd) {
	fake := &dmsetup{}
	daemons := &qsd{size: 10 * gib}

	return &thin.Exporter{
		QSD: daemons, Suspender: &dm.Suspender{DM: &dm.DM{Exec: fake}}, Sizes: sizes{daemons},
	}, fake, daemons
}

func volume(lvBytes int64) *thin.Volume {
	pol := supervisor.DefaultPolicy(11*gib, 4<<20)

	return &thin.Volume{
		Definition: "pvc-1", Number: 0, Image: "/dev/san/pvc-1_00000", LVBytes: lvBytes, VirtualBytes: 10 * gib,
		Policy: pol,
	}
}

// 7.3: the daemon runs on the LV and the consumer gets a dm-linear over
// the VDUSE disk under a stable name; a second pass changes nothing.
func TestAttach(t *testing.T) {
	t.Parallel()

	exp, fake, daemons := setup()

	path, err := exp.Attach(t.Context(), volume(4*gib))
	if err != nil || path != "/dev/mapper/bs-pvc-1_00000" {
		t.Fatalf("attach %q %v", path, err)
	}

	if got := fake.dev("bs-pvc-1_00000"); got == nil || got.table != "0 20971520 linear /dev/vdb 0" {
		t.Fatalf("device %+v", got)
	}

	if !slices.Equal(daemons.log, []string{"start " + vduse() + " /dev/san/pvc-1_00000"}) {
		t.Fatalf("daemons %v", daemons.log)
	}

	_, err = exp.Attach(t.Context(), volume(4*gib))
	if err != nil || !slices.Equal(fake.log, []string{"create bs-pvc-1_00000"}) {
		t.Fatalf("second pass %v %v", fake.log, err)
	}
}

// 6.3: a volume whose spec grew is resized in the daemon, and the device
// is reloaded with the new length; a device suspended for growth keeps
// its suspension and takes the table when it resumes.
func TestAttachGrowsTheImage(t *testing.T) {
	t.Parallel()

	exp, fake, daemons := setup()
	ctx := t.Context()

	_, err := exp.Attach(ctx, volume(4*gib))
	if err != nil {
		t.Fatal(err)
	}

	bigger := volume(4 * gib)
	bigger.VirtualBytes = 12 * gib

	_, err = exp.Attach(ctx, bigger)
	if err != nil {
		t.Fatal(err)
	}

	if !slices.Contains(daemons.log, fmt.Sprintf("resize %s %d", vduse(), 12*gib)) {
		t.Fatalf("daemons %v", daemons.log)
	}

	if got := fake.dev("bs-pvc-1_00000"); got.table != "0 25165824 linear /dev/vdb 0" || got.suspended {
		t.Fatalf("device %+v", got)
	}

	// Suspended for growth: the reload waits for the resume.
	daemons.highest = 4*gib - 512<<20

	_, err = exp.Observe(ctx, volume(4*gib))
	if err != nil || !fake.dev("bs-pvc-1_00000").suspended {
		t.Fatalf("not suspended: %v", err)
	}

	bigger.VirtualBytes = 14 * gib

	_, err = exp.Attach(ctx, bigger)
	if err != nil {
		t.Fatal(err)
	}

	if got := fake.dev("bs-pvc-1_00000"); !got.suspended {
		t.Fatalf("a resize resumed a device suspended for growth: %+v", got)
	}
}

// 6.3, 6.4: past extendBelow the writer asks for more; below
// suspendBelow its device is suspended until the LV is larger.
func TestObserve(t *testing.T) {
	t.Parallel()

	exp, fake, daemons := setup()
	ctx := t.Context()

	_, err := exp.Attach(ctx, volume(4*gib))
	if err != nil {
		t.Fatal(err)
	}

	daemons.highest = gib

	want, err := exp.Observe(ctx, volume(4*gib))
	if err != nil || want != 0 || fake.dev("bs-pvc-1_00000").suspended {
		t.Fatalf("plenty of room: %d %v", want, err)
	}

	daemons.highest = 3 * gib

	want, err = exp.Observe(ctx, volume(4*gib))
	if err != nil || want != 6*gib || fake.dev("bs-pvc-1_00000").suspended {
		t.Fatalf("asking: %d %v", want, err)
	}

	daemons.highest = 4*gib - 512<<20

	_, err = exp.Observe(ctx, volume(4*gib))
	if err != nil || !fake.dev("bs-pvc-1_00000").suspended {
		t.Fatalf("not suspended: %v", err)
	}

	want, err = exp.Observe(ctx, volume(10*gib))
	if err != nil || want != 0 || fake.dev("bs-pvc-1_00000").suspended {
		t.Fatalf("not resumed after the extension: %d %v", want, err)
	}
}

// 6.4: a restarted satellite does not know why a device is suspended;
// its first observation recomputes the reason instead of resuming.
func TestObserveAfterARestart(t *testing.T) {
	t.Parallel()

	exp, fake, daemons := setup()
	ctx := t.Context()

	_, err := exp.Attach(ctx, volume(4*gib))
	if err != nil {
		t.Fatal(err)
	}

	daemons.highest = 4*gib - 512<<20

	_, err = exp.Observe(ctx, volume(4*gib))
	if err != nil {
		t.Fatal(err)
	}

	restarted := &thin.Exporter{QSD: daemons, Suspender: &dm.Suspender{DM: &dm.DM{Exec: fake}}, Sizes: sizes{daemons}}

	_, err = restarted.Observe(ctx, volume(4*gib))
	if err != nil || !fake.dev("bs-pvc-1_00000").suspended {
		t.Fatalf("resumed while still short: %v", err)
	}

	// Restarted again, and the extension arrived meanwhile: nothing
	// in memory holds the device, yet it must resume.
	again := &thin.Exporter{QSD: daemons, Suspender: &dm.Suspender{DM: &dm.DM{Exec: fake}}, Sizes: sizes{daemons}}

	_, err = again.Observe(ctx, volume(10*gib))
	if err != nil || fake.dev("bs-pvc-1_00000").suspended {
		t.Fatalf("not resumed: %v", err)
	}
}

// 7.3: detach removes the device before the daemon stops.
func TestDetach(t *testing.T) {
	t.Parallel()

	exp, fake, daemons := setup()
	ctx := t.Context()

	_, err := exp.Attach(ctx, volume(4*gib))
	if err != nil {
		t.Fatal(err)
	}

	err = exp.Detach(ctx, "pvc-1", 0)
	if err != nil || fake.dev("bs-pvc-1_00000") != nil {
		t.Fatalf("detach %v", err)
	}

	if daemons.log[len(daemons.log)-1] != "stop "+vduse() {
		t.Fatalf("daemons %v", daemons.log)
	}
}

// D23: a kill fails the consumer's I/O before the daemon is killed, and
// keeps the error device while the consumer holds it.
func TestKill(t *testing.T) {
	t.Parallel()

	exp, fake, daemons := setup()
	ctx := t.Context()

	_, err := exp.Attach(ctx, volume(4*gib))
	if err != nil {
		t.Fatal(err)
	}

	fake.dev("bs-pvc-1_00000").open = 1

	open, err := exp.Kill(ctx, "pvc-1", 0)
	if err != nil || !open {
		t.Fatalf("kill %v %v", open, err)
	}

	if got := fake.dev("bs-pvc-1_00000"); got == nil || !strings.HasSuffix(got.table, " error") {
		t.Fatalf("device %+v", got)
	}

	if daemons.log[len(daemons.log)-1] != "kill "+vduse() {
		t.Fatalf("daemons %v", daemons.log)
	}

	fake.dev("bs-pvc-1_00000").open = 0

	open, err = exp.Kill(ctx, "pvc-1", 0)
	if err != nil || open || fake.dev("bs-pvc-1_00000") != nil {
		t.Fatalf("second kill %v %v", open, err)
	}

	if slices.Contains(daemons.log, "stop "+vduse()) {
		t.Fatalf("a kill flushed through the daemon: %v", daemons.log)
	}
}

// D14: the fully allocated size covers the data and qcow2's metadata,
// whose overhead the design measured at 0.016 % for 64 KiB clusters,
// and leaves one extent on top.
func TestFullyAllocated(t *testing.T) {
	t.Parallel()

	const extent = int64(4) << 20

	got := thin.FullyAllocated(10*gib, extent)
	overhead := got - 10*gib - extent

	if got%extent != 0 || overhead <= 0 || overhead > extent {
		t.Fatalf("10 GiB: %d (metadata and rounding %d)", got, overhead)
	}

	// 1 TiB: 16 Mi clusters need 128 MiB of L2 entries and 32 MiB of
	// refcounts, about 0.015 %.
	got = thin.FullyAllocated(1<<40, extent)
	if over := got - 1<<40 - extent; over < 160<<20 || float64(over)/float64(1<<40) > 0.0002 {
		t.Fatalf("1 TiB: overhead %d", over)
	}

	if got := thin.InitialSize(thin.FullyAllocated(gib, extent), 4096<<20, extent); got != thin.FullyAllocated(gib, extent) {
		t.Fatalf("a volume below one step is fully allocated from the start: %d", got)
	}

	if got := thin.InitialSize(thin.FullyAllocated(100*gib, extent), 4096<<20, extent); got != 4*gib {
		t.Fatalf("initial size %d", got)
	}
}
