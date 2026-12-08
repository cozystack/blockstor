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

package client_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/cozystack/blockstor/pkg/qsd/client"
	"github.com/cozystack/blockstor/pkg/qsd/daemon"
	"github.com/cozystack/blockstor/pkg/qsd/dm"
	"github.com/cozystack/blockstor/pkg/qsd/permit"
	"github.com/cozystack/blockstor/pkg/qsd/qmp"
	"github.com/cozystack/blockstor/pkg/qsd/server"
	"github.com/cozystack/blockstor/pkg/qsd/supervisor"
	"github.com/cozystack/blockstor/pkg/qsd/vdpa"
)

const (
	gib    = int64(1) << 30
	name   = "bsq-pvc-1_00000"
	dmName = "bs-pvc-1_00000"
	image  = "/dev/san_a/pvc-1_00000"
)

// node is a small fake of the daemons, the kernel and device-mapper.
type node struct {
	mu     sync.Mutex
	events []string
	disks  map[string]int64 // VDUSE name -> disk size
	dms    map[string]*dm.Info
	tables map[string]string
	// gate holds every query of the write offsets until it closes.
	gate chan struct{}
}

type handle struct {
	exited chan struct{}
	once   sync.Once
	mon    *monitor
}

func (h *handle) Exited() <-chan struct{} { return h.exited }

func (*handle) ExitErr() error { return nil }

func (h *handle) QMP() supervisor.QMP { return h.mon }

func (*handle) Subscribe() (<-chan qmp.Event, func()) { return make(chan qmp.Event), func() {} }

func (h *handle) end() { h.once.Do(func() { close(h.exited) }) }

type monitor struct{ n *node }

func (m *monitor) QueryNodeStats(ctx context.Context) ([]qmp.BlockStats, error) {
	m.n.mu.Lock()
	gate := m.n.gate
	m.n.mu.Unlock()

	if gate != nil {
		select {
		case <-gate:
		case <-ctx.Done():
			return nil, fmt.Errorf("query: %w", ctx.Err())
		}
	}

	return nil, nil
}

func (*monitor) SetWriteThreshold(context.Context, string, int64) error { return nil }

func (*monitor) BlockdevAdd(context.Context, any) error { return nil }

func (*monitor) BlockdevSnapshot(context.Context, string, string) error { return nil }

func (*monitor) QueryBlockExports(context.Context) ([]qmp.BlockExportInfo, error) { return nil, nil }

func (*monitor) QueryNamedBlockNodes(context.Context) ([]qmp.BlockNode, error) { return nil, nil }

func (*monitor) BlockdevDel(context.Context, string) error { return nil }

func (*monitor) BlockdevReopen(context.Context, []map[string]any) error { return nil }

func (*monitor) BlockStream(context.Context, *qmp.StreamJob) error { return nil }

func (*monitor) BlockCommit(context.Context, *qmp.CommitJob) error { return nil }

func (*monitor) QueryBlockJobs(context.Context) ([]qmp.BlockJobInfo, error) { return nil, nil }

func (*monitor) BlockJobPause(context.Context, string) error { return nil }

func (*monitor) BlockJobResume(context.Context, string) error { return nil }

func (*monitor) BlockJobCancel(context.Context, string) error { return nil }

func (*monitor) BlockJobDismiss(context.Context, string) error { return nil }

func (m *monitor) BlockResize(_ context.Context, _ string, size int64) error {
	m.n.mu.Lock()
	defer m.n.mu.Unlock()

	m.n.disks[name] = size

	return nil
}

func (n *node) Attach(_ context.Context, spec *daemon.Spec) (supervisor.Handle, string, error) {
	n.mu.Lock()
	defer n.mu.Unlock()

	full := spec.WithDefaults()
	n.events = append(n.events, "attach "+string(full.Kind))

	if _, ok := n.disks[spec.Name]; !ok {
		n.disks[spec.Name] = full.Size
	}

	return &handle{exited: make(chan struct{}), mon: &monitor{n: n}}, "/dev/vdz", nil
}

func (n *node) Detach(_ context.Context, h supervisor.Handle) error {
	n.log("detach")
	delete(n.disks, name)
	unwrap(h).end()

	return nil
}

func (n *node) Quit(_ context.Context, h supervisor.Handle) error {
	n.log("quit")
	unwrap(h).end()

	return nil
}

func (n *node) Kill(h supervisor.Handle) {
	n.log("kill")
	unwrap(h).end()
}

func unwrap(h any) *handle {
	for {
		if inner, ok := h.(interface{ Unwrap() supervisor.Handle }); ok {
			h = inner.Unwrap()

			continue
		}

		return h.(*handle)
	}
}

func (n *node) VDUSEExists(string) (bool, error) {
	n.mu.Lock()
	defer n.mu.Unlock()

	_, ok := n.disks[name]

	return ok, nil
}

func (n *node) Disk(string) (string, error) {
	ok, _ := n.VDUSEExists(name)
	if !ok {
		return "", vdpa.ErrNoDisk
	}

	return "/dev/vdz", nil
}

func (*node) Inflight(string) (int64, error) { return 0, nil }

func (*node) Flushes(string) (int64, error) { return 0, nil }

func (n *node) DiskBytes(string) (int64, error) {
	n.mu.Lock()
	defer n.mu.Unlock()

	return n.disks[name], nil
}

func (*node) MaxSectorsKiB(string) (int64, error) { return 128, nil }

func (*node) SetMaxSectorsKiB(string, int64) error { return nil }

func (*node) DeviceBytes(string) (int64, error) { return 4 * gib, nil }

func (*node) DeviceNumber(string) (string, error) { return "252:0", nil }

func (*node) Loops(string) (int, error) { return 0, nil }

func (*node) FlushBuffers(string) error { return nil }

func (n *node) Create(_ context.Context, dmName, table string) error {
	n.mu.Lock()
	defer n.mu.Unlock()

	n.events = append(n.events, "dm create")
	n.dms[dmName] = &dm.Info{}
	n.tables[dmName] = table

	return nil
}

func (n *node) Remove(_ context.Context, dmName string) error {
	n.mu.Lock()
	defer n.mu.Unlock()

	n.events = append(n.events, "dm remove")
	delete(n.dms, dmName)

	return nil
}

func (n *node) Info(_ context.Context, dmName string) (dm.Info, error) {
	n.mu.Lock()
	defer n.mu.Unlock()

	if info := n.dms[dmName]; info != nil {
		return *info, nil
	}

	return dm.Info{}, dm.ErrNotFound
}

func (n *node) SetUUID(_ context.Context, dmName, uuid string) error {
	n.mu.Lock()
	defer n.mu.Unlock()

	n.dms[dmName].UUID = uuid

	return nil
}

func (n *node) Table(_ context.Context, dmName string) (string, error) {
	n.mu.Lock()
	defer n.mu.Unlock()

	return n.tables[dmName], nil
}

func (n *node) Reload(_ context.Context, dmName, table string) error {
	n.mu.Lock()
	defer n.mu.Unlock()

	n.tables[dmName] = table

	return nil
}

func (*node) Suspend(context.Context, string) error { return nil }

func (*node) Resume(context.Context, string) error { return nil }

func (n *node) ReplaceWithError(_ context.Context, dmName string) error {
	n.mu.Lock()
	defer n.mu.Unlock()

	n.events = append(n.events, "dm error")
	n.tables[dmName] = "0 8 error"

	return nil
}

func (n *node) log(event string) {
	n.mu.Lock()
	defer n.mu.Unlock()

	n.events = append(n.events, event)
}

func (n *node) seen() []string {
	n.mu.Lock()
	defer n.mu.Unlock()

	return slices.Clone(n.events)
}

type images struct{ got []string }

func (i *images) Create(_ context.Context, path string, _ int64) error {
	i.got = append(i.got, path)

	return nil
}

func (i *images) Allocation(_ context.Context, path string) (int64, error) {
	i.got = append(i.got, path)

	return int64(len(path)) << 20, nil
}

type prober struct{ health server.Health }

func (p prober) Probe(context.Context) server.Health { return p.health }

var errNoSocket = errors.New("no socket")

type rig struct {
	cli   *client.Client
	node  *node
	img   *images
	perms permit.Dir
	spec  supervisor.VolumeSpec
}

// serve runs the API on a socket in a short temporary directory: a unix
// socket path is limited to 108 bytes, which t.TempDir can exceed.
func serve(t *testing.T, health server.Health) *rig {
	t.Helper()

	root, err := os.MkdirTemp("", "qsd") //nolint:usetesting // t.TempDir can exceed sun_path
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() { _ = os.RemoveAll(root) })

	r := &rig{
		node:  &node{disks: map[string]int64{}, dms: map[string]*dm.Info{}, tables: map[string]string{}},
		img:   &images{},
		perms: permit.In(root),
		spec: supervisor.VolumeSpec{
			Spec:   daemon.Spec{Name: name, Image: image, Size: 10 * gib},
			DMName: dmName,
			Policy: supervisor.DefaultPolicy(11*gib, 4<<20),
		},
	}

	ctx, stop := context.WithCancel(context.Background())
	sup := &supervisor.Supervisor{
		Store: supervisor.Store{Root: root}, Permits: r.perms, Daemons: r.node, Host: r.node, DM: r.node,
		Layout: daemon.Layout{Root: root}, Retry: time.Hour, Poll: time.Hour, FastPoll: time.Hour,
		Stall: 50 * time.Millisecond, DaemonStall: 500 * time.Millisecond, QMPTimeout: 100 * time.Millisecond,
		// No opener ever holds a standby device here; the default would
		// disarm an armed one while a slow run is still between calls.
		DisarmAfter: time.Hour,
	}

	err = sup.Start(ctx)
	if err != nil {
		t.Fatal(err)
	}

	srv := &server.Server{Supervisor: sup, Images: r.img, Prober: prober{health: health}}
	sock := filepath.Join(root, server.SocketName)

	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "unix", sock)
	if err != nil {
		t.Fatalf("%v: %v", errNoSocket, err)
	}

	httpSrv := &http.Server{Handler: srv.Handler(), ReadHeaderTimeout: server.DefaultWait}

	go func() { _ = httpSrv.Serve(listener) }()

	t.Cleanup(func() {
		_ = httpSrv.Close()

		stop()
		sup.Shutdown(context.Background())
	})

	r.cli = client.New(sock)

	return r
}

func status(t *testing.T, err error) int {
	t.Helper()

	var apiErr *client.Error
	if !errors.As(err, &apiErr) || !errors.Is(err, client.ErrAPI) {
		t.Fatalf("not an API error: %v", err)
	}

	return apiErr.Status
}

// 5.3, 8.2, 8.3: the satellite grants the permit, asks for the volume
// and gets the consumer's device; it grows the virtual size with a
// repeat; it stops the volume in order.
func TestPutListStop(t *testing.T) {
	t.Parallel()

	r := serve(t, server.Health{})
	ctx := t.Context()

	_, err := r.cli.Put(ctx, &r.spec)
	if status(t, err) != http.StatusConflict {
		t.Fatalf("a volume without a permit: %v", err)
	}

	err = r.perms.Grant(name)
	if err != nil {
		t.Fatal(err)
	}

	path, err := r.cli.Put(ctx, &r.spec)
	if err != nil || path != "/dev/mapper/"+dmName {
		t.Fatalf("put: %q %v", path, err)
	}

	bigger := r.spec
	bigger.Size, bigger.Policy.MaxPhysical = 20*gib, 21*gib

	if _, err := r.cli.Put(ctx, &bigger); err != nil {
		t.Fatalf("grow: %v", err)
	}

	if _, err := r.cli.Put(ctx, &r.spec); status(t, err) != http.StatusConflict {
		t.Fatalf("shrink: %v", err)
	}

	list, err := r.cli.List(ctx)
	if err != nil || len(list) != 1 || !list[0].Running || list[0].DevicePath != path || !list[0].Permit {
		t.Fatalf("list %+v %v", list, err)
	}

	err = r.cli.Stop(ctx, name)
	if err != nil {
		t.Fatal(err)
	}

	if list, _ := r.cli.List(ctx); len(list) != 0 {
		t.Fatalf("still listed: %+v", list)
	}

	// The device goes behind a drain daemon, never the image one (X8).
	want := []string{"attach image", "dm create", "dm remove", "quit", "attach drain", "detach"}
	if got := r.node.seen(); !slices.Equal(got, want) {
		t.Fatalf("events %v, want %v", got, want)
	}

	// A second stop is not an error.
	if err := r.cli.Stop(ctx, name); err != nil {
		t.Fatal(err)
	}
}

// 8.4: a kill answers once the image is closed and leaves a drain
// daemon and the error target behind an open device.
func TestKill(t *testing.T) {
	t.Parallel()

	r := serve(t, server.Health{})
	ctx := t.Context()

	if err := r.perms.Grant(name); err != nil {
		t.Fatal(err)
	}

	if _, err := r.cli.Put(ctx, &r.spec); err != nil {
		t.Fatal(err)
	}

	r.node.mu.Lock()
	r.node.dms[dmName].OpenCount = 1
	r.node.mu.Unlock()

	if err := r.perms.Revoke(name); err != nil {
		t.Fatal(err)
	}

	if err := r.cli.Kill(ctx, name); err != nil {
		t.Fatal(err)
	}

	want := []string{"attach image", "dm create", "kill", "attach drain", "dm error"}
	if got := r.node.seen(); !slices.Equal(got, want) {
		t.Fatalf("events %v, want %v", got, want)
	}

	list, err := r.cli.List(ctx)
	if err != nil || len(list) != 1 || list[0].Kind != supervisor.KindTeardown || list[0].Blocked != "InUse" {
		t.Fatalf("list %+v %v", list, err)
	}

	// The device is open: an orderly stop is refused as a conflict.
	if err := r.cli.Stop(ctx, name); status(t, err) != http.StatusConflict {
		t.Fatalf("stop of an open device: %v", err)
	}
}

// 5.6: a newer pod asks for a volume with its generation: an equal one
// is refused as a conflict, a newer one gets the volume after its daemon
// quit, with the consumer's device left in place, and the pod takes no
// new volume after that.
func TestHandOver(t *testing.T) {
	t.Parallel()

	r := serve(t, server.Health{})
	ctx := t.Context()

	if err := r.perms.Grant(name); err != nil {
		t.Fatal(err)
	}

	if _, err := r.cli.Put(ctx, &r.spec); err != nil {
		t.Fatal(err)
	}

	if err := r.cli.Ready(ctx); err != nil {
		t.Fatalf("ready: %v", err)
	}

	if err := r.cli.HandOver(ctx, name, 0); status(t, err) != http.StatusConflict {
		t.Fatalf("a handover to the same generation: %v", err)
	}

	if err := r.cli.HandOver(ctx, name, 1); err != nil {
		t.Fatal(err)
	}

	want := []string{"attach image", "dm create", "quit"}
	if got := r.node.seen(); !slices.Equal(got, want) {
		t.Fatalf("events %v, want %v", got, want)
	}

	list, err := r.cli.List(ctx)
	if err != nil || len(list) != 0 {
		t.Fatalf("list %+v %v", list, err)
	}

	other := r.spec
	other.Name = "bsq-other"

	if _, err := r.cli.Put(ctx, &other); status(t, err) != http.StatusServiceUnavailable {
		t.Fatalf("a new volume after a handover: %v", err)
	}

	// A volume it never served is no error.
	if err := r.cli.HandOver(ctx, "bsq-unknown", 1); err != nil {
		t.Fatal(err)
	}
}

// QN6: the liveness answer is 204 while the supervisor works, also
// while a daemon does not answer its watcher: that daemon is killed
// instead.
func TestLive(t *testing.T) {
	t.Parallel()

	r := serve(t, server.Health{})
	ctx := t.Context()

	if err := r.cli.Live(ctx); err != nil {
		t.Fatalf("live without volumes: %v", err)
	}

	gate := make(chan struct{})
	r.node.mu.Lock()
	r.node.gate = gate
	r.node.mu.Unlock()

	if err := r.perms.Grant(name); err != nil {
		t.Fatal(err)
	}

	if _, err := r.cli.Put(ctx, &r.spec); err != nil {
		t.Fatal(err)
	}

	deadline := time.Now().Add(2 * time.Second)
	for !slices.Contains(r.node.seen(), "kill") {
		if time.Now().After(deadline) {
			t.Fatalf("the daemon that does not answer was not killed: %v", r.node.seen())
		}

		if err := r.cli.Live(ctx); err != nil {
			t.Fatalf("live while a daemon does not answer: %v", err)
		}

		time.Sleep(5 * time.Millisecond)
	}

	if err := r.cli.Live(ctx); err != nil {
		t.Fatalf("live after the kill: %v", err)
	}

	close(gate)
}

// 9.2: ?standby=true gives a served volume up and keeps the device;
// a later PUT takes the image back behind the same device.
func TestStandby(t *testing.T) {
	t.Parallel()

	r := serve(t, server.Health{})
	ctx := t.Context()

	if err := r.perms.Grant(name); err != nil {
		t.Fatal(err)
	}

	if _, err := r.cli.Put(ctx, &r.spec); err != nil {
		t.Fatal(err)
	}

	path, err := r.cli.Standby(ctx, &r.spec)
	if err != nil || path != "/dev/mapper/"+r.spec.DMName {
		t.Fatalf("standby: %q %v", path, err)
	}

	list, err := r.cli.List(ctx)
	if err != nil || len(list) != 1 || list[0].Kind != supervisor.KindStandby ||
		list[0].Standby != supervisor.StandbyArmed || list[0].Running {
		t.Fatalf("list %+v %v", list, err)
	}

	if _, err := r.cli.Put(ctx, &r.spec); err != nil {
		t.Fatal(err)
	}

	want := []string{"attach image", "dm create", "quit", "attach image"}
	if got := r.node.seen(); !slices.Equal(got, want) {
		t.Fatalf("events %v, want %v", got, want)
	}
}

// 8.2, before the job: the pod answers how much of a frozen layer's
// range the layer allocates; a relative path is refused.
func TestTheAllocationOfAnImage(t *testing.T) {
	t.Parallel()

	r := serve(t, server.Health{})

	got, err := r.cli.Allocation(t.Context(), "/dev/san_a/bsl_0000000b")
	if err != nil || got != int64(len("/dev/san_a/bsl_0000000b"))<<20 {
		t.Fatalf("allocation %d, %v", got, err)
	}

	if _, err := r.cli.Allocation(t.Context(), "relative"); status(t, err) != http.StatusBadRequest {
		t.Fatalf("relative path: %v", err)
	}
}

func TestBadRequests(t *testing.T) {
	t.Parallel()

	r := serve(t, server.Health{})
	ctx := t.Context()

	bad := r.spec
	bad.Image = "relative"

	if _, err := r.cli.Put(ctx, &bad); status(t, err) != http.StatusBadRequest {
		t.Fatalf("relative image: %v", err)
	}

	if list, _ := r.cli.List(ctx); len(list) != 0 {
		t.Fatalf("a refused spec was recorded: %+v", list)
	}

	if err := r.cli.Format(ctx, "/dev/san_a/pvc-2_00000", gib); err != nil ||
		!slices.Equal(r.img.got, []string{"/dev/san_a/pvc-2_00000"}) {
		t.Fatalf("format: %v %v", r.img.got, err)
	}

	if err := r.cli.Format(ctx, "relative", gib); status(t, err) != http.StatusBadRequest {
		t.Fatalf("a relative path was formatted: %v", err)
	}
}

func TestHealth(t *testing.T) {
	t.Parallel()

	good := server.Health{Modules: map[string]bool{"vduse": true}, QEMU: "qemu-storage-daemon version 10.0.0"}

	got, err := serve(t, good).cli.Health(t.Context())
	if err != nil || got.QEMU != good.QEMU {
		t.Fatalf("health %+v %v", got, err)
	}

	broken := server.Health{Modules: map[string]bool{"vduse": false}, Error: "kernel modules not loaded: vduse"}

	got, err = serve(t, broken).cli.Health(t.Context())
	if status(t, err) != http.StatusServiceUnavailable || got.Error != broken.Error || got.Modules["vduse"] {
		t.Fatalf("health %+v %v", got, err)
	}
}

// docs/shared-lun-qcow2.md 9.3: GET /v1/changes answers at once with a
// counter the caller has not seen, and waits for the next change with
// one it has.
func TestChanges(t *testing.T) {
	t.Parallel()

	r := serve(t, server.Health{})
	ctx := t.Context()

	seq, err := r.cli.Changes(ctx, 0)
	if err != nil || seq == 0 {
		t.Fatalf("changes: %d %v", seq, err)
	}

	got := make(chan uint64, 1)

	go func() {
		next, _ := r.cli.Changes(ctx, seq)
		got <- next
	}()

	select {
	case next := <-got:
		t.Fatalf("answered %d with nothing changed", next)
	case <-time.After(100 * time.Millisecond):
	}

	if err := r.perms.Grant(name); err != nil {
		t.Fatal(err)
	}

	if _, err := r.cli.Put(ctx, &r.spec); err != nil {
		t.Fatal(err)
	}

	select {
	case next := <-got:
		if next == seq {
			t.Fatalf("answered the same counter %d", next)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no answer after a change")
	}
}

// docs/shared-lun-qcow2.md 9.2: POST /v1/daemons/{name}/refuse turns an
// armed standby device back to refusing; an unknown volume is an error.
func TestRefuse(t *testing.T) {
	t.Parallel()

	r := serve(t, server.Health{})
	ctx := t.Context()

	if _, err := r.cli.Standby(ctx, &r.spec); err != nil {
		t.Fatal(err)
	}

	if err := r.cli.Refuse(ctx, r.spec.Name); err != nil {
		t.Fatal(err)
	}

	list, err := r.cli.List(ctx)
	if err != nil || len(list) != 1 || list[0].Standby != supervisor.StandbyRefusing {
		t.Fatalf("list %+v %v", list, err)
	}

	if err := r.cli.Refuse(ctx, "pvc-unknown_00000"); err == nil {
		t.Fatal("refused an unknown volume")
	}
}
