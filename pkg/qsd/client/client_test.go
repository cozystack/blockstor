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

	"github.com/cozystack/blockstor/pkg/qsd/client"
	"github.com/cozystack/blockstor/pkg/qsd/daemon"
	"github.com/cozystack/blockstor/pkg/qsd/qmp"
	"github.com/cozystack/blockstor/pkg/qsd/server"
	"github.com/cozystack/blockstor/pkg/qsd/supervisor"
)

type handle struct {
	exited chan struct{}
	mon    *monitor
}

func (h *handle) Exited() <-chan struct{} { return h.exited }

func (h *handle) Monitor() server.Monitor { return h.mon }

type monitor struct{ resized []string }

func (*monitor) QueryNodeStats(context.Context) ([]qmp.BlockStats, error) {
	var proto, other qmp.BlockStats

	proto.NodeName = daemon.NodeProtocol
	proto.Stats.WrHighestOffset = 7 << 20
	other.NodeName = daemon.NodeFormat
	other.Stats.WrHighestOffset = 9 << 20

	return []qmp.BlockStats{other, proto}, nil
}

func (m *monitor) BlockResize(_ context.Context, node string, size int64) error {
	m.resized = append(m.resized, fmt.Sprintf("%s=%d", node, size))

	return nil
}

type driver struct {
	mu     sync.Mutex
	events []string
	mon    *monitor
}

func (d *driver) Attach(_ context.Context, spec *daemon.Spec) (supervisor.Handle, error) {
	d.log("attach " + spec.Name)

	return &handle{exited: make(chan struct{}), mon: d.mon}, nil
}

func (d *driver) Detach(context.Context, supervisor.Handle) error {
	d.log("detach")

	return nil
}

func (d *driver) Kill(supervisor.Handle) error {
	d.log("kill")

	return nil
}

func (d *driver) log(event string) {
	d.mu.Lock()
	defer d.mu.Unlock()

	d.events = append(d.events, event)
}

type disks struct{}

func (disks) WaitBlockDevice(_ context.Context, name string) (string, error) {
	return "/dev/vd-" + name, nil
}

type images struct{ got []string }

func (i *images) Create(_ context.Context, path string, _ int64) error {
	i.got = append(i.got, path)

	return nil
}

var errNoSocket = errors.New("no socket")

// serve runs the API on a socket in a short temporary directory: a unix
// socket path is limited to 108 bytes, which t.TempDir can exceed.
func serve(t *testing.T) (*client.Client, *driver, *images, string) {
	t.Helper()

	root, err := os.MkdirTemp("", "qsd") //nolint:usetesting // t.TempDir can exceed sun_path
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() { _ = os.RemoveAll(root) })

	drv := &driver{mon: &monitor{}}
	img := &images{}
	src := server.DirSource{Root: root}
	srv := &server.Server{
		Source: src, Supervisor: &supervisor.Supervisor{Source: src, Driver: drv}, Disks: disks{}, Images: img,
	}

	sock := filepath.Join(root, server.SocketName)

	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "unix", sock)
	if err != nil {
		t.Fatalf("%v: %v", errNoSocket, err)
	}

	httpSrv := &http.Server{Handler: srv.Handler(), ReadHeaderTimeout: server.DefaultWait}

	go func() { _ = httpSrv.Serve(listener) }()

	t.Cleanup(func() { _ = httpSrv.Close() })

	return client.New(sock), drv, img, root
}

// 7.1: the satellite starts a daemon and gets its disk; the daemon stays
// in the desired set until it is stopped, so a restarted supervisor
// would bring it back; a kill does not go through the orderly detach.
func TestStartStopKill(t *testing.T) {
	t.Parallel()

	cli, drv, img, root := serve(t)
	ctx := t.Context()
	spec := &daemon.Spec{Name: "bsq-pvc-1", Image: "/dev/san_a/pvc-1_00000"}

	disk, err := cli.Start(ctx, spec)
	if err != nil || disk != "/dev/vd-bsq-pvc-1" {
		t.Fatalf("start: %q %v", disk, err)
	}

	desired, err := server.DirSource{Root: root}.Desired(ctx)
	if err != nil || len(desired) != 1 || desired[0].Image != spec.Image {
		t.Fatalf("desired %+v %v", desired, err)
	}

	list, err := cli.List(ctx)
	if err != nil || len(list) != 1 || !list[0].Running {
		t.Fatalf("list %+v %v", list, err)
	}

	// 6.3: the growth loop reads the protocol node, not the qcow2 one.
	highest, err := cli.Highest(ctx, spec.Name)
	if err != nil || highest != 7<<20 {
		t.Fatalf("highest %d %v", highest, err)
	}

	err = cli.Resize(ctx, spec.Name, 2<<30)
	if err != nil || !slices.Equal(drv.mon.resized, []string{"fmt=2147483648"}) {
		t.Fatalf("resize %v %v", drv.mon.resized, err)
	}

	err = cli.Stop(ctx, spec.Name)
	if err != nil {
		t.Fatal(err)
	}

	if _, err := cli.Highest(ctx, spec.Name); !errors.Is(err, client.ErrAPI) {
		t.Fatalf("a stopped daemon answered: %v", err)
	}

	_, err = cli.Start(ctx, spec)
	if err != nil {
		t.Fatal(err)
	}

	err = cli.Kill(ctx, spec.Name)
	if err != nil {
		t.Fatal(err)
	}

	if desired, _ := (server.DirSource{Root: root}).Desired(ctx); len(desired) != 0 {
		t.Fatalf("still desired after the kill: %+v", desired)
	}

	want := []string{"attach bsq-pvc-1", "detach", "attach bsq-pvc-1", "kill"}
	if !slices.Equal(drv.events, want) {
		t.Fatalf("events %v, want %v", drv.events, want)
	}

	err = cli.Format(ctx, "/dev/san_a/pvc-2_00000", 1<<30)
	if err != nil || !slices.Equal(img.got, []string{"/dev/san_a/pvc-2_00000"}) {
		t.Fatalf("format: %v %v", img.got, err)
	}

	err = cli.Format(ctx, "relative", 1<<30)
	if !errors.Is(err, client.ErrAPI) {
		t.Fatalf("a relative path was formatted: %v", err)
	}
}

// A spec that cannot be launched is refused and not recorded.
func TestStartRefusesABadSpec(t *testing.T) {
	t.Parallel()

	cli, _, _, root := serve(t)

	_, err := cli.Start(t.Context(), &daemon.Spec{Name: "bad", Image: "relative"})
	if !errors.Is(err, client.ErrAPI) {
		t.Fatalf("err %v", err)
	}

	if desired, _ := (server.DirSource{Root: root}).Desired(t.Context()); len(desired) != 0 {
		t.Fatalf("a refused spec was recorded: %+v", desired)
	}
}
