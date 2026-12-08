// SPDX-License-Identifier: Apache-2.0

package supervisor

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/cozystack/blockstor/pkg/qsd/daemon"
	"github.com/cozystack/blockstor/pkg/qsd/qmp"
	"github.com/cozystack/blockstor/pkg/qsd/qmp/qmptest"
)

// qemuStand is a real qemu-storage-daemon, where one is installed, on
// qcow2 files of a scratch directory. The vduse export is replaced by an
// NBD export with the same id, since VDUSE is the e2e test's.
type qemuStand struct {
	t   *testing.T
	dir string
	img string
}

func newQEMUStand(t *testing.T) *qemuStand {
	t.Helper()

	if _, err := exec.LookPath("qemu-storage-daemon"); err != nil {
		t.Skip("no qemu-storage-daemon on PATH")
	}

	img, err := exec.LookPath("qemu-img")
	if err != nil {
		t.Skip("no qemu-img on PATH")
	}

	dir, err := qmptest.ShortTempDir()
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() { _ = os.RemoveAll(dir) })

	return &qemuStand{t: t, dir: dir, img: img}
}

// image creates an empty qcow2 image.
func (s *qemuStand) image(name string) string {
	s.t.Helper()

	path := filepath.Join(s.dir, name)

	out, err := exec.CommandContext(s.t.Context(), s.img, "create", "-q", "-f", "qcow2", path, "4M").CombinedOutput()
	if err != nil {
		s.t.Fatalf("qemu-img: %v: %s", err, out)
	}

	return path
}

// start launches a daemon on spec's graph and returns a volume that
// serves spec with it, as one started from the record.
func (s *qemuStand) start(spec *daemon.Spec) *volume {
	s.t.Helper()

	args, err := spec.Args(daemon.Layout{Root: s.dir})
	if err != nil {
		s.t.Fatal(err)
	}

	var blockdevs []string

	for i := 0; i+1 < len(args); i++ {
		if args[i] == "--blockdev" {
			blockdevs = append(blockdevs, args[i], args[i+1])
		}
	}

	sock := filepath.Join(s.dir, "m.sock")
	ctx, cancel := context.WithCancel(context.Background())
	cmd := exec.CommandContext(ctx, "qemu-storage-daemon", append(blockdevs,
		"--nbd-server", "addr.type=unix,addr.path="+filepath.Join(s.dir, "nbd.sock"),
		"--export", "type=nbd,id="+daemon.ExportID+",node-name="+daemon.NodeFormat+",writable=on",
		"--chardev", "socket,id=m,path="+sock+",server=on,wait=off", "--monitor", "chardev=m")...)

	if err := cmd.Start(); err != nil {
		cancel()
		s.t.Fatal(err)
	}

	handle := qemuHandle{exited: make(chan struct{})}

	go func() {
		_ = cmd.Wait()

		close(handle.exited)
	}()

	s.t.Cleanup(func() {
		cancel()
		<-handle.exited
	})

	handle.cli = dialQEMU(s.t, sock)

	vol := &volume{
		sup:    &Supervisor{Store: Store{Root: s.dir}, Daemons: qemuDaemons{}},
		handle: handle,
		rec:    Record{Spec: VolumeSpec{Spec: *spec}},
	}
	vol.startedGraph()

	return vol
}

// 5.2 against a real daemon: one launched on a chain, then switched twice
// to a new top by switchTop, reads back as the recorded graph each time,
// so followRecord keeps the daemon instead of restarting it.
func TestQEMUSwitchedGraphReadsBackAsRecorded(t *testing.T) {
	s := newQEMUStand(t)
	spec := daemon.Spec{
		Name: "bsq-v", Image: s.image("t0"), Size: 4 << 20, Driver: daemon.DriverFile, AIO: daemon.AIOThreads,
		Backing: []daemon.Layer{{ID: "0000000a", Image: s.image("a")}},
	}
	vol := s.start(&spec)

	for step := 1; step <= 2; step++ {
		next := vol.rec.Spec.Spec
		next.Image = s.image("t" + strconv.Itoa(step))
		next.Backing = append(slices.Clone(next.Backing), daemon.Layer{ID: "0000000" + strconv.Itoa(step), Image: spec.Image})
		vol.rec.Spec.Spec, spec = next, next

		if err := vol.switchTop(t.Context(), vol.live()); err != nil {
			t.Fatalf("switch %d: %v", step, err)
		}

		if err := vol.verifyGraph(t.Context(), vol.live()); err != nil {
			t.Fatalf("switch %d: %v", step, err)
		}
	}

	if g := vol.liveStatus(); !g.Live || g.Top != spec.Image {
		t.Fatalf("graph %+v after the switches", g)
	}
}

// 8.2 against a real daemon: driveMerge streams the last layer into the
// top, dismisses the concluded job before it reads the graph back (the
// daemon crashes on a read of the named nodes while a concluded stream
// job waits), deletes the layer's nodes and verifies the graph without
// it; the daemon is still running afterwards.
func TestQEMUAStreamIsDismissedBeforeTheGraphIsRead(t *testing.T) {
	s := newQEMUStand(t)
	spec := daemon.Spec{
		Name: "bsq-v", Image: s.image("t"), Size: 4 << 20, Driver: daemon.DriverFile, AIO: daemon.AIOThreads,
		Backing: []daemon.Layer{{ID: "0000000a", Image: s.image("a")}, {ID: "0000000b", Image: s.image("b")}},
	}
	vol := s.start(&spec)
	vol.rec.Spec.Merge = &MergeSpec{Kind: MergeStream, Layer: "0000000b"}

	for deadline := time.Now().Add(10 * time.Second); vol.mergeStatus() == nil || vol.mergeStatus().State != MergeDone; {
		if err := vol.driveMerge(t.Context()); err != nil {
			t.Fatal(err)
		}

		if !running(vol.handle) {
			t.Fatal("the daemon exited")
		}

		if time.Now().After(deadline) {
			t.Fatalf("the merge did not complete: %+v", vol.mergeStatus())
		}

		time.Sleep(20 * time.Millisecond)
	}

	running := vol.live()
	if !running.verified || len(running.spec.Backing) != 1 || running.spec.Backing[0].ID != "0000000a" {
		t.Fatalf("running graph %+v", running.spec)
	}

	nodes, err := running.handle.QMP().QueryNamedBlockNodes(t.Context())
	if err != nil {
		t.Fatal(err)
	}

	if slices.ContainsFunc(nodes, func(n qmp.BlockNode) bool { return n.NodeName == daemon.LayerFormat("0000000b") }) {
		t.Fatal("the streamed layer's nodes are still open")
	}

	// The record catches up: the daemon serves it as it is.
	vol.rec.Spec.Backing = vol.rec.Spec.Backing[:1]
	if !sameGraph(&running.spec, &vol.rec.Spec.Spec) {
		t.Fatalf("running %+v, record %+v", running.spec, vol.rec.Spec.Spec)
	}
}

// qemuDaemons quits the stand's daemon through its monitor; the stand
// starts it, and nothing attaches or detaches a device.
type qemuDaemons struct{ Daemons }

func (qemuDaemons) Quit(ctx context.Context, handle Handle) error {
	h, _ := handle.(qemuHandle)

	return h.cli.Quit(ctx) //nolint:wrapcheck // the stand's own answer
}

func (qemuDaemons) Kill(Handle) {}

// qemuHandle is a running daemon reached by its monitor only.
type qemuHandle struct {
	cli    *qmp.Client
	exited chan struct{}
}

func (h qemuHandle) Exited() <-chan struct{}             { return h.exited }
func (qemuHandle) ExitErr() error                        { return nil }
func (h qemuHandle) QMP() QMP                            { return h.cli }
func (qemuHandle) Subscribe() (<-chan qmp.Event, func()) { return nil, func() {} }

func dialQEMU(t *testing.T, sock string) *qmp.Client {
	t.Helper()

	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		cli, err := qmp.Dial(ctx, sock)

		cancel()

		if err == nil {
			t.Cleanup(func() { _ = cli.Close() })

			return cli
		}

		if time.Now().After(deadline) {
			t.Fatalf("no QMP socket: %v", err)
		}
	}
}
