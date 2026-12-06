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

// 5.2 against a real qemu-storage-daemon, where one is installed: a
// daemon launched on a chain, then switched twice to a new top by the
// QMP steps of switchTop, reads back as the recorded graph each time,
// so followRecord keeps the daemon instead of restarting it. The vduse
// export is replaced by an NBD export with the same id, since VDUSE is
// the e2e test's.
func TestQEMUSwitchedGraphReadsBackAsRecorded(t *testing.T) {
	bin, err := exec.LookPath("qemu-storage-daemon")
	if err != nil {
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

	image := func(name string) string {
		path := filepath.Join(dir, name)

		out, err := exec.CommandContext(t.Context(), img, "create", "-q", "-f", "qcow2", path, "4M").CombinedOutput()
		if err != nil {
			t.Fatalf("qemu-img: %v: %s", err, out)
		}

		return path
	}

	spec := daemon.Spec{
		Name: "bsq-v", Image: image("t0"), Size: 4 << 20, Driver: daemon.DriverFile, AIO: daemon.AIOThreads,
		Backing: []daemon.Layer{{ID: "0000000a", Image: image("a")}},
	}

	args, err := spec.Args(daemon.Layout{Root: dir})
	if err != nil {
		t.Fatal(err)
	}

	var blockdevs []string

	for i := 0; i+1 < len(args); i++ {
		if args[i] == "--blockdev" {
			blockdevs = append(blockdevs, args[i], args[i+1])
		}
	}

	sock := filepath.Join(dir, "m.sock")
	ctx, cancel := context.WithCancel(context.Background())
	cmd := exec.CommandContext(ctx, bin, append(blockdevs,
		"--nbd-server", "addr.type=unix,addr.path="+filepath.Join(dir, "nbd.sock"),
		"--export", "type=nbd,id="+daemon.ExportID+",node-name="+daemon.NodeFormat+",writable=on",
		"--chardev", "socket,id=m,path="+sock+",server=on,wait=off", "--monitor", "chardev=m")...)

	if err := cmd.Start(); err != nil {
		cancel()
		t.Fatal(err)
	}

	t.Cleanup(func() {
		cancel()
		_ = cmd.Wait()
	})

	vol := &volume{
		sup:    &Supervisor{Store: Store{Root: dir}},
		handle: qemuHandle{dialQEMU(t, sock)},
		rec:    Record{Spec: VolumeSpec{Spec: spec}},
	}
	vol.startedGraph()

	for step := 1; step <= 2; step++ {
		next := vol.rec.Spec.Spec
		next.Image = image("t" + strconv.Itoa(step))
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

// qemuHandle is a running daemon reached by its monitor only.
type qemuHandle struct{ cli *qmp.Client }

func (qemuHandle) Exited() <-chan struct{}               { return nil }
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
