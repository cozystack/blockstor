// SPDX-License-Identifier: Apache-2.0

package supervisor

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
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
		Backing: []daemon.Layer{
			{ID: "00000009", Image: s.image("z")}, {ID: "0000000a", Image: s.image("a")}, {ID: "0000000b", Image: s.image("b")},
		},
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
	if !running.verified || len(running.spec.Backing) != 2 || running.spec.Backing[1].ID != "0000000a" {
		t.Fatalf("running graph %+v", running.spec)
	}

	nodes, err := running.handle.QMP().QueryNamedBlockNodes(t.Context())
	if err != nil {
		t.Fatal(err)
	}

	if slices.ContainsFunc(nodes, func(n qmp.BlockNode) bool { return n.NodeName == daemon.LayerFormat("0000000b") }) {
		t.Fatal("the streamed layer's nodes are still open")
	}

	// The top's header links the base by its device path (S4), not by
	// QEMU's description of the base's graph.
	if got := s.backingLink(spec.Image); got != spec.Backing[1].Image {
		t.Fatalf("the top's backing link is %q, want %q", got, spec.Backing[1].Image)
	}

	// The record catches up: the daemon serves it as it is.
	vol.rec.Spec.Backing = vol.rec.Spec.Backing[:2]
	if !sameGraph(&running.spec, &vol.rec.Spec.Spec) {
		t.Fatalf("running %+v, record %+v", running.spec, vol.rec.Spec.Spec)
	}
}

// backingLink is the backing link in the header of the qcow2 image on
// path, read sharing it with the daemon that has it open.
func (s *qemuStand) backingLink(path string) string {
	s.t.Helper()

	out, err := exec.CommandContext(s.t.Context(), s.img, "info", "-U", "--output=json", "-f", "qcow2", path).Output()
	if err != nil {
		s.t.Fatalf("qemu-img info %s: %v", path, err)
	}

	var info struct {
		BackingFilename string `json:"backing-filename"` //nolint:tagliatelle // qemu-img spells its keys in kebab case.
	}

	if err := json.Unmarshal(out, &info); err != nil {
		s.t.Fatalf("qemu-img info %s: %v: %s", path, err, out)
	}

	return info.BackingFilename
}

// qemuIO runs qemu-io on a qcow2 image alone, sharing it with the
// daemon that has it open.
func (s *qemuStand) qemuIO(path, command string, readOnly bool) {
	s.t.Helper()

	io, err := exec.LookPath("qemu-io")
	if err != nil {
		s.t.Skip("no qemu-io on PATH")
	}

	args := []string{"-f", "qcow2", "-c", command, path}
	if readOnly {
		args = append([]string{"-r", "-U"}, args...)
	}

	out, err := exec.CommandContext(s.t.Context(), io, args...).CombinedOutput()
	if err != nil || strings.Contains(string(out), "Pattern verification failed") {
		s.t.Fatalf("qemu-io %s %q: %v: %s", path, command, err, out)
	}
}

// Z2, 8.2 against a real daemon: an intermediate commit on the graph as
// the product opens it, every frozen layer read-only down to its
// protocol node. QEMU's own reopen of the base does not reach the base's
// protocol node, and the commit would fail at its start with "Block node
// is read-only"; driveMerge reopens the base, and the frozen layer
// above the committed one when there is one, read-write first. The
// commit completes, the base alone holds what the committed layer had,
// and every layer left is read-only again, protocol node included.
func TestQEMUAnIntermediateCommitOnTheProductGraph(t *testing.T) {
	const mib = 1 << 20

	for _, tc := range []struct {
		name string
		// above: a frozen layer between the committed one and the top.
		above bool
		// switched: the daemon was started on the bottom layer and froze
		// every other by a switch, so the layers keep a top's nodes.
		switched bool
		// below: the base has a layer of its own under it, so QEMU's
		// description of the base names a backing too.
		below bool
	}{
		{"top above", false, false, false},
		{"frozen layer above", true, false, false},
		{"layers a switch froze", true, true, false},
		{"base over a layer", true, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newQEMUStand(t)
			layers := []daemon.Layer{{ID: "0000000a", Image: s.image("a")}, {ID: "0000000b", Image: s.image("b")}}

			if tc.above {
				layers = append(layers, daemon.Layer{ID: "0000000c", Image: s.image("c")})
				s.qemuIO(layers[2].Image, "write -P 0x44 3M 1M", false)
			}

			s.qemuIO(layers[0].Image, "write -P 0x11 0 1M", false)
			s.qemuIO(layers[1].Image, "write -P 0x22 1M 1M", false)

			// base is the index of the commit's base, layer a.
			base := 0
			if tc.below {
				layers = append([]daemon.Layer{{ID: "00000009", Image: s.image("z")}}, layers...)
				base = 1
			}

			spec := daemon.Spec{
				Name: "bsq-v", Image: s.image("t"), Size: 4 * mib, Driver: daemon.DriverFile, AIO: daemon.AIOThreads,
				Backing: layers,
			}

			var vol *volume

			if !tc.switched {
				vol = s.start(&spec)
			} else {
				first := spec
				first.Image, first.Backing = layers[0].Image, nil
				vol = s.start(&first)

				for i := 1; i <= len(layers); i++ {
					vol.rec.Spec.Image, vol.rec.Spec.Backing = spec.Image, slices.Clone(layers[:i])
					if i < len(layers) {
						vol.rec.Spec.Image = layers[i].Image
					}

					if err := vol.switchTop(t.Context(), vol.live()); err != nil {
						t.Fatalf("switch %d: %v", i, err)
					}

					if err := vol.verifyGraph(t.Context(), vol.live()); err != nil {
						t.Fatalf("switch %d: %v", i, err)
					}
				}
			}

			vol.rec.Spec.Merge = &MergeSpec{Kind: MergeCommit, Layer: "0000000a", Into: "0000000b"}

			for deadline := time.Now().Add(10 * time.Second); vol.mergeStatus() == nil || vol.mergeStatus().State != MergeDone; {
				if err := vol.driveMerge(t.Context()); err != nil {
					t.Fatal(err)
				}

				if st := vol.mergeStatus(); st != nil && st.State == MergeFailed {
					t.Fatalf("the commit failed: %s", st.Error)
				}

				if time.Now().After(deadline) {
					t.Fatalf("the commit did not complete: %+v", vol.mergeStatus())
				}

				time.Sleep(20 * time.Millisecond)
			}

			nodes, err := vol.live().handle.QMP().QueryNamedBlockNodes(t.Context())
			if err != nil {
				t.Fatal(err)
			}

			ro := map[string]bool{}
			for _, n := range nodes {
				ro[n.NodeName] = n.ReadOnly
			}

			if _, ok := ro[daemon.LayerFormat("0000000b")]; ok {
				t.Fatal("the committed layer's nodes are still open")
			}

			if len(vol.live().layers) != len(layers)-1 {
				t.Fatalf("running layers %+v", vol.live().layers)
			}

			for _, pair := range vol.live().layers {
				if !ro[pair.protocol] || !ro[pair.format] {
					t.Fatalf("the layer of %s is writable after the commit: %v", pair.format, ro)
				}
			}

			s.qemuIO(layers[base].Image, "read -P 0x11 0 1M", true)
			s.qemuIO(layers[base].Image, "read -P 0x22 1M 1M", true)

			// The image above the committed layer links the base by its
			// device path (S4), not by QEMU's description of its graph.
			above := spec.Image
			if tc.above {
				above = layers[base+2].Image
			}

			if got := s.backingLink(above); got != layers[base].Image {
				t.Fatalf("the backing link of %s is %q, want %q", above, got, layers[base].Image)
			}
		})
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
