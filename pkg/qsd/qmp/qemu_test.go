// SPDX-License-Identifier: Apache-2.0

package qmp_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/cozystack/blockstor/pkg/qsd/qmp"
	"github.com/cozystack/blockstor/pkg/qsd/qmp/qmptest"
)

const kib64 = 64 << 10

// syncBuf is the daemon's output, written by exec's copier.
type syncBuf struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuf) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	_, _ = b.buf.Write(p) // a bytes.Buffer write returns no error

	return len(p), nil
}

func (b *syncBuf) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()

	return b.buf.String()
}

// qemuChain is a qcow2 chain base <- mid <- top in files, each image
// written with its own pattern in its own 64 KiB: base at 0, mid at
// 64 KiB, top at 128 KiB; mid also overwrites base's cluster.
type qemuChain struct {
	dir            string
	base, mid, top string
}

func tool(t *testing.T, name string) string {
	t.Helper()

	bin, err := exec.LookPath(name)
	if err != nil {
		t.Skipf("no %s on PATH", name)
	}

	return bin
}

func run(t *testing.T, bin string, args ...string) {
	t.Helper()

	out, err := exec.CommandContext(t.Context(), bin, args...).CombinedOutput()
	if err != nil {
		t.Fatalf("%s %v: %v: %s", filepath.Base(bin), args, err, out)
	}
}

func newQEMUChain(t *testing.T) *qemuChain {
	t.Helper()

	img, io := tool(t, "qemu-img"), tool(t, "qemu-io")

	dir, err := qmptest.ShortTempDir()
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() { _ = os.RemoveAll(dir) })

	c := &qemuChain{
		dir: dir, base: filepath.Join(dir, "base.qcow2"),
		mid: filepath.Join(dir, "mid.qcow2"), top: filepath.Join(dir, "top.qcow2"),
	}

	run(t, img, "create", "-q", "-f", "qcow2", c.base, "4M")
	run(t, io, "-c", fmt.Sprintf("write -P 1 0 %d", kib64), c.base)
	run(t, img, "create", "-q", "-f", "qcow2", "-b", c.base, "-F", "qcow2", c.mid)
	run(t, io, "-c", fmt.Sprintf("write -P 2 0 %d", 2*kib64), c.mid)
	run(t, img, "create", "-q", "-f", "qcow2", "-b", c.mid, "-F", "qcow2", c.top)
	run(t, io, "-c", fmt.Sprintf("write -P 3 %d %d", 2*kib64, kib64), c.top)

	return c
}

// start runs a storage daemon on the chain the way the supervisor opens
// one: explicit backing links, frozen layers read-only.
func (c *qemuChain) start(t *testing.T) *qmp.Client {
	t.Helper()

	bin := tool(t, "qemu-storage-daemon")
	sock := filepath.Join(c.dir, "q.sock")

	node := func(name, file, backing string, readOnly bool) string {
		opts := map[string]any{
			"driver": "qcow2", "node-name": name, "read-only": readOnly,
			"file": map[string]any{"driver": "file", "filename": file},
		}
		if backing == "" {
			opts["backing"] = nil
		} else {
			opts["backing"] = backing
		}

		buf, err := json.Marshal(opts)
		if err != nil {
			t.Fatal(err)
		}

		return string(buf)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cmd := exec.CommandContext(ctx, bin,
		"--chardev", "socket,id=m,path="+sock+",server=on,wait=off", "--monitor", "chardev=m",
		"--blockdev", node("fmt-base", c.base, "", true),
		"--blockdev", node("fmt-mid", c.mid, "fmt-base", true),
		"--blockdev", node("fmt", c.top, "fmt-mid", false))

	var stderr syncBuf

	cmd.Stdout, cmd.Stderr = &stderr, &stderr

	if err := cmd.Start(); err != nil {
		cancel()
		t.Fatal(err)
	}

	t.Cleanup(func() {
		cancel()
		_ = cmd.Wait()

		if t.Failed() {
			t.Logf("qemu-storage-daemon: %s", stderr.String())
		}
	})

	var cli *qmp.Client

	for deadline := time.Now().Add(5 * time.Second); ; {
		dctx, dcancel := context.WithTimeout(context.Background(), time.Second)
		got, err := qmp.Dial(dctx, sock)

		dcancel()

		if err == nil {
			cli = got

			break
		}

		if time.Now().After(deadline) {
			t.Fatalf("no QMP socket: %v", err)
		}

		time.Sleep(20 * time.Millisecond)
	}

	t.Cleanup(func() { _ = cli.Close() })

	return cli
}

// depth is the backing depth the daemon reports for the node name.
func depth(t *testing.T, cli *qmp.Client, name string) int {
	t.Helper()

	nodes, err := cli.QueryNamedBlockNodes(t.Context())
	if err != nil {
		t.Fatal(err)
	}

	for _, n := range nodes {
		if n.NodeName == name {
			return n.BackingDepth
		}
	}

	t.Fatalf("no node %s", name)

	return 0
}

// The graph read back reports each node's backing depth (verifyGraph
// compares it with the recorded chain).
func TestQEMUNamedNodesReportTheBackingDepth(t *testing.T) {
	cli := newQEMUChain(t).start(t)

	for name, want := range map[string]int{"fmt": 2, "fmt-mid": 1, "fmt-base": 0} {
		if d := depth(t, cli, name); d != want {
			t.Fatalf("%s: backing depth %d, want %d", name, d, want)
		}
	}
}
