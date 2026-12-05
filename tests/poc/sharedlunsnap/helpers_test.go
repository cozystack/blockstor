//go:build linux && snappoc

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

package sharedlunsnap_test

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/cozystack/blockstor/pkg/qsd/qmp"
)

const (
	mib     = int64(1) << 20
	timeout = 30 * time.Second
)

func scratch(t *testing.T) string {
	t.Helper()

	dir := os.Getenv("SNAPPOC_DIR")
	if dir == "" {
		t.Skip("SNAPPOC_DIR not set")
	}

	sub := filepath.Join(dir, t.Name())
	_ = os.RemoveAll(sub)

	if err := os.MkdirAll(sub, 0o700); err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() { _ = os.RemoveAll(sub) })

	return sub
}

// run runs a command on this node and fails the test when it fails.
func run(t *testing.T, name string, args ...string) string {
	t.Helper()

	out, err := try(name, args...)
	if err != nil {
		t.Fatalf("%s %s: %v\n%s", name, strings.Join(args, " "), err, out)
	}

	return out
}

// try runs a command on this node and returns its output and error.
func try(name string, args ...string) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	out, err := exec.CommandContext(ctx, name, args...).CombinedOutput()

	return string(out), err
}

// qsd is one qemu-storage-daemon with its QMP socket.
type qsd struct {
	t   *testing.T
	cmd *exec.Cmd
	qmp *qmp.Client
	dir string
}

// startQSD starts a daemon with a QMP monitor and an NBD server on unix
// sockets in dir.
func startQSD(t *testing.T, dir string) *qsd {
	t.Helper()

	sock := filepath.Join(dir, "qmp.sock")
	cmd := exec.CommandContext(context.Background(), "qemu-storage-daemon",
		"--chardev", "socket,id=qmp0,path="+sock+",server=on,wait=off",
		"--monitor", "chardev=qmp0",
		"--nbd-server", "addr.type=unix,addr.path="+filepath.Join(dir, "nbd.sock"))
	cmd.Stdout, cmd.Stderr = os.Stderr, os.Stderr

	if err := cmd.Start(); err != nil {
		t.Fatalf("start qemu-storage-daemon: %v", err)
	}

	d := &qsd{t: t, cmd: cmd, dir: dir}
	t.Cleanup(d.stop)

	deadline := time.Now().Add(timeout)
	for {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		cli, err := qmp.Dial(ctx, sock)

		cancel()

		if err == nil {
			d.qmp = cli

			return d
		}

		if time.Now().After(deadline) {
			t.Fatalf("QMP socket: %v", err)
		}

		time.Sleep(100 * time.Millisecond)
	}
}

func (d *qsd) stop() {
	if d.qmp != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_ = d.qmp.Execute(ctx, "quit", nil, nil)

		cancel()

		_ = d.qmp.Close()
	}

	done := make(chan struct{})

	go func() {
		_ = d.cmd.Wait()

		close(done)
	}()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		_ = d.cmd.Process.Kill()
	}
}

// exec runs a QMP command and returns its error.
func (d *qsd) exec(command string, args any) error {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	err := d.qmp.Execute(ctx, command, args, nil)
	if err != nil {
		return fmt.Errorf("%s: %w", command, err)
	}

	return nil
}

// must runs a QMP command and fails the test when it fails.
func (d *qsd) must(command string, args any) {
	d.t.Helper()

	if err := d.exec(command, args); err != nil {
		b, _ := json.Marshal(args)
		d.t.Fatalf("%s %s: %v", command, b, err)
	}
}

// export exports node over the daemon's NBD server and returns the URI
// qemu-io reads it through.
func (d *qsd) export(node string, writable bool) string {
	d.t.Helper()

	d.must("block-export-add", map[string]any{
		"type": "nbd", "id": "exp-" + node, "node-name": node, "name": node, "writable": writable,
	})

	return "nbd+unix:///" + node + "?socket=" + filepath.Join(d.dir, "nbd.sock")
}

func (d *qsd) unexport(node string) {
	d.t.Helper()

	d.must("block-export-del", map[string]any{"id": "exp-" + node, "mode": "hard"})

	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		var exports []map[string]any

		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		err := d.qmp.Execute(ctx, "query-block-exports", nil, &exports)

		cancel()

		if err != nil {
			d.t.Fatal(err)
		}

		if len(exports) == 0 {
			return
		}

		time.Sleep(100 * time.Millisecond)
	}

	d.t.Fatalf("export of %s not gone", node)
}

// waitJob waits for a job started with auto-dismiss off to conclude,
// dismisses it and returns its error string ("" for success).
func (d *qsd) waitJob(id string) string {
	d.t.Helper()

	deadline := time.Now().Add(5 * time.Minute)
	for time.Now().Before(deadline) {
		var jobs []struct {
			ID     string `json:"id"`
			Status string `json:"status"`
			Error  string `json:"error"`
		}

		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		err := d.qmp.Execute(ctx, "query-jobs", nil, &jobs)

		cancel()

		if err != nil {
			d.t.Fatal(err)
		}

		for _, job := range jobs {
			if job.ID == id && job.Status == "concluded" {
				d.must("job-dismiss", map[string]any{"id": id})

				return job.Error
			}
		}

		time.Sleep(200 * time.Millisecond)
	}

	d.t.Fatalf("job %s did not conclude", id)

	return ""
}

// nodes returns query-named-block-nodes, flat.
func (d *qsd) nodes() map[string]map[string]any {
	d.t.Helper()

	var list []map[string]any

	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	if err := d.qmp.Execute(ctx, "query-named-block-nodes", map[string]any{"flat": true}, &list); err != nil {
		d.t.Fatal(err)
	}

	out := map[string]map[string]any{}

	for _, n := range list {
		name, _ := n["node-name"].(string)
		out[name] = n
	}

	return out
}

// headerBacking reads the backing file name a qcow2 header records.
func headerBacking(t *testing.T, image string) string {
	t.Helper()

	var info struct {
		Backing string `json:"backing-filename"` //nolint:tagliatelle // qemu-img's name
	}

	out := run(t, "qemu-img", "info", "--output=json", "-U", image)
	if err := json.Unmarshal([]byte(out), &info); err != nil {
		t.Fatalf("qemu-img info %s: %v\n%s", image, err, out)
	}

	return info.Backing
}

// readPattern checks with qemu-io that len bytes at off read as pattern
// through uri (an NBD URI or a qemu-io image spec).
func readPattern(t *testing.T, uri string, pattern byte, off, length int64) {
	t.Helper()

	cmd := "read -P " + hex(pattern) + " " + itoa(off) + " " + itoa(length)

	out := run(t, "qemu-io", "-f", "raw", "-c", cmd, uri)
	if strings.Contains(out, "Pattern verification failed") {
		t.Fatalf("%s at %d+%d: not %s\n%s", uri, off, length, hex(pattern), out)
	}
}

func writePattern(t *testing.T, uri string, pattern byte, off, length int64) {
	t.Helper()

	run(t, "qemu-io", "-f", "raw", "-c", "write -P "+hex(pattern)+" "+itoa(off)+" "+itoa(length), uri)
}

func hex(b byte) string { return fmt.Sprintf("0x%02x", b) }

func itoa(n int64) string { return strconv.FormatInt(n, 10) }
