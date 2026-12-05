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
	"bytes"
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/cozystack/blockstor/pkg/qsd/vdpa"
)

const (
	z1Size  = 1 << 30
	z1Block = 4096
)

// Z1 (docs/shared-lun-snapshots.md, section 16): blockdev-snapshot on a
// running vduse-blk export under fio --verify.
//
//   - fio writes and verifies the disk through the switch: no error, no
//     mismatch; the stall of blockdev-snapshot is logged;
//   - afterwards the export is on the new top and the old one is
//     read-only in the live graph (QEMU ignores a failed reopen);
//   - a write threshold on the new top's protocol node fires under fio,
//     then a second, higher one.
func TestZ1SwitchUnderFio(t *testing.T) {
	requireVDUSE(t)

	dir := scratch(t)
	old, next := filepath.Join(dir, "t.qcow2"), filepath.Join(dir, "n.qcow2")

	newTop(t, old, z1Size)
	newTop(t, next, z1Size)

	v := openVolume(t, dir, "bslpoc-z1", old)

	fio := exec.CommandContext(context.Background(), "fio", "--name=z1", "--filename="+v.dev, "--direct=1", "--ioengine=libaio",
		"--rw=randwrite", "--bs=4k", "--iodepth=16", "--size=768M", "--time_based", "--runtime=40",
		"--verify=crc32c", "--verify_backlog=4096", "--verify_fatal=1", "--do_verify=1")
	fio.Stdout, fio.Stderr = os.Stderr, os.Stderr

	if err := fio.Start(); err != nil {
		t.Fatalf("fio: %v", err)
	}

	time.Sleep(5 * time.Second)

	stall := v.switchTop(t, next)
	t.Logf("blockdev-snapshot under fio took %v", stall)

	if p := v.graphProblem(t); p != "" {
		t.Errorf("after the switch: %s", p)
	}

	for _, mark := range []int64{64 << 20, 256 << 20} {
		v.d.must("block-set-write-threshold", map[string]any{"node-name": "proto-top1", "write-threshold": mark})

		start := time.Now()
		if !waitThreshold(v, "proto-top1", 30*time.Second) {
			t.Errorf("no threshold event at %d MiB of the new top", mark>>20)

			continue
		}

		t.Logf("the threshold at %d MiB of the new top fired after %v", mark>>20, time.Since(start))
	}

	if err := fio.Wait(); err != nil {
		t.Errorf("fio --verify failed across the switch: %v", err)
	}

	v.d.stop()
	checkImages(t, old, next)

	t.Logf("old top: %s", run(t, "qemu-img", "info", "-U", old))
	t.Logf("new top: %s", run(t, "qemu-img", "info", "-U", next))
}

func waitThreshold(v *vduseVolume, node string, wait time.Duration) bool {
	timer := time.NewTimer(wait)
	defer timer.Stop()

	for {
		select {
		case ev := <-v.d.qmp.Events():
			if ev.Name != "BLOCK_WRITE_THRESHOLD" {
				continue
			}

			var data struct {
				Node string `json:"node-name"` //nolint:tagliatelle // QEMU's name
			}

			if json.Unmarshal(ev.Data, &data) == nil && data.Node == node {
				return true
			}
		case <-timer.C:
			return false
		}
	}
}

// Z1, the crash half: round r writes a block of pattern r through the
// disk, then switches to a new top and kills the daemon at one of the
// steps of 5.2; the daemon is revived from the recorded chain, every
// pattern written so far reads back, and qemu-img check passes on every
// layer. SNAPPOC_ROUNDS rounds, 100 by default.
func TestZ1KillAndRevive(t *testing.T) {
	requireVDUSE(t)

	dir := scratch(t)
	rounds := 100

	if s := os.Getenv("SNAPPOC_ROUNDS"); s != "" {
		n, err := strconv.Atoi(s)
		if err != nil {
			t.Fatal(err)
		}

		rounds = n
	}

	// The steps of 5.2 at which the daemon is killed: the record has
	// moved before every one of them, so a revive always opens the new
	// top over the old one frozen.
	z1Steps := [...]string{"before blockdev-add", "after blockdev-add", "after blockdev-snapshot", "after the check"}

	image := func(r int) string { return filepath.Join(dir, "top"+strconv.Itoa(r)+".qcow2") }
	newTop(t, image(0), z1Size)

	frozen := make([]string, 0, rounds)

	for r := range rounds {
		name := "bslpoc-z1k" + strconv.Itoa(r%2)
		vdir := filepath.Join(dir, "d"+strconv.Itoa(r))

		if err := os.MkdirAll(vdir, 0o700); err != nil {
			t.Fatal(err)
		}

		v := openVolume(t, vdir, name, image(r), frozen...)

		for w := range r {
			checkBlock(t, v.dev, w)
		}

		writeBlock(t, v.dev, r)

		// The record moves first: the next top exists before the daemon
		// is touched, and the revive opens it whatever step was reached.
		newTop(t, image(r+1), z1Size)

		step := r % len(z1Steps)

		if step >= 1 {
			v.tops++
			k := itoa(int64(v.tops))
			v.d.must("blockdev-add", map[string]any{
				"driver": "file", "node-name": "proto-top" + k, "filename": image(r + 1), "cache": map[string]any{"direct": true},
			})
			v.d.must("blockdev-add", map[string]any{"driver": "qcow2", "node-name": "fmt-top" + k, "file": "proto-top" + k, "backing": nil})
		}

		if step >= 2 {
			v.d.must("blockdev-snapshot", map[string]any{"node": "fmt", "overlay": "fmt-top1"})
		}

		if step >= 3 {
			if p := v.graphProblem(t); p != "" {
				t.Errorf("round %d: %s", r, p)
			}
		}

		v.kill(t)

		frozen = append(frozen, image(r))
		checkImages(t, image(r), image(r+1))
		t.Logf("round %d: killed %s", r, z1Steps[step])
	}

	v := openVolume(t, filepath.Join(dir, "last"), "bslpoc-z1k-last", image(rounds), frozen...)
	for w := range rounds {
		checkBlock(t, v.dev, w)
	}
}

// kill kills the daemon the way a crashed pod leaves it, then removes
// the disk and the VDUSE device it left behind.
func (v *vduseVolume) kill(t *testing.T) {
	t.Helper()

	_ = v.d.cmd.Process.Kill()
	_ = v.d.qmp.Close()
	v.d.qmp = nil

	run(t, "vdpa", "dev", "del", v.name)

	bus := vdpa.Bus{}
	deadline := time.Now().Add(timeout)

	for {
		err := bus.Destroy(v.name)
		if err == nil {
			return
		}

		if time.Now().After(deadline) {
			t.Fatalf("destroy %s: %v", v.name, err)
		}

		time.Sleep(200 * time.Millisecond)
	}
}

func patternFile(t *testing.T, r int) string {
	t.Helper()

	path := filepath.Join(os.TempDir(), "bslpoc-z1-pattern-"+strconv.Itoa(r))
	if err := os.WriteFile(path, bytes.Repeat([]byte{byte(r + 1)}, z1Block), 0o600); err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() { _ = os.Remove(path) })

	return path
}

// writeBlock writes pattern r at r MiB of dev, direct and flushed.
func writeBlock(t *testing.T, dev string, r int) {
	t.Helper()

	run(t, "dd", "if="+patternFile(t, r), "of="+dev, "bs=4096", "count=1",
		"seek="+strconv.Itoa(r*256), "oflag=direct", "conv=notrunc,fsync", "status=none")
}

func checkBlock(t *testing.T, dev string, r int) {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	out, err := exec.CommandContext(ctx, "dd", "if="+dev, "bs=4096", "count=1",
		"skip="+strconv.Itoa(r*256), "iflag=direct", "status=none").Output()
	if err != nil {
		t.Fatalf("read block %d: %v", r, err)
	}

	if !bytes.Equal(out, bytes.Repeat([]byte{byte(r + 1)}, z1Block)) {
		t.Errorf("block %d does not read back after the revive", r)
	}
}
