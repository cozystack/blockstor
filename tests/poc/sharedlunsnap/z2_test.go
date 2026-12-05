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
	"path/filepath"
	"strings"
	"testing"
)

// Z2 (docs/shared-lun-snapshots.md, section 16): a chain given only in
// the block graph, headers without backing links.
//
//   - reads go through the chain: B (bottom), M over B, T (top) over M;
//   - block-stream of M into T with an explicit backing-file string, and
//     what it writes into T's header;
//   - an intermediate block-commit of M into B with an explicit
//     backing-file string, and what it writes into the header of the
//     layer above M;
//   - a layer opened without an explicit backing fails instead of
//     following its header (S4's blockstor-layer:<id>).
//
// Layout: 1 MiB of 0x11 in B at 0, 1 MiB of 0x22 in M at 1 MiB, 1 MiB of
// 0x33 in T at 2 MiB; 3 MiB to 4 MiB reads zeros.
func TestZ2ChainInTheGraphOnly(t *testing.T) {
	dir := scratch(t)
	img := func(name string) string { return filepath.Join(dir, name+".qcow2") }

	t.Run("stream", func(t *testing.T) {
		d := buildChain(t, dir, img)

		d.must("block-stream", map[string]any{
			"job-id": "stream", "device": "fmt-t", "base-node": "fmt-b",
			"backing-file": "blockstor-layer:b", "auto-dismiss": false,
		})

		if errText := d.waitJob("stream"); errText != "" {
			t.Fatalf("block-stream failed: %s", errText)
		}

		t.Logf("after the stream: T's header names %q (want blockstor-layer:b)", headerBacking(t, img("t")))

		backing := d.nodes()["fmt-t"]["backing_file"]
		t.Logf("after the stream: fmt-t's backing_file in the graph is %v", backing)

		checkChainReads(t, d)
	})

	t.Run("commit", func(t *testing.T) {
		d := buildChain(t, dir, img)

		d.must("block-commit", map[string]any{
			"job-id": "commit", "device": "fmt-t", "top-node": "fmt-m", "base-node": "fmt-b",
			"backing-file": "blockstor-layer:b", "auto-dismiss": false,
		})

		if errText := d.waitJob("commit"); errText != "" {
			t.Fatalf("block-commit failed: %s", errText)
		}

		t.Logf("after the commit: T's header names %q (want blockstor-layer:b)", headerBacking(t, img("t")))
		t.Logf("after the commit: B's header names %q (want empty)", headerBacking(t, img("b")))

		if got := headerBacking(t, img("b")); got != "" {
			t.Errorf("the commit wrote a backing link into the base: %q", got)
		}

		checkChainReads(t, d)

		d.stop()

		// B alone now holds M's data: the commit wrote into the base.
		readPattern(t, "driver=qcow2,file.filename="+img("b"), 0x22, mib, mib)
	})

	t.Run("no-explicit-backing", func(t *testing.T) {
		buildFiles(t, img)

		// Write the blockstor string into T's header as a stream would.
		run(t, "qemu-img", "rebase", "-u", "-f", "qcow2", "-F", "qcow2", "-b", "blockstor-layer:m", img("t"))

		out, err := try("qemu-io", "-f", "qcow2", "-c", "read 0 4k", img("t"))
		t.Logf("qemu-io on T without an explicit backing: err=%v\n%s", err, out)

		if err == nil {
			t.Error("T opened through its header's blockstor-layer: string; S4 wants it to fail")
		}

		d := startQSD(t, dir)
		d.must("blockdev-add", map[string]any{"driver": "file", "node-name": "proto-t", "filename": img("t")})

		err = d.exec("blockdev-add", map[string]any{"driver": "qcow2", "node-name": "fmt-t", "file": "proto-t"})
		t.Logf("blockdev-add of T without backing: %v", err)

		if err == nil {
			t.Error("blockdev-add of T without backing succeeded; S4 wants it to fail")
		}

		err = d.exec("blockdev-add", map[string]any{
			"driver": "qcow2", "node-name": "fmt-t2", "file": "proto-t", "backing": nil,
		})
		if err != nil {
			t.Errorf("blockdev-add of T with backing null: %v", err)
		}
	})
}

// buildFiles creates B, M and T without backing links in their headers
// and writes each one's pattern, giving the backing explicitly.
func buildFiles(t *testing.T, img func(string) string) {
	t.Helper()

	for _, name := range []string{"b", "m", "t"} {
		run(t, "qemu-img", "create", "-q", "-f", "qcow2", "-o", "cluster_size=64k", img(name), "64M")

		if got := headerBacking(t, img(name)); got != "" {
			t.Fatalf("%s created with a backing link %q", name, got)
		}
	}

	run(t, "qemu-io", "--image-opts", "-c", "write -P 0x11 0 1M", "driver=qcow2,file.filename="+img("b"))
	run(t, "qemu-io", "--image-opts", "-c", "write -P 0x22 1M 1M",
		"driver=qcow2,file.filename="+img("m")+",backing.driver=qcow2,backing.file.filename="+img("b"))
	run(t, "qemu-io", "--image-opts", "-c", "write -P 0x33 2M 1M",
		"driver=qcow2,file.filename="+img("t")+
			",backing.driver=qcow2,backing.file.filename="+img("m")+
			",backing.backing.driver=qcow2,backing.backing.file.filename="+img("b"))

	for _, name := range []string{"b", "m", "t"} {
		if got := headerBacking(t, img(name)); got != "" {
			t.Fatalf("a write with an explicit backing wrote a link into %s: %q", name, got)
		}
	}
}

// buildChain builds the files and opens them as one graph, the frozen
// layers read-only with auto-read-only file nodes (what a job reopens),
// each backing named explicitly, the bottom's null.
func buildChain(t *testing.T, dir string, img func(string) string) *qsd {
	t.Helper()

	buildFiles(t, img)

	d := startQSD(t, dir)

	for _, name := range []string{"b", "m", "t"} {
		d.must("blockdev-add", map[string]any{
			"driver": "file", "node-name": "proto-" + name, "filename": img(name), "auto-read-only": true,
			"read-only": name != "t",
		})
	}

	d.must("blockdev-add", map[string]any{
		"driver": "qcow2", "node-name": "fmt-b", "file": "proto-b", "backing": nil, "read-only": true,
	})
	d.must("blockdev-add", map[string]any{
		"driver": "qcow2", "node-name": "fmt-m", "file": "proto-m", "backing": "fmt-b", "read-only": true,
	})
	d.must("blockdev-add", map[string]any{"driver": "qcow2", "node-name": "fmt-t", "file": "proto-t", "backing": "fmt-m"})

	checkChainReads(t, d)

	return d
}

func checkChainReads(t *testing.T, d *qsd) {
	t.Helper()

	uri := d.export("fmt-t", false)

	readPattern(t, uri, 0x11, 0, mib)
	readPattern(t, uri, 0x22, mib, mib)
	readPattern(t, uri, 0x33, 2*mib, mib)
	readPattern(t, uri, 0x00, 3*mib, mib)

	d.unexport("fmt-t")

	for name, node := range d.nodes() {
		if strings.HasPrefix(name, "fmt-") {
			t.Logf("%s: ro=%v backing_file=%v", name, node["ro"], node["backing_file"])
		}
	}
}
