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

package server_test

import (
	"os"
	osexec "os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cozystack/blockstor/pkg/qsd/server"
	"github.com/cozystack/blockstor/pkg/storage"
)

func TestHostProber(t *testing.T) {
	t.Parallel()

	root := t.TempDir()

	for _, mod := range []string{"vdpa", "vduse"} {
		if err := os.MkdirAll(filepath.Join(root, "sys", "module", mod), 0o755); err != nil {
			t.Fatal(err)
		}
	}

	exec := storage.NewFakeExec()
	exec.Responses["qemu-storage-daemon --version"] = storage.FakeResponse{
		Stdout: []byte("qemu-storage-daemon version 10.0.2 (Debian 1:10.0.2+ds-2)\nCopyright (c) 2003-2025\n"),
	}

	prober := server.HostProber{Exec: exec, SysRoot: root}

	got := prober.Probe(t.Context())
	if got.OK() || !strings.Contains(got.Error, "virtio_vdpa") || got.Modules["virtio_vdpa"] || !got.Modules["vduse"] {
		t.Fatalf("one module missing: %+v", got)
	}

	if got.QEMU != "qemu-storage-daemon version 10.0.2 (Debian 1:10.0.2+ds-2)" {
		t.Fatalf("qemu = %q", got.QEMU)
	}

	if err := os.MkdirAll(filepath.Join(root, "sys", "module", "virtio_vdpa"), 0o755); err != nil {
		t.Fatal(err)
	}

	if got := prober.Probe(t.Context()); !got.OK() {
		t.Fatalf("all present: %+v", got)
	}
}

// mapOf is the qemu-img map command Allocation runs for the image on
// path: the image alone, with no backing.
func mapOf(path string) string {
	return `qemu-img map --output=json -U json:{"driver":"qcow2","backing":null,"file":{"filename":"` + path + `"}}`
}

// S4, 8.2 against a real qemu-img: the allocation of a layer is read
// from the layer alone, so a backing link in its header that names an
// image gone from this node, as after a VG move or an LV removal, does
// not fail it, and the backing's clusters are not counted.
func TestQemuImgAllocationIgnoresTheHeaderBacking(t *testing.T) {
	t.Parallel()

	img, err := osexec.LookPath("qemu-img")
	if err != nil {
		t.Skip("no qemu-img on PATH")
	}

	io, err := osexec.LookPath("qemu-io")
	if err != nil {
		t.Skip("no qemu-io on PATH")
	}

	dir := t.TempDir()
	base, layer := filepath.Join(dir, "base"), filepath.Join(dir, "layer")

	for _, args := range [][]string{
		{img, "create", "-q", "-f", "qcow2", base, "4M"},
		{img, "create", "-q", "-f", "qcow2", "-b", base, "-F", "qcow2", layer, "4M"},
		{io, "-f", "qcow2", "-c", "write -P 1 0 64k", base},
		{io, "-f", "qcow2", "-c", "write -P 2 1M 128k", layer},
	} {
		if out, err := osexec.CommandContext(t.Context(), args[0], args[1:]...).CombinedOutput(); err != nil {
			t.Fatalf("%v: %v: %s", args, err, out)
		}
	}

	if err := os.Rename(base, base+".moved"); err != nil {
		t.Fatal(err)
	}

	got, err := server.QemuImg{Exec: storage.RealExec{}}.Allocation(t.Context(), layer)
	if err != nil || got != 128<<10 {
		t.Fatalf("allocation %d, %v", got, err)
	}
}

// 8.2, before the job: the allocation of a frozen layer counts the
// extents the image itself allocates, data and zero alike, and not
// unallocated ones or a backing file's; a QEMU without "present" counts
// data extents.
func TestQemuImgAllocation(t *testing.T) {
	t.Parallel()

	exec := storage.NewFakeExec()
	exec.Responses[mapOf("/dev/san_a/bsl_0000000b")] = storage.FakeResponse{
		Stdout: []byte(`[
{"start": 0, "length": 65536, "depth": 0, "present": true, "zero": false, "data": true, "offset": 327680},
{"start": 65536, "length": 131072, "depth": 0, "present": true, "zero": true, "data": false},
{"start": 196608, "length": 262144, "depth": 0, "present": false, "zero": true, "data": false},
{"start": 458752, "length": 65536, "depth": 1, "present": true, "zero": false, "data": true}
]`),
	}
	exec.Responses[mapOf("/dev/san_a/old")] = storage.FakeResponse{
		Stdout: []byte(`[{"start": 0, "length": 65536, "depth": 0, "zero": false, "data": true},
{"start": 65536, "length": 65536, "depth": 0, "zero": true, "data": false}]`),
	}

	img := server.QemuImg{Exec: exec}

	got, err := img.Allocation(t.Context(), "/dev/san_a/bsl_0000000b")
	if err != nil || got != 65536+131072 {
		t.Fatalf("allocation %d, %v", got, err)
	}

	got, err = img.Allocation(t.Context(), "/dev/san_a/old")
	if err != nil || got != 65536 {
		t.Fatalf("allocation without present %d, %v", got, err)
	}

	exec.Responses[mapOf("/dev/san_a/bad")] = storage.FakeResponse{Stdout: []byte("not json")}

	if _, err := img.Allocation(t.Context(), "/dev/san_a/bad"); err == nil {
		t.Fatal("a map that is not JSON was read")
	}
}
