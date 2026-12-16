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
