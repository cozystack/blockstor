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
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// vduseVolume is one volume as the supervisor runs it: a daemon with the
// image's qcow2 over its file, exported as vduse-blk and put on the vDPA
// bus; dev is the virtio disk.
type vduseVolume struct {
	d    *qsd
	name string
	dev  string
	tops int
}

// openVolume starts a daemon on image (a qcow2 file) over the frozen
// layers below it, read-only, bottom first, and exports the top as the
// disk name. The node names are the supervisor's: proto and fmt for the
// image started with, proto-top<k> and fmt-top<k> for the tops switched
// to.
func openVolume(t *testing.T, dir, name, image string, frozen ...string) *vduseVolume {
	t.Helper()

	d := startQSD(t, dir)
	backing := any(nil)

	for i, layer := range frozen {
		id := "layer" + itoa(int64(i))
		d.must("blockdev-add", map[string]any{
			"driver": "file", "node-name": "proto-" + id, "filename": layer, "read-only": true,
		})
		d.must("blockdev-add", map[string]any{
			"driver": "qcow2", "node-name": "fmt-" + id, "file": "proto-" + id, "backing": backing, "read-only": true,
		})
		backing = "fmt-" + id
	}

	d.must("blockdev-add", map[string]any{
		"driver": "file", "node-name": "proto", "filename": image, "cache": map[string]any{"direct": true},
	})
	d.must("blockdev-add", map[string]any{"driver": "qcow2", "node-name": "fmt", "file": "proto", "backing": backing})
	d.must("block-export-add", map[string]any{
		"type": "vduse-blk", "id": "exp", "node-name": "fmt", "name": name,
		"writable": true, "writethrough": true, "logical-block-size": 4096,
	})

	v := &vduseVolume{d: d, name: name}
	t.Cleanup(func() { _, _ = try("vdpa", "dev", "del", name) })

	run(t, "vdpa", "dev", "add", "name", name, "mgmtdev", "vduse")
	v.dev = waitDisk(t, name)

	return v
}

// waitDisk waits for the virtio disk of the vDPA device name.
func waitDisk(t *testing.T, name string) string {
	t.Helper()

	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		matches, _ := filepath.Glob("/sys/bus/vdpa/devices/" + name + "/virtio*/block/*")
		if len(matches) > 0 {
			return "/dev/" + filepath.Base(matches[0])
		}

		time.Sleep(100 * time.Millisecond)
	}

	t.Fatalf("no disk for %s", name)

	return ""
}

// switchTop is 5.2's step 4 as the supervisor runs it: the new top's
// nodes added over no backing, then blockdev-snapshot of the running top
// onto them. It returns how long the snapshot command took.
func (v *vduseVolume) switchTop(t *testing.T, image string) time.Duration {
	t.Helper()

	from := "fmt"
	if v.tops > 0 {
		from = "fmt-top" + itoa(int64(v.tops))
	}

	v.tops++
	k := itoa(int64(v.tops))

	v.d.must("blockdev-add", map[string]any{
		"driver": "file", "node-name": "proto-top" + k, "filename": image, "cache": map[string]any{"direct": true},
	})
	v.d.must("blockdev-add", map[string]any{
		"driver": "qcow2", "node-name": "fmt-top" + k, "file": "proto-top" + k, "backing": nil,
	})

	start := time.Now()
	v.d.must("blockdev-snapshot", map[string]any{"node": from, "overlay": "fmt-top" + k})

	return time.Since(start)
}

// graphProblem says what of the live graph differs from 5.2's result
// after v.tops switches: the export on the newest top, the newest top
// writable, every older format node read-only.
func (v *vduseVolume) graphProblem(t *testing.T) string {
	t.Helper()

	top := "fmt"
	if v.tops > 0 {
		top = "fmt-top" + itoa(int64(v.tops))
	}

	var exports []map[string]any

	ctx, cancel := contextTimeout()
	defer cancel()

	if err := v.d.qmp.Execute(ctx, "query-block-exports", nil, &exports); err != nil {
		t.Fatal(err)
	}

	if len(exports) != 1 || exports[0]["node-name"] != top {
		b, _ := json.Marshal(exports)

		return "the export is not on " + top + ": " + string(b)
	}

	for name, node := range v.d.nodes() {
		if !strings.HasPrefix(name, "fmt") {
			continue
		}

		if ro, _ := node["ro"].(bool); ro == (name == top) {
			return name + " ro=" + boolText(ro)
		}
	}

	return ""
}

func boolText(b bool) string {
	if b {
		return "true"
	}

	return "false"
}

// newTop creates an empty qcow2 top of size bytes, without a backing link.
func newTop(t *testing.T, path string, size int64) {
	t.Helper()

	run(t, "qemu-img", "create", "-q", "-f", "qcow2", "-o", "cluster_size=64k", path, itoa(size))
}

// checkImages runs qemu-img check on every image.
func checkImages(t *testing.T, images ...string) {
	t.Helper()

	for _, img := range images {
		if out, err := try("qemu-img", "check", "-U", img); err != nil {
			t.Errorf("qemu-img check %s: %v\n%s", img, err, out)
		}
	}
}

func requireVDUSE(t *testing.T) {
	t.Helper()

	if _, err := os.Stat("/dev/vduse/control"); err != nil {
		t.Skip("no /dev/vduse/control: load vduse and virtio_vdpa")
	}
}

func contextTimeout() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), timeout)
}
