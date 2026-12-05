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
	"os"
	"strings"
	"testing"

	"github.com/cozystack/blockstor/pkg/sharedlun/layer"
	"github.com/cozystack/blockstor/pkg/sharedlun/vg"
)

// node runs commands on one node of the space: here, or through a command
// prefix on node B.
type node struct {
	name   string
	prefix []string
	devs   []string
}

func (n *node) try(args ...string) (string, error) {
	full := append(append([]string{}, n.prefix...), args...)

	return try(full[0], full[1:]...)
}

func (n *node) run(t *testing.T, args ...string) string {
	t.Helper()

	out, err := n.try(args...)
	if err != nil {
		t.Fatalf("%s: %s: %v\n%s", n.name, strings.Join(args, " "), err, out)
	}

	return out
}

// lvchange runs lvchange with the accept list of the node's devices.
func (n *node) lvchange(args ...string) (string, error) {
	return n.try(append([]string{"lvchange", "--config", vg.Config(n.devs)}, args...)...)
}

// readOnly reports what the kernel says about the node's mapping.
func (n *node) readOnly(t *testing.T, dev string) bool {
	t.Helper()

	return strings.TrimSpace(n.run(t, "blockdev", "--getro", dev)) == "1"
}

// writeFails reports whether a direct write of one block to dev fails.
func (n *node) writeFails(dev string) bool {
	_, err := n.try("dd", "if=/dev/zero", "of="+dev, "bs=4096", "count=1", "seek=4096", "oflag=direct", "conv=notrunc")

	return err != nil
}

func z9Nodes(t *testing.T) (*node, *node, string) {
	t.Helper()

	vgName, devs := os.Getenv("SNAPPOC_VG"), os.Getenv("SNAPPOC_DEVS")
	remote, remoteDevs := os.Getenv("SNAPPOC_REMOTE"), os.Getenv("SNAPPOC_REMOTE_DEVS")

	if vgName == "" || devs == "" || remote == "" || remoteDevs == "" {
		t.Skip("SNAPPOC_VG, SNAPPOC_DEVS, SNAPPOC_REMOTE and SNAPPOC_REMOTE_DEVS are needed")
	}

	a := &node{name: "A", devs: strings.Split(devs, ",")}
	b := &node{name: "B", prefix: strings.Fields(remote), devs: strings.Split(remoteDevs, ",")}

	return a, b, vgName
}

// Z9 (docs/shared-lun-snapshots.md, section 16, S5): LVM permissions and
// read-only activations on the shared VG, with a second node and an open
// device.
//
//nolint:funlen,maintidx // one experiment, logged step by step
func TestZ9Permissions(t *testing.T) {
	a, b, vgName := z9Nodes(t)
	dir := scratch(t)

	id, err := layer.NewID(nil)
	if err != nil {
		t.Fatal(err)
	}

	lv := "bslpoc_" + id
	dev := "/dev/mapper/" + vg.DMName(vgName, lv)
	path := vgName + "/" + lv

	a.run(t, "lvcreate", "--config", vg.Config(a.devs), "--activate", "n", "-Wn", "-Zn", "--yes",
		"--name", lv, "--size", "64m", vgName)

	t.Cleanup(func() {
		_, _ = b.lvchange("--activate", "n", path)
		_, _ = a.lvchange("--activate", "n", path)
		_, _ = a.lvchange("--permission", "rw", path)
		out, err := a.try("lvremove", "--config", vg.Config(a.devs), "--yes", path)
		t.Logf("cleanup: lvremove %s: %v %s", path, err, out)
	})

	// The image: a qcow2 with a pattern, written while the LV is rw.
	a.run(t, "lvchange", "--config", vg.Config(a.devs), "--activate", "y", path)
	run(t, "qemu-img", "create", "-q", "-f", "qcow2", dev, "32M")
	run(t, "qemu-io", "--image-opts", "-c", "write -P 0x44 0 1M", "driver=qcow2,file.filename="+dev)
	a.run(t, "lvchange", "--config", vg.Config(a.devs), "--activate", "n", path)

	// 1. Permission r: a later activation on another node is read-only.
	a.run(t, "lvchange", "--config", vg.Config(a.devs), "--permission", "r", path)
	b.run(t, "lvchange", "--config", vg.Config(b.devs), "--activate", "y", path)

	roB := b.readOnly(t, dev)
	failsB := b.writeFails(dev)
	t.Logf("1. permission r, plain activation on B: getro=%v, write fails=%v (want true, true)", roB, failsB)

	if !roB || !failsB {
		t.Error("1. an LV with permission r activated writable on another node")
	}

	// 2. B holds the LV open; A changes the permission under it.
	holder := b.run(t, "sh", "-c", "nohup sh -c 'exec 3<"+dev+"; sleep 600' >/dev/null 2>&1 & echo $!")
	holder = strings.TrimSpace(holder)

	out, err := a.lvchange("--permission", "rw", path)
	t.Logf("2. lvchange --permission rw on A while B has the LV active and open: err=%v\n%s", err, out)
	t.Logf("2. B's mapping after it: getro=%v (the table keeps what it was loaded with)", b.readOnly(t, dev))

	out, err = a.lvchange("--permission", "r", path)
	t.Logf("2. lvchange --permission r on A while B has it open: err=%v\n%s", err, out)

	_, _ = b.try("kill", holder)
	b.run(t, "lvchange", "--config", vg.Config(b.devs), "--activate", "n", path)

	// 3. The writer's node: a read-only mapping open in QEMU read-only, the
	// permission raised, a refresh, and QEMU's reopen read-write for the
	// header write of a commit.
	a.run(t, "lvchange", "--config", vg.Config(a.devs), "--activate", "y", path)
	t.Logf("3. A activated with permission r: getro=%v (want true)", a.readOnly(t, dev))

	d := startQSD(t, dir)
	d.must("blockdev-add", map[string]any{"driver": "host_device", "node-name": "proto-x", "filename": dev, "read-only": true})
	d.must("blockdev-add", map[string]any{
		"driver": "qcow2", "node-name": "fmt-x", "file": "proto-x", "backing": nil, "read-only": true,
	})

	a.run(t, "lvchange", "--config", vg.Config(a.devs), "--permission", "rw", path)

	out, err = a.lvchange("--refresh", path)
	t.Logf("3. lvchange --refresh on A under QEMU's open read-only descriptor: err=%v getro=%v (want nil, false)\n%s",
		err, a.readOnly(t, dev), out)

	err = d.exec("blockdev-reopen", map[string]any{"options": []map[string]any{
		{"driver": "host_device", "node-name": "proto-x", "filename": dev, "read-only": false},
		{"driver": "qcow2", "node-name": "fmt-x", "file": "proto-x", "backing": nil, "read-only": false},
	}})
	t.Logf("3. QEMU blockdev-reopen read-write: %v (want nil)", err)

	if err == nil {
		uri := d.export("fmt-x", true)
		writePattern(t, uri, 0x55, mib, mib)
		readPattern(t, uri, 0x44, 0, mib)
		readPattern(t, uri, 0x55, mib, mib)
		d.unexport("fmt-x")
		t.Log("3. QEMU wrote through the reopened node")
	} else {
		t.Error("3. QEMU could not reopen the layer read-write after the refresh")
	}

	err = d.exec("blockdev-reopen", map[string]any{"options": []map[string]any{
		{"driver": "host_device", "node-name": "proto-x", "filename": dev, "read-only": true},
		{"driver": "qcow2", "node-name": "fmt-x", "file": "proto-x", "backing": nil, "read-only": true},
	}})
	t.Logf("3. QEMU blockdev-reopen read-only again: %v", err)

	a.run(t, "lvchange", "--config", vg.Config(a.devs), "--permission", "r", path)

	out, err = a.lvchange("--refresh", path)
	t.Logf("3. permission back to r, refresh under the open descriptor: err=%v getro=%v (want nil, true)\n%s",
		err, a.readOnly(t, dev), out)

	d.stop()
	a.run(t, "lvchange", "--config", vg.Config(a.devs), "--activate", "n", path)

	// 4. read_only_volume_list: permission rw, activation on B with the
	// list naming the LV, as a satellite maps a frozen layer (S5, S27).
	a.run(t, "lvchange", "--config", vg.Config(a.devs), "--permission", "rw", path)
	b.run(t, "lvchange", "--config", vg.ReadOnlyConfig(b.devs, vgName, lv), "--activate", "y", path)

	roB, failsB = b.readOnly(t, dev), b.writeFails(dev)
	t.Logf("4. permission rw, activation through read_only_volume_list on B: getro=%v, write fails=%v (want true, true)",
		roB, failsB)

	if !roB || !failsB {
		t.Error("4. read_only_volume_list did not make the table read-only")
	}

	b.run(t, "lvchange", "--config", vg.Config(b.devs), "--activate", "n", path)

	// 5. Control: permission rw and a plain activation give a writable
	// table, so 1 and 4 measured the permission and the list.
	b.run(t, "lvchange", "--config", vg.Config(b.devs), "--activate", "y", path)
	t.Logf("5. control, permission rw, plain activation on B: getro=%v (want false)", b.readOnly(t, dev))
	b.run(t, "lvchange", "--config", vg.Config(b.devs), "--activate", "n", path)
}
