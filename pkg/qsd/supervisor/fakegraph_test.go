// SPDX-License-Identifier: Apache-2.0

package supervisor_test

import (
	"context"
	"fmt"
	"slices"
	"sort"

	"github.com/cozystack/blockstor/pkg/qsd/daemon"
	"github.com/cozystack/blockstor/pkg/qsd/qmp"
)

// fakeNode is a node of a fake daemon's block graph.
type fakeNode struct {
	driver  string
	file    string // a protocol node's filename, a qcow2 node's protocol node
	ro      bool
	backing string
}

// graphFaults are the failures a fake daemon's switch can meet.
type graphFaults struct {
	// addFails fails blockdev-add, snapshotFails blockdev-snapshot.
	addFails, snapshotFails bool
	// reopenFails leaves the old top writable, as QEMU does when its
	// reopen fails and it ignores that.
	reopenFails bool
	// queryFails fails the reads of the graph.
	queryFails bool
}

// startGraph models the graph a daemon of spec opens.
func (q *fakeQMP) startGraph(spec *daemon.Spec) {
	q.nodes = map[string]*fakeNode{}
	q.export = daemon.NodeFormat

	backing := ""

	for _, frozen := range spec.Backing {
		q.nodes[daemon.LayerProtocol(frozen.ID)] = &fakeNode{driver: "host_device", file: frozen.Image, ro: true}
		q.nodes[daemon.LayerFormat(frozen.ID)] = &fakeNode{
			driver: "qcow2", file: daemon.LayerProtocol(frozen.ID), ro: true, backing: backing,
		}
		backing = daemon.LayerFormat(frozen.ID)
	}

	q.nodes[daemon.NodeProtocol] = &fakeNode{driver: "host_device", file: spec.Image}
	q.nodes[daemon.NodeFormat] = &fakeNode{driver: "qcow2", file: daemon.NodeProtocol, backing: backing}
}

func (q *fakeQMP) BlockdevAdd(_ context.Context, opts any) error {
	q.w.mu.Lock()
	defer q.w.mu.Unlock()

	opt, _ := opts.(map[string]any)
	node, _ := opt["node-name"].(string)
	q.w.log("blockdev-add " + node)

	if q.w.faults.addFails {
		return errFake
	}

	if _, ok := q.nodes[node]; ok {
		return fmt.Errorf("duplicate node %s: %w", node, errFake)
	}

	driver, _ := opt["driver"].(string)
	if driver == "qcow2" {
		file, _ := opt["file"].(string)
		if opt["backing"] != nil {
			return fmt.Errorf("an overlay with a backing: %w", errFake)
		}

		q.nodes[node] = &fakeNode{driver: driver, file: file}

		return nil
	}

	filename, _ := opt["filename"].(string)
	q.nodes[node] = &fakeNode{driver: driver, file: filename}

	return nil
}

// switchSeen is a switch of a daemon and the devices suspended at it.
type switchSeen struct {
	volume    string
	suspended []string
}

func (q *fakeQMP) BlockdevSnapshot(_ context.Context, node, overlay string) error {
	q.w.mu.Lock()
	gate := q.w.switchGates[q.name]
	q.w.mu.Unlock()

	if gate != nil {
		<-gate
	}

	q.w.mu.Lock()
	defer q.w.mu.Unlock()

	q.w.log("blockdev-snapshot " + node + " " + overlay)

	var suspended []string

	for dmName, dev := range q.w.dms {
		if dev.suspended {
			suspended = append(suspended, dmName)
		}
	}

	sort.Strings(suspended)
	q.w.switches = append(q.w.switches, switchSeen{volume: q.name, suspended: suspended})

	top, over := q.nodes[node], q.nodes[overlay]
	if q.w.faults.snapshotFails || top == nil || over == nil || over.backing != "" || q.export != node {
		return errFake
	}

	over.backing = node
	q.export = overlay
	top.ro = !q.w.faults.reopenFails

	return nil
}

func (q *fakeQMP) QueryBlockExports(context.Context) ([]qmp.BlockExportInfo, error) {
	q.w.mu.Lock()
	defer q.w.mu.Unlock()

	if q.w.faults.queryFails {
		return nil, errFake
	}

	return []qmp.BlockExportInfo{{Type: "vduse-blk", ID: daemon.ExportID, NodeName: q.export}}, nil
}

func (q *fakeQMP) QueryNamedBlockNodes(context.Context) ([]qmp.BlockNode, error) {
	q.w.mu.Lock()
	defer q.w.mu.Unlock()

	if q.w.faults.queryFails {
		return nil, errFake
	}

	// qemu-storage-daemon 9.2 crashes here while a concluded stream job
	// waits for its dismissal.
	if q.job != nil && q.job.kind == "stream" && q.job.status == qmp.JobConcluded {
		return nil, fmt.Errorf("the daemon crashed: %w", errFake)
	}

	names := make([]string, 0, len(q.nodes))
	for n := range q.nodes {
		names = append(names, n)
	}

	sort.Strings(names)

	out := make([]qmp.BlockNode, 0, len(names))

	for _, n := range names {
		node := q.nodes[n]
		file := node.file

		// QEMU names a qcow2 node whose backing is not its header's,
		// and no header here names one, by a json: description.
		if node.driver == "qcow2" {
			file = q.nodes[node.file].file
			if node.backing != "" {
				file = `json:{"backing": ` + node.backing + `, "file": ` + file + `}`
			}
		}

		depth := 0
		for b := node.backing; b != ""; b = q.nodes[b].backing {
			depth++
		}

		out = append(out, qmp.BlockNode{NodeName: n, Driver: node.driver, File: file, ReadOnly: node.ro, BackingDepth: depth})
	}

	return out, nil
}

// exportImage is the image the export of the fake daemon writes, and the
// images under it, top first.
func (q *fakeQMP) exportChain() []string {
	q.w.mu.Lock()
	defer q.w.mu.Unlock()

	var out []string

	for n := q.export; n != ""; n = q.nodes[n].backing {
		out = append(out, q.nodes[q.nodes[n].file].file)
	}

	return out
}

// writableImages are the images the fake daemon has open read-write.
func (q *fakeQMP) writableImages() []string {
	q.w.mu.Lock()
	defer q.w.mu.Unlock()

	var out []string

	for _, node := range q.nodes {
		if node.driver == "qcow2" && !node.ro {
			out = append(out, q.nodes[node.file].file)
		}
	}

	slices.Sort(out)

	return out
}
