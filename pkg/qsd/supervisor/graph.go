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

package supervisor

import (
	"context"
	"maps"
	"slices"
	"strconv"

	"github.com/cockroachdb/errors"

	"github.com/cozystack/blockstor/pkg/qsd/daemon"
	"github.com/cozystack/blockstor/pkg/qsd/qmp"
)

// ErrGraphDiffers: the block graph read back from a daemon is not the
// graph it was switched to. The daemon is quit and started again on the
// recorded graph (docs/shared-lun-snapshots.md S23).
var ErrGraphDiffers = errors.New("qsd: the daemon's graph is not the recorded one")

// errNotForward: the recorded graph is not the running one with its top
// frozen under a new top, the only change a running daemon follows.
var errNotForward = errors.New("qsd: the recorded graph is not one snapshot ahead of the running one")

// driverQcow2 is the format driver of every image and layer.
const driverQcow2 = "qcow2"

// Graph is what a status says about the graph of the image daemon.
type Graph struct {
	// Top is the image the running daemon writes; empty while none runs.
	Top string `json:"top,omitempty"`
	// Live: the running daemon's graph is the recorded one. A daemon
	// started from the record runs it by construction; one switched to
	// it was read back (S23).
	Live bool `json:"live"`
	// Start is the image a daemon is started on while none runs: the
	// record's top, which a switch staged for a cut has not moved yet
	// (S24). Empty while a daemon runs, and for a standby or a teardown.
	Start string `json:"start,omitempty"`
}

// liveGraph is the graph the running image daemon serves: the spec it
// was started with or switched to, and the nodes of its top. It lives
// and dies with the handle, as the daemon does: a daemon never outlives
// its pod, and a new one is started from the recorded graph (C11).
type liveGraph struct {
	handle Handle
	spec   daemon.Spec
	// protocol and format are the nodes of the image the daemon
	// writes: the spec's names at the start, the overlay's after a
	// switch, while the old top keeps the names it had (S4).
	protocol, format string
	// layers are the nodes of spec.Backing, bottom to top: proto-<id>
	// and fmt-<id> for a layer the daemon was started over, the names a
	// top had for one it was switched away from.
	layers []nodePair
	// switches counts the switches of this daemon; it names the
	// overlays, which no layer id can be (8 hex digits).
	switches int
	// verified: the graph is the spec.
	verified bool
	// opened are the generations of the layers the daemon was started
	// over, as the record named them then (S25); a layer a switch froze
	// was a top, which no commit wrote.
	opened map[string]int64
}

// nodePair is the protocol and the qcow2 node of one image.
type nodePair struct {
	protocol, format string
}

// live is the graph of the running image daemon, nil when none runs.
func (v *volume) live() *liveGraph {
	if v.handle == nil || v.graph.handle != v.handle {
		return nil
	}

	return &v.graph
}

// startedGraph records the graph of a daemon just started from the record.
func (v *volume) startedGraph() {
	layers := make([]nodePair, 0, len(v.rec.Spec.Backing))
	for _, frozen := range v.rec.Spec.Backing {
		layers = append(layers, nodePair{protocol: daemon.LayerProtocol(frozen.ID), format: daemon.LayerFormat(frozen.ID)})
	}

	v.graph = liveGraph{
		handle: v.handle, spec: v.rec.Spec.Spec, protocol: daemon.NodeProtocol, format: daemon.NodeFormat,
		layers: layers, verified: true, opened: maps.Clone(v.rec.Spec.Generations),
	}
}

// liveStatus is the graph as a status shows it. A daemon that still runs
// a job the record no longer asks for, one being cancelled among them,
// does not run the recorded graph and its job list (S23): the job may
// still write its target.
func (v *volume) liveStatus() *Graph {
	running := v.live()
	if running == nil {
		return &Graph{Start: v.rec.start()}
	}

	return &Graph{
		Top:  running.spec.Image,
		Live: running.verified && sameGraph(&running.spec, &v.rec.Spec.Spec) && !v.unaskedMerge(),
	}
}

// sameGraph reports whether two specs open the same images.
func sameGraph(a, b *daemon.Spec) bool {
	return a.Image == b.Image && slices.Equal(a.Backing, b.Backing)
}

// forwardStep reports whether next is running with its top frozen under
// a new top: the chain gains the running image, and nothing else of the
// launch changes but a larger size.
func forwardStep(running, next *daemon.Spec) bool {
	n := len(next.Backing)
	if n != len(running.Backing)+1 || next.Image == running.Image || next.Backing[n-1].Image != running.Image ||
		!slices.Equal(next.Backing[:n-1], running.Backing) {
		return false
	}

	x, y := running.WithDefaults(), next.WithDefaults()
	x.Image, y.Image, x.Backing, y.Backing, x.Size, y.Size = "", "", nil, nil, 0, 0

	return x.Same(&y)
}

// followRecord brings the running image daemon to the recorded graph
// (5.2, step 4): the record is on disk already, so a crash anywhere
// below revives the daemon on it. A step it cannot take, or a graph that
// does not read back as recorded, ends the daemon; the converge then
// starts one on the record, which reads the same by rule 3.
func (v *volume) followRecord(ctx context.Context) {
	running := v.live()
	if running == nil || sameGraph(&running.spec, &v.rec.Spec.Spec) || v.mergedAhead(running) {
		return
	}

	name := v.rec.Spec.Name

	err := v.switchTop(ctx, running)
	if err == nil {
		err = v.verifyGraph(ctx, running)
	}

	if err == nil {
		v.sup.logInfo("switched to a new top", "volume", name, "top", running.spec.Image, "layers",
			len(running.spec.Backing))

		return
	}

	v.sup.logInfo("the daemon does not follow the recorded graph; restarting it on the record", "volume", name,
		"err", err)
	v.stopWatcher()

	if v.quitOrKill(ctx) {
		v.exitedUnserved = true
	}
}

// switchTop runs blockdev-add of the new top and blockdev-snapshot under
// it, then moves the growth state to the new top (S21): a fresh state of
// its own, with the old top's growth reason dropped.
func (v *volume) switchTop(ctx context.Context, running *liveGraph) error {
	next := v.rec.Spec.Spec
	if !forwardStep(&running.spec, &next) {
		return errors.Wrapf(errNotForward, "%s: %s to %s", next.Name, running.spec.Image, next.Image)
	}

	v.stopWatcher()
	v.ready = false

	suffix := "-top" + strconv.Itoa(running.switches+1)
	protocol, format := daemon.NodeProtocol+suffix, daemon.NodeFormat+suffix
	monitor := running.handle.QMP()

	for _, node := range daemon.TopNodes(&next, protocol, format) {
		err := monitor.BlockdevAdd(ctx, node)
		if err != nil {
			return errors.Wrapf(err, "qsd: add the new top of %s", next.Name)
		}
	}

	err := monitor.BlockdevSnapshot(ctx, running.format, format)
	if err != nil {
		return errors.Wrapf(err, "qsd: switch %s to its new top", next.Name)
	}

	running.layers = append(running.layers, nodePair{protocol: running.protocol, format: running.format})
	running.spec, running.protocol, running.format, running.verified = next, protocol, format, false
	running.switches++

	return errors.WithStack(v.sup.Store.SaveWatch(next.Name, &WatchState{Image: next.Image}))
}

// verifyGraph reads the daemon's graph back: the export on the top's
// qcow2 node, which writes the recorded image over as many images as the
// chain has, and every layer of the chain opened read-only. QEMU ignores
// a failed reopen of the old top, so its read-only flag is read, not
// assumed (Z1).
func (v *volume) verifyGraph(ctx context.Context, running *liveGraph) error {
	monitor := running.handle.QMP()

	exports, err := monitor.QueryBlockExports(ctx)
	if err != nil {
		return errors.Wrap(err, "qsd: read the exports back")
	}

	nodes, err := monitor.QueryNamedBlockNodes(ctx)
	if err != nil {
		return errors.Wrap(err, "qsd: read the graph back")
	}

	problem := graphProblem(running, exports, nodes)
	if problem != "" {
		return errors.Wrapf(ErrGraphDiffers, "%s: %s", running.spec.Name, problem)
	}

	running.verified = true

	return nil
}

// graphProblem says how the graph read back differs from the running
// graph's spec; empty when it does not. Every image is found by the
// names of its nodes, not by the filename of its qcow2 node: QEMU names
// a qcow2 node whose backing is not the one of its header by a json:
// description of the whole chain, and a header's backing link is never
// read (S4). The backing depth of each qcow2 node places it in the chain.
func graphProblem(running *liveGraph, exports []qmp.BlockExportInfo, nodes []qmp.BlockNode) string {
	spec := &running.spec

	if !slices.ContainsFunc(exports, func(e qmp.BlockExportInfo) bool {
		return e.ID == daemon.ExportID && e.NodeName == running.format && !e.ShuttingDown
	}) {
		return "the export is not on " + running.format
	}

	if len(running.layers) != len(spec.Backing) {
		return "the daemon knows " + strconv.Itoa(len(running.layers)) + " layers of " + strconv.Itoa(len(spec.Backing))
	}

	byName := make(map[string]qmp.BlockNode, len(nodes))
	for _, n := range nodes {
		byName[n.NodeName] = n
	}

	top := nodePair{protocol: running.protocol, format: running.format}
	if problem := imageProblem(byName, top, spec.Image, len(spec.Backing), false); problem != "" {
		return "the top " + problem
	}

	for i, frozen := range spec.Backing {
		if problem := imageProblem(byName, running.layers[i], frozen.Image, i, true); problem != "" {
			return "the layer " + frozen.Image + " " + problem
		}
	}

	return ""
}

// imageProblem says how the nodes of one image differ from a qcow2 node
// over a protocol node on image, at depth images over nothing, opened
// read-only or writable as readOnly says. A protocol node under a
// read-only qcow2 node may stay writable: QEMU reopens only the old top's
// qcow2 node at a switch.
func imageProblem(nodes map[string]qmp.BlockNode, pair nodePair, image string, depth int, readOnly bool) string {
	proto, ok := nodes[pair.protocol]
	if !ok {
		return "has no node " + pair.protocol
	}

	if proto.File != image {
		return "is on " + proto.File
	}

	n, ok := nodes[pair.format]
	if !ok {
		return "has no node " + pair.format
	}

	if n.Driver != driverQcow2 || n.ReadOnly != readOnly || n.BackingDepth != depth {
		return "is " + n.Driver + " over " + strconv.Itoa(n.BackingDepth) + " images, read-only " +
			strconv.FormatBool(n.ReadOnly)
	}

	return ""
}

// watchState is the recorded growth state of the recorded top: the state
// of another top is not this one's (S21), and a top starts from its own.
func (v *volume) watchState() (WatchState, error) {
	spec := &v.rec.Spec

	st, err := v.sup.Store.Watch(spec.Name)
	if err != nil {
		return WatchState{}, err
	}

	if st.Image != "" && st.Image != spec.Image {
		st = WatchState{}
	}

	st.Image = spec.Image

	return st, nil
}

// stampWatch names the image of a growth state that names none, before
// the record moves to another top: a state written before this phase
// is the old top's, and the new top must not start from it.
func (v *volume) stampWatch(next *VolumeSpec) error {
	if !v.known || v.rec.Spec.Image == next.Image {
		return nil
	}

	st, err := v.sup.Store.Watch(next.Name)
	if err != nil || st.Image != "" || st == (WatchState{}) {
		return err
	}

	st.Image = v.rec.Spec.Image

	return errors.WithStack(v.sup.Store.SaveWatch(next.Name, &st))
}

// topProtocol is the protocol node of the image the running daemon
// writes.
func (v *volume) topProtocol() string {
	if g := v.live(); g != nil {
		return g.protocol
	}

	return daemon.NodeProtocol
}

// topFormat is the qcow2 node of the image the running daemon writes.
func (v *volume) topFormat() string {
	if g := v.live(); g != nil {
		return g.format
	}

	return daemon.NodeFormat
}

// orNoGraph is g, or the graph of no daemon for a volume whose state was
// not published yet: a status of this version always says.
func orNoGraph(g *Graph) *Graph {
	if g == nil {
		return &Graph{}
	}

	return g
}
