// SPDX-License-Identifier: Apache-2.0

package supervisor

import (
	"testing"

	"github.com/cozystack/blockstor/pkg/qsd/daemon"
	"github.com/cozystack/blockstor/pkg/qsd/qmp"
)

const (
	topT  = "/dev/vg/bsl_0000000t"
	topN  = "/dev/vg/bsl_0000000e"
	lyrA  = "/dev/vg/bsl_0000000a"
	lyrB  = "/dev/vg/bsl_0000000b"
	idA   = "0000000a"
	idB   = "0000000b"
	idT   = "0000000f"
	vname = "bsq-v_00000"
)

// 5.2: a running daemon follows only its top frozen under a new top.
func TestForwardStep(t *testing.T) {
	t.Parallel()

	running := daemon.Spec{Name: vname, Image: topT, Size: 1 << 30, Backing: []daemon.Layer{{ID: idA, Image: lyrA}}}
	next := func(mutate func(*daemon.Spec)) daemon.Spec {
		out := daemon.Spec{
			Name: vname, Image: topN, Size: 1 << 30,
			Backing: []daemon.Layer{{ID: idA, Image: lyrA}, {ID: idT, Image: topT}},
		}
		if mutate != nil {
			mutate(&out)
		}

		return out
	}

	for _, tc := range []struct {
		name string
		next daemon.Spec
		want bool
	}{
		{"one snapshot ahead", next(nil), true},
		{"and larger", next(func(s *daemon.Spec) { s.Size = 2 << 30 }), true},
		{"two layers ahead", next(func(s *daemon.Spec) {
			s.Backing = []daemon.Layer{{ID: idA, Image: lyrA}, {ID: idB, Image: lyrB}, {ID: idT, Image: topT}}
		}), false},
		{"another layer below", next(func(s *daemon.Spec) {
			s.Backing = []daemon.Layer{{ID: idB, Image: lyrB}, {ID: idT, Image: topT}}
		}), false},
		{"the old top not frozen", next(func(s *daemon.Spec) { s.Backing[1].Image = lyrB }), false},
		{"the same top", next(func(s *daemon.Spec) { s.Image = topT }), false},
		{"no chain at all", next(func(s *daemon.Spec) { s.Backing = nil }), false},
		{"another driver", next(func(s *daemon.Spec) { s.Driver = daemon.DriverFile }), false},
	} {
		if got := forwardStep(&running, &tc.next); got != tc.want {
			t.Errorf("%s: %v", tc.name, got)
		}
	}
}

// S23: the graph read back is the recorded one only with the export on
// the top, the top writable over the whole chain, and every layer open
// read-only at its place in the chain. QEMU describes a qcow2 node over
// a backing its header does not name by a json: filename, so images are
// told by their protocol nodes.
func TestGraphProblem(t *testing.T) {
	t.Parallel()

	running := &liveGraph{
		spec:     daemon.Spec{Name: vname, Image: topN, Backing: []daemon.Layer{{ID: idA, Image: lyrA}, {ID: idT, Image: topT}}},
		protocol: "proto-top1", format: "fmt-top1",
		layers: []nodePair{
			{protocol: daemon.LayerProtocol(idA), format: daemon.LayerFormat(idA)},
			{protocol: daemon.NodeProtocol, format: daemon.NodeFormat},
		},
	}
	exports := []qmp.BlockExportInfo{{ID: daemon.ExportID, NodeName: "fmt-top1"}}
	nodes := func() []qmp.BlockNode {
		return []qmp.BlockNode{
			{NodeName: "fmt-top1", Driver: driverQcow2, File: `json:{"backing": {}}`, BackingDepth: 2},
			{NodeName: "proto-top1", Driver: daemon.DriverHostDevice, File: topN},
			{NodeName: daemon.NodeFormat, Driver: driverQcow2, File: `json:{"backing": {}}`, ReadOnly: true, BackingDepth: 1},
			{NodeName: daemon.NodeProtocol, Driver: daemon.DriverHostDevice, File: topT},
			{NodeName: daemon.LayerFormat(idA), Driver: driverQcow2, File: lyrA, ReadOnly: true},
			{NodeName: daemon.LayerProtocol(idA), Driver: daemon.DriverHostDevice, File: lyrA, ReadOnly: true},
		}
	}

	if p := graphProblem(running, exports, nodes()); p != "" {
		t.Fatalf("the recorded graph: %s", p)
	}

	for _, tc := range []struct {
		name    string
		exports []qmp.BlockExportInfo
		mutate  func([]qmp.BlockNode)
	}{
		{"the export on the old top", []qmp.BlockExportInfo{{ID: daemon.ExportID, NodeName: daemon.NodeFormat}}, nil},
		{"the export shutting down", []qmp.BlockExportInfo{{ID: daemon.ExportID, NodeName: "fmt-top1", ShuttingDown: true}}, nil},
		{"the top read-only", exports, func(n []qmp.BlockNode) { n[0].ReadOnly = true }},
		{"the top on another image", exports, func(n []qmp.BlockNode) { n[1].File = lyrA }},
		{"the top over a shorter chain", exports, func(n []qmp.BlockNode) { n[0].BackingDepth = 1 }},
		{"the old top writable", exports, func(n []qmp.BlockNode) { n[2].ReadOnly = false }},
		{"the old top raw", exports, func(n []qmp.BlockNode) { n[2].Driver = "raw" }},
		{"the old top out of place", exports, func(n []qmp.BlockNode) { n[2].BackingDepth = 0 }},
		{"the old top on another image", exports, func(n []qmp.BlockNode) { n[3].File = lyrB }},
		{"the bottom layer writable", exports, func(n []qmp.BlockNode) { n[4].ReadOnly = false }},
		{"no bottom layer", exports, func(n []qmp.BlockNode) { n[4].NodeName = "gone" }},
		{"no protocol node of the top", exports, func(n []qmp.BlockNode) { n[1].NodeName = "gone" }},
	} {
		got := nodes()
		if tc.mutate != nil {
			tc.mutate(got)
		}

		if p := graphProblem(running, tc.exports, got); p == "" {
			t.Errorf("%s: no problem", tc.name)
		}
	}

	short := *running
	short.layers = short.layers[:1]

	if p := graphProblem(&short, exports, nodes()); p == "" {
		t.Error("a layer without nodes: no problem")
	}
}

// S21: a growth state written before tops had names is stamped with the
// old top before the record moves, so the new top does not start from
// it; a state of the record's top is kept.
func TestStampWatch(t *testing.T) {
	t.Parallel()

	sup := &Supervisor{Store: Store{Root: t.TempDir()}}
	vol := &volume{sup: sup, known: true, rec: Record{Spec: VolumeSpec{Spec: daemon.Spec{Name: vname, Image: topT}}}}

	err := sup.Store.SaveWatch(vname, &WatchState{Highest: 7, Suspended: true})
	if err != nil {
		t.Fatal(err)
	}

	if st, _ := vol.watchState(); st.Highest != 7 || st.Image != topT {
		t.Fatalf("the old top's own state: %+v", st)
	}

	next := VolumeSpec{Spec: daemon.Spec{Name: vname, Image: topN}}

	err = vol.stampWatch(&next)
	if err != nil {
		t.Fatal(err)
	}

	if st, _ := sup.Store.Watch(vname); st.Image != topT || st.Highest != 7 {
		t.Fatalf("stamped: %+v", st)
	}

	vol.rec.Spec = next

	if st, _ := vol.watchState(); st.Highest != 0 || st.Suspended || st.Image != topN {
		t.Fatalf("the new top's state: %+v", st)
	}
}

// S24, review r1 MINOR 14: while no daemon runs, the status names the
// top a revive starts on: the recorded one, not a switch staged for a
// cut; a standby and a teardown start none.
func TestTheStatusNamesTheTopARevivesStartsOn(t *testing.T) {
	t.Parallel()

	staged := VolumeSpec{Spec: daemon.Spec{Name: vname, Image: topN, Backing: []daemon.Layer{{ID: idT, Image: topT}}}}

	for name, tc := range map[string]struct {
		rec  Record
		want string
	}{
		"staged":   {rec: Record{Spec: VolumeSpec{Spec: daemon.Spec{Name: vname, Image: topT}}, Staged: &staged}, want: topT},
		"switched": {rec: Record{Spec: staged}, want: topN},
		"standby":  {rec: Record{Spec: staged, Standby: StandbyArmed}},
		"teardown": {rec: Record{Spec: staged, Teardown: true}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			vol := &volume{known: true, rec: tc.rec}
			if g := vol.liveStatus(); g.Top != "" || g.Live || g.Start != tc.want {
				t.Fatalf("graph = %+v", g)
			}
		})
	}
}
