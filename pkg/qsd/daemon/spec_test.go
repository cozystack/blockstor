// SPDX-License-Identifier: Apache-2.0

package daemon_test

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/cozystack/blockstor/pkg/qsd/daemon"
)

func TestArgsBuildTheWritethroughGraph(t *testing.T) {
	spec := daemon.Spec{Name: "bsq-v", Image: "/dev/vg/lv"}
	layout := daemon.Layout{Root: "/run/blockstor/qsd"}

	args, err := spec.Args(layout)
	if err != nil {
		t.Fatal(err)
	}

	opts := map[string]string{}
	for i := 0; i+1 < len(args); i += 2 {
		opts[args[i]] += args[i+1] + "\n"
	}

	blockdevs := strings.Split(strings.TrimSpace(opts["--blockdev"]), "\n")
	if len(blockdevs) != 2 {
		t.Fatalf("blockdevs = %q", blockdevs)
	}

	var proto, format, export map[string]any

	mustJSON(t, blockdevs[0], &proto)
	mustJSON(t, blockdevs[1], &format)
	mustJSON(t, strings.TrimSpace(opts["--export"]), &export)

	if proto["driver"] != "host_device" || proto["filename"] != "/dev/vg/lv" || proto["aio"] != "native" ||
		proto["cache"].(map[string]any)["direct"] != true || proto["node-name"] != daemon.NodeProtocol {
		t.Errorf("protocol node = %v", proto)
	}

	if format["driver"] != "qcow2" || format["file"] != daemon.NodeProtocol || format["node-name"] != daemon.NodeFormat {
		t.Errorf("format node = %v", format)
	}

	if export["type"] != "vduse-blk" || export["writable"] != true || export["writethrough"] != true ||
		export["name"] != "bsq-v" || export["node-name"] != daemon.NodeFormat || export["num-queues"] != 4.0 ||
		export["queue-size"] != 256.0 || export["id"] != daemon.ExportID {
		t.Errorf("export = %v", export)
	}

	if opts["--chardev"] != "socket,id=qmp,path=/run/blockstor/qsd/bsq-v.qmp,server=on,wait=off\n" ||
		opts["--monitor"] != "chardev=qmp\n" || opts["--pidfile"] != "/run/blockstor/qsd/bsq-v.pid\n" {
		t.Errorf("monitor options = %v", opts)
	}
}

func mustJSON(t *testing.T, s string, out any) {
	t.Helper()

	if err := json.Unmarshal([]byte(s), out); err != nil {
		t.Fatalf("%q: %v", s, err)
	}
}

func TestValidateRefuses(t *testing.T) {
	layout := daemon.Layout{Root: "/run/blockstor/qsd"}
	good := daemon.Spec{Name: "bsq-v", Image: "/dev/vg/lv"}

	bad := []struct {
		spec   daemon.Spec
		layout daemon.Layout
	}{
		{daemon.Spec{Image: "/dev/vg/lv"}, layout},
		{daemon.Spec{Name: "a/b", Image: "/dev/vg/lv"}, layout},
		{daemon.Spec{Name: "a,b", Image: "/dev/vg/lv"}, layout},
		{daemon.Spec{Name: "bsq-v", Image: "vg/lv"}, layout},
		{daemon.Spec{Name: "bsq-v", Image: "/dev/vg/lv", Driver: "nbd"}, layout},
		{daemon.Spec{Name: "bsq-v", Image: "/dev/vg/lv", AIO: "posix"}, layout},
		{daemon.Spec{Name: "bsq-v", Image: "/dev/vg/lv", Queues: 65}, layout},
		{daemon.Spec{Name: "bsq-v", Image: "/dev/vg/lv", QueueSize: 100}, layout},
		{daemon.Spec{Name: "bsq-v", Image: "/dev/vg/lv", Backing: []daemon.Layer{{ID: "xyz", Image: "/dev/vg/a"}}}, layout},
		{daemon.Spec{Name: "bsq-v", Image: "/dev/vg/lv", Backing: []daemon.Layer{{ID: "0000000a", Image: "vg/a"}}}, layout},
		{daemon.Spec{Name: "bsq-v", Image: "/dev/vg/lv", Backing: []daemon.Layer{
			{ID: "0000000a", Image: "/dev/vg/a"}, {ID: "0000000a", Image: "/dev/vg/b"},
		}}, layout},
		{good, daemon.Layout{Root: "relative"}},
		{good, daemon.Layout{Root: "/run/a,b"}},
		{good, daemon.Layout{Root: "/" + strings.Repeat("x", 100)}},
	}

	for _, tc := range bad {
		if _, err := tc.spec.Args(tc.layout); !errors.Is(err, daemon.ErrInvalidSpec) {
			t.Errorf("Args(%+v, %+v) err = %v, want ErrInvalidSpec", tc.spec, tc.layout, err)
		}
	}

	if err := good.Validate(layout); err != nil {
		t.Fatal(err)
	}

	// The longest derived name fits the production layout.
	longest := daemon.Spec{Name: strings.Repeat("n", daemon.MaxNameLen), Image: "/dev/x"}
	if err := longest.Validate(layout); err != nil {
		t.Fatalf("longest name does not fit: %v", err)
	}
}

func TestImageGraphPinsItsSafety(t *testing.T) {
	spec := daemon.Spec{Name: "bsq-v", Image: "/dev/vg/lv"}

	args, err := spec.Args(daemon.Layout{Root: "/run/blockstor/qsd"})
	if err != nil {
		t.Fatal(err)
	}

	var proto, format map[string]any

	mustJSON(t, args[1], &proto)
	mustJSON(t, args[3], &format)

	// The format is never probed and no backing file is ever opened
	// from a header (Q2); discards are passed down (X10).
	if v, ok := format["backing"]; !ok || v != nil {
		t.Errorf("backing = %v, %v; want an explicit null", v, ok)
	}

	if format["discard"] != "unmap" || proto["discard"] != "unmap" {
		t.Errorf("discard: proto %v, format %v", proto["discard"], format["discard"])
	}
}

func TestDrainGraph(t *testing.T) {
	image := daemon.Spec{Name: "bsq-v", Image: "/dev/vg/lv", Size: 1 << 30, Queues: 2, QueueSize: 128}
	drain := image.Drain()

	if drain.Kind != daemon.KindDrain || drain.Image != "" {
		t.Fatalf("drain = %+v", drain)
	}

	layout := daemon.Layout{Root: "/run/blockstor/qsd"}

	imageArgs, err := image.Args(layout)
	if err != nil {
		t.Fatal(err)
	}

	args, err := drain.Args(layout)
	if err != nil {
		t.Fatal(err)
	}

	if strings.Contains(strings.Join(args, " "), "/dev/vg/lv") {
		t.Fatalf("a drain daemon names the LV: %v", args)
	}

	var null, dbg, raw map[string]any

	mustJSON(t, args[1], &null)
	mustJSON(t, args[3], &dbg)
	mustJSON(t, args[5], &raw)

	if null["driver"] != "null-co" || null["size"] != float64(1<<30) {
		t.Errorf("null node = %v", null)
	}

	rules, _ := dbg["inject-error"].([]any)
	if dbg["driver"] != "blkdebug" || dbg["image"] != null["node-name"] || len(rules) != 3 {
		t.Errorf("blkdebug node = %v", dbg)
	}

	for _, r := range rules {
		rule, _ := r.(map[string]any)
		if rule["errno"] != 5.0 || rule["once"] != false {
			t.Errorf("rule = %v", rule)
		}
	}

	if raw["driver"] != "raw" || raw["file"] != dbg["node-name"] || raw["node-name"] != daemon.NodeFormat {
		t.Errorf("raw node = %v", raw)
	}

	// The export is the image daemon's, parameter for parameter (Q15).
	if exportOf(t, args) != exportOf(t, imageArgs) {
		t.Errorf("exports differ:\n%s\n%s", exportOf(t, args), exportOf(t, imageArgs))
	}

	if bad := (daemon.Spec{Name: "bsq-v", Kind: daemon.KindDrain}); bad.Validate(layout) == nil {
		t.Error("a drain daemon without a size validated")
	}

	if bad := (daemon.Spec{Name: "bsq-v", Kind: "standby", Image: "/x"}); bad.Validate(layout) == nil {
		t.Error("an unknown kind validated")
	}

	if bad := (daemon.Spec{Name: "bsq-v", Image: "/x", Size: 1000}); bad.Validate(layout) == nil {
		t.Error("a size that is not a multiple of a sector validated")
	}
}

// The test-only fault TestStallDrain makes the drain daemon of that one
// device answer nothing: no error rules, and a null node that delays
// every request by a day. Every other drain daemon is as before.
func TestAStalledDrainGraphAnswersNothing(t *testing.T) {
	image := daemon.Spec{Name: "bsq-v", Image: "/dev/vg/lv", Size: 1 << 30}
	drain := image.Drain()
	other := drain
	other.Name = "bsq-w"

	layout := daemon.Layout{Root: "/run/blockstor/qsd", TestStallDrain: "bsq-v"}

	args, err := drain.Args(layout)
	if err != nil {
		t.Fatal(err)
	}

	var null, dbg map[string]any

	mustJSON(t, args[1], &null)
	mustJSON(t, args[3], &dbg)

	// QEMU refuses an empty inject-error as an unknown option: the key
	// is left out.
	if _, ok := dbg["inject-error"]; ok || null["latency-ns"] != float64(24*time.Hour) {
		t.Fatalf("stalled drain: null %v, blkdebug %v", null, dbg)
	}

	args, err = other.Args(layout)
	if err != nil {
		t.Fatal(err)
	}

	null, dbg = nil, nil

	mustJSON(t, args[1], &null)
	mustJSON(t, args[3], &dbg)

	rules, _ := dbg["inject-error"].([]any)
	if _, ok := null["latency-ns"]; ok || len(rules) != 3 {
		t.Fatalf("another drain stalled: null %v, blkdebug %v", null, dbg)
	}
}

func exportOf(t *testing.T, args []string) string {
	t.Helper()

	for i, arg := range args {
		if arg == "--export" {
			return args[i+1]
		}
	}

	t.Fatal("no export")

	return ""
}

func TestInflightBound(t *testing.T) {
	spec := daemon.Spec{Name: "bsq-v", Image: "/x"}
	if got := spec.InflightBound(1280 << 10); got != 4*256*(1280<<10) {
		t.Fatalf("bound = %d", got)
	}
}

// docs/shared-lun-snapshots.md S4: an image over a chain opens every
// frozen layer read-only, each with the one below as its explicit
// backing and the bottom with none, and the image's own nodes keep
// their names with the top layer as their backing.
func TestImageGraphWithAChain(t *testing.T) {
	spec := daemon.Spec{Name: "bsq-v", Image: "/dev/vg/top", Backing: []daemon.Layer{
		{ID: "0000000a", Image: "/dev/vg/a"}, {ID: "0000000b", Image: "/dev/vg/b"},
	}}

	args, err := spec.Args(daemon.Layout{Root: "/run/blockstor/qsd"})
	if err != nil {
		t.Fatal(err)
	}

	var nodes []map[string]any

	for i := 0; i+1 < len(args); i += 2 {
		if args[i] == "--blockdev" {
			var node map[string]any

			mustJSON(t, args[i+1], &node)
			nodes = append(nodes, node)
		}
	}

	if len(nodes) != 6 {
		t.Fatalf("nodes = %v", nodes)
	}

	want := []struct {
		name, file, filename string
		backing              any
		readOnly             bool
	}{
		{name: "proto-0000000a", filename: "/dev/vg/a", readOnly: true},
		{name: "fmt-0000000a", file: "proto-0000000a", backing: nil, readOnly: true},
		{name: "proto-0000000b", filename: "/dev/vg/b", readOnly: true},
		{name: "fmt-0000000b", file: "proto-0000000b", backing: "fmt-0000000a", readOnly: true},
		{name: daemon.NodeProtocol, filename: "/dev/vg/top"},
		{name: daemon.NodeFormat, file: daemon.NodeProtocol, backing: "fmt-0000000b"},
	}

	for i, w := range want {
		node := nodes[i]
		ro, _ := node["read-only"].(bool)

		if node["node-name"] != w.name || ro != w.readOnly {
			t.Errorf("node %d = %v", i, node)
		}

		if w.filename != "" && node["filename"] != w.filename {
			t.Errorf("node %d filename = %v", i, node["filename"])
		}

		if w.file != "" {
			backing, present := node["backing"]
			if node["file"] != w.file || !present || backing != w.backing {
				t.Errorf("node %d = %v", i, node)
			}
		}
	}

	same := spec
	same.Backing = append([]daemon.Layer(nil), spec.Backing...)

	other := spec
	other.Backing = spec.Backing[:1]

	if !spec.Same(&same) || spec.Same(&other) || !(&daemon.Spec{Name: "x"}).Same(&daemon.Spec{Name: "x", Backing: []daemon.Layer{}}) ||
		!(&daemon.Spec{Name: "x", Backing: []daemon.Layer{}}).Same(&daemon.Spec{Name: "x"}) {
		t.Error("Same compares the chain")
	}
}

// blockdev-reopen takes the complete options of a node and puts the
// ones it is not given back to their defaults, so the reopen of a
// frozen layer for a commit (docs/shared-lun-snapshots.md 8.2) must be
// the open: LayerNodes read-only are the layer's --blockdev arguments,
// read-write differ only in read-only, and FrozenTopNodes read-write are
// the top's arguments, under the names a switch left it.
func TestReopenOptionsAreTheOpenOptions(t *testing.T) {
	spec := daemon.Spec{Name: "bsq-v", Image: "/dev/vg/top", Backing: []daemon.Layer{
		{ID: "0000000a", Image: "/dev/vg/a"}, {ID: "0000000b", Image: "/dev/vg/b"},
	}}

	args, err := spec.Args(daemon.Layout{Root: "/run/blockstor/qsd"})
	if err != nil {
		t.Fatal(err)
	}

	var opened []string

	for i := 0; i+1 < len(args); i += 2 {
		if args[i] == "--blockdev" {
			opened = append(opened, args[i+1])
		}
	}

	encode := func(nodes []map[string]any) string {
		out := make([]string, 0, len(nodes))

		for _, node := range nodes {
			raw, err := json.Marshal(node)
			if err != nil {
				t.Fatal(err)
			}

			out = append(out, string(raw))
		}

		return strings.Join(out, "\n")
	}

	layers := daemon.LayerNodes(&spec, spec.Backing[0], nil, true)
	layers = append(layers, daemon.LayerNodes(&spec, spec.Backing[1], daemon.LayerFormat("0000000a"), true)...)

	if got, want := encode(layers), strings.Join(opened[:4], "\n"); got != want {
		t.Fatalf("reopen read-only:\n%s\nopen:\n%s", got, want)
	}

	got := encode(daemon.LayerNodes(&spec, spec.Backing[0], nil, false))
	if want := strings.ReplaceAll(strings.Join(opened[:2], "\n"), `"read-only":true`, `"read-only":false`); got != want {
		t.Fatalf("reopen read-write:\n%s\nwant:\n%s", got, want)
	}

	top := daemon.FrozenTopNodes(&spec, spec.Image, daemon.NodeProtocol, daemon.NodeFormat, daemon.LayerFormat("0000000b"), false)
	if got, want := encode(top), strings.Join(opened[4:], "\n"); got != want {
		t.Fatalf("a frozen top:\n%s\nopen:\n%s", got, want)
	}

	for _, node := range daemon.FrozenTopNodes(&spec, spec.Image, "proto-top1", "fmt-top1", nil, true) {
		if node["read-only"] != true || node["discard"] != "unmap" {
			t.Fatalf("a frozen top reopened read-only: %v", node)
		}
	}
}
