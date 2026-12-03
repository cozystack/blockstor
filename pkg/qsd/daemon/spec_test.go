// SPDX-License-Identifier: Apache-2.0

package daemon_test

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"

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
