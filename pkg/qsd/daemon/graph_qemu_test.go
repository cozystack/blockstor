// SPDX-License-Identifier: Apache-2.0

package daemon_test

import (
	"context"
	"errors"
	"os/exec"
	"testing"
	"time"

	"github.com/cozystack/blockstor/pkg/qsd/daemon"
)

// The drain graphs, the stalled one of the test-only fault included,
// are accepted by a real qemu-storage-daemon where one is installed.
// The export is left out: it needs VDUSE, which the e2e test covers.
func TestQEMUAcceptsTheDrainGraphs(t *testing.T) {
	bin, err := exec.LookPath("qemu-storage-daemon")
	if err != nil {
		t.Skip("no qemu-storage-daemon on PATH")
	}

	image := daemon.Spec{Name: "bsq-v", Image: "/dev/vg/lv", Size: 1 << 30}
	drain := image.Drain()

	for name, layout := range map[string]daemon.Layout{
		"failing": {Root: "/run/blockstor/qsd"},
		"stalled": {Root: "/run/blockstor/qsd", TestStallDrain: drain.Name},
	} {
		t.Run(name, func(t *testing.T) {
			args, err := drain.Args(layout)
			if err != nil {
				t.Fatal(err)
			}

			var blockdevs []string

			for i := 0; i+1 < len(args); i++ {
				if args[i] == "--blockdev" {
					blockdevs = append(blockdevs, args[i], args[i+1])
				}
			}

			// A graph QEMU refuses ends the daemon at once; one it
			// accepts runs until the context ends.
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()

			out, err := exec.CommandContext(ctx, bin, blockdevs...).CombinedOutput()
			if ctx.Err() == nil {
				t.Fatalf("qemu-storage-daemon exited: %v: %s", err, out)
			}

			var exit *exec.ExitError
			if err != nil && !errors.As(err, &exit) {
				t.Fatal(err)
			}
		})
	}
}
