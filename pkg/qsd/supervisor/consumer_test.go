// SPDX-License-Identifier: Apache-2.0

package supervisor_test

import (
	"context"
	"slices"
	"strings"
	"testing"

	"github.com/cozystack/blockstor/pkg/qsd/supervisor"
)

// changesSince lists the calls after the first mark that suspend the
// consumer's device or give it a new table.
func (r *rig) changesSince(mark int) []string {
	var out []string

	for _, call := range r.w.callLog()[mark:] {
		if strings.HasPrefix(call, "dm reload") || call == "dm suspend" || call == "dm resume" {
			out = append(out, call)
		}
	}

	return out
}

// Q5: the node gives the image up, and the consumer's device, which
// requests may wait in with no daemon behind it, is neither suspended
// nor given a new table.
func TestGivingUpLeavesTheConsumerDeviceAlone(t *testing.T) {
	r := newRig(t)
	r.grant()

	if _, err := r.sup.Put(context.Background(), &r.spec); err != nil {
		t.Fatal(err)
	}

	mark := len(r.w.callLog())

	r.revoke()
	r.standby()

	if got := r.changesSince(mark); len(got) > 0 {
		t.Fatalf("the device was changed: %v", got)
	}
}

// Q5, X8: after a restart of the pod an armed device with requests
// waiting is found as it was, and the image daemon goes behind the
// device a drain daemon created without a suspend: the table the
// supervisor wants is the one the kernel prints back.
func TestTheImageTakesARestartedArmedDeviceWithoutASuspend(t *testing.T) {
	r := newRig(t)
	r.armAtStart = true
	r.reboot()
	r.standby()
	r.w.set(r.w.inflight, "/dev/vdz", 2)
	r.w.setOpen(dmName, 1)

	r.reboot()
	eventually(t, "the standby known again", func() bool { return r.status().Standby == supervisor.StandbyArmed })

	mark := len(r.w.callLog())

	r.grant()

	if _, err := r.sup.Put(context.Background(), &r.spec); err != nil {
		t.Fatal(err)
	}

	if st := r.status(); !st.Running || st.Kind != supervisor.KindImage {
		t.Fatalf("status = %+v", st)
	}

	if !slices.Contains(r.w.callLog()[mark:], "attach image") {
		t.Fatalf("calls = %v", r.w.callLog()[mark:])
	}

	if got := r.changesSince(mark); len(got) > 0 {
		t.Fatalf("the device was changed: %v", got)
	}
}

// Q5: an armed device has no daemon. A larger size recorded for it is
// not loaded until the image daemon is behind the disk and has grown
// it, also not after a restart of the pod.
func TestAnArmedDeviceKeepsItsTableUntilTheImageServesIt(t *testing.T) {
	r := newRig(t)
	r.armAtStart = true
	r.reboot()
	r.standby()
	r.w.set(r.w.inflight, "/dev/vdz", 2)
	r.w.setOpen(dmName, 1)

	bigger := r.spec
	bigger.Size = 200 * gib
	bigger.Policy.MaxPhysical = 202 * gib

	if _, err := r.sup.Standby(context.Background(), &bigger); err != nil {
		t.Fatal(err)
	}

	r.reboot()
	eventually(t, "the standby known again", func() bool { return r.status().Standby == supervisor.StandbyArmed })

	mark := len(r.w.callLog())

	never(t, "a change of the armed device, or an error", func() bool {
		return len(r.changesSince(mark)) > 0 || r.status().Error != ""
	})

	r.grant()

	if _, err := r.sup.Put(context.Background(), &bigger); err != nil {
		t.Fatal(err)
	}

	calls := strings.Join(r.w.callLog()[mark:], "|")
	if !strings.Contains(calls, "attach image|block_resize 214748364800|dm reload 0 419430400 linear 252:0 0|dm resume") {
		t.Fatalf("calls = %s", calls)
	}
}
