// SPDX-License-Identifier: Apache-2.0

package supervisor_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/cozystack/blockstor/pkg/qsd/daemon"
	"github.com/cozystack/blockstor/pkg/qsd/supervisor"
)

const consumerUUID = "BSQ-aaaa1111-bbbb2222"

// docs/storage-pool-lost.md 4.2: the consumer's device carries the dm
// UUID of the LV it serves, set when it is created.
func TestANewConsumerDeviceGetsItsUUID(t *testing.T) {
	r := newRig(t)
	r.grant()
	r.spec.DMUUID = consumerUUID

	_, err := r.sup.Put(context.Background(), &r.spec)
	if err != nil {
		t.Fatal(err)
	}

	calls := strings.Join(r.w.callLog(), "|")
	if !strings.Contains(calls, "dm create 0 209715200 linear 252:0 0|dm setuuid "+consumerUUID) {
		t.Fatalf("calls = %s", calls)
	}
}

// A device that exists without a UUID, from before the change, gets it.
func TestAnExistingConsumerDeviceWithoutAUUIDGetsIt(t *testing.T) {
	r := newRig(t)
	r.grant()
	r.spec.DMUUID = consumerUUID
	r.presetDevice("")

	_, err := r.sup.Put(context.Background(), &r.spec)
	if err != nil {
		t.Fatal(err)
	}

	if !slices.Contains(r.w.callLog(), "dm setuuid "+consumerUUID) {
		t.Fatalf("calls = %v", r.w.callLog())
	}

	// Once set, nothing sets it again.
	_, err = r.sup.Put(context.Background(), &r.spec)
	if err != nil {
		t.Fatal(err)
	}

	sets := 0

	for _, call := range r.w.callLog() {
		if strings.HasPrefix(call, "dm setuuid") {
			sets++
		}
	}

	if sets != 1 {
		t.Fatalf("%d setuuid calls, want 1", sets)
	}
}

// A device that already names the LV, as after a supervisor restart, is
// taken as it is.
func TestAConsumerDeviceOfTheLVIsTakenAsItIs(t *testing.T) {
	r := newRig(t)
	r.grant()
	r.spec.DMUUID = consumerUUID
	r.presetDevice(consumerUUID)

	_, err := r.sup.Put(context.Background(), &r.spec)
	if err != nil {
		t.Fatal(err)
	}

	for _, call := range r.w.callLog() {
		if strings.HasPrefix(call, "dm setuuid") || strings.HasPrefix(call, "dm create") {
			t.Fatalf("the device was made again: %v", r.w.callLog())
		}
	}
}

// A device of the volume's name that serves another LV, as one a lost
// space left behind, is refused and not served.
func TestAConsumerDeviceOfAnotherLVIsNotTakenOver(t *testing.T) {
	r := newRig(t)
	r.grant()
	r.spec.DMUUID = consumerUUID
	r.presetDevice("BSQ-0ld-1v")

	_, err := r.sup.Put(context.Background(), &r.spec)
	if !errors.Is(err, supervisor.ErrForeignDevice) {
		t.Fatalf("Put over a foreign device: %v", err)
	}

	for _, call := range r.w.callLog() {
		if strings.HasPrefix(call, "dm setuuid") || strings.HasPrefix(call, "dm reload") {
			t.Fatalf("the foreign device was changed: %v", r.w.callLog())
		}
	}
}

// docs/shared-lun-snapshots.md 5.2, the consumer's identity: an online
// snapshot moves the image to a new top LV and the spec keeps the dm
// UUID the device got when it was made, so the device made before the
// snapshot stays the volume's own: through the switch in place, a
// daemon revived on the record, and a supervisor started again.
func TestAnOnlineSnapshotKeepsTheConsumerDevice(t *testing.T) {
	r := newRig(t)
	r.spec.DMUUID = consumerUUID
	next := r.serveThenSnapshot()

	r.w.lastHandle().die()
	eventually(t, "the restart", func() bool { return len(r.w.attachedKinds()) == 2 && r.status().Running })

	r.reboot()
	eventually(t, "the start after a reboot", func() bool { return r.status().Running })

	_, err := r.sup.Put(context.Background(), &next)
	if err != nil {
		t.Fatalf("Put after the snapshot: %v", err)
	}

	r.w.mu.Lock()
	defer r.w.mu.Unlock()

	if dev := r.w.dms[dmName]; dev == nil || dev.uuid != consumerUUID {
		t.Fatalf("the consumer device: %+v", dev)
	}

	creates := 0

	for _, call := range r.w.calls {
		if strings.HasPrefix(call, "dm create") {
			creates++
		}

		if strings.HasPrefix(call, "dm setuuid") && call != "dm setuuid "+consumerUUID {
			t.Fatalf("the device was given another uuid: %v", r.w.calls)
		}
	}

	if creates != 1 {
		t.Fatalf("the device was made %d times: %v", creates, r.w.calls)
	}
}

func TestConsumerUUID(t *testing.T) {
	t.Parallel()

	got := supervisor.ConsumerUUID("Xk3a-12-Bc", "lv-UU-ID")
	if got != "BSQ-Xk3a12Bc-lvUUID" {
		t.Fatalf("ConsumerUUID = %q", got)
	}

	if supervisor.ConsumerUUID("", "lv") != "" || supervisor.ConsumerUUID("vg", "") != "" {
		t.Fatal("a UUID without both halves")
	}
}

// A dm UUID outside BSQ- would claim a device of LVM or multipath.
func TestASpecWithAnotherDMUUIDIsRefused(t *testing.T) {
	r := newRig(t)
	r.grant()
	r.spec.DMUUID = "LVM-abc"

	_, err := r.sup.Put(context.Background(), &r.spec)
	if !errors.Is(err, daemon.ErrInvalidSpec) || !strings.Contains(err.Error(), "uuid") {
		t.Fatalf("Put with an LVM- uuid: %v", err)
	}
}

// presetDevice puts the consumer's device in place before the volume is
// served, with the table it would get and dm UUID uuid.
func (r *rig) presetDevice(uuid string) {
	r.w.mu.Lock()
	defer r.w.mu.Unlock()

	r.w.dms[dmName] = &fakeDM{table: "0 209715200 linear 252:0 0", uuid: uuid}
}
