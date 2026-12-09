// SPDX-License-Identifier: Apache-2.0

package supervisor_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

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

const (
	name2   = "bsq-pvc-2_00000"
	dmName2 = "bs-pvc-2_00000"
	image2  = "/dev/san_a/pvc-2_00000"
)

// statusOf is the status of the volume n.
func (r *rig) statusOf(n string) supervisor.Status {
	r.t.Helper()

	for _, st := range r.sup.Statuses(context.Background()) {
		if st.Name == n {
			return st
		}
	}

	return supervisor.Status{Name: "<gone>"}
}

// docs/shared-lun.md D61: a volume's status names its LV, by which the
// satellite tells the volumes of a shared space being removed.
func TestTheStatusNamesTheImage(t *testing.T) {
	r := newRig(t)
	r.reboot()
	r.grant()

	if _, err := r.sup.Put(context.Background(), &r.spec); err != nil {
		t.Fatal(err)
	}

	if got := r.statusOf(r.spec.Name); got.Image == "" || got.Image != r.spec.Image {
		t.Fatalf("status image %q, want %q", got.Image, r.spec.Image)
	}
}

// Q5: a device-mapper call that does not return holds neither the
// volume's actor nor any other volume. It is given up after its bound
// and shown in the status; the device takes no other changing call
// while it is pending, and the volume converges once it returns.
func TestAStuckDeviceMapperCallHoldsNothingElse(t *testing.T) {
	r := newRig(t)
	r.dmTimeout = 20 * time.Millisecond
	r.reboot()
	r.grant()

	if _, err := r.sup.Put(context.Background(), &r.spec); err != nil {
		t.Fatal(err)
	}

	gate := make(chan struct{})
	release := sync.OnceFunc(func() { close(gate) })
	t.Cleanup(release)

	r.w.mu.Lock()
	r.w.dmGate[dmName] = gate
	r.w.mu.Unlock()

	bigger := r.spec
	bigger.Size = 200 * gib
	bigger.Policy.MaxPhysical = 202 * gib

	if _, err := r.sup.Put(context.Background(), &bigger); !errors.Is(err, supervisor.ErrDMStuck) {
		t.Fatalf("put: %v", err)
	}

	if st := r.status(); !strings.HasPrefix(st.Stuck, "reload since ") {
		t.Fatalf("status = %+v", st)
	}

	// The next change does not queue behind the stuck one.
	if _, err := r.sup.Put(context.Background(), &bigger); !errors.Is(err, supervisor.ErrDMStuck) {
		t.Fatalf("second put: %v", err)
	}

	r.w.mu.Lock()
	gated := r.w.gated
	r.w.mu.Unlock()

	if gated != 1 {
		t.Fatalf("%d calls reached the stuck device", gated)
	}

	// Another volume is served meanwhile.
	spec2 := r.spec
	spec2.Name, spec2.Image, spec2.DMName = name2, image2, dmName2

	r.w.mu.Lock()
	r.w.lvBytes[image2] = 4 * gib
	r.w.disks[name2] = "/dev/vdy"
	r.w.diskBytes["/dev/vdy"] = vsize
	r.w.maxKiB["/dev/vdy"] = 1280
	r.w.mu.Unlock()

	if err := r.perm.Grant(name2); err != nil {
		t.Fatal(err)
	}

	if _, err := r.sup.Put(context.Background(), &spec2); err != nil {
		t.Fatal(err)
	}

	if st := r.statusOf(name2); !st.Running || st.Stuck != "" {
		t.Fatalf("status of the other volume = %+v", st)
	}

	release()
	eventually(t, "the stuck call returned", func() bool { return r.status().Stuck == "" })
	eventually(t, "the larger table", func() bool {
		d := r.w.dm(dmName)

		return d.table == "0 419430400 linear 252:0 0" && !d.suspended
	})
}

// Q5: the image daemon exits while a resume of the consumer's device
// waits for the requests below it, which only a daemon answers. The
// resume is given up at once, the daemon is started again, and the
// resume returns once the new daemon serves the disk: the restart does
// not wait behind the device-mapper call.
func TestADaemonThatExitsDuringAResumeIsRestartedFirst(t *testing.T) {
	r := newRig(t)
	r.dmTimeout = 5 * time.Second
	r.reboot()
	r.grant()

	if _, err := r.sup.Put(context.Background(), &r.spec); err != nil {
		t.Fatal(err)
	}

	var kill sync.Once

	r.w.mu.Lock()
	r.w.servedBy = map[string]string{dmName: name}
	r.w.onResume = func() { kill.Do(func() { r.w.lastHandle().die() }) }
	r.w.mu.Unlock()

	mark := len(r.w.callLog())

	bigger := r.spec
	bigger.Size = 200 * gib
	bigger.Policy.MaxPhysical = 202 * gib

	answer := make(chan error, 1)

	go func() {
		_, err := r.sup.Put(context.Background(), &bigger)
		answer <- err
	}()

	select {
	case err := <-answer:
		if !errors.Is(err, supervisor.ErrDMStuck) {
			t.Fatalf("put: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the volume waited behind the resume")
	}

	eventually(t, "the daemon back and the resume done", func() bool {
		st := r.status()

		return st.Running && st.Restarts > 0 && st.Stuck == ""
	})

	calls := r.w.callLog()[mark:]
	if slices.Index(calls, "attach image") < 0 || slices.Index(calls, "attach image") > slices.Index(calls, "dm resume") {
		t.Fatalf("calls = %v", calls)
	}
}

// X3: the satellite sends its last reported allocation with nearly
// every request. A new one alone does not restart the growth loop,
// which would arm its marks again and lose the observation under way;
// a new policy does.
func TestANewAllocationDoesNotRestartTheGrowthLoop(t *testing.T) {
	r := newRig(t)
	r.grant()

	if _, err := r.sup.Put(context.Background(), &r.spec); err != nil {
		t.Fatal(err)
	}

	eventually(t, "the first mark armed", func() bool { return r.w.armings() > 0 })

	armed := r.w.armings()
	seeded := r.spec
	seeded.Allocated = gib

	if _, err := r.sup.Put(context.Background(), &seeded); err != nil {
		t.Fatal(err)
	}

	never(t, "the marks armed again", func() bool { return r.w.armings() > armed })

	widened := seeded
	widened.Policy.ExtendBelow += gib

	if _, err := r.sup.Put(context.Background(), &widened); err != nil {
		t.Fatal(err)
	}

	eventually(t, "the loop restarted under the new policy", func() bool { return r.w.armings() > armed })
}
