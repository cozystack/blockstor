// SPDX-License-Identifier: Apache-2.0

package supervisor_test

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/cozystack/blockstor/pkg/qsd/daemon"
	"github.com/cozystack/blockstor/pkg/qsd/supervisor"
)

const devicePath = "/dev/mapper/" + dmName

func (r *rig) standby() {
	r.t.Helper()

	path, err := r.sup.Standby(context.Background(), &r.spec)
	if err != nil {
		r.t.Fatal(err)
	}

	if path != devicePath {
		r.t.Fatalf("path = %q", path)
	}
}

func (r *rig) record() supervisor.Record {
	r.t.Helper()

	rec, found, err := supervisor.Store{Root: r.root}.Get(name)
	if err != nil || !found {
		r.t.Fatalf("record: %v %v", found, err)
	}

	return rec
}

func (r *rig) setLoops(n int) {
	r.w.mu.Lock()
	defer r.w.mu.Unlock()

	r.w.loops[devicePath] = n
}

// 9.2: a standby device needs no permit and never opens the image. It
// refuses through a drain daemon until an opener other than the
// kubelet's loop device has held it for ArmAfter without a break.
func TestStandbyArmsOnAnOpenerThatStays(t *testing.T) {
	r := newRig(t)
	r.standby()

	st := r.status()
	if st.Kind != supervisor.KindStandby || st.Standby != supervisor.StandbyRefusing || !st.Running ||
		st.DevicePath != devicePath || st.Permit {
		t.Fatalf("status = %+v", st)
	}

	if got := r.w.attachedKinds(); !slices.Equal(got, []daemon.Kind{daemon.KindDrain}) {
		t.Fatalf("attached = %v", got)
	}

	// The kubelet's loop device holds the device: not an opener.
	r.setLoops(1)
	r.w.setOpen(dmName, 1)
	never(t, "arming on the loop device", func() bool { return r.status().Standby == supervisor.StandbyArmed })

	// A probe opens and closes within the hold time, again and again:
	// seen open on 13 polls, 24 ms of the 30.
	for range 5 {
		r.w.setOpen(dmName, 2)
		r.advance(26 * time.Millisecond)
		r.w.setOpen(dmName, 1)
		r.advance(5 * time.Millisecond)
	}

	if r.status().Standby != supervisor.StandbyRefusing {
		t.Fatal("armed by short openers")
	}

	// QEMU opens and stays.
	r.w.setOpen(dmName, 2)
	eventually(t, "the arming", func() bool { return r.status().Standby == supervisor.StandbyArmed })

	if r.record().Standby != supervisor.StandbyArmed {
		t.Fatal("the arming is not recorded")
	}

	eventually(t, "the drain daemon gone", func() bool { return !r.status().Running })

	if calls := strings.Join(r.w.callLog(), "|"); !strings.HasSuffix(calls, "quit drain") {
		t.Fatalf("calls = %s", calls)
	}

	if slices.Contains(r.w.attachedKinds(), daemon.KindImage) {
		t.Fatal("a standby opened the image")
	}
}

// A count of loop devices that cannot be read arms: too early costs a
// stall of the source, too late a paused VM.
func TestStandbyArmsWhenTheLoopsCannotBeCounted(t *testing.T) {
	r := newRig(t)
	r.standby()

	r.w.mu.Lock()
	r.w.loopsErr = errFake
	r.w.mu.Unlock()

	r.w.setOpen(dmName, 1)
	eventually(t, "the arming", func() bool { return r.status().Standby == supervisor.StandbyArmed })
}

// 9.2, steps 1 and 5: a request on an armed device is listed as waiting,
// and the image daemon goes behind the same device when the node takes
// the volume, with the permit, and without failing what waits.
func TestStandbyTakesTheImage(t *testing.T) {
	r := newRig(t)
	r.armAtStart = true
	r.stop()
	r.sup.Shutdown(context.Background())
	r.boot()
	r.standby()

	if r.status().Standby != supervisor.StandbyArmed {
		t.Fatalf("status = %+v", r.status())
	}

	r.w.set(r.w.inflight, "/dev/vdz", 2)
	r.w.setOpen(dmName, 1)

	if st := r.status(); !st.Waiting {
		t.Fatalf("status = %+v", st)
	}

	// Without the permit nothing opens the image.
	if _, err := r.sup.Put(context.Background(), &r.spec); err == nil {
		t.Fatal("served without a permit")
	}

	r.grant()
	eventually(t, "the image served", func() bool { return r.status().Running })

	st := r.status()
	if st.Kind != supervisor.KindImage || st.Standby != "" || st.Waiting {
		t.Fatalf("status = %+v", st)
	}

	// Created behind a drain daemon that quit at once, then the image:
	// no drain daemon was started on the waiting requests.
	if got := r.w.attachedKinds(); !slices.Equal(got, []daemon.Kind{daemon.KindDrain, daemon.KindImage}) {
		t.Fatalf("attached = %v", got)
	}

	if len(r.w.doubleOpen) > 0 {
		t.Fatalf("double open: %v", r.w.doubleOpen)
	}

	// The page cache of both devices is dropped before the image daemon
	// starts on them.
	calls := strings.Join(r.w.callLog(), "|")
	if !strings.Contains(calls, "flush "+devicePath+"|flush /dev/vdz|") ||
		strings.Index(calls, "flush /dev/vdz") > strings.LastIndex(calls, "attach image") {
		t.Fatalf("calls = %s", calls)
	}
}

// 9.2, step 2: the kind is on disk before the daemon is asked to quit,
// the device stays, and the growth suspend is lifted so that what it
// held waits in the virtqueue.
func TestGiveUpRecordsTheKindFirst(t *testing.T) {
	r := newRig(t)
	r.grant()

	// Held for growth at its second mark.
	held := supervisor.WatchState{Highest: 3*gib + mib, Suspended: true, LVSize: 4 * gib}
	if err := (supervisor.Store{Root: r.root}).SaveWatch(name, &held); err != nil {
		t.Fatal(err)
	}

	if _, err := r.sup.Put(context.Background(), &r.spec); err != nil {
		t.Fatal(err)
	}

	if !r.w.dm(dmName).suspended {
		t.Fatal("not held")
	}

	// The VM holds the device while its node gives the image up.
	r.w.setOpen(dmName, 1)

	gate := make(chan struct{})
	r.w.mu.Lock()
	r.w.quitGate = gate
	r.w.mu.Unlock()

	done := make(chan error, 1)

	go func() {
		_, err := r.sup.Standby(context.Background(), &r.spec)
		done <- err
	}()

	eventually(t, "the quit", func() bool {
		r.w.mu.Lock()
		defer r.w.mu.Unlock()

		return len(r.w.quit) > 0
	})

	if r.record().Standby != supervisor.StandbyArmed {
		t.Fatal("quit sent before the kind was recorded")
	}

	select {
	case err := <-done:
		t.Fatalf("answered before the image was closed: %v", err)
	default:
	}

	close(gate)

	if err := <-done; err != nil {
		t.Fatal(err)
	}

	st := r.status()
	if st.Running || st.Standby != supervisor.StandbyArmed || st.DevicePath != devicePath || st.Suspended {
		t.Fatalf("status = %+v", st)
	}

	if r.w.dm(dmName).suspended {
		t.Fatal("the device is still suspended")
	}

	// The permit outlives nothing here: the satellite removes it first,
	// and with it gone no restart brings the image back.
	r.revoke()
	r.w.set(r.w.inflight, "/dev/vdz", 1)
	never(t, "the image reopened", func() bool { return r.status().Running })

	if calls := strings.Join(r.w.callLog(), "|"); strings.Contains(calls, "detach") {
		t.Fatalf("the device was torn down: %s", calls)
	}
}

// A restarted supervisor finds an armed device with requests waiting:
// a drain daemon would fail them, so none is started.
func TestArmedStandbySurvivesARestart(t *testing.T) {
	r := newRig(t)
	r.armAtStart = true
	r.stop()
	r.sup.Shutdown(context.Background())
	r.boot()
	r.standby()
	r.w.set(r.w.inflight, "/dev/vdz", 3)
	r.w.setOpen(dmName, 1)

	before := len(r.w.attachedKinds())

	r.stop()
	r.sup.Shutdown(context.Background())
	r.boot()

	eventually(t, "the standby known again", func() bool { return r.status().Standby == supervisor.StandbyArmed })
	never(t, "a daemon on the waiting requests", func() bool { return len(r.w.attachedKinds()) > before })

	if !r.status().Waiting {
		t.Fatalf("status = %+v", r.status())
	}
}

// A refusing device after a restart is refusing again: behind a drain
// daemon, with the arming rule running.
func TestRefusingStandbySurvivesARestart(t *testing.T) {
	r := newRig(t)
	r.standby()
	r.stop()
	r.sup.Shutdown(context.Background())
	r.boot()

	eventually(t, "the drain daemon back", func() bool {
		st := r.status()

		return st.Standby == supervisor.StandbyRefusing && st.Running
	})

	r.w.setOpen(dmName, 1)
	eventually(t, "the arming", func() bool { return r.status().Standby == supervisor.StandbyArmed })
}

// Detaching an armed device puts a drain daemon behind it first, so that
// a waiting request fails instead of blocking the teardown (9.2).
func TestStopOfAnArmedStandby(t *testing.T) {
	r := newRig(t)
	r.armAtStart = true
	r.stop()
	r.sup.Shutdown(context.Background())
	r.boot()
	r.standby()

	if err := r.sup.Stop(context.Background(), name); err != nil {
		t.Fatal(err)
	}

	if calls := strings.Join(r.w.callLog(), "|"); !strings.HasSuffix(calls, "dm remove|attach drain|detach drain") {
		t.Fatalf("calls = %s", calls)
	}

	if r.status().Name != "<gone>" {
		t.Fatal("still listed")
	}
}

// 9.2, R2: requests on an armed device ask for the image only while
// something other than the kubelet's loop devices holds it: read-ahead
// that completes after its reader closed, or a read through a loop
// device, must not take the image from the VM.
func TestWaitingNeedsAnOpener(t *testing.T) {
	r := newRig(t)
	r.armAtStart = true
	r.stop()
	r.sup.Shutdown(context.Background())
	r.boot()
	r.standby()
	r.w.set(r.w.inflight, "/dev/vdz", 2)

	if r.status().Waiting {
		t.Fatal("waiting with nobody holding the device")
	}

	r.setLoops(1)
	r.w.setOpen(dmName, 1)

	if r.status().Waiting {
		t.Fatal("waiting for the kubelet's loop device")
	}

	r.w.setOpen(dmName, 2)

	if !r.status().Waiting {
		t.Fatalf("status = %+v", r.status())
	}
}

// 9.2, R3: a flush waits on an armed device like any other request, but
// /sys/block/<disk>/inflight does not count it; debugfs does.
func TestWaitingCountsFlushes(t *testing.T) {
	r := newRig(t)
	r.armAtStart = true
	r.stop()
	r.sup.Shutdown(context.Background())
	r.boot()
	r.standby()
	r.w.setOpen(dmName, 1)
	r.w.set(r.w.flushes, "/dev/vdz", 1)

	if !r.status().Waiting {
		t.Fatalf("a waiting flush is not seen: %+v", r.status())
	}

	r.w.mu.Lock()
	r.w.noDebugfs = true
	r.w.mu.Unlock()

	if r.status().Waiting {
		t.Fatal("a flush counted without debugfs")
	}
}

// 9.2, R2 and R4: an armed device that nothing but loop devices holds
// refuses again, through a drain daemon, so that what waits on it fails
// instead of taking the image later; a device something holds stays
// armed however long, and so does one whose loop devices cannot be
// counted.
func TestArmedStandbyRefusesOnlyWhenNobodyHoldsIt(t *testing.T) {
	r := newRig(t)
	r.standby()
	r.w.setOpen(dmName, 1)
	eventually(t, "the arming", func() bool { return r.status().Standby == supervisor.StandbyArmed })
	eventually(t, "the drain daemon gone", func() bool { return !r.status().Running })

	never(t, "refusing a held device", func() bool { return r.status().Standby != supervisor.StandbyArmed })

	r.w.mu.Lock()
	r.w.loopsErr = errFake
	r.w.mu.Unlock()
	r.setLoops(1)
	never(t, "refusing a device whose loops cannot be counted", func() bool {
		return r.status().Standby != supervisor.StandbyArmed
	})

	r.w.mu.Lock()
	r.w.loopsErr = nil
	r.w.mu.Unlock()
	r.w.set(r.w.inflight, "/dev/vdz", 1)
	eventually(t, "refusing again", func() bool {
		st := r.status()

		return st.Standby == supervisor.StandbyRefusing && st.Running
	})

	if r.record().Standby != supervisor.StandbyRefusing {
		t.Fatal("the refusing kind is not recorded")
	}

	if got := r.w.attachedKinds(); !slices.Equal(got, []daemon.Kind{daemon.KindDrain, daemon.KindDrain}) {
		t.Fatalf("attached = %v", got)
	}

	// The next VM arms it again.
	r.w.setOpen(dmName, 2)
	eventually(t, "armed again", func() bool { return r.status().Standby == supervisor.StandbyArmed })
}

// The fallback of 9.2 stays armed with nobody on the device.
func TestArmedAtStartStaysArmed(t *testing.T) {
	r := newRig(t)
	r.armAtStart = true
	r.stop()
	r.sup.Shutdown(context.Background())
	r.boot()
	r.standby()

	never(t, "refusing", func() bool { return r.status().Standby != supervisor.StandbyArmed })
}
