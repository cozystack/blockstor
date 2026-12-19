// SPDX-License-Identifier: Apache-2.0

package supervisor_test

import (
	"context"
	"slices"
	"strings"
	"testing"

	"github.com/cozystack/blockstor/pkg/qsd/daemon"
	"github.com/cozystack/blockstor/pkg/qsd/supervisor"
)

const (
	frozenID = "0b52d4e8"
	nextTop  = "/dev/san_a/bsl_c41d0f77"
)

// snapshotted is the rig's spec one online snapshot later: the image
// frozen under a new top (docs/shared-lun-snapshots.md 5.2).
func (r *rig) snapshotted() supervisor.VolumeSpec {
	next := r.spec
	next.Image = nextTop
	next.Backing = []daemon.Layer{{ID: frozenID, Image: image}}

	return next
}

// serveThenSnapshot serves the rig's spec, then asks for the snapshotted
// one and returns it.
func (r *rig) serveThenSnapshot() supervisor.VolumeSpec {
	r.t.Helper()
	r.grant()
	r.w.lvBytes[nextTop] = 4 * gib

	if _, err := r.sup.Put(context.Background(), &r.spec); err != nil {
		r.t.Fatal(err)
	}

	next := r.snapshotted()

	if _, err := r.sup.Put(context.Background(), &next); err != nil {
		r.t.Fatal(err)
	}

	return next
}

func (r *rig) graph() supervisor.Graph {
	r.t.Helper()

	if g := r.status().Graph; g != nil {
		return *g
	}

	return supervisor.Graph{}
}

// 5.2, step 4: the running daemon adds the new top and switches to it,
// the record first; the export writes the new top over the old one,
// which is read-only, and the threshold moves to the new top's node.
func TestSwitchToANewTop(t *testing.T) {
	r := newRig(t)
	r.serveThenSnapshot()

	if n := len(r.w.attachedKinds()); n != 1 {
		t.Fatalf("the switch started %d daemons", n)
	}

	calls := strings.Join(r.w.callLog(), "|")
	if !strings.Contains(calls, "blockdev-add proto-top1|blockdev-add fmt-top1|blockdev-snapshot fmt fmt-top1") {
		t.Fatalf("calls = %s", calls)
	}

	q := r.w.lastHandle().qmp
	if got := q.exportChain(); !slices.Equal(got, []string{nextTop, image}) {
		t.Fatalf("export chain = %v", got)
	}

	if got := q.writableImages(); !slices.Equal(got, []string{nextTop}) {
		t.Fatalf("writable = %v", got)
	}

	if g := r.graph(); g.Top != nextTop || !g.Live {
		t.Fatalf("graph = %+v", g)
	}

	eventually(t, "the threshold on the new top", func() bool {
		r.w.mu.Lock()
		defer r.w.mu.Unlock()

		return slices.Contains(q.thresholdNodes, "proto-top1")
	})

	if rec := r.record(); rec.Spec.Image != nextTop {
		t.Fatalf("record = %+v", rec.Spec)
	}

	// A second snapshot switches again, the overlay named apart.
	third := r.snapshotted()
	third.Image = "/dev/san_a/bsl_9a9a9a9a"
	third.Backing = append(third.Backing, daemon.Layer{ID: "c41d0f77", Image: nextTop})

	if _, err := r.sup.Put(context.Background(), &third); err != nil {
		t.Fatal(err)
	}

	if got := q.exportChain(); !slices.Equal(got, []string{third.Image, nextTop, image}) {
		t.Fatalf("export chain = %v", got)
	}
}

// 5.2: a daemon that dies after the switch, or a pod that restarts, opens
// the recorded chain, never the old top alone read-write.
func TestReviveOpensTheRecordedChain(t *testing.T) {
	r := newRig(t)
	next := r.serveThenSnapshot()

	r.w.lastHandle().die()
	eventually(t, "the restart", func() bool { return len(r.w.attachedKinds()) == 2 && r.status().Running })

	q := r.w.lastHandle().qmp
	if got := q.exportChain(); !slices.Equal(got, []string{nextTop, image}) {
		t.Fatalf("export chain = %v", got)
	}

	if got := q.writableImages(); !slices.Equal(got, []string{nextTop}) {
		t.Fatalf("writable = %v", got)
	}

	r.reboot()
	eventually(t, "the start after a reboot", func() bool { return r.status().Running })

	if got := r.w.lastHandle().qmp.exportChain(); !slices.Equal(got, []string{nextTop, image}) || !r.graph().Live {
		t.Fatalf("export chain = %v, graph %+v", got, r.graph())
	}

	if last := r.w.attached[len(r.w.attached)-1]; !slices.Equal(last.Backing, next.Backing) || last.Image != nextTop {
		t.Fatalf("started = %+v", last)
	}
}

// C4, C5: the status names the layers of the recorded graph, which a
// revive opens, after a restart too; a teardown names none.
func TestTheStatusNamesTheRecordedLayers(t *testing.T) {
	r := newRig(t)
	r.serveThenSnapshot()

	if got := r.status().Recorded; !slices.Equal(got, []string{image}) {
		t.Fatalf("recorded = %v", got)
	}

	r.reboot()

	if got := r.status().Recorded; !slices.Equal(got, []string{image}) {
		t.Fatalf("recorded after a reboot = %v", got)
	}

	r.w.setOpen(dmName, 1)
	r.revoke()

	if err := r.sup.Kill(context.Background(), name); err != nil {
		t.Fatal(err)
	}

	if st := r.status(); st.Kind != supervisor.KindTeardown || len(st.Recorded) != 0 {
		t.Fatalf("status of a teardown = %+v", st)
	}
}

// C4, 7.2: a standby opens no layer, so its record keeps none mapped.
func TestAStandbyNamesNoRecordedLayer(t *testing.T) {
	r := newRig(t)
	r.spec = r.snapshotted()
	r.standby()

	if st := r.status(); st.Kind != supervisor.KindStandby || len(st.Recorded) != 0 {
		t.Fatalf("status of a standby = %+v", st)
	}
}

// S23: a switch that fails, or whose graph does not read back as
// recorded, quits the daemon and starts one on the record.
func TestAFailedSwitchRevivesOnTheRecord(t *testing.T) {
	for _, tc := range []struct {
		name   string
		faults graphFaults
	}{
		{"blockdev-add", graphFaults{addFails: true}},
		{"blockdev-snapshot", graphFaults{snapshotFails: true}},
		{"old top left writable", graphFaults{reopenFails: true}},
		{"graph unreadable", graphFaults{queryFails: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRig(t)
			r.w.faults = tc.faults
			r.serveThenSnapshot()

			eventually(t, "the revive", func() bool { return len(r.w.attachedKinds()) == 2 && r.status().Running })

			if quits := len(r.w.quit); quits != 1 {
				t.Fatalf("quits = %d", quits)
			}

			q := r.w.lastHandle().qmp
			if got := q.exportChain(); !slices.Equal(got, []string{nextTop, image}) {
				t.Fatalf("export chain = %v", got)
			}

			if got := q.writableImages(); !slices.Equal(got, []string{nextTop}) {
				t.Fatalf("writable = %v", got)
			}

			if g := r.graph(); g.Top != nextTop || !g.Live {
				t.Fatalf("graph = %+v", g)
			}
		})
	}
}

// Any other change of the graph is not followed in place: the daemon is
// quit and started on the record.
func TestAGraphNotOneSnapshotAheadRevives(t *testing.T) {
	r := newRig(t)
	r.grant()
	r.w.lvBytes[nextTop] = 4 * gib

	if _, err := r.sup.Put(context.Background(), &r.spec); err != nil {
		t.Fatal(err)
	}

	other := r.snapshotted()
	other.Backing = []daemon.Layer{{ID: frozenID, Image: "/dev/san_a/bsl_0b52d4e8"}}

	if _, err := r.sup.Put(context.Background(), &other); err != nil {
		t.Fatal(err)
	}

	eventually(t, "the revive", func() bool { return len(r.w.attachedKinds()) == 2 && r.status().Running })

	if strings.Contains(strings.Join(r.w.callLog(), "|"), "blockdev-snapshot") {
		t.Fatal("a change that is not a snapshot was switched in place")
	}
}

// S21: the new top's growth starts from its own state; the old top's
// highest offset and its growth hold are not carried over, and a state
// written before tops had names is stamped with the old top before the
// record moves.
func TestGrowthStatePerTop(t *testing.T) {
	r := newRig(t)
	r.grant()
	r.w.lvBytes[nextTop] = 4 * gib

	store := supervisor.Store{Root: r.root}

	err := store.SaveWatch(name, &supervisor.WatchState{Highest: 3 * gib, Requested: 6 * gib, LVSize: 4 * gib})
	if err != nil {
		t.Fatal(err)
	}

	r.reboot()

	next := r.snapshotted()
	r.spec.Allocated = 3 * gib

	if _, err := r.sup.Put(context.Background(), &r.spec); err != nil {
		t.Fatal(err)
	}

	q := r.w.lastHandle().qmp

	r.w.mu.Lock()
	q.highest = 0
	r.w.mu.Unlock()

	if _, err := r.sup.Put(context.Background(), &next); err != nil {
		t.Fatal(err)
	}

	st, err := store.Watch(name)
	if err != nil {
		t.Fatal(err)
	}

	if st.Image != nextTop || st.Highest != 0 || st.Requested != 0 || st.Suspended {
		t.Fatalf("watch state = %+v", st)
	}

	if s := r.status(); s.Highest != 0 || s.Requested != 0 {
		t.Fatalf("status = %+v", s)
	}
}

// S21: a state recorded for another top is not the record's: a pod
// that starts on the new top after a crash between the record and the
// switch starts its growth afresh.
func TestAStateOfAnotherTopIsNotSeeded(t *testing.T) {
	r := newRig(t)
	r.grant()
	r.w.lvBytes[nextTop] = 4 * gib

	store := supervisor.Store{Root: r.root}
	next := r.snapshotted()

	err := store.Put(&supervisor.Record{Spec: next})
	if err != nil {
		t.Fatal(err)
	}

	err = store.SaveWatch(name, &supervisor.WatchState{Image: image, Highest: 3 * gib, Suspended: true})
	if err != nil {
		t.Fatal(err)
	}

	r.reboot()
	eventually(t, "the start", func() bool { return r.status().Running })

	if got := r.w.lastHandle().qmp.exportChain(); !slices.Equal(got, []string{nextTop, image}) {
		t.Fatalf("export chain = %v", got)
	}

	if s := r.status(); s.Highest != 0 || s.Suspended {
		t.Fatalf("status = %+v", s)
	}

	if r.w.dm(dmName).suspended {
		t.Fatal("the device is held for the growth of another top")
	}
}

// S21: the put that moves the record stamps a state that names no top
// with the old top first, even when no daemon runs to switch.
func TestThePutStampsTheOldTopsState(t *testing.T) {
	r := newRig(t)
	store := supervisor.Store{Root: r.root}

	err := store.Put(&supervisor.Record{Spec: r.spec})
	if err != nil {
		t.Fatal(err)
	}

	err = store.SaveWatch(name, &supervisor.WatchState{Highest: 3 * gib})
	if err != nil {
		t.Fatal(err)
	}

	r.reboot()

	next := r.snapshotted()
	_, _ = r.sup.Put(context.Background(), &next)

	st, err := store.Watch(name)
	if err != nil || st.Image != image {
		t.Fatalf("watch state = %+v, %v", st, err)
	}
}

// S21: a switch while the device is held for the old top's growth drops
// that hold: the new top has room, and nobody serves the old top's
// request.
func TestASwitchDropsTheOldTopsGrowthHold(t *testing.T) {
	r := newRig(t)
	r.grant()
	r.w.lvBytes[nextTop] = 4 * gib

	if _, err := r.sup.Put(context.Background(), &r.spec); err != nil {
		t.Fatal(err)
	}

	store := supervisor.Store{Root: r.root}

	err := store.SaveWatch(name, &supervisor.WatchState{Image: image, Highest: 3 * gib, Suspended: true})
	if err != nil {
		t.Fatal(err)
	}

	r.w.mu.Lock()
	r.w.dms[dmName].suspended = true
	r.w.mu.Unlock()

	next := r.snapshotted()
	if _, err := r.sup.Put(context.Background(), &next); err != nil {
		t.Fatal(err)
	}

	eventually(t, "the resume", func() bool { return !r.w.dm(dmName).suspended })

	if n := len(r.w.attachedKinds()); n != 1 {
		t.Fatalf("the switch started %d daemons", n)
	}
}

// A change of the chain under the same top is not followed in place.
func TestAnotherChainUnderTheSameTopRevives(t *testing.T) {
	r := newRig(t)
	r.grant()
	r.spec.Backing = []daemon.Layer{{ID: frozenID, Image: "/dev/san_a/bsl_0b52d4e8"}}

	if _, err := r.sup.Put(context.Background(), &r.spec); err != nil {
		t.Fatal(err)
	}

	r.spec.Backing = []daemon.Layer{{ID: "0c0c0c0c", Image: "/dev/san_a/bsl_0c0c0c0c"}}

	if _, err := r.sup.Put(context.Background(), &r.spec); err != nil {
		t.Fatal(err)
	}

	eventually(t, "the revive", func() bool { return len(r.w.attachedKinds()) == 2 && r.status().Running })
}
