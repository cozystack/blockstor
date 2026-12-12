// SPDX-License-Identifier: Apache-2.0

package supervisor_test

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/cozystack/blockstor/pkg/qsd/daemon"
	"github.com/cozystack/blockstor/pkg/qsd/supervisor"
)

const (
	cutID    = "5e1f0a22"
	nextTop2 = "/dev/san_a/bsl_77aa0c19"
)

// spec2 is a second volume of the rig, on its own disk.
func (r *rig) spec2() supervisor.VolumeSpec {
	r.t.Helper()

	r.w.mu.Lock()
	r.w.lvBytes[image2] = 4 * gib
	r.w.lvBytes[nextTop2] = 4 * gib
	r.w.disks[name2] = "/dev/vdy"
	r.w.diskBytes["/dev/vdy"] = vsize
	r.w.maxKiB["/dev/vdy"] = 1280
	r.w.mu.Unlock()

	if err := r.perm.Grant(name2); err != nil {
		r.t.Fatal(err)
	}

	spec := r.spec
	spec.Name, spec.Image, spec.DMName = name2, image2, dmName2

	return spec
}

// cutPair serves two volumes and returns each one snapshot later, in a
// cut of both that expires in an hour of the rig's clock.
func (r *rig) cutPair() (supervisor.VolumeSpec, supervisor.VolumeSpec) {
	r.t.Helper()

	return r.cutPairExpiring(time.Hour)
}

// cutPairExpiring is cutPair with a cut that expires after expiry.
func (r *rig) cutPairExpiring(expiry time.Duration) (supervisor.VolumeSpec, supervisor.VolumeSpec) {
	r.t.Helper()
	r.grant()

	r.w.mu.Lock()
	r.w.lvBytes[nextTop] = 4 * gib
	r.w.mu.Unlock()

	first, second := r.spec, r.spec2()

	for _, spec := range []supervisor.VolumeSpec{first, second} {
		if _, err := r.sup.Put(context.Background(), &spec); err != nil {
			r.t.Fatal(err)
		}
	}

	cut := &supervisor.CutSpec{ID: cutID, Volumes: []string{name, name2}, Expires: r.clock.Now().Add(expiry)}

	first.Image, first.Backing, first.Cut = nextTop, []daemon.Layer{{ID: frozenID, Image: image}}, cut
	second.Image, second.Backing, second.Cut = nextTop2, []daemon.Layer{{ID: "6c0ffee1", Image: image2}}, cut

	return first, second
}

func (r *rig) put(spec *supervisor.VolumeSpec) {
	r.t.Helper()

	if _, err := r.sup.Put(context.Background(), spec); err != nil {
		r.t.Fatal(err)
	}
}

func (r *rig) cutOf(n string) supervisor.CutStatus {
	r.t.Helper()

	if cut := r.statusOf(n).Cut; cut != nil {
		return *cut
	}

	return supervisor.CutStatus{}
}

func (r *rig) switches() []switchSeen {
	r.w.mu.Lock()
	defer r.w.mu.Unlock()

	return slices.Clone(r.w.switches)
}

// S24: a switch into a cut waits, the old graph running, until every
// volume of the cut is staged; then both devices are suspended, each
// volume switches with both suspended, and both are resumed once the
// cut took.
func TestACutSwitchesEveryVolumeUnderOneSuspend(t *testing.T) {
	r := newRig(t)
	first, second := r.cutPair()

	r.put(&first)

	never(t, "a switch before the cut is staged", func() bool { return len(r.switches()) > 0 })

	if g := r.graph(); g.Top != image || !g.Live {
		t.Fatalf("graph while staged = %+v", g)
	}

	if cut := r.cutOf(name); cut.ID != cutID || cut.Result != "" {
		t.Fatalf("cut while staged = %+v", cut)
	}

	if rec := r.record(); rec.Spec.Image != image || rec.Staged == nil || rec.Staged.Image != nextTop {
		t.Fatalf("record while staged = %+v", rec)
	}

	r.put(&second)

	eventually(t, "the cut taken", func() bool {
		return r.cutOf(name).Result == supervisor.CutTaken && r.cutOf(name2).Result == supervisor.CutTaken
	})

	seen := r.switches()
	if len(seen) != 2 {
		t.Fatalf("switches = %+v", seen)
	}

	for _, sw := range seen {
		if !slices.Equal(sw.suspended, []string{dmName, dmName2}) {
			t.Fatalf("the switch of %s saw %v suspended", sw.volume, sw.suspended)
		}
	}

	eventually(t, "both devices resumed", func() bool {
		return !r.w.dm(dmName).suspended && !r.w.dm(dmName2).suspended
	})

	if g := r.statusOf(name2).Graph; g == nil || g.Top != nextTop2 || !g.Live {
		t.Fatalf("graph of the second volume = %+v", g)
	}

	if rec := r.record(); rec.Spec.Image != nextTop || rec.Staged != nil {
		t.Fatalf("record after the cut = %+v", rec)
	}

	// The satellite's next pass puts the same specs: nothing switches
	// again.
	r.put(&first)
	r.put(&second)

	never(t, "a switch after the cut", func() bool { return len(r.switches()) > 2 })

	// The cut still on the spec does not stage a volume already there.
	if rec := r.record(); rec.Staged != nil || r.cutOf(name).Result != supervisor.CutTaken {
		t.Fatalf("staged again after the cut: %+v, %+v", rec, r.cutOf(name))
	}
}

// S24: a cut whose volumes are not all staged when it expires does not
// run; the staged volume switches alone, its device never suspended.
func TestACutThatExpiresSwitchesEachAlone(t *testing.T) {
	r := newRig(t)
	first, _ := r.cutPairExpiring(time.Second)

	r.put(&first)
	r.advance(2 * time.Second)

	eventually(t, "the cut failed", func() bool { return r.cutOf(name).Result == supervisor.CutFailed })
	eventually(t, "the switch alone", func() bool { g := r.graph(); return g.Top == nextTop && g.Live })

	for _, sw := range r.switches() {
		if len(sw.suspended) > 0 {
			t.Fatalf("the switch of %s saw %v suspended", sw.volume, sw.suspended)
		}
	}

	if !slices.Contains(r.w.callLog(), "dm suspend") {
		return
	}

	t.Fatalf("a device was suspended: %v", r.w.callLog())
}

// S24: past the deadline counted from the first suspend, the supervisor
// resumes the devices by itself, though a switch has not returned, and
// the cut fails; the switch that returns later is not a cut.
func TestACutPastItsDeadlineResumesTheDevices(t *testing.T) {
	r := newRig(t)
	r.cutHold = time.Second
	r.reboot()

	first, second := r.cutPair()

	gate := make(chan struct{})

	r.w.mu.Lock()
	r.w.switchGates = map[string]chan struct{}{name2: gate}
	r.w.mu.Unlock()

	r.put(&first)
	r.put(&second)

	eventually(t, "both devices suspended", func() bool {
		return r.w.dm(dmName).suspended && r.w.dm(dmName2).suspended
	})

	r.advance(2 * time.Second)

	eventually(t, "the cut failed", func() bool { return r.cutOf(name).Result == supervisor.CutFailed })
	eventually(t, "both devices resumed", func() bool {
		return !r.w.dm(dmName).suspended && !r.w.dm(dmName2).suspended
	})

	close(gate)

	eventually(t, "the late switch", func() bool {
		g := r.statusOf(name2).Graph

		return g != nil && g.Top == nextTop2 && g.Live
	})

	if r.cutOf(name2).Result != supervisor.CutFailed {
		t.Fatalf("cut = %+v", r.cutOf(name2))
	}
}

// S24, review r1 M3: a resume at the end of a cut that fails is tried
// again until the device runs; the guest does not wait for a restart.
func TestAFailedResumeAfterACutIsTriedAgain(t *testing.T) {
	r := newRig(t)
	first, second := r.cutPair()

	r.w.mu.Lock()
	r.w.resumeFails = map[string]int{dmName: 2}
	r.w.mu.Unlock()

	r.put(&first)
	r.put(&second)

	eventually(t, "the cut taken", func() bool { return r.cutOf(name).Result == supervisor.CutTaken })
	eventually(t, "the other device resumed", func() bool { return !r.w.dm(dmName2).suspended })

	if !r.w.dm(dmName).suspended {
		t.Fatal("the failing device was resumed")
	}

	eventually(t, "the device resumed on a retry", func() bool {
		r.advance(5 * time.Millisecond)

		return !r.w.dm(dmName).suspended
	})
}

// S24: a supervisor that restarts under a cut's suspend ends the cut
// from its record and never switches a volume of it as part of it
// again: taken when every volume switched, failed otherwise; the devices
// are resumed, and a volume still staged switches alone.
func TestARestartUnderACutEndsItFromItsRecord(t *testing.T) {
	for _, tc := range []struct {
		name     string
		switched []string
		result   string
	}{
		{name: "all switched", switched: []string{name, name2}, result: supervisor.CutTaken},
		{name: "one switched", switched: []string{name}, result: supervisor.CutFailed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRig(t)
			first, second := r.cutPair()
			store := supervisor.Store{Root: r.root}

			r.stop()
			r.sup.Shutdown(context.Background())

			put := func(rec supervisor.Record) {
				if err := store.Put(&rec); err != nil {
					t.Fatal(err)
				}
			}

			put(supervisor.Record{Spec: first})

			if slices.Contains(tc.switched, name2) {
				put(supervisor.Record{Spec: second})
			} else {
				old := second
				old.Image, old.Backing, old.Cut = image2, nil, nil
				put(supervisor.Record{Spec: old, Staged: &second})
			}

			err := store.SaveCut(&supervisor.CutRecord{
				ID: cutID, Volumes: []string{name, name2}, Expires: r.clock.Now().Add(time.Hour),
				Deadline: r.clock.Now().Add(time.Second), Switched: tc.switched,
			})
			if err != nil {
				t.Fatal(err)
			}

			r.w.mu.Lock()
			r.w.dms[dmName].suspended, r.w.dms[dmName2].suspended = true, true
			r.w.mu.Unlock()

			r.boot()

			eventually(t, "the cut ended", func() bool { return r.cutOf(name).Result == tc.result })
			eventually(t, "both devices resumed", func() bool {
				return !r.w.dm(dmName).suspended && !r.w.dm(dmName2).suspended
			})
			eventually(t, "the second volume on its new top", func() bool {
				g := r.statusOf(name2).Graph

				return g != nil && g.Top == nextTop2 && g.Live
			})
		})
	}
}

// S24: a cut that has not suspended yet survives a restart: its staged
// volume stays staged, and the cut runs once the other is staged.
func TestAStagedCutSurvivesARestart(t *testing.T) {
	r := newRig(t)
	first, second := r.cutPair()

	r.put(&first)
	r.reboot()

	if g := r.graph(); g.Top == nextTop {
		t.Fatalf("graph after the restart = %+v", g)
	}

	r.put(&second)

	eventually(t, "the cut taken", func() bool { return r.cutOf(name).Result == supervisor.CutTaken })

	for _, sw := range r.switches() {
		if !slices.Equal(sw.suspended, []string{dmName, dmName2}) {
			t.Fatalf("the switch of %s saw %v suspended", sw.volume, sw.suspended)
		}
	}
}

// S24: a cut whose volumes are all staged waits, nothing suspended,
// until a daemon serves each of them: after a restart the daemons start
// apart from the puts.
func TestACutWaitsForTheDaemonsOfItsVolumes(t *testing.T) {
	r := newRig(t)
	first, second := r.cutPair()

	r.put(&first)

	r.w.mu.Lock()
	r.w.failOn = daemon.KindImage
	r.w.mu.Unlock()

	r.reboot()
	r.put(&second)

	never(t, "the cut ended", func() bool { return r.cutOf(name).Result != "" })

	if dm := r.w.dm(dmName); dm.suspended {
		t.Fatal("a device was suspended before every volume was served")
	}

	r.w.mu.Lock()
	r.w.failOn = ""
	r.w.mu.Unlock()

	eventually(t, "the cut taken", func() bool { return r.cutOf(name).Result == supervisor.CutTaken })
}

// S24, stand regression: the satellite puts a volume's spec again on
// every pass, the cut still on it, and a fresh volume's passes come
// often. A put of the switch already staged, while the cut runs and
// before the volume's turn to switch, keeps it staged: the cut takes,
// the volume switching in it with the rest of its spec as put last. A
// put that changes what the cut switches fails the cut, as a volume
// leaving it; the devices are resumed.
func TestAPutDuringTheCutKeepsTheSameSwitchStaged(t *testing.T) {
	const otherTop = "/dev/san_a/bsl_0dd5e7a1"

	for _, tc := range []struct {
		name   string
		change func(*supervisor.VolumeSpec)
		result string
	}{
		{name: "the same spec", change: func(*supervisor.VolumeSpec) {}, result: supervisor.CutTaken},
		{name: "a new allocation", change: func(s *supervisor.VolumeSpec) { s.Allocated += 64 << 20 }, result: supervisor.CutTaken},
		{name: "the cut dropped", change: func(s *supervisor.VolumeSpec) { s.Cut = nil }, result: supervisor.CutFailed},
		{name: "another top", change: func(s *supervisor.VolumeSpec) { s.Image = otherTop }, result: supervisor.CutFailed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRig(t)
			first, second := r.cutPair()

			gate := make(chan struct{})

			r.w.mu.Lock()
			r.w.lvBytes[otherTop] = 4 * gib
			r.w.switchGates = map[string]chan struct{}{name: gate}
			r.w.mu.Unlock()

			r.put(&first)
			r.put(&second)

			// The cut runs: both devices held, the first switch waiting.
			eventually(t, "both devices suspended", func() bool {
				return r.w.dm(dmName).suspended && r.w.dm(dmName2).suspended
			})

			again := second
			tc.change(&again)
			r.put(&again)

			close(gate)

			eventually(t, "the cut ended", func() bool { return r.cutOf(name).Result != "" })

			if cut := r.cutOf(name); cut.Result != tc.result {
				t.Fatalf("cut = %+v, want %s", cut, tc.result)
			}

			eventually(t, "both devices resumed", func() bool {
				return !r.w.dm(dmName).suspended && !r.w.dm(dmName2).suspended
			})

			if tc.result != supervisor.CutTaken {
				return
			}

			for _, sw := range r.switches() {
				if !slices.Equal(sw.suspended, []string{dmName, dmName2}) {
					t.Fatalf("the switch of %s saw %v suspended", sw.volume, sw.suspended)
				}
			}

			rec, found, err := supervisor.Store{Root: r.root}.Get(name2)
			if err != nil || !found || rec.Staged != nil || rec.Spec.Image != nextTop2 ||
				rec.Spec.Allocated != again.Allocated {
				t.Fatalf("record of the second volume = %+v, %v, %v", rec, found, err)
			}
		})
	}
}

// S24: a put of the volume without the cut, as after the controller
// cleared it, drops the staged switch, which then runs alone; the cut
// can no longer take.
func TestAPutWithoutTheCutSwitchesAlone(t *testing.T) {
	r := newRig(t)
	first, second := r.cutPair()

	r.put(&first)

	alone := first
	alone.Cut = nil
	r.put(&alone)

	eventually(t, "the switch alone", func() bool { g := r.graph(); return g.Top == nextTop && g.Live })

	r.put(&second)

	eventually(t, "the cut failed", func() bool { return r.cutOf(name2).Result == supervisor.CutFailed })
	eventually(t, "the second volume alone", func() bool {
		g := r.statusOf(name2).Graph

		return g != nil && g.Top == nextTop2 && g.Live
	})
}

// S24: only a switch to a new top is staged; a put that names a cut but
// keeps the volume's graph is served at once.
func TestAPutThatSwitchesNothingIsNotStaged(t *testing.T) {
	r := newRig(t)
	first, _ := r.cutPair()

	same := r.spec
	same.Cut = first.Cut

	r.put(&same)

	if rec := r.record(); rec.Staged != nil {
		t.Fatalf("staged: %+v", rec)
	}

	if cut := r.cutOf(name); cut.ID != "" {
		t.Fatalf("in the cut: %+v", cut)
	}
}

// A cut names the volume it is put for, two volumes at least, and a
// deadline.
func TestACutIsValidated(t *testing.T) {
	r := newRig(t)
	r.grant()

	for name, cut := range map[string]supervisor.CutSpec{
		"not listed": {ID: cutID, Volumes: []string{name2, "bsq-other_00000"}, Expires: time.Now()},
		"alone":      {ID: cutID, Volumes: []string{name}, Expires: time.Now()},
		"no expiry":  {ID: cutID, Volumes: []string{name, name2}},
		"bad id":     {ID: "../x", Volumes: []string{name, name2}, Expires: time.Now()},
	} {
		spec := r.spec
		spec.Cut = &cut

		_, err := r.sup.Put(context.Background(), &spec)
		if !errors.Is(err, daemon.ErrInvalidSpec) {
			t.Errorf("%s: err = %v", name, err)
		}
	}
}
