// SPDX-License-Identifier: Apache-2.0

/*
Copyright 2026 Cozystack contributors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package member

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	kubefake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/sharedlun/attach"
	"github.com/cozystack/blockstor/pkg/sharedlun/coordinator"
	"github.com/cozystack/blockstor/pkg/sharedlun/reservation"
	"github.com/cozystack/blockstor/pkg/sharedlun/vg"
)

const node = "node-b"

type regWorld struct {
	cli    client.Client
	target *reservation.FakeTarget
	lvm    *vg.Fake
	runner *Runner
}

// newRegWorld is space san-a, Enabled, whose members are node-a and,
// when epoch is not zero, node-b at epoch.
func newRegWorld(t *testing.T, epoch int64, mutate func(*crdv1alpha1.SharedSpace)) *regWorld {
	t.Helper()

	spc := space(func(s *crdv1alpha1.SharedSpace) {
		s.Status.VGUUID, s.Status.PVUUIDs = "vg-uuid", []string{"pv-uuid"}
		s.Spec.Members = []crdv1alpha1.SharedSpaceMember{{Node: "node-a", KeyEpoch: 1}}

		if epoch != 0 {
			s.Spec.Members = append(s.Spec.Members, crdv1alpha1.SharedSpaceMember{Node: node, KeyEpoch: epoch})
		}

		s.Status.Reservations = crdv1alpha1.SharedSpaceReservations{
			State:   crdv1alpha1.SharedSpaceReservationsEnabled,
			KeyScan: crdv1alpha1.SharedSpaceKeyScan{Done: true},
			Nodes: []crdv1alpha1.SharedSpaceNodeReservation{
				{Node: "node-a", State: crdv1alpha1.SharedSpaceNodeRegistered, KeyEpoch: 1},
			},
		}

		if mutate != nil {
			mutate(s)
		}
	})
	cli := newClient(t, spc)
	target := reservation.NewFakeTarget()
	lvm := lun()

	return &regWorld{cli: cli, target: target, lvm: lvm, runner: &Runner{
		Member: Member{
			Node: node, Client: cli, LVM: lvm, Devices: devices{"pv-uuid": {"/dev/sdb"}}, Log: logr.Discard(),
		},
		Reservations: target.Opener(node),
		Swept:        &Swept{},
		// No controller runs here: a pass that found its key lost
		// gives up on the next epoch at once unless a test plays it.
		NextEpochWait: time.Millisecond,
	}}
}

func (w *regWorld) register(t *testing.T) error {
	t.Helper()

	return w.runner.register(t.Context(), "san-a")
}

func (w *regWorld) entry(t *testing.T) crdv1alpha1.SharedSpaceNodeReservation {
	t.Helper()

	var spc crdv1alpha1.SharedSpace

	err := w.cli.Get(t.Context(), client.ObjectKey{Name: "san-a"}, &spc)
	if err != nil {
		t.Fatal(err)
	}

	e, _ := attach.Observed(&spc, node)

	return e
}

func (w *regWorld) setEntry(t *testing.T, e crdv1alpha1.SharedSpaceNodeReservation) {
	t.Helper()

	err := w.runner.updateSpace(t.Context(), "san-a", func(s *crdv1alpha1.SharedSpaceStatus) {
		s.Reservations.Nodes = append(s.Reservations.Nodes, e)
	})
	if err != nil {
		t.Fatal(err)
	}
}

// mapLV gives node-b an active LV of the space.
func (w *regWorld) mapLV(t *testing.T, name string, open bool) {
	t.Helper()

	w.lvm.SetLV(&vg.LVInfo{Name: name, UUID: "lv-" + name, SizeKib: 1024, Active: true, Open: open})
}

func (w *regWorld) active(t *testing.T, name string) bool {
	t.Helper()

	lvs, err := w.lvm.LVs(t.Context(), "san_a", nil)
	if err != nil {
		t.Fatal(err)
	}

	for _, lv := range lvs {
		if lv.Name == name {
			return lv.Active
		}
	}

	return false
}

func isRegistered(target *reservation.FakeTarget) bool {
	_, ok := target.Registered(node)

	return ok
}

// B5 of review r1: the member entry the controller wrote is the only
// permission; a node without one, as after a restore of the objects
// without it, never registers.
func TestANodeWithoutAMemberDoesNotRegister(t *testing.T) {
	t.Parallel()

	w := newRegWorld(t, 0, nil)
	w.runner.Swept.Mark("san-a")

	err := w.register(t)
	if !errors.Is(err, errNoEntry) || isRegistered(w.target) {
		t.Fatalf("want no registration without a member: %v", err)
	}
}

func TestANodeRegistersOnlyAfterItsSweep(t *testing.T) {
	t.Parallel()

	w := newRegWorld(t, 1, nil)

	err := w.register(t)
	if err != nil {
		t.Fatal(err)
	}

	if isRegistered(w.target) {
		t.Fatal("no registration before the orphan sweep finished")
	}

	w.runner.Swept.Mark("san-a")

	err = w.register(t)
	if err != nil {
		t.Fatal(err)
	}

	if e := w.entry(t); !isRegistered(w.target) || e.State != crdv1alpha1.SharedSpaceNodeRegistered || e.KeyEpoch != 1 {
		t.Fatalf("want registered at epoch 1, entry %+v", e)
	}
}

func TestNoRegistrationWithoutReservations(t *testing.T) {
	t.Parallel()

	for name, mutate := range map[string]func(*crdv1alpha1.SharedSpace){
		"unsupported": func(s *crdv1alpha1.SharedSpace) {
			s.Status.Reservations.State = crdv1alpha1.SharedSpaceReservationsUnsupported
		},
		"not probed": func(s *crdv1alpha1.SharedSpace) { s.Status.Reservations.State = "" },
		"disabled":   func(s *crdv1alpha1.SharedSpace) { s.Spec.Reservations = crdv1alpha1.SharedSpaceReservationsDisabled },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			w := newRegWorld(t, 1, mutate)
			w.runner.Swept.Mark("san-a")

			_ = w.register(t)

			if isRegistered(w.target) {
				t.Fatal("registered on a space without reservations")
			}
		})
	}
}

func TestAFencedNodeDoesNotRegister(t *testing.T) {
	t.Parallel()

	w := newRegWorld(t, 1, func(s *crdv1alpha1.SharedSpace) {
		s.Spec.Members[1].Fenced, s.Spec.Members[1].Evidence = true, "tainted"
	})
	w.runner.Swept.Mark("san-a")

	err := w.register(t)
	if err != nil {
		t.Fatal(err)
	}

	if isRegistered(w.target) {
		t.Fatal("a fenced node must not register")
	}
}

func TestALostKeyIsReportedNotReplaced(t *testing.T) {
	t.Parallel()

	for name, lose := range map[string]func(*reservation.FakeTarget){
		"target state lost": func(f *reservation.FakeTarget) { f.Restart() },
		// A new session id: the key stays listed under the old port, and
		// only the register of the key over itself sees it.
		"re-login": func(f *reservation.FakeTarget) { f.Relogin(node) },
		// A preempt: the register over itself conflicts and creates
		// nothing.
		"preempted": func(f *reservation.FakeTarget) {
			f.RegisterAs("other", reservation.Key("other", 1))

			dev, _ := f.Opener("other").Open("/dev/sdb")
			_ = dev.PreemptAbort(reservation.Key("other", 1), reservation.Key(node, 1))
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			w := newRegWorld(t, 1, nil)
			w.runner.Swept.Mark("san-a")

			err := w.register(t)
			if err != nil || w.entry(t).State != crdv1alpha1.SharedSpaceNodeRegistered {
				t.Fatalf("register: %v %+v", err, w.entry(t))
			}

			err = w.register(t)
			if err != nil || w.entry(t).State != crdv1alpha1.SharedSpaceNodeRegistered {
				t.Fatalf("a registered key must pass the check: %v %+v", err, w.entry(t))
			}

			lose(w.target)

			err = w.register(t)
			if err != nil {
				t.Fatal(err)
			}

			e := w.entry(t)
			if e.State != crdv1alpha1.SharedSpaceNodeUnregistered || e.Reason != reservation.ReasonRegistrationLost ||
				e.KeyEpoch != 1 {
				t.Fatalf("want Unregistered with the reason at the same epoch, got %+v", e)
			}

			if _, ok := w.target.Registered(node); ok {
				t.Fatal("the check must not register the node")
			}

			// Still at the same epoch: it does not register again by itself.
			err = w.register(t)
			if err != nil {
				t.Fatal(err)
			}

			if _, ok := w.target.Registered(node); ok {
				t.Fatal("the node must wait for the controller's next epoch")
			}
		})
	}
}

// E15(d) on the stand: after a re-login the node registered 15-18 s
// later, the loss seen on one pass and the register made on the next. The
// pass that finds its key lost now waits for the controller's next epoch
// and registers under it; without a new epoch in time it leaves it to the
// next pass, and a register that failed waits out its backoff.
func TestALostKeyRegistersInTheSamePass(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		bump, failed, earlier bool
		want                  int64
	}{
		"the controller gives the next epoch":  {bump: true, want: 2},
		"no next epoch in time":                {},
		"a failed register backs off":          {bump: true, failed: true},
		"the loss reported by an earlier pass": {bump: true, earlier: true, want: 2},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			w := newRegWorld(t, 1, nil)
			w.runner.Swept.Mark("san-a")
			w.runner.NextEpochWait = 200 * time.Millisecond

			must(t, w.register(t))
			w.target.Relogin(node)

			// An earlier pass saw the loss and gave up on the next epoch.
			if tc.earlier {
				must(t, w.register(t))

				if w.entry(t).Reason != reservation.ReasonRegistrationLost {
					t.Fatalf("the loss is not reported: %+v", w.entry(t))
				}
			}

			if tc.bump {
				w.runner.NextEpochWait = time.Minute
			}

			// The backoff is held on a clock that stands still, so it
			// is still pending when the pass registers, however long
			// the pass took to get there.
			if tc.failed {
				now := time.Now()
				w.runner.now = func() time.Time { return now }
				w.runner.backoff("san-a", true)
			}

			done := make(chan error, 1)
			go func() { done <- w.register(t) }()

			// The controller, played here: the next epoch once the
			// loss is reported (D51).
			if tc.bump {
				eventually(t, "the loss is reported", func() bool {
					return w.entry(t).Reason == reservation.ReasonRegistrationLost
				})

				// Reported already: the pass must be waiting by now.
				if tc.earlier {
					time.Sleep(300 * time.Millisecond)
				}

				w.setMemberEpoch(t, 2)
			}

			select {
			case err := <-done:
				must(t, err)
			case <-time.After(30 * time.Second):
				t.Fatal("the pass did not return")
			}

			got, ok := w.target.Registered(node)
			if tc.want == 0 {
				if ok {
					t.Fatalf("registered %s, want nothing in this pass", reservation.FormatKey(got))
				}

				return
			}

			e := w.entry(t)
			if !ok || got != reservation.Key(node, tc.want) ||
				e.State != crdv1alpha1.SharedSpaceNodeRegistered || e.KeyEpoch != tc.want {
				t.Fatalf("want the key of epoch %d registered in the pass, got %v %s, entry %+v",
					tc.want, ok, reservation.FormatKey(got), e)
			}
		})
	}
}

// hangingKill is an LVM whose kill of a mapping does not return until
// released, as one on a LUN that stopped answering.
type hangingKill struct {
	*vg.Fake

	release chan struct{}
	kills   atomic.Int32
	// entered is closed as the first kill starts.
	entered chan struct{}
	once    sync.Once
}

func (h *hangingKill) LVKill(ctx context.Context, vgName string, devs []string, name string) error {
	h.kills.Add(1)
	h.once.Do(func() { close(h.entered) })
	<-h.release

	return h.Fake.LVKill(ctx, vgName, devs, name) //nolint:wrapcheck // the fake's own answer
}

// E15(d) on the stand: a pass right after a re-login did not return
// within its bound. The kill of the node's mappings before it registers
// runs LVM commands that read the LUN; one that hangs holds the pass for
// KillWait only, the entry says why the node is not registered, no second
// kill starts while it hangs, and the node registers once it returned. A
// pass that returns while the kill still hangs did not wait for it; the
// kills are counted once the first one started, whenever the scheduler
// ran it.
func TestAHangingKillHoldsThePassForItsWaitOnly(t *testing.T) {
	t.Parallel()

	w := newRegWorld(t, 1, nil)
	w.runner.Swept.Mark("san-a")
	w.mapLV(t, "pvc-1_00000", false)

	lvm := &hangingKill{Fake: w.lvm, release: make(chan struct{}), entered: make(chan struct{})}
	w.runner.LVM = lvm
	w.runner.KillWait = 100 * time.Millisecond

	t.Cleanup(func() {
		select {
		case <-lvm.release:
		default:
			close(lvm.release)
		}
	})

	for pass := range 2 {
		err := w.register(t)
		if !errors.Is(err, errKillPending) {
			t.Fatalf("pass %d: want errKillPending while the kill hangs, got %v", pass, err)
		}

		if e := w.entry(t); e.State != crdv1alpha1.SharedSpaceNodeUnregistered ||
			!strings.HasPrefix(e.Reason, ReasonKillPending) {
			t.Fatalf("pass %d: want the reason in the entry, got %+v", pass, e)
		}

		if isRegistered(w.target) {
			t.Fatalf("pass %d: registered before the mappings were killed", pass)
		}
	}

	<-lvm.entered

	if n := lvm.kills.Load(); n != 1 {
		t.Fatalf("want one kill while it hangs, got %d", n)
	}

	close(lvm.release)

	eventually(t, "the node registers once the kill returned", func() bool {
		return w.register(t) == nil && w.entry(t).State == crdv1alpha1.SharedSpaceNodeRegistered
	})

	if w.active(t, "pvc-1_00000") {
		t.Fatal("the mapping is still active")
	}
}

// killedLV reports whether node-b's mapping of name was killed: an open
// LV keeps its mapping, switched to the error target.
func (w *regWorld) killedLV(t *testing.T, name string) bool {
	t.Helper()

	lvs, err := w.lvm.LVs(t.Context(), "san_a", nil)
	if err != nil {
		t.Fatal(err)
	}

	for _, lv := range lvs {
		if lv.Name == name {
			return lv.Killed
		}
	}

	return false
}

// askRotation plays the coordinator's request and the controller's next
// epoch: node-b's Registered entry says KeyRotation, its member moves on.
func (w *regWorld) askRotation(t *testing.T) {
	t.Helper()

	err := w.runner.updateSpace(t.Context(), "san-a", func(s *crdv1alpha1.SharedSpaceStatus) {
		for i := range s.Reservations.Nodes {
			if s.Reservations.Nodes[i].Node == node {
				s.Reservations.Nodes[i].Reason = reservation.ReasonKeyRotation
			}
		}
	})
	if err != nil {
		t.Fatal(err)
	}

	w.setMemberEpoch(t, 2)
}

// A key rotation (the coordinator found the node's key on dead nexuses)
// moves every live path from the old key to the new one with a REGISTER
// naming the old key: no mapping is killed and the reservation the node
// holds stays. A path that refuses the move registers the normal way,
// with the kill; a path that does not answer is tried again on the next
// pass, without one.
func TestAKeyRotationMovesThePathsWithoutAKill(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		relogin, stuck, notAsked bool
		killed                   bool
	}{
		"every path moves":                  {},
		"no rotation asked: the normal way": {notAsked: true, killed: true},
		"a path refuses: the normal way":    {relogin: true, killed: true},
		"a path does not answer":            {stuck: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			w := newRegWorld(t, 1, nil)
			w.runner.Swept.Mark("san-a")
			must(t, w.register(t))
			w.mapLV(t, "pvc-1_00000", true)

			dev, err := w.target.Opener(node).Open("")
			must(t, err)
			must(t, dev.Reserve(reservation.Key(node, 1)))

			if tc.notAsked {
				w.setMemberEpoch(t, 2)
			} else {
				w.askRotation(t)
			}

			if tc.relogin {
				w.target.Relogin(node)
			}

			if tc.stuck {
				release := w.target.StickPath(node, "")

				if err := w.register(t); !errors.Is(err, reservation.ErrPathStuck) {
					t.Fatalf("want the stuck path reported, got %v", err)
				}

				if !w.active(t, "pvc-1_00000") || w.entry(t).KeyEpoch != 1 {
					t.Fatalf("a stuck path must not kill or move on: %+v", w.entry(t))
				}

				release()
			}

			eventually(t, "the node registers at epoch 2", func() bool {
				return w.register(t) == nil && w.entry(t).KeyEpoch == 2
			})

			e := w.entry(t)
			got, ok := w.target.Registered(node)

			if e.State != crdv1alpha1.SharedSpaceNodeRegistered || e.Reason != "" || !ok || got != reservation.Key(node, 2) {
				t.Fatalf("want Registered at the next key, got %+v, %x", e, got)
			}

			if killed := !w.active(t, "pvc-1_00000") || w.killedLV(t, "pvc-1_00000"); killed != tc.killed {
				t.Fatalf("killed %v, want %v", killed, tc.killed)
			}

			if holder, held := w.target.Holder(); !tc.killed && (!held || holder != reservation.Key(node, 2)) {
				t.Fatalf("the reservation must stay with the node's new key, holder %x %v", holder, held)
			}
		})
	}
}

// setMemberEpoch moves node-b's member to epoch, as the controller does.
func (w *regWorld) setMemberEpoch(t *testing.T, epoch int64) {
	t.Helper()

	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var spc crdv1alpha1.SharedSpace

		err := w.cli.Get(t.Context(), client.ObjectKey{Name: "san-a"}, &spc)
		if err != nil {
			return fmt.Errorf("get san-a: %w", err)
		}

		for i := range spc.Spec.Members {
			if spc.Spec.Members[i].Node == node {
				spc.Spec.Members[i].KeyEpoch = epoch
			}
		}

		return w.cli.Update(t.Context(), &spc)
	})
	if err != nil {
		t.Fatal(err)
	}
}

func must(t *testing.T, err error) {
	t.Helper()

	if err != nil {
		t.Fatal(err)
	}
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()

	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out: %s", what)
		}

		time.Sleep(10 * time.Millisecond)
	}
}

// M4 of review r2: a device that cannot take the check now (a dm map
// suspended for a table reload) is no lost registration.
func TestATransientCheckLosesNothing(t *testing.T) {
	t.Parallel()

	w := newRegWorld(t, 1, nil)
	w.runner.Swept.Mark("san-a")

	err := w.register(t)
	if err != nil {
		t.Fatal(err)
	}

	// M3 of review r4: neither a path failure nor an unknown status is a
	// lost registration; only a conflict or a list without the key is.
	unknown := errUnknownStatus

	// m2 of review r5: the entry says so only after CheckFailingAfter
	// checks in a row, whatever the failure.
	fail := func(n int) {
		t.Helper()

		for range n {
			err := w.register(t)
			if err == nil {
				t.Fatal("want the failure back")
			}
		}
	}

	for i, set := range []func(){
		func() { w.target.Transient = true },
		func() { w.target.Transient, w.target.TransientRegister = false, true },
		func() { w.target.TransientRegister, w.target.FailRegister = false, unknown },
	} {
		set()

		if i == 0 {
			fail(CheckFailingAfter - 1)

			if e := w.entry(t); e.State != crdv1alpha1.SharedSpaceNodeRegistered || e.CheckFailing != "" {
				t.Fatalf("a short streak must not be reported, got %+v", e)
			}
		}

		fail(1)

		if e := w.entry(t); e.State != crdv1alpha1.SharedSpaceNodeRegistered || e.CheckFailing == "" || e.CheckStuck {
			t.Fatalf("a failed check must keep the key and say why, got %+v", e)
		}
	}

	// A long streak takes the node out of placement, still registered.
	fail(CheckStuckAfter - (CheckFailingAfter + 2) - 1) // the three kinds above made CheckFailingAfter+2

	if e := w.entry(t); e.CheckStuck {
		t.Fatalf("want no checkStuck below CheckStuckAfter, got %+v", e)
	}

	fail(1)

	if e := w.entry(t); e.State != crdv1alpha1.SharedSpaceNodeRegistered || !e.CheckStuck {
		t.Fatalf("want checkStuck on a Registered entry, got %+v", e)
	}

	w.target.FailRegister = nil

	err = w.register(t)
	if err != nil {
		t.Fatal(err)
	}

	if e := w.entry(t); e.State != crdv1alpha1.SharedSpaceNodeRegistered || e.CheckFailing != "" || e.CheckStuck {
		t.Fatalf("a passing check must clear the failure, got %+v", e)
	}

	// The count starts again after a check that answered.
	w.target.FailRegister = unknown
	fail(CheckFailingAfter - 1)

	if e := w.entry(t); e.CheckFailing != "" {
		t.Fatalf("a new streak starts from zero, got %+v", e)
	}
}

func TestANodeWhoseKeyCollidesRefuses(t *testing.T) {
	t.Parallel()

	w := newRegWorld(t, 1, nil)
	w.runner.keyHash = func(string) uint32 { return 1 }
	w.runner.Swept.Mark("san-a")

	err := w.register(t)
	if err != nil {
		t.Fatal(err)
	}

	if isRegistered(w.target) || !strings.HasPrefix(w.entry(t).Reason, "KeyCollision") {
		t.Fatalf("a colliding node must not register, entry %+v", w.entry(t))
	}
}

// A nexus that still holds a key the target kept, of an earlier epoch
// of this node or of an earlier space on the same LUN (a space whose
// storage was declared lost and adopted again, scenario S on the stand),
// registers: the key is replaced with REGISTER AND IGNORE EXISTING KEY,
// where a plain REGISTER was refused with RESERVATION CONFLICT for as
// long as the old key stayed.
func TestANexusHoldingAnotherKeyRegisters(t *testing.T) {
	t.Parallel()

	for name, held := range map[string]uint64{
		"older epoch":   reservation.Key(node, 2),
		"earlier space": reservation.Key(node, 9),
		"foreign key":   0x1234,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			w := newRegWorld(t, 3, func(s *crdv1alpha1.SharedSpace) {
				s.Status.Reservations.State = crdv1alpha1.SharedSpaceReservationsEnabling
			})
			w.runner.Swept.Mark("san-a")
			w.target.RegisterAs(node, held)

			err := w.register(t)
			if err != nil {
				t.Fatal(err)
			}

			keys := w.target.Keys()
			if len(keys) != 1 || keys[0] != reservation.Key(node, 3) || !isRegistered(w.target) {
				t.Fatalf("want the key of epoch 3 in place of %x, got %x", held, keys)
			}

			if e := w.entry(t); e.State != crdv1alpha1.SharedSpaceNodeRegistered {
				t.Fatalf("entry %+v", e)
			}
		})
	}
}

// A fenced member never registers, also not over a key its nexus still
// holds: the replace that ignores the old key is sent only where a plain
// register would be.
func TestAFencedMemberDoesNotReplaceItsKey(t *testing.T) {
	t.Parallel()

	w := newRegWorld(t, 3, func(s *crdv1alpha1.SharedSpace) {
		for i := range s.Spec.Members {
			if s.Spec.Members[i].Node == node {
				s.Spec.Members[i].Fenced = true
			}
		}
	})
	w.runner.Swept.Mark("san-a")
	w.target.RegisterAs(node, reservation.Key(node, 9))

	_ = w.register(t)

	if keys := w.target.Keys(); len(keys) != 1 || keys[0] != reservation.Key(node, 9) {
		t.Fatalf("a fenced member changed its nexus's key: %x", keys)
	}

	for _, e := range w.target.Log {
		if strings.Contains(e, "replace") || strings.Contains(e, "register") {
			t.Fatalf("a fenced member sent %q", e)
		}
	}
}

// A register that fails is not repeated at once, not even on the wake
// its own conflict logs: the next one waits the interval, then twice
// that, up to RegisterBackoffMax, and the entry says why. A register
// that succeeds ends the wait.
func TestAFailingRegisterBacksOff(t *testing.T) {
	t.Parallel()

	w := newRegWorld(t, 3, nil)
	w.runner.Swept.Mark("san-a")
	w.runner.Interval = 10 * time.Second

	now := time.Now()
	w.runner.now = func() time.Time { return now }
	w.target.FailRegister = fmt.Errorf("%w: refused", reservation.ErrConflict)

	sent := func() int {
		n := 0

		for _, e := range w.target.Log {
			if strings.Contains(e, " replace ") {
				n++
			}
		}

		return n
	}

	waits := []time.Duration{10 * time.Second, 20 * time.Second, 40 * time.Second}

	for i, wait := range waits {
		if err := w.register(t); err == nil {
			t.Fatalf("attempt %d: the failure was not reported", i)
		}

		if n := sent(); n != i+1 {
			t.Fatalf("attempt %d: %d registers sent", i, n)
		}

		e := w.entry(t)
		if e.State != crdv1alpha1.SharedSpaceNodeUnregistered || !strings.HasPrefix(e.Reason, ReasonRegisterFailing) ||
			!strings.Contains(e.Reason, wait.String()) {
			t.Fatalf("attempt %d: entry %+v", i, e)
		}

		// Woken at once, and once more just before the wait is over.
		for _, after := range []time.Duration{0, wait - time.Second} {
			now = now.Add(after)

			_ = w.register(t)

			if n := sent(); n != i+1 {
				t.Fatalf("attempt %d: registered again %v into a wait of %v", i, after, wait)
			}
		}

		now = now.Add(time.Second)
	}

	if w.runner.backoff("san-a", true) > RegisterBackoffMax {
		t.Fatal("the wait is not capped")
	}

	for range 10 {
		w.runner.backoff("san-a", true)
	}

	if wait := w.runner.backoff("san-a", true); wait != RegisterBackoffMax {
		t.Fatalf("capped wait %v, want %v", wait, RegisterBackoffMax)
	}

	w.target.FailRegister = nil
	now = now.Add(RegisterBackoffMax)

	err := w.register(t)
	if err != nil || !isRegistered(w.target) {
		t.Fatalf("want registered once the wait is over: %v", err)
	}

	if w.runner.backingOff("san-a") {
		t.Fatal("a register that succeeded must end the wait")
	}

	// The count starts again: the next failure waits the interval.
	if wait := w.runner.backoff("san-a", true); wait != 10*time.Second {
		t.Fatalf("first wait after a success %v, want 10s", wait)
	}
}

// B4 of review r1: a fresh registration on a space whose reservation is
// held first kills every mapping of the space on this node; one it
// cannot kill (open) keeps it unregistered. While the space is only
// being enabled, nothing was cut off and nothing is killed.
func TestAFreshRegistrationKillsTheMappingsFirst(t *testing.T) {
	t.Parallel()

	w := newRegWorld(t, 2, nil)
	w.runner.Swept.Mark("san-a")
	w.mapLV(t, "pvc-1_00000", false)
	w.lvm.Fail = map[string]bool{"dmsetup": true}

	if w.register(t) == nil || isRegistered(w.target) {
		t.Fatal("a mapping whose table cannot be replaced must keep the node unregistered")
	}

	w.lvm.Fail = nil

	err := w.register(t)
	if err != nil {
		t.Fatal(err)
	}

	if w.active(t, "pvc-1_00000") || !isRegistered(w.target) {
		t.Fatal("want the mapping killed, then the key registered")
	}

	// M1 of review r2: an open LV (a paused VM) cannot be deactivated,
	// but its table is the error target; the node registers.
	open := newRegWorld(t, 2, nil)
	open.runner.Swept.Mark("san-a")
	open.mapLV(t, "pvc-3_00000", true)

	err = open.register(t)
	if err != nil || !isRegistered(open.target) {
		t.Fatalf("an open LV with its table wiped must not block the registration: %v", err)
	}

	if !slices.Contains(open.lvm.Commands(), "dmsetup wipe_table pvc-3_00000") {
		t.Fatal("the open LV's table must be wiped before the registration")
	}

	// m3 of review r3: the LV the coordinator on this node is creating
	// is left to the create; on another node's coordinator it is killed.
	for coord, kill := range map[string]bool{node: false, "node-a": true} {
		creating := newRegWorld(t, 2, func(s *crdv1alpha1.SharedSpace) { s.Status.Coordinator.Node = coord })
		creating.runner.Swept.Mark("san-a")
		creating.lvm.SetLV(&vg.LVInfo{
			Name: "pvc-4_00000", UUID: "lv-4", SizeKib: 1024, Active: true, Tags: []string{vg.TagCreating},
		})

		err = creating.register(t)
		if err != nil || !isRegistered(creating.target) {
			t.Fatalf("coordinator %s: %v", coord, err)
		}

		if killed := !creating.active(t, "pvc-4_00000"); killed != kill {
			t.Fatalf("coordinator %s: the creating LV killed %v, want %v", coord, killed, kill)
		}
	}

	enabling := newRegWorld(t, 1, func(s *crdv1alpha1.SharedSpace) {
		s.Status.Reservations.State = crdv1alpha1.SharedSpaceReservationsEnabling
	})
	enabling.runner.Swept.Mark("san-a")
	enabling.mapLV(t, "pvc-2_00000", false)

	err = enabling.register(t)
	if err != nil {
		t.Fatal(err)
	}

	if !enabling.active(t, "pvc-2_00000") || !isRegistered(enabling.target) {
		t.Fatal("while enabling, the node registers and keeps its mappings")
	}
}

// M1 of review r2, r3: after a target state loss the coordinator's node
// registers first, unless that coordinator is gone: its member fenced,
// evidence against it, its Node not ONLINE, or its Lease not held.
func TestOnlyALiveCoordinatorIsWaitedFor(t *testing.T) {
	t.Parallel()

	fresh := metav1.NewMicroTime(time.Now())
	stale := metav1.NewMicroTime(time.Now().Add(-time.Hour))

	for name, tc := range map[string]struct {
		fenced  bool
		taint   bool
		gone    bool
		offline bool
		renewed *metav1.MicroTime
		holder  string
		wait    bool
	}{
		"alive":           {renewed: &fresh, holder: "node-a", wait: true},
		"fenced":          {fenced: true, renewed: &fresh, holder: "node-a"},
		"tainted":         {taint: true, renewed: &fresh, holder: "node-a"},
		"node lost":       {gone: true, renewed: &fresh, holder: "node-a"},
		"offline":         {offline: true, renewed: &fresh, holder: "node-a"},
		"skewed clock":    {renewed: &stale, holder: "node-a", wait: true},
		"lease elsewhere": {renewed: &fresh, holder: "node-c"},
		"no lease":        {},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			w := newRegWorld(t, 2, func(s *crdv1alpha1.SharedSpace) {
				s.Status.Coordinator.Node = "node-a"
				s.Spec.Members[0].Fenced = tc.fenced
				s.Status.Reservations.Nodes[0] = crdv1alpha1.SharedSpaceNodeReservation{
					Node: "node-a", State: crdv1alpha1.SharedSpaceNodeUnregistered, KeyEpoch: 1,
					Reason: reservation.ReasonRegistrationLost,
				}
			})
			w.runner.Swept.Mark("san-a")

			kn := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-a"}}
			if tc.taint {
				kn.Spec.Taints = []corev1.Taint{{Key: coordinator.OutOfServiceTaint, Effect: corev1.TaintEffectNoExecute}}
			}

			objs := []client.Object{kn}

			if !tc.gone {
				status := crdv1alpha1.NodeConnectionStatusOnline
				if tc.offline {
					status = "OFFLINE"
				}

				objs = append(objs, &crdv1alpha1.Node{
					ObjectMeta: metav1.ObjectMeta{Name: "node-a"},
					Status:     crdv1alpha1.NodeStatus{ConnectionStatus: status},
				})
			}

			for _, obj := range objs {
				if err := w.cli.Create(t.Context(), obj); err != nil {
					t.Fatal(err)
				}
			}

			leases := kubefake.NewClientset()
			if tc.renewed != nil {
				duration := int32(15)
				_, err := leases.CoordinationV1().Leases("ns").Create(t.Context(), &coordinationv1.Lease{
					ObjectMeta: metav1.ObjectMeta{Name: coordinator.LeaseName("san-a"), Namespace: "ns"},
					Spec: coordinationv1.LeaseSpec{
						HolderIdentity: &tc.holder, RenewTime: tc.renewed, LeaseDurationSeconds: &duration,
					},
				}, metav1.CreateOptions{})
				if err != nil {
					t.Fatal(err)
				}
			}

			w.runner.Leases, w.runner.Namespace = leases.CoordinationV1(), "ns"

			err := w.register(t)
			if err != nil {
				t.Fatal(err)
			}

			if waited := !isRegistered(w.target); waited != tc.wait {
				t.Fatalf("waited %v, want %v", waited, tc.wait)
			}
		})
	}
}

// m5 of review r4: the coordinator's Lease is timed on this node's clock,
// from the last change of its record seen, so clock skew between nodes
// neither ends the wait early nor keeps it.
func TestTheLeaseIsTimedLocally(t *testing.T) {
	t.Parallel()

	w := newRegWorld(t, 2, func(s *crdv1alpha1.SharedSpace) {
		s.Status.Coordinator.Node = "node-a"
		s.Status.Reservations.Nodes[0] = crdv1alpha1.SharedSpaceNodeReservation{
			Node: "node-a", State: crdv1alpha1.SharedSpaceNodeUnregistered, KeyEpoch: 1,
			Reason: reservation.ReasonRegistrationLost,
		}
	})
	w.runner.Swept.Mark("san-a")

	for _, obj := range []client.Object{
		&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-a"}},
		&crdv1alpha1.Node{
			ObjectMeta: metav1.ObjectMeta{Name: "node-a"},
			Status:     crdv1alpha1.NodeStatus{ConnectionStatus: crdv1alpha1.NodeConnectionStatusOnline},
		},
	} {
		if err := w.cli.Create(t.Context(), obj); err != nil {
			t.Fatal(err)
		}
	}

	holder, duration := "node-a", int32(15)
	skewed := metav1.NewMicroTime(time.Now().Add(-time.Hour))
	leases := kubefake.NewClientset().CoordinationV1()

	lease, err := leases.Leases("ns").Create(t.Context(), &coordinationv1.Lease{
		ObjectMeta: metav1.ObjectMeta{Name: coordinator.LeaseName("san-a"), Namespace: "ns"},
		Spec:       coordinationv1.LeaseSpec{HolderIdentity: &holder, RenewTime: &skewed, LeaseDurationSeconds: &duration},
	}, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}

	now := time.Now()
	w.runner.Leases, w.runner.Namespace, w.runner.now = leases, "ns", func() time.Time { return now }

	step := func(advance time.Duration, renew bool, wait bool) {
		t.Helper()

		now = now.Add(advance)

		if renew {
			renewed := metav1.NewMicroTime(lease.Spec.RenewTime.Add(time.Second))
			lease.Spec.RenewTime = &renewed

			lease, err = leases.Leases("ns").Update(t.Context(), lease, metav1.UpdateOptions{})
			if err != nil {
				t.Fatal(err)
			}
		}

		err := w.register(t)
		if err != nil {
			t.Fatal(err)
		}

		if waited := !isRegistered(w.target); waited != wait {
			t.Fatalf("after %s: waited %v, want %v", advance, waited, wait)
		}
	}

	step(0, false, true)               // first seen: renewed now, whatever its clock says
	step(10*time.Second, false, true)  // within its duration
	step(10*time.Second, true, true)   // renewed: timed from now
	step(20*time.Second, false, false) // not renewed for longer than its duration
}

// m4 of review r3: a node whose kernel log cannot be read says so in its
// entry.
func TestTheEntryTellsTheConflictsAreUnwatched(t *testing.T) {
	t.Parallel()

	w := newRegWorld(t, 1, nil)
	w.runner.Swept.Mark("san-a")
	w.runner.ConflictsUnwatched("open the kernel log: permission denied")

	err := w.register(t)
	if err != nil {
		t.Fatal(err)
	}

	if seen := w.entry(t); seen.ConflictsUnwatched != "open the kernel log: permission denied" {
		t.Fatalf("want the reason in the entry, got %+v", seen)
	}
}

// m5 of review r3: a fresh registration is checked before Registered is
// written; a key the device lists but that belongs to an older nexus of
// the node is not this nexus's registration.
func TestAFreshRegistrationIsCheckedFirst(t *testing.T) {
	t.Parallel()

	w := newRegWorld(t, 2, nil)
	w.runner.Swept.Mark("san-a")
	w.target.RegisterAs("old-port", reservation.Key(node, 2))

	err := w.register(t)
	if err != nil {
		t.Fatal(err)
	}

	if e := w.entry(t); e.State != crdv1alpha1.SharedSpaceNodeUnregistered || e.Reason != reservation.ReasonRegistrationLost {
		t.Fatalf("a key held by another nexus must not be reported Registered, got %+v", e)
	}
}

// movingReader answers the space as stored, and after the first read
// with node-b's member moved by change.
type movingReader struct {
	client.Reader

	reads  int
	change func(*crdv1alpha1.SharedSpaceMember)
}

func (r *movingReader) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	err := r.Reader.Get(ctx, key, obj, opts...)

	r.reads++
	if spc, ok := obj.(*crdv1alpha1.SharedSpace); ok && err == nil && r.reads > 1 {
		for i := range spc.Spec.Members {
			if spc.Spec.Members[i].Node == node {
				r.change(&spc.Spec.Members[i])
			}
		}
	}

	return err //nolint:wrapcheck // the fake's answer
}

// B4 of review r1: a fence or a new epoch decided while the node
// registered takes the key back, and the mappings are killed.
func TestARegistrationRacingAFenceIsTakenBack(t *testing.T) {
	t.Parallel()

	for name, change := range map[string]func(*crdv1alpha1.SharedSpaceMember){
		"fenced":    func(m *crdv1alpha1.SharedSpaceMember) { m.Fenced = true },
		"new epoch": func(m *crdv1alpha1.SharedSpaceMember) { m.KeyEpoch++ },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			w := newRegWorld(t, 1, func(s *crdv1alpha1.SharedSpace) {
				s.Status.Reservations.State = crdv1alpha1.SharedSpaceReservationsEnabling
			})
			w.runner.Swept.Mark("san-a")
			w.runner.Reader = &movingReader{Reader: w.cli, change: change}
			w.mapLV(t, "pvc-1_00000", false)

			if !errors.Is(w.register(t), errEpochMoved) {
				t.Fatal("want the registration taken back")
			}

			if isRegistered(w.target) || w.active(t, "pvc-1_00000") ||
				w.entry(t).State == crdv1alpha1.SharedSpaceNodeRegistered {
				t.Fatalf("want no key, no mapping, not Registered; entry %+v", w.entry(t))
			}
		})
	}
}

// B2 of review r1: a target that refuses the register (the kernel sets
// APTPL) leaves the node unregistered with NoPersistence.
func TestARefusedRegisterSaysNoPersistence(t *testing.T) {
	t.Parallel()

	w := newRegWorld(t, 1, func(s *crdv1alpha1.SharedSpace) {
		s.Status.Reservations.State = crdv1alpha1.SharedSpaceReservationsEnabling
	})
	w.runner.Swept.Mark("san-a")
	w.target.RefuseRegister = true

	err := w.register(t)
	if err != nil {
		t.Fatal(err)
	}

	if e := w.entry(t); e.State != crdv1alpha1.SharedSpaceNodeUnregistered ||
		!strings.HasPrefix(e.Reason, coordinator.ReasonNoPersistence) {
		t.Fatalf("want NoPersistence, got %+v", e)
	}
}

// The device is opaque: a node given a dm-multipath map registers
// through it like through any device; the map forwards the command to its
// paths.
func TestADeviceMapperDeviceDoesNotRegister(t *testing.T) {
	t.Parallel()

	w := newRegWorld(t, 1, nil)
	w.target.DeviceMapper = map[string]bool{node: true}
	w.runner.Swept.Mark("san-a")

	err := w.register(t)
	if err != nil {
		t.Fatal(err)
	}

	if e := w.entry(t); isRegistered(w.target) || e.State != crdv1alpha1.SharedSpaceNodeUnregistered ||
		e.Reason != reservation.ReasonDeviceMapper {
		t.Fatalf("a node on a dm device must not register and must say why, entry %+v", e)
	}

	// M2 of review r4: the device kind is reported on a space that
	// registers no keys too, and withdrawn once it no longer holds.
	for _, state := range []crdv1alpha1.SharedSpaceReservationsState{"", crdv1alpha1.SharedSpaceReservationsUnsupported} {
		idle := newRegWorld(t, 1, func(s *crdv1alpha1.SharedSpace) {
			s.Status.Reservations = crdv1alpha1.SharedSpaceReservations{State: state}
		})
		idle.target.DeviceMapper = map[string]bool{node: true}

		_ = idle.register(t)

		if e := idle.entry(t); e.Reason != reservation.ReasonDeviceMapper || isRegistered(idle.target) {
			t.Fatalf("state %q: want the device reported and nothing registered, entry %+v", state, e)
		}

		idle.target.DeviceMapper = nil

		_ = idle.register(t)

		if e := idle.entry(t); e.Node != "" || isRegistered(idle.target) {
			t.Fatalf("state %q: want the report withdrawn and nothing registered", state)
		}
	}
}

// The coordinator's Fenced entry is not overwritten by the node.
func TestTheNodeDoesNotOverwriteItsFence(t *testing.T) {
	t.Parallel()

	w := newRegWorld(t, 1, nil)
	w.setEntry(t, crdv1alpha1.SharedSpaceNodeReservation{
		Node: node, State: crdv1alpha1.SharedSpaceNodeFenced, KeyEpoch: 1, Preempted: true,
	})

	err := w.runner.writeEntry(t.Context(), "san-a", crdv1alpha1.SharedSpaceMember{Node: node, KeyEpoch: 1},
		crdv1alpha1.SharedSpaceNodeRegistered, "")
	if err != nil {
		t.Fatal(err)
	}

	if e := w.entry(t); e.State != crdv1alpha1.SharedSpaceNodeFenced || !e.Preempted {
		t.Fatalf("the fence was overwritten: %+v", e)
	}
}

// errUnknownStatus is a register answer that is neither a conflict nor
// transient.
var errUnknownStatus = errors.New("reservation command failed with status 0x40")

// fakeThinKiller kills a qcow2 data path: the daemon, which held the LV
// open, is gone afterwards.
type fakeThinKiller struct {
	lvm    *vg.Fake
	killed []string
}

func (f *fakeThinKiller) Kill(_ context.Context, rdName string, vn int32) (bool, error) {
	f.killed = append(f.killed, fmt.Sprintf("%s/%d", rdName, vn))

	if lv, ok := f.lvm.LV(vg.LVName(rdName, vn)); ok {
		lv.Open = false
		f.lvm.SetLV(&lv)
	}

	return false, nil
}

// M1 of the holistic review r1: before a fresh registration, a qcow2 LV
// loses its daemon and its permit first, as in the attacher's kill, and
// is then deactivated; a raw LV is killed as before.
func TestAFreshRegistrationKillsTheThinDataPathFirst(t *testing.T) {
	t.Parallel()

	w := newRegWorld(t, 2, nil)
	w.runner.Swept.Mark("san-a")

	thinKiller := &fakeThinKiller{lvm: w.lvm}
	w.runner.Thin = thinKiller

	qcow2 := vg.LVName("pvc-5", 0)
	w.lvm.SetLV(&vg.LVInfo{
		Name: qcow2, UUID: "lv-5", SizeKib: 1024, Active: true, Open: true,
		Tags: []string{vg.TagDefinitionPrefix + "pvc-5", vg.TagVolumePrefix + "0", vg.TagQcow2},
	})
	w.lvm.SetLV(&vg.LVInfo{
		Name: vg.LVName("pvc-6", 0), UUID: "lv-6", SizeKib: 1024, Active: true,
		Tags: []string{vg.TagDefinitionPrefix + "pvc-6", vg.TagVolumePrefix + "0", vg.TagFormatPrefix + "raw"},
	})

	err := w.register(t)
	if err != nil || !isRegistered(w.target) {
		t.Fatalf("register: %v", err)
	}

	if !slices.Equal(thinKiller.killed, []string{"pvc-5/0"}) {
		t.Fatalf("thin kills %v, want only the qcow2 volume", thinKiller.killed)
	}

	if w.active(t, qcow2) || w.active(t, vg.LVName("pvc-6", 0)) {
		t.Fatal("want both LVs deactivated before the registration")
	}
}

// docs/storage-pool-lost.md 4.2: a member of a lost space sends no
// reservation command to its LUN, not even to register.
func TestAMemberOfALostSpaceDoesNotRegister(t *testing.T) {
	t.Parallel()

	w := newRegWorld(t, 1, func(s *crdv1alpha1.SharedSpace) {
		s.Spec.Lost = &crdv1alpha1.StorageLost{At: metav1.Now(), Requester: "CN=ops", Pool: node + "/san"}
	})
	w.runner.Swept.Mark("san-a")

	err := w.register(t)
	if !errors.Is(err, errNoEntry) || isRegistered(w.target) {
		t.Fatalf("a member of a lost space registered: %v", err)
	}
}

// docs/storage-pool-lost.md 4.2: a node registers fresh only once the
// coordinator recorded the LU's keys and its member's epoch is above the
// one found for its prefix; a node already registered is checked as
// before.
func TestANodeRegistersOnlyAboveTheScannedKeys(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		scan crdv1alpha1.SharedSpaceKeyScan
		want bool
	}{
		"not scanned":                              {scan: crdv1alpha1.SharedSpaceKeyScan{}},
		"at the scanned epoch":                     {scan: crdv1alpha1.SharedSpaceKeyScan{Done: true, MaxEpochByPrefix: map[string]int64{reservation.FormatPrefix(node): 2}}},
		"above the scanned one":                    {scan: crdv1alpha1.SharedSpaceKeyScan{Done: true, MaxEpochByPrefix: map[string]int64{reservation.FormatPrefix(node): 1}}, want: true},
		"a key at the last epoch, of another node": {scan: crdv1alpha1.SharedSpaceKeyScan{Done: true, MaxEpochByPrefix: map[string]int64{reservation.FormatPrefix("node-a"): reservation.MaxEpoch}}},
		"another prefix found":                     {scan: crdv1alpha1.SharedSpaceKeyScan{Done: true, MaxEpochByPrefix: map[string]int64{reservation.FormatPrefix("node-a"): 9}}, want: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			w := newRegWorld(t, 2, func(s *crdv1alpha1.SharedSpace) { s.Status.Reservations.KeyScan = tc.scan })
			w.runner.Swept.Mark("san-a")

			err := w.register(t)
			if err != nil {
				t.Fatal(err)
			}

			if isRegistered(w.target) != tc.want {
				t.Fatalf("registered %v, want %v", isRegistered(w.target), tc.want)
			}
		})
	}
}

// The wait for the key scan holds a fresh registration only: a node
// registered before it is checked, and a key gone from its path is
// reported.
func TestARegisteredNodeIsCheckedBeforeTheScan(t *testing.T) {
	t.Parallel()

	w := newRegWorld(t, 1, func(s *crdv1alpha1.SharedSpace) {
		s.Status.Reservations.KeyScan = crdv1alpha1.SharedSpaceKeyScan{}
		s.Status.Reservations.Nodes = append(s.Status.Reservations.Nodes, crdv1alpha1.SharedSpaceNodeReservation{
			Node: node, State: crdv1alpha1.SharedSpaceNodeRegistered, KeyEpoch: 1,
		})
	})
	w.runner.Swept.Mark("san-a")

	_ = w.register(t)

	if e := w.entry(t); e.State != crdv1alpha1.SharedSpaceNodeUnregistered || e.Reason != reservation.ReasonRegistrationLost {
		t.Fatalf("a registered node was not checked before the scan, entry %+v", e)
	}
}
