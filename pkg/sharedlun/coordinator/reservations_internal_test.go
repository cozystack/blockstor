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

package coordinator

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/go-logr/logr/funcr"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	kubefake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/tools/events"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/naming"
	"github.com/cozystack/blockstor/pkg/sharedlun/attach"
	"github.com/cozystack/blockstor/pkg/sharedlun/internal/lagcache"
	"github.com/cozystack/blockstor/pkg/sharedlun/reservation"
	"github.com/cozystack/blockstor/pkg/sharedlun/vg"
)

const peer = "node-b"

// prWorld is a space of node-a (the coordinator) and node-b on a fake
// target. The test plays the controller (spec.members) and the nodes'
// registrars (their keys and their entries).
type prWorld struct {
	cli    client.Client
	target *reservation.FakeTarget
	coord  *Coordinator
	// now is the coordinator's clock.
	now time.Time
}

// settle lets the settle interval of a fence pass (D52) and runs a pass.
func (w *prWorld) settle(t *testing.T) {
	t.Helper()

	w.now = w.now.Add(DefaultSettleAfter + time.Second)
	mustPass(t, w)
}

func pool(node string) *crdv1alpha1.StoragePool {
	return &crdv1alpha1.StoragePool{
		ObjectMeta: metav1.ObjectMeta{Name: "san." + node},
		Spec: crdv1alpha1.StoragePoolSpec{
			NodeName: node, PoolName: "san", ProviderKind: apiv1.StoragePoolKindSharedLVM, SharedSpaceID: spaceID,
		},
	}
}

func blockstorNode(node string) *crdv1alpha1.Node {
	return &crdv1alpha1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: naming.Key(node)},
		Status:     crdv1alpha1.NodeStatus{ConnectionStatus: crdv1alpha1.NodeConnectionStatusOnline},
	}
}

func newPRWorld(t *testing.T, mutate func(*crdv1alpha1.SharedSpace), objs ...client.Object) *prWorld {
	t.Helper()

	scheme := runtime.NewScheme()

	for _, add := range []func(*runtime.Scheme) error{crdv1alpha1.AddToScheme, corev1.AddToScheme} {
		err := add(scheme)
		if err != nil {
			t.Fatal(err)
		}
	}

	space := initialised(&vg.Fake{})
	space.Spec.Members = []crdv1alpha1.SharedSpaceMember{{Node: self, KeyEpoch: 1}, {Node: peer, KeyEpoch: 1}}

	if mutate != nil {
		mutate(space)
	}

	objs = append(objs, space, pool(self), pool(peer), blockstorNode(self), blockstorNode(peer))
	cli := fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(&crdv1alpha1.SharedSpace{}, &crdv1alpha1.SharedVolume{}, &crdv1alpha1.Node{}).
		WithObjects(objs...).Build()

	target := reservation.NewFakeTarget()
	timings := DefaultTimings()

	coord := New(&Config{
		Node: self, SpaceID: spaceID, Client: cli, LVM: &vg.Fake{}, Devices: staticDevices{"/dev/sdb"},
		BackupDir: t.TempDir(), Timings: timings, Log: logr.Discard(), Reservations: target.Opener(self),
	}, renewedDeadline(timings))

	w := &prWorld{cli: cli, target: target, coord: coord, now: time.Now()}
	coord.now = func() time.Time { return w.now }
	// A node that reported nothing waits as long as SettleAfter here;
	// TestTheSettleFollowsTheReportedBound pins the real default.
	coord.cfg.Timings.SettleUnknown = DefaultSettleAfter

	return w
}

// pass runs the reservation part of one coordinator pass.
func (w *prWorld) pass(t *testing.T) error {
	t.Helper()

	space := getSpace(t, w.cli)

	err := w.coord.reservations(t.Context(), &space, []string{"/dev/sdb"})

	w.controller(t)

	return err
}

// controller does what the fence controller does with the coordinator's
// reports (M5 of review r2): it records Enabled and a verified preempt
// in spec.
func (w *prWorld) controller(t *testing.T) {
	t.Helper()

	space := getSpace(t, w.cli)
	enforced := space.Spec.ReservationsEnforced ||
		space.Status.Reservations.State == crdv1alpha1.SharedSpaceReservationsEnabled
	changed := enforced != space.Spec.ReservationsEnforced
	space.Spec.ReservationsEnforced = enforced

	for i := range space.Spec.Members {
		m := &space.Spec.Members[i]
		if !m.Preempted && attach.PreemptReported(&space, m.Node) {
			m.Preempted, changed = true, true
		}
	}

	if !changed {
		return
	}

	err := w.cli.Update(t.Context(), &space)
	if err != nil {
		t.Fatal(err)
	}
}

func mustPass(t *testing.T, w *prWorld) {
	t.Helper()

	err := w.pass(t)
	if err != nil {
		t.Fatal(err)
	}
}

func (w *prWorld) state(t *testing.T) crdv1alpha1.SharedSpaceReservationsState {
	t.Helper()

	return getSpace(t, w.cli).Status.Reservations.State
}

func (w *prWorld) observed(t *testing.T, node string) crdv1alpha1.SharedSpaceNodeReservation {
	t.Helper()

	space := getSpace(t, w.cli)
	seen, _ := attach.Observed(&space, node)

	return seen
}

func (w *prWorld) member(t *testing.T, node string) crdv1alpha1.SharedSpaceMember {
	t.Helper()

	space := getSpace(t, w.cli)
	m, _ := attach.Member(&space, node)

	return m
}

// setMember changes node's member as the controller would.
func (w *prWorld) setMember(t *testing.T, node string, change func(*crdv1alpha1.SharedSpaceMember)) {
	t.Helper()

	space := getSpace(t, w.cli)
	for i := range space.Spec.Members {
		if space.Spec.Members[i].Node == node {
			change(&space.Spec.Members[i])
		}
	}

	err := w.cli.Update(t.Context(), &space)
	if err != nil {
		t.Fatal(err)
	}
}

// setObserved writes node's entry as its registrar would.
func (w *prWorld) setObserved(t *testing.T, e crdv1alpha1.SharedSpaceNodeReservation) {
	t.Helper()

	err := w.coord.observe(t.Context(), &e, nil)
	if err != nil {
		t.Fatal(err)
	}
}

// m4 of review r3: the coordinator's write of a node's entry keeps the
// node's own report that its kernel log is not watched.
func TestTheCoordinatorKeepsTheWatcherReport(t *testing.T) {
	t.Parallel()

	w := newPRWorld(t, nil)
	w.setObserved(t, crdv1alpha1.SharedSpaceNodeReservation{
		Node: peer, State: crdv1alpha1.SharedSpaceNodeRegistered, KeyEpoch: 1, ConflictsUnwatched: "permission denied",
	})
	w.setObserved(t, crdv1alpha1.SharedSpaceNodeReservation{
		Node: peer, State: crdv1alpha1.SharedSpaceNodeFenced, KeyEpoch: 1,
	})

	seen, _ := attach.Observed(ptr(getSpace(t, w.cli)), peer)
	if seen.State != crdv1alpha1.SharedSpaceNodeFenced || seen.ConflictsUnwatched != "permission denied" {
		t.Fatalf("got %+v", seen)
	}
}

// registerNode does what node's registrar does: register the key of its
// member epoch through its port and write Registered.
func (w *prWorld) registerNode(t *testing.T, node string) {
	t.Helper()

	epoch := w.member(t, node).KeyEpoch
	dev, _ := w.target.Opener(node).Open("")

	err := dev.Register(0, reservation.Key(node, epoch))
	if err != nil {
		t.Fatal(err)
	}

	w.setObserved(t, crdv1alpha1.SharedSpaceNodeReservation{
		Node: node, State: crdv1alpha1.SharedSpaceNodeRegistered, KeyEpoch: epoch,
	})
}

// enabled is a world whose space is Enabled with both nodes registered.
func enabled(t *testing.T, objs ...client.Object) *prWorld {
	t.Helper()

	w := newPRWorld(t, nil, objs...)
	mustPass(t, w)
	w.registerNode(t, self)
	w.registerNode(t, peer)
	mustPass(t, w)

	if w.state(t) != crdv1alpha1.SharedSpaceReservationsEnabled {
		t.Fatal("the space did not enable")
	}

	return w
}

func (w *prWorld) fenceMember(t *testing.T, node string) {
	t.Helper()

	w.setMember(t, node, func(m *crdv1alpha1.SharedSpaceMember) { m.Fenced, m.Evidence = true, "the test says so" })
}

// M8 of review r1, D47: the probe only reads; the space is Enabling until
// this node's key is registered by its registrar, then the reservation is
// taken and the persistence read from PTPL_A.
func TestProbeIsReadOnlyAndEnablesOnceRegistered(t *testing.T) {
	t.Parallel()

	w := newPRWorld(t, nil)
	mustPass(t, w)

	if w.state(t) != crdv1alpha1.SharedSpaceReservationsEnabling || len(w.target.Keys()) != 0 || w.target.Reserved() {
		t.Fatalf("want Enabling with nothing on the LUN; state %q keys %x", w.state(t), w.target.Keys())
	}

	for _, entry := range w.target.Log {
		if !strings.Contains(entry, " read-") && !strings.HasSuffix(entry, " capabilities") {
			t.Fatalf("the probe sent %q", entry)
		}
	}

	mustPass(t, w)

	if w.target.Reserved() {
		t.Fatal("reserved before this node's key was registered")
	}

	w.registerNode(t, self)
	mustPass(t, w)

	space := getSpace(t, w.cli)
	r := space.Status.Reservations

	if r.State != crdv1alpha1.SharedSpaceReservationsEnabled || !r.PersistThroughPowerLoss || !w.target.Reserved() {
		t.Fatalf("want Enabled, persistent, reserved; got %+v reserved=%v", r, w.target.Reserved())
	}

	if !meta.IsStatusConditionTrue(space.Status.Conditions, crdv1alpha1.SharedSpaceConditionReservations) {
		t.Fatal("the Reservations condition must be True")
	}
}

func TestProbeReportsAnUnsupportedLUN(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		setup  func(*reservation.FakeTarget)
		devs   []string
		reason string
	}{
		"refused":     {setup: func(f *reservation.FakeTarget) { f.Unsupported = true }, reason: "cannot be read"},
		"type-mask":   {setup: func(f *reservation.FakeTarget) { f.Caps.WriteExclusiveAllRegistrants = false }, reason: "Write Exclusive"},
		"no PTPL_C":   {setup: func(f *reservation.FakeTarget) { f.Caps.PTPLCapable = false }, reason: ReasonNoPersistence},
		"two devices": {setup: func(*reservation.FakeTarget) {}, devs: []string{"/dev/sdb", "/dev/sdc"}, reason: "2 devices"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			w := newPRWorld(t, nil)
			tc.setup(w.target)

			devs := tc.devs
			if devs == nil {
				devs = []string{"/dev/sdb"}
			}

			space := getSpace(t, w.cli)

			err := w.coord.reservations(t.Context(), &space, devs)
			if err != nil {
				t.Fatal(err)
			}

			r := getSpace(t, w.cli).Status.Reservations
			if r.State != crdv1alpha1.SharedSpaceReservationsUnsupported || !strings.Contains(r.Reason, tc.reason) {
				t.Fatalf("want Unsupported (%s), got %+v", tc.reason, r)
			}

			if len(w.target.Keys()) != 0 || w.target.Reserved() {
				t.Fatal("an unsupported probe must leave no key and no reservation")
			}

			// No silent change afterwards: a later pass does not probe again.
			w.target.Unsupported, w.target.Caps = false, reservation.NewFakeTarget().Caps
			mustPass(t, w)

			if w.state(t) != crdv1alpha1.SharedSpaceReservationsUnsupported {
				t.Fatal("Unsupported must change only through Disabled and back")
			}
		})
	}
}

// Shared pools are created over an existing VG (sp c --shared-space):
// the probe runs in the coordinator's pass on the VG's device, with no
// initialising node involved.
func TestTheProbeRunsOnTheExistingVolumeGroup(t *testing.T) {
	t.Parallel()

	w := newPRWorld(t, nil)

	err := w.coord.pass(t.Context())
	if err != nil {
		t.Logf("pass: %v", err)
	}

	if w.state(t) != crdv1alpha1.SharedSpaceReservationsEnabling {
		t.Fatalf("want Enabling after the first pass over the existing VG, got %q", w.state(t))
	}
}

// M3 of review r2: a verified fence is kept. A key of the fenced node
// that shows up again (a register from before the fence landing after
// it) is preempted again on the next pass.
func TestAVerifiedFenceIsKept(t *testing.T) {
	t.Parallel()

	w := enabled(t)
	w.fenceMember(t, peer)
	mustPass(t, w)
	w.settle(t)

	if !attach.Preempted(ptr(getSpace(t, w.cli)), peer) {
		t.Fatal("the fence was not verified")
	}

	w.target.RegisterAs(peer, reservation.Key(peer, 1))
	mustPass(t, w)

	if w.target.CanWrite(peer) || len(prefixKeys(w.target.Keys(), peer)) != 0 {
		t.Fatalf("a fenced node's key that came back must be preempted again, keys %x", w.target.Keys())
	}
}

// M3 of review r2: before the reservation is taken, stale keys and the
// keys of members fenced while the space was enabling are preempted, so
// none of them becomes a writer with the reservation.
func TestEnablingCleansTheKeysFirst(t *testing.T) {
	t.Parallel()

	w := newPRWorld(t, nil)
	mustPass(t, w)
	w.registerNode(t, self)
	w.registerNode(t, peer)
	w.fenceMember(t, peer)
	w.target.RegisterAs("gone", reservation.Key("gone", 4))
	mustPass(t, w)

	if w.state(t) != crdv1alpha1.SharedSpaceReservationsEnabled {
		t.Fatalf("want Enabled, got %q", w.state(t))
	}

	keys := w.target.Keys()
	if len(keys) != 1 || keys[0] != reservation.Key(self, 1) || w.target.CanWrite(peer) {
		t.Fatalf("want only this node's key when the reservation is taken, got %x", keys)
	}
}

func ptr[T any](v T) *T { return &v }

// The device is opaque: a dm-multipath map is probed like any device.
func TestADeviceMapperDeviceMakesTheSpaceUnsupported(t *testing.T) {
	t.Parallel()

	// M2 of review r4: the coordinator's own dm device decides nothing
	// while another member has not reported one; the coordinator is
	// unfit while that member is ONLINE, and steps down.
	single := newPRWorld(t, nil)
	single.target.DeviceMapper = map[string]bool{self: true}
	mustPass(t, single)

	if got := single.state(t); got != "" || !strings.Contains(single.coord.unfit(t.Context()), peer) {
		t.Fatalf("want no decision and the coordinator unfit for %s, got %q %q", peer, got, single.coord.unfit(t.Context()))
	}

	// m3 of review r5: once the map is gone within the term, the device
	// is usable and the coordinator is fit again.
	single.target.DeviceMapper = nil
	mustPass(t, single)

	if reason := single.coord.unfit(t.Context()); reason != "" {
		t.Fatalf("a usable device makes the coordinator fit again, got %q", reason)
	}

	single.target.DeviceMapper = map[string]bool{self: true}
	mustPass(t, single)

	// With that member offline there is no better node: it stays.
	var peerNode crdv1alpha1.Node

	err := single.cli.Get(t.Context(), client.ObjectKey{Name: naming.Key(peer)}, &peerNode)
	if err != nil {
		t.Fatal(err)
	}

	peerNode.Status.ConnectionStatus = crdv1alpha1.NodeConnectionStatusOffline

	err = single.cli.Status().Update(t.Context(), &peerNode)
	if err != nil {
		t.Fatal(err)
	}

	if reason := single.coord.unfit(t.Context()); reason != "" {
		t.Fatalf("with no better node online the coordinator stays, got %q", reason)
	}

	// A1 of review r2: every member's device is a dm device.
	w := newPRWorld(t, nil)
	w.target.DeviceMapper = map[string]bool{self: true}
	w.setObserved(t, crdv1alpha1.SharedSpaceNodeReservation{
		Node: peer, State: crdv1alpha1.SharedSpaceNodeUnregistered, KeyEpoch: 1, Reason: reservation.ReasonDeviceMapper,
	})
	mustPass(t, w)

	got := getSpace(t, w.cli).Status.Reservations
	if got.State != crdv1alpha1.SharedSpaceReservationsUnsupported || !strings.HasSuffix(got.Reason, reservation.ReasonDeviceMapper) {
		t.Fatalf("want Unsupported with the device-mapper reason, got %+v", got)
	}

	if len(got.Nodes) != 1 || got.Nodes[0].Node != peer || w.coord.unfit(t.Context()) != "" {
		t.Fatalf("want the device reports kept and the coordinator fit, got %+v", got.Nodes)
	}

	if len(w.target.Log) != 0 {
		t.Fatalf("no reservation command may reach a dm device, got %v", w.target.Log)
	}

	// M2 of review r3: another member on a dm device is only left out;
	// the space is enabled for the others.
	o := newPRWorld(t, nil)
	mustPass(t, o)
	o.registerNode(t, self)
	o.setObserved(t, crdv1alpha1.SharedSpaceNodeReservation{
		Node: peer, State: crdv1alpha1.SharedSpaceNodeUnregistered, KeyEpoch: 1, Reason: reservation.ReasonDeviceMapper,
	})
	mustPass(t, o)

	if o.state(t) != crdv1alpha1.SharedSpaceReservationsEnabled || o.target.CanWrite(peer) {
		t.Fatalf("a member on a dm device must be left out of an enabled space, got %q", o.state(t))
	}
}

// M2 of review r3: Unsupported is probed again by another coordinator,
// or by the same one after ReprobeAfter, not only after Disabled.
func TestUnsupportedIsProbedAgain(t *testing.T) {
	t.Parallel()

	recent, old := metav1.Now(), metav1.NewTime(time.Now().Add(-ReprobeAfter-time.Minute))

	for name, tc := range map[string]struct {
		by    string
		at    *metav1.Time
		probe bool
	}{
		"by this node, recently": {by: self, at: &recent},
		"by another node":        {by: peer, at: &recent, probe: true},
		"long ago":               {by: self, at: &old, probe: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			w := newPRWorld(t, func(s *crdv1alpha1.SharedSpace) {
				s.Status.Reservations = crdv1alpha1.SharedSpaceReservations{
					State: crdv1alpha1.SharedSpaceReservationsUnsupported, Reason: "earlier", ProbedBy: tc.by, ProbedAt: tc.at,
				}
			})
			mustPass(t, w)

			if probed := w.state(t) == crdv1alpha1.SharedSpaceReservationsEnabling; probed != tc.probe {
				t.Fatalf("probed %v, want %v (state %q)", probed, tc.probe, w.state(t))
			}
		})
	}

	// m1 of review r4: a probe that ends where it started records its
	// time too, so the next probe is ReprobeAfter later, not every pass.
	again := newPRWorld(t, nil)
	again.target.Unsupported = true
	mustPass(t, again)

	space := getSpace(t, again.cli)
	space.Status.Reservations.ProbedAt = &old

	err := again.cli.Status().Update(t.Context(), &space)
	if err != nil {
		t.Fatal(err)
	}

	mustPass(t, again)

	commands := len(again.target.Log)
	mustPass(t, again)

	if r := getSpace(t, again.cli).Status.Reservations; r.ProbedAt == nil || time.Since(r.ProbedAt.Time) > time.Minute ||
		len(again.target.Log) != commands || commands == 0 {
		t.Fatalf("want one probe and its time recorded, got %+v after %d then %d commands", r, commands, len(again.target.Log))
	}

	// The probe records who set Unsupported, and when.
	w := newPRWorld(t, nil)
	w.target.DeviceMapper = map[string]bool{self: true}
	w.setObserved(t, crdv1alpha1.SharedSpaceNodeReservation{
		Node: peer, State: crdv1alpha1.SharedSpaceNodeUnregistered, KeyEpoch: 1, Reason: reservation.ReasonDeviceMapper,
	})
	mustPass(t, w)

	if r := getSpace(t, w.cli).Status.Reservations; r.ProbedBy != self || r.ProbedAt == nil {
		t.Fatalf("want probedBy and probedAt recorded, got %+v", r)
	}
}

// B2 of review r1: the kernel registers with APTPL set; a target that
// refuses it makes the coordinator's registrar report NoPersistence, and
// the space Unsupported.
func TestARegisterRefusedForPersistenceMakesTheSpaceUnsupported(t *testing.T) {
	t.Parallel()

	w := newPRWorld(t, nil)
	mustPass(t, w)
	w.setObserved(t, crdv1alpha1.SharedSpaceNodeReservation{
		Node: self, State: crdv1alpha1.SharedSpaceNodeUnregistered, KeyEpoch: 1,
		Reason: ReasonNoPersistence + "the register (with APTPL set) was refused",
	})

	// A refused register alone does not give up while the target says
	// it can persist (M4 of review r2).
	mustPass(t, w)

	if w.state(t) != crdv1alpha1.SharedSpaceReservationsEnabling {
		t.Fatalf("one refused register must not make the space Unsupported, got %q", w.state(t))
	}

	w.target.Caps.PTPLCapable = false

	// m6 of review r4: not over a reservation an earlier switch on took
	// (the write of Enabled lost): that would admit unregistered nodes
	// whose writes it refuses.
	w.target.RegisterAs(peer, reservation.Key(peer, 1))

	dev, _ := w.target.Opener(peer).Open("")

	err := dev.Reserve(reservation.Key(peer, 1))
	if err != nil {
		t.Fatal(err)
	}

	mustPass(t, w)

	if w.state(t) != crdv1alpha1.SharedSpaceReservationsEnabling {
		t.Fatalf("a held reservation must keep the space Enabling, got %q", w.state(t))
	}

	err = dev.Register(reservation.Key(peer, 1), 0)
	if err != nil || w.target.Reserved() {
		t.Fatalf("release the reservation: %v", err)
	}

	mustPass(t, w)

	if r := getSpace(t, w.cli).Status.Reservations; r.State != crdv1alpha1.SharedSpaceReservationsUnsupported ||
		!strings.HasPrefix(r.Reason, ReasonNoPersistence) {
		t.Fatalf("want Unsupported with NoPersistence, got %+v", r)
	}
}

// M4 of review r2: a device that cannot be read now (a dm map with all
// paths gone, or suspended) is probed again, never made Unsupported.
func TestATransientDeviceIsProbedAgain(t *testing.T) {
	t.Parallel()

	w := newPRWorld(t, nil)
	w.target.Transient = true
	mustPass(t, w)

	if w.state(t) != "" {
		t.Fatalf("want no state while the device cannot be read, got %q", w.state(t))
	}

	w.target.Transient = false
	mustPass(t, w)

	if w.state(t) != crdv1alpha1.SharedSpaceReservationsEnabling {
		t.Fatalf("want Enabling once the device can be read, got %q", w.state(t))
	}
}

// A probe read on a device that is not a multipath map and does not
// return holds the pass for the guard's wait only and is probed again,
// never made Unsupported; no second read is sent while it hangs.
func TestAHangingProbeReadIsProbedAgain(t *testing.T) {
	t.Parallel()

	w := newPRWorld(t, nil)
	release := w.target.StickPath(self, "")

	for range 2 {
		mustPass(t, w)

		if w.state(t) != "" {
			t.Fatalf("want no state while the read hangs, got %q", w.state(t))
		}
	}

	if n := w.target.Sent(self + " "); n != 1 {
		t.Fatalf("want one command sent while the read hangs, got %d", n)
	}

	release()

	for w.target.Guard.Stuck(self) {
		time.Sleep(time.Millisecond)
	}

	mustPass(t, w)

	if w.state(t) != crdv1alpha1.SharedSpaceReservationsEnabling {
		t.Fatalf("want Enabling once the read returned, got %q", w.state(t))
	}
}

// m4 of review r5: a CHECK CONDITION a retry does not clear is retried a
// bounded number of times, then the space is Unsupported with the sense
// key in the reason; one that a retry clears in between restarts the count.
func TestARefusingSenseKeyEndsTheProbe(t *testing.T) {
	t.Parallel()

	sense := fmt.Errorf("%w: %w, sense key 0x7", reservation.ErrTransient, reservation.ErrSense)
	cleared := fmt.Errorf("%w: CHECK CONDITION, sense key 0x6", reservation.ErrTransient)

	w := newPRWorld(t, nil)
	w.target.FailRead = sense

	for range SenseProbes - 1 {
		mustPass(t, w)
	}

	w.target.FailRead = cleared
	mustPass(t, w)
	w.target.FailRead = sense

	for range SenseProbes - 1 {
		mustPass(t, w)
	}

	if w.state(t) != "" {
		t.Fatalf("want the probe retried below the bound, got %q", w.state(t))
	}

	mustPass(t, w)

	r := getSpace(t, w.cli).Status.Reservations
	if r.State != crdv1alpha1.SharedSpaceReservationsUnsupported || !strings.Contains(r.Reason, "sense key 0x7") {
		t.Fatalf("want Unsupported with the sense key, got %+v", r)
	}
}

func TestPersistenceIsReadAfterTheRegister(t *testing.T) {
	t.Parallel()

	w := newPRWorld(t, nil)
	w.target.Caps.PTPLActive = false
	mustPass(t, w)
	w.registerNode(t, self)
	mustPass(t, w)

	r := getSpace(t, w.cli).Status.Reservations
	if r.State != crdv1alpha1.SharedSpaceReservationsEnabled || r.PersistThroughPowerLoss || r.Reason == "" {
		t.Fatalf("want Enabled, not persistent, with a reason; got %+v", r)
	}
}

func TestEnablingWaitsForANodeThatHasAVolumeMapped(t *testing.T) {
	t.Parallel()

	vol := volume("pvc-1", func(v *crdv1alpha1.SharedVolume) {
		v.Spec.Attach = crdv1alpha1.SharedVolumeAttach{Epoch: 1, Nodes: []string{peer}}
	})
	w := newPRWorld(t, nil, vol)

	mustPass(t, w)
	w.registerNode(t, self)
	mustPass(t, w)

	if w.target.Reserved() || w.state(t) == crdv1alpha1.SharedSpaceReservationsEnabled {
		t.Fatal("reserving now would cut node-b's writes to a mapped volume")
	}

	w.registerNode(t, peer)
	mustPass(t, w)

	if !w.target.Reserved() || !w.target.CanWrite(peer) {
		t.Fatal("once node-b is registered the reservation is taken and node-b still writes")
	}
}

func taintedNode(node string) *corev1.Node {
	return &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: node},
		Spec: corev1.NodeSpec{Taints: []corev1.Taint{{
			Key: OutOfServiceTaint, Value: "nodeshutdown", Effect: corev1.TaintEffectNoExecute,
		}}},
	}
}

// D51: the coordinator carries out the controller's decision; evidence
// alone fences nothing here.
func TestOnlyTheDecidedFenceIsCarriedOut(t *testing.T) {
	t.Parallel()

	w := enabled(t, taintedNode(peer))
	mustPass(t, w)

	if !w.target.CanWrite(peer) || w.observed(t, peer).State != crdv1alpha1.SharedSpaceNodeRegistered {
		t.Fatalf("the coordinator acted without the controller's decision: %+v", w.observed(t, peer))
	}

	w.fenceMember(t, peer)
	mustPass(t, w)
	w.settle(t)

	e := w.observed(t, peer)
	if e.State != crdv1alpha1.SharedSpaceNodeFenced || !e.Preempted || e.KeyEpoch != 1 || e.Reason != "the test says so" {
		t.Fatalf("want Fenced and preempted at epoch 1, got %+v", e)
	}

	if w.target.CanWrite(peer) || !w.target.CanWrite(self) {
		t.Fatal("the fenced node must no longer write; the coordinator must")
	}

	// The fenced node may not come back by itself.
	dev, _ := w.target.Opener(peer).Open("")
	if !errors.Is(dev.Register(reservation.Key(peer, 1), reservation.Key(peer, 1)), reservation.ErrConflict) {
		t.Fatal("the fenced node's registration check must fail")
	}
}

// D52: a coordinator on a multipath map with a path that came back
// without the key keeps coordinating: its commands go through a path
// that holds the key, and its registrar adds the key to the other.
func TestACoordinatorWithAReturningPathKeepsTheReservation(t *testing.T) {
	t.Parallel()

	w := newPRWorld(t, nil)
	w.target.Multipath = map[string][]string{self: {"sdc", "sdd"}}
	mustPass(t, w)
	w.registerNode(t, self)
	mustPass(t, w)

	if w.state(t) != crdv1alpha1.SharedSpaceReservationsEnabled {
		t.Fatalf("want Enabled, got %q", w.state(t))
	}

	w.target.ReloginPath(self, "sdc")
	w.target.Restart() // the reservation is gone and must be taken again
	w.registerNode(t, self)
	w.target.ReloginPath(self, "sdc")
	mustPass(t, w)

	if !w.target.Reserved() || w.coord.unfit(t.Context()) != "" {
		t.Fatal("the coordinator must keep the reservation through the path that holds its key")
	}
}

// setDevice writes the device a node's satellite reported.
func (w *prWorld) setDevice(t *testing.T, node string, device crdv1alpha1.SharedSpaceNodeDevice) {
	t.Helper()

	err := w.coord.updateSpace(t.Context(), func(space *crdv1alpha1.SharedSpace) bool {
		for i := range space.Status.Reservations.Nodes {
			if space.Status.Reservations.Nodes[i].Node == node {
				space.Status.Reservations.Nodes[i].Device = device
			}
		}

		return true
	})
	if err != nil {
		t.Fatal(err)
	}
}

// D57: a target may complete writes of the fenced node it accepted
// before the preempt's GOOD (E12a on LIO), so even a fence of a node
// reported SinglePath settles for the target drain, with its entry
// Fenced and settling meanwhile, and keeps the report; the space's
// targetDrainSeconds replaces the default. One reported Multipath, or
// not reported at all (the other tests), settles longer.
func TestASinglePathFenceWaitsForTheTargetDrain(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		seconds int32
		want    time.Duration
	}{
		"the default":     {0, DefaultTargetDrain},
		"the space's own": {90, 90 * time.Second},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			w := enabled(t)
			w.coord.cfg.Timings.TargetDrain = 0
			w.setTargetDrain(t, tc.seconds)
			w.setDevice(t, peer, crdv1alpha1.SharedSpaceNodeSinglePath)
			w.fenceMember(t, peer)
			mustPass(t, w)

			e := w.observed(t, peer)
			if w.target.CanWrite(peer) || e.Preempted || !e.Settling || e.State != crdv1alpha1.SharedSpaceNodeFenced {
				t.Fatalf("want the keys preempted and the entry Fenced and settling, got %+v", e)
			}

			w.now = w.now.Add(tc.want - time.Second)
			mustPass(t, w)

			if w.observed(t, peer).Preempted {
				t.Fatalf("recorded before the target drain of %v", tc.want)
			}

			w.now = w.now.Add(2 * time.Second)
			mustPass(t, w)

			e = w.observed(t, peer)
			if !e.Preempted || e.Settling || e.Device != crdv1alpha1.SharedSpaceNodeSinglePath {
				t.Fatalf("want the fence recorded after %v, no longer settling, with the device kept, got %+v", tc.want, e)
			}
		})
	}
}

// The coordinator logs each step of a fence with the space, the node,
// its key prefix, the key, its epoch and the device: the preempt sent,
// its answer, the settle with the time the fence is recorded after, and
// the record (E12a retest: the preempt's time was found only in the
// settling reason).
func TestAFenceIsLogged(t *testing.T) {
	t.Parallel()

	var out strings.Builder

	w := enabled(t)
	w.coord.cfg.Log = funcr.New(func(prefix, args string) {
		out.WriteString(prefix + " " + args + "\n")
	}, funcr.Options{})
	w.setDevice(t, peer, crdv1alpha1.SharedSpaceNodeSinglePath)
	w.fenceMember(t, peer)
	mustPass(t, w)

	w.now = w.now.Add(DefaultTargetDrain + time.Second)
	mustPass(t, w)

	if !w.observed(t, peer).Preempted {
		t.Fatal("the fence must be recorded")
	}

	common := `"space"="` + spaceID + `" "node"="` + peer + `" "keyPrefix"="` + reservation.FormatPrefix(peer) +
		`" "device"="/dev/sdb"`
	key := `"key"="` + reservation.FormatKey(reservation.Key(peer, 1)) + `" "keyEpoch"=1`

	for _, want := range []string{
		`"msg"="sending PREEMPT AND ABORT of a fenced node's key" ` + common + " " + key,
		`"msg"="PREEMPT AND ABORT answered GOOD" ` + common + " " + key,
		`"msg"="preempt verified: no key of the node left; the fence settles before it is recorded (D52, D57)" ` +
			common + ` "memberEpoch"=1 "wait"="30s" "recordAfter"=`,
		`"msg"="fence recorded as preempted; the node's volumes may be given to other nodes" ` + common +
			` "memberEpoch"=1`,
	} {
		if !strings.Contains(out.String(), want) {
			t.Fatalf("log lacks %s:\n%s", want, out.String())
		}
	}
}

// setTargetDrain writes the space's spec.targetDrainSeconds.
func (w *prWorld) setTargetDrain(t *testing.T, seconds int32) {
	t.Helper()

	var space crdv1alpha1.SharedSpace

	err := w.cli.Get(t.Context(), client.ObjectKey{Name: spaceID}, &space)
	if err != nil {
		t.Fatal(err)
	}

	space.Spec.TargetDrainSeconds = seconds

	err = w.cli.Update(t.Context(), &space)
	if err != nil {
		t.Fatal(err)
	}
}

// D52: a fence of a node on a multipath map settles.
func TestAMultipathFenceSettles(t *testing.T) {
	t.Parallel()

	mp := enabled(t)
	mp.setDevice(t, peer, crdv1alpha1.SharedSpaceNodeMultipath)
	mp.fenceMember(t, peer)
	mustPass(t, mp)

	if mp.observed(t, peer).Preempted {
		t.Fatal("a fence of a node on a multipath map must settle")
	}

	mp.settle(t)

	if !mp.observed(t, peer).Preempted {
		t.Fatal("the fence must be recorded once it settled")
	}
}

// m1, m2 of review r6: the wait is decided on a direct read of the
// device report: a cache that still says SinglePath does not shorten
// the fence of a node that reported Multipath since.
func TestTheSettleIsDecidedOnADirectRead(t *testing.T) {
	t.Parallel()

	w := enabled(t)
	w.setDevice(t, peer, crdv1alpha1.SharedSpaceNodeSinglePath)
	w.fenceMember(t, peer)

	lag := lagcache.New(w.cli)
	w.coord.cfg.Client, w.coord.cfg.Reader = lag, w.cli

	err := lag.Freeze(t.Context(), &crdv1alpha1.SharedSpace{ObjectMeta: metav1.ObjectMeta{Name: spaceID}})
	if err != nil {
		t.Fatal(err)
	}

	w.setDevice(t, peer, crdv1alpha1.SharedSpaceNodeMultipath)

	var cached crdv1alpha1.SharedSpace

	err = lag.Get(t.Context(), client.ObjectKey{Name: spaceID}, &cached)
	if err != nil {
		t.Fatal(err)
	}

	_ = w.coord.reservations(t.Context(), &cached, []string{"/dev/sdb"})

	lag.Thaw()

	if w.observed(t, peer).Preempted {
		t.Fatal("a fence of a node the API server reports on a multipath map must settle")
	}
}

// setBound writes the command bound a node's satellite reported.
func (w *prWorld) setBound(t *testing.T, node string, seconds int32) {
	t.Helper()

	err := w.coord.updateSpace(t.Context(), func(space *crdv1alpha1.SharedSpace) bool {
		for i := range space.Status.Reservations.Nodes {
			if space.Status.Reservations.Nodes[i].Node == node {
				space.Status.Reservations.Nodes[i].PathCommandBoundSeconds = seconds
			}
		}

		return true
	})
	if err != nil {
		t.Fatal(err)
	}
}

// M1 of review r6: a node on a multipath map has its fence settle for
// its reported command bound plus SettleMargin, never less than
// SettleAfter; with no bound reported, or no report, for SettleUnknown;
// and never less than the space's target drain (D57).
func TestTheSettleFollowsTheReportedBound(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		device crdv1alpha1.SharedSpaceNodeDevice
		bound  int32
		drain  int32
		want   time.Duration
	}{
		"a long bound":              {crdv1alpha1.SharedSpaceNodeMultipath, 100, 0, 100*time.Second + SettleMargin},
		"a short bound":             {crdv1alpha1.SharedSpaceNodeMultipath, 5, 0, DefaultSettleAfter},
		"no bound":                  {crdv1alpha1.SharedSpaceNodeMultipath, 0, 0, DefaultSettleUnknown},
		"no device reported":        {"", 0, 0, DefaultSettleUnknown},
		"a drain longer than bound": {crdv1alpha1.SharedSpaceNodeMultipath, 100, 400, 400 * time.Second},
		"a drain longer than none":  {"", 0, 400, 400 * time.Second},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			w := enabled(t)
			w.coord.cfg.Timings.SettleUnknown = 0
			w.setTargetDrain(t, tc.drain)
			w.setDevice(t, peer, tc.device)
			w.setBound(t, peer, tc.bound)
			w.fenceMember(t, peer)
			mustPass(t, w)

			w.now = w.now.Add(tc.want - time.Second)
			mustPass(t, w)

			if w.observed(t, peer).Preempted {
				t.Fatalf("recorded before %v", tc.want)
			}

			w.now = w.now.Add(2 * time.Second)
			mustPass(t, w)

			if !w.observed(t, peer).Preempted {
				t.Fatalf("not recorded after %v", tc.want)
			}
		})
	}
}

// D52: a verified preempt is recorded only after SettleAfter: a register
// that a node on a multipath map sent before it read the fence can land
// after the preempt. A key of the node that came back meanwhile, or is
// found by the read at the end, is preempted again and the wait starts
// over.
func TestAFenceSettlesBeforeItIsRecorded(t *testing.T) {
	t.Parallel()

	w := enabled(t)
	kb := reservation.Key(peer, 1)
	w.fenceMember(t, peer)
	mustPass(t, w)

	if w.target.CanWrite(peer) || w.observed(t, peer).Preempted {
		t.Fatal("the keys must be preempted at once and the fence not recorded yet")
	}

	// A path register lands within the interval.
	w.now = w.now.Add(DefaultSettleAfter / 2)
	w.target.RegisterAs(peer+"/sdd", kb)
	mustPass(t, w)

	if slices.Contains(w.target.Keys(), kb) || w.observed(t, peer).Preempted {
		t.Fatal("a key back within the interval must be preempted again, the fence not recorded")
	}

	// The wait started over: half the interval later it is not over.
	w.now = w.now.Add(DefaultSettleAfter/2 + time.Second)
	mustPass(t, w)

	if w.observed(t, peer).Preempted {
		t.Fatal("the interval must start over after a key came back")
	}

	// One that lands right before the end is found by the read then.
	w.target.RegisterAs(peer+"/sde", kb)
	w.settle(t)

	if slices.Contains(w.target.Keys(), kb) || w.observed(t, peer).Preempted {
		t.Fatal("the read at the end must preempt a key that came back")
	}

	w.settle(t)

	if !w.observed(t, peer).Preempted || w.target.CanWrite(peer) {
		t.Fatal("the fence must be recorded once the keys stayed gone")
	}

	// A node whose keys were gone already settles all the same.
	gone := enabled(t)

	dev, err := gone.target.Opener(peer).Open("")
	if err == nil {
		err = dev.Register(kb, 0)
	}

	if err != nil {
		t.Fatal(err)
	}

	gone.fenceMember(t, peer)
	mustPass(t, gone)

	if gone.observed(t, peer).Preempted {
		t.Fatal("a fence must settle even when no key was there to preempt")
	}

	// A fence at another epoch settles anew, whatever waited before.
	gone.setMember(t, peer, func(m *crdv1alpha1.SharedSpaceMember) { m.KeyEpoch = 2 })
	gone.now = gone.now.Add(DefaultSettleAfter + time.Second)
	mustPass(t, gone)

	if gone.observed(t, peer).Preempted {
		t.Fatal("a fence at a new epoch must settle from its own preempt")
	}
}

// M3 of review r1: a fence takes every key of the node's prefix, of any
// epoch and any port, and nothing else: not another layout's keys, not
// key 0.
func TestAFenceTakesEveryKeyOfThePrefix(t *testing.T) {
	t.Parallel()

	w := enabled(t)
	// Another layout's key with node-b's hash in the same bits.
	lookalike := reservation.Key(peer, 1)&^(0xFF<<56) | 0xA1<<56

	w.target.RegisterAs("node-b-old-port", reservation.Key(peer, 9))
	w.target.RegisterAs("someone", 0x1234)
	w.target.RegisterAs("lookalike", lookalike)
	w.target.RegisterAs("zero", 0)

	w.fenceMember(t, peer)
	mustPass(t, w)
	w.settle(t)

	keys := w.target.Keys()
	if slices.Contains(keys, reservation.Key(peer, 1)) || slices.Contains(keys, reservation.Key(peer, 9)) ||
		!slices.Contains(keys, 0x1234) || !slices.Contains(keys, lookalike) || !slices.Contains(keys, 0) ||
		!slices.Contains(keys, reservation.Key(self, 1)) {
		t.Fatalf("keys after the fence %x", keys)
	}

	if !w.observed(t, peer).Preempted {
		t.Fatal("the fence must be recorded")
	}
}

// failingPreempt is a device whose preempt times out, as on a stalled path.
type failingPreempt struct{ reservation.Device }

func (failingPreempt) PreemptAbort(uint64, uint64) error { return errors.New("path stalled") } //nolint:err113 // test

// silentPreempt answers GOOD and does nothing, as a non-conforming target
// may.
type silentPreempt struct{ reservation.Device }

func (silentPreempt) PreemptAbort(uint64, uint64) error { return nil }

// lateConflict does the preempt and answers RESERVATION CONFLICT, as a
// retry of a preempt that took the first time does.
type lateConflict struct{ reservation.Device }

func (d lateConflict) PreemptAbort(key, victim uint64) error {
	_ = d.Device.PreemptAbort(key, victim)

	return reservation.ErrConflict
}

// lateTimeout does the preempt and answers a timeout: whether the aborted
// commands are gone is not known, so it must not count.
type lateTimeout struct{ reservation.Device }

func (d lateTimeout) PreemptAbort(key, victim uint64) error {
	_ = d.Device.PreemptAbort(key, victim)

	return errors.New("command timed out") //nolint:err113 // test
}

// istgtRelabel does the preempt and then, as istgt was measured to do,
// relabels the preempting initiator's registration with the preempted
// key (experiments (6) of the design review).
type istgtRelabel struct{ reservation.Device }

func (d istgtRelabel) PreemptAbort(key, victim uint64) error {
	err := d.Device.PreemptAbort(key, victim)
	if err == nil {
		_ = d.Register(key, victim)
	}

	return err //nolint:wrapcheck // the fake's answer
}

// noopConflict refuses with RESERVATION CONFLICT and does nothing.
type noopConflict struct{ reservation.Device }

func (noopConflict) PreemptAbort(uint64, uint64) error { return reservation.ErrConflict }

type wrapOpener struct {
	reservation.Opener

	wrap func(reservation.Device) reservation.Device
}

func (o wrapOpener) Open(path string) (reservation.Device, error) {
	dev, err := o.Opener.Open(path)

	return o.wrap(dev), err
}

// M2 of review r1, decision (4): a preempt counts only on GOOD, or on a
// conflict after which the keys are read gone. Anything else leaves the
// fence undone, and the next pass repeats it.
func TestAPreemptCountsOnlyWhenTheKeysAreReadGone(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		wrap func(reservation.Device) reservation.Device
		done bool
	}{
		"stalled":                    {func(d reservation.Device) reservation.Device { return failingPreempt{d} }, false},
		"timed out after it took":    {func(d reservation.Device) reservation.Device { return lateTimeout{d} }, false},
		"GOOD but the key stays":     {func(d reservation.Device) reservation.Device { return silentPreempt{d} }, false},
		"conflict, the key stays":    {func(d reservation.Device) reservation.Device { return noopConflict{d} }, false},
		"conflict after it took":     {func(d reservation.Device) reservation.Device { return lateConflict{d} }, true},
		"GOOD and the key read gone": {func(d reservation.Device) reservation.Device { return d }, true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			w := enabled(t)
			w.fenceMember(t, peer)
			w.coord.cfg.Reservations = wrapOpener{w.target.Opener(self), tc.wrap}

			err := w.pass(t)
			if (err == nil) != tc.done || w.observed(t, peer).Preempted {
				t.Fatalf("err %v, want done %v and nothing recorded before the fence settled", err, tc.done)
			}

			if tc.done {
				w.settle(t)

				if !w.observed(t, peer).Preempted {
					t.Fatal("the fence must be recorded once it settled")
				}

				return
			}

			// The next pass on a working path completes the fence.
			w.coord.cfg.Reservations = w.target.Opener(self)
			mustPass(t, w)
			w.settle(t)

			if !w.observed(t, peer).Preempted || w.target.CanWrite(peer) {
				t.Fatal("the fence must be completed by the next pass")
			}
		})
	}
}

// Decision (4) of review r1: the keys read after a preempt decide. On a
// target that relabels the preempting initiator with the preempted key,
// as istgt was measured to do, the read shows the node's key still there
// and the coordinator's own gone: the fence is never counted, nothing is
// released, and the coordinator acts on nothing further until an
// operator repairs the LUN. It fails closed; E12 runs on LIO instead.
func TestAnIstgtRelabelIsNeverCountedAsAFence(t *testing.T) {
	t.Parallel()

	w := enabled(t)
	w.fenceMember(t, peer)
	w.coord.cfg.Reservations = wrapOpener{w.target.Opener(self), func(d reservation.Device) reservation.Device {
		return istgtRelabel{d}
	}}

	if w.pass(t) == nil || w.observed(t, peer).Preempted {
		t.Fatal("a relabelled preempt must not count")
	}

	w.coord.cfg.Reservations = w.target.Opener(self)

	if !errors.Is(w.pass(t), errOwnKey) || w.observed(t, peer).Preempted {
		t.Fatal("with its own key relabelled away the coordinator must not act")
	}

	if slices.Contains(w.target.Keys(), reservation.Key(self, 1)) {
		t.Fatal("the fake did not relabel")
	}
}

// M5 of review r1: the coordinator never preempts its own current key or
// a key of a newer epoch of its prefix; fenced itself, it stops.
func TestTheCoordinatorNeverPreemptsItsOwnPrefix(t *testing.T) {
	t.Parallel()

	w := enabled(t)
	w.target.RegisterAs("node-a-old-port", reservation.Key(self, 7))
	mustPass(t, w)

	if !slices.Contains(w.target.Keys(), reservation.Key(self, 7)) {
		t.Fatal("the coordinator preempted a key of its own prefix")
	}

	w.fenceMember(t, self)

	if !errors.Is(w.pass(t), ErrFencedSelf) || !w.target.CanWrite(self) {
		t.Fatal("a coordinator fenced in the API must stop without touching its own key")
	}

	// Asked directly, the fence refuses its own prefix too.
	space := getSpace(t, w.cli)
	m, _ := attach.Member(&space, self)
	dev, _ := w.target.Opener(self).Open("")

	_ = w.coord.fence(t.Context(), dev, reservation.Key(self, 1), &space, m, w.target.Keys())

	if !slices.Contains(w.target.Keys(), reservation.Key(self, 1)) {
		t.Fatal("the coordinator preempted its own key")
	}
}

// Stand finding: every re-login of the coordinator's node left its old
// key on the dead I_T nexus, where LIO keeps it (lio-b: epochs 1 to 4 next
// to the current 5). The keys of an older epoch of its own prefix go once
// its device shows its live nexus holds the current key; the current key,
// the reservation and the peer stay.
func TestTheCoordinatorPreemptsItsOwnOlderKeys(t *testing.T) {
	t.Parallel()

	w := enabled(t)

	for epoch := int64(2); epoch <= 3; epoch++ {
		w.target.Relogin(self)
		w.setMember(t, self, func(m *crdv1alpha1.SharedSpaceMember) { m.KeyEpoch = epoch })
		w.registerNode(t, self)
	}

	if n := countKey(w.target.Keys(), reservation.Key(self, 1)) + countKey(w.target.Keys(), reservation.Key(self, 2)); n != 2 {
		t.Fatalf("want the two older keys on dead nexuses, got %d; keys %x", n, w.target.Keys())
	}

	mustPass(t, w)

	keys := w.target.Keys()
	if slices.Contains(keys, reservation.Key(self, 1)) || slices.Contains(keys, reservation.Key(self, 2)) {
		t.Fatalf("the older keys of this node stay; keys %x", keys)
	}

	if got, ok := w.target.Registered(self); !ok || got != reservation.Key(self, 3) || !w.target.Reserved() ||
		!w.target.CanWrite(self) || !w.target.CanWrite(peer) {
		t.Fatalf("the live registration, the reservation or the peer was touched; keys %x", keys)
	}
}

// A path of a multipath map that holds an older key of the node may be a
// live nexus the registrar has not moved to the current key yet: its
// removal would make its writes reservation conflicts. While a path does
// not hold the current key, no older key of the node goes.
func TestTheCoordinatorKeepsItsOlderKeyWhileAPathHoldsIt(t *testing.T) {
	t.Parallel()

	w := newPRWorld(t, nil)
	w.target.Multipath = map[string][]string{self: {"sdc", "sdd"}}
	mustPass(t, w)
	w.registerNode(t, self)
	mustPass(t, w)

	if w.state(t) != crdv1alpha1.SharedSpaceReservationsEnabled {
		t.Fatalf("want Enabled, got %q", w.state(t))
	}

	// The next epoch reached sdd only; sdc, live, still holds epoch 1.
	w.setMember(t, self, func(m *crdv1alpha1.SharedSpaceMember) { m.KeyEpoch = 2 })
	w.target.RegisterAs(self+"/sdd", reservation.Key(self, 2))
	mustPass(t, w)

	if key, ok := w.target.RegisteredPath(self, "sdc"); !ok || key != reservation.Key(self, 1) {
		t.Fatalf("a live path's older key was preempted; keys %x", w.target.Keys())
	}

	// Once every live path holds the current key, the older one left on
	// a dead nexus goes.
	w.target.RegisterAs("dead-nexus", reservation.Key(self, 1))
	w.target.RegisterAs(self+"/sdc", reservation.Key(self, 2))
	mustPass(t, w)

	if slices.Contains(w.target.Keys(), reservation.Key(self, 1)) {
		t.Fatalf("the older key on the dead nexus stays; keys %x", w.target.Keys())
	}
}

// Stand finding (lio-a): the coordinator's current key was registered six
// times through dead I_T nexuses, which a PREEMPT naming the key cannot
// remove without the live paths. Listed more often than its device has
// live paths, it asks for the next epoch; once its registrar moved the
// live paths, the copies are an older key and go. It asks at most once
// per KeyRotationPasses, so a target that keeps adding registrations
// gets no rotation loop.
func TestTheCoordinatorAsksForAKeyRotation(t *testing.T) {
	t.Parallel()

	w := enabled(t)
	mustPass(t, w)

	if e := w.observed(t, self); e.Reason != "" {
		t.Fatalf("one copy per live path asks nothing: %+v", e)
	}

	w.target.RegisterAs("dead-nexus-1", reservation.Key(self, 1))
	w.target.RegisterAs("dead-nexus-2", reservation.Key(self, 1))
	mustPass(t, w)

	if e := w.observed(t, self); e.Reason != reservation.ReasonKeyRotation || e.KeyEpoch != 1 ||
		e.State != crdv1alpha1.SharedSpaceNodeRegistered {
		t.Fatalf("want a rotation asked at epoch 1, got %+v", e)
	}

	// The controller's next epoch and the registrar's move, played here.
	w.setMember(t, self, func(m *crdv1alpha1.SharedSpaceMember) { m.KeyEpoch = 2 })

	dev, _ := w.target.Opener(self).Open("")
	if err := dev.Register(reservation.Key(self, 1), reservation.Key(self, 2)); err != nil {
		t.Fatal(err)
	}

	w.setObserved(t, crdv1alpha1.SharedSpaceNodeReservation{Node: self, State: crdv1alpha1.SharedSpaceNodeRegistered, KeyEpoch: 2})
	mustPass(t, w)

	if n := countKey(w.target.Keys(), reservation.Key(self, 1)); n != 0 || !w.target.Reserved() || !w.target.CanWrite(peer) {
		t.Fatalf("the copies on dead nexuses must go and nothing else; keys %x", w.target.Keys())
	}

	// The target adds copies again at once: the next rotation is asked
	// KeyRotationPasses passes after the first, not sooner. One pass ran
	// since the first.
	w.target.RegisterAs("dead-nexus-3", reservation.Key(self, 2))

	passes := 1
	for w.observed(t, self).Reason == "" && passes < 2*KeyRotationPasses {
		mustPass(t, w)

		passes++
	}

	if e := w.observed(t, self); e.Reason != reservation.ReasonKeyRotation || e.KeyEpoch != 2 || passes != KeyRotationPasses {
		t.Fatalf("want the next rotation %d passes after the first, got it after %d: %+v", KeyRotationPasses, passes, e)
	}
}

// The copies are counted only when every live path answered in the pass:
// a stuck path of a multipath map may hold the key too.
func TestNoKeyRotationWhileAPathIsStuck(t *testing.T) {
	t.Parallel()

	w := newPRWorld(t, nil)
	w.target.Multipath = map[string][]string{self: {"sdc", "sdd"}}
	mustPass(t, w)
	w.registerNode(t, self)
	w.registerNode(t, peer)
	mustPass(t, w)

	w.target.RegisterAs("dead-nexus", reservation.Key(self, 1))
	w.target.RegisterAs("older-nexus", reservation.Key(self, 0))
	release := w.target.StickPath(self, "sdd")
	t.Cleanup(release)

	_ = w.pass(t)

	if e := w.observed(t, self); e.Reason != "" {
		t.Fatalf("a rotation asked with a stuck path: %+v", e)
	}

	// A stuck path may be a live nexus with the older key: it stays.
	if !slices.Contains(w.target.Keys(), reservation.Key(self, 0)) {
		t.Fatal("an older key of this node was preempted while a path was stuck")
	}

	release()

	for w.target.Guard.Stuck(self + "/sdd") {
		time.Sleep(time.Millisecond)
	}

	mustPass(t, w)

	if e := w.observed(t, self); e.Reason != reservation.ReasonKeyRotation {
		t.Fatalf("want the rotation once every path answers, got %+v", e)
	}
}

// collidesWithSelf is a node name whose key prefix is node-a's: FNV-1a
// of both is the same 32 bits, found by a search outside the tests.
const collidesWithSelf = "c-1ncwkz0"

// A key of the coordinator's prefix may be another member's when their
// names collide (D43): then no key of the prefix goes.
func TestTheCoordinatorKeepsItsPrefixWhenANameCollides(t *testing.T) {
	t.Parallel()

	if reservation.NodeHash(collidesWithSelf) != reservation.NodeHash(self) {
		t.Fatal("the names must collide")
	}

	w := enabled(t)

	space := getSpace(t, w.cli)
	space.Spec.Members = append(space.Spec.Members, crdv1alpha1.SharedSpaceMember{Node: collidesWithSelf, KeyEpoch: 1})

	err := w.cli.Update(t.Context(), &space)
	if err != nil {
		t.Fatal(err)
	}

	w.target.Relogin(self)
	w.setMember(t, self, func(m *crdv1alpha1.SharedSpaceMember) { m.KeyEpoch = 2 })
	w.registerNode(t, self)

	_ = w.pass(t)

	if !slices.Contains(w.target.Keys(), reservation.Key(self, 1)) {
		t.Fatalf("a key of a colliding prefix was preempted; keys %x", w.target.Keys())
	}
}

func countKey(keys []uint64, key uint64) int {
	n := 0

	for _, k := range keys {
		if k == key {
			n++
		}
	}

	return n
}

func TestEvidenceAgainstItsOwnNodeStopsTheCoordinator(t *testing.T) {
	t.Parallel()

	w := enabled(t)

	err := w.cli.Create(t.Context(), taintedNode(self))
	if err != nil {
		t.Fatal(err)
	}

	if !errors.Is(w.pass(t), ErrFencedSelf) {
		t.Fatal("a coordinator whose node is tainted must stop")
	}
}

// M5 of review r1: stopping on its own fence leaves coordinator.node set,
// so nobody writes metadata before the node's keys are preempted.
func TestAFencedCoordinatorKeepsCoordinatorNode(t *testing.T) {
	t.Parallel()

	w := enabled(t)
	w.fenceMember(t, self)

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	w.coord.Lead(ctx)

	if ctx.Err() != nil {
		t.Fatal("the term did not stop on its own fence")
	}

	if got := getSpace(t, w.cli).Status.Coordinator.Node; got != self {
		t.Fatalf("coordinator.node %q, want it kept at %s", got, self)
	}
}

// M1 of review r4: a live coordinator whose own key is lost on an
// enforced space ends its term after StepDownAfter, clears
// coordinator.node and says so to the elector; a registered one stays.
// The term runs on a clock that moves only as the term reads it, so a
// pass slowed by the scheduler is still one pass. It is ended after
// termCommands commands sent through its device: the lost term must have
// stepped down before, StepDownAfter of its clock after it found itself
// unfit, and the registered one must not have.
func TestAnUnregisteredCoordinatorStepsDown(t *testing.T) {
	t.Parallel()

	for name, lost := range map[string]bool{"registered": false, "key lost": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			w := enabled(t)
			w.coord.cfg.Timings.StepDownAfter, w.coord.cfg.Timings.Resync = 100*time.Millisecond, time.Millisecond

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			var mu sync.Mutex

			start := time.Now()
			now := start
			w.coord.now = func() time.Time {
				mu.Lock()
				defer mu.Unlock()

				now = now.Add(10 * time.Millisecond)

				return now
			}

			const termCommands = 200

			sent := w.target.Sent(self + " ")

			go func() {
				for ctx.Err() == nil && w.target.Sent(self+" ") < sent+termCommands {
					time.Sleep(time.Millisecond)
				}

				cancel()
			}()

			if lost {
				w.setObserved(t, crdv1alpha1.SharedSpaceNodeReservation{
					Node: self, State: crdv1alpha1.SharedSpaceNodeUnregistered, KeyEpoch: 1,
					Reason: reservation.ReasonRegistrationLost,
				})
			}

			w.coord.Lead(ctx)

			ended := ctx.Err() == nil
			cancel()

			if w.coord.SteppedDown() != lost || ended != lost {
				t.Fatalf("stepped down %v (term ended early %v), want %v", w.coord.SteppedDown(), ended, lost)
			}

			mu.Lock()
			elapsed := now.Sub(start)
			mu.Unlock()

			if lost && elapsed < w.coord.cfg.Timings.StepDownAfter {
				t.Fatalf("stepped down after %v of the term's clock, before StepDownAfter", elapsed)
			}

			if got := getSpace(t, w.cli).Status.Coordinator.Node; got != "" {
				t.Fatalf("coordinator.node %q, want it cleared at the end of the term", got)
			}
		})
	}
}

// D44, B4 of review r1: keys that are not the current key of a member
// that is not fenced are preempted: older epochs and nodes that are no
// member. Other layouts are left alone.
func TestStaleKeysArePreemptedForeignOnesKept(t *testing.T) {
	t.Parallel()

	w := enabled(t)
	w.target.RegisterAs("node-z", reservation.Key("node-z", 1))
	w.target.RegisterAs("someone", 0x1234)
	w.setMember(t, peer, func(m *crdv1alpha1.SharedSpaceMember) { m.KeyEpoch = 2 })
	mustPass(t, w)

	keys := w.target.Keys()
	if slices.Contains(keys, reservation.Key(peer, 1)) || slices.Contains(keys, reservation.Key("node-z", 1)) ||
		!slices.Contains(keys, 0x1234) {
		t.Fatalf("want the stale keys gone and the foreign one kept; keys %x", keys)
	}

	w.registerNode(t, peer)
	mustPass(t, w)

	if !w.target.CanWrite(peer) || !slices.Contains(w.target.Keys(), reservation.Key(peer, 2)) {
		t.Fatal("the key of the new epoch is current and stays")
	}
}

// D44: a registered key found gone, twice, is recorded RegistrationLost
// for the controller to give the next epoch.
func TestAKeyGoneWithoutAFenceIsRecordedLost(t *testing.T) {
	t.Parallel()

	w := enabled(t)
	dev, _ := w.target.Opener(self).Open("")

	err := dev.PreemptAbort(reservation.Key(self, 1), reservation.Key(peer, 1))
	if err != nil {
		t.Fatal(err)
	}

	mustPass(t, w)

	e := w.observed(t, peer)
	if e.State != crdv1alpha1.SharedSpaceNodeUnregistered || e.Reason != reservation.ReasonRegistrationLost || e.KeyEpoch != 1 {
		t.Fatalf("want RegistrationLost at epoch 1, got %+v", e)
	}
}

// M4 of review r1: the reservation found gone is taken again at once,
// even while a node with a volume mapped is not registered again yet.
func TestTheReservationIsTakenAgainAtOnce(t *testing.T) {
	t.Parallel()

	vol := volume("pvc-1", func(v *crdv1alpha1.SharedVolume) {
		v.Spec.Attach = crdv1alpha1.SharedVolumeAttach{Epoch: 1, Nodes: []string{peer}}
	})
	w := enabled(t, vol)
	recorder := events.NewFakeRecorder(4)
	w.coord.cfg.Events = recorder
	w.target.Restart()

	// node-a's registrar registers it again; node-b has not yet.
	dev, _ := w.target.Opener(self).Open("")

	err := dev.Register(0, reservation.Key(self, 1))
	if err != nil {
		t.Fatal(err)
	}

	mustPass(t, w)

	if !w.target.Reserved() || w.target.CanWrite(peer) {
		t.Fatal("the reservation must be taken again at once; node-b writes only once registered again")
	}

	select {
	case got := <-recorder.Events:
		if !strings.Contains(got, EventReservationLost) {
			t.Fatalf("event %q", got)
		}
	default:
		t.Fatal("no Event on the lost reservation")
	}
}

// M4 of review r1: without its own key registered the coordinator does
// nothing on an Enabled space and the pass fails, which stops metadata
// writes.
func TestWithoutItsKeyTheCoordinatorDoesNothing(t *testing.T) {
	t.Parallel()

	w := enabled(t)
	w.fenceMember(t, peer)

	// The key still listed under a port this node no longer uses: the
	// register of the key over itself sees it.
	w.target.Relogin(self)

	if !errors.Is(w.pass(t), errOwnKey) || !w.target.CanWrite(peer) {
		t.Fatal("a coordinator whose key stayed with an old port must not act")
	}

	w2 := enabled(t)
	w2.fenceMember(t, peer)

	other, err := w2.target.Opener(peer).Open("/dev/sdb")
	if err != nil {
		t.Fatal(err)
	}

	err = other.PreemptAbort(reservation.Key(peer, 1), reservation.Key(self, 1))
	if err != nil {
		t.Fatal(err)
	}

	if !errors.Is(w2.pass(t), errOwnKey) || !w2.target.CanWrite(peer) {
		t.Fatal("a coordinator without its key must not act")
	}
}

func TestDisablingClearsTheLUN(t *testing.T) {
	t.Parallel()

	w := enabled(t)

	space := getSpace(t, w.cli)
	space.Spec.Reservations = crdv1alpha1.SharedSpaceReservationsDisabled

	err := w.cli.Update(t.Context(), &space)
	if err != nil {
		t.Fatal(err)
	}

	mustPass(t, w)

	if len(w.target.Keys()) != 0 || w.target.Reserved() || w.state(t) != crdv1alpha1.SharedSpaceReservationsStateDisabled {
		t.Fatal("Disabled must clear every key and the reservation")
	}

	if w.observed(t, peer).State != crdv1alpha1.SharedSpaceNodeUnregistered {
		t.Fatal("the entries must go back to Unregistered")
	}
}

// 9.5: the holder of the Lease completes the fence of a previous
// coordinator only once the controller fenced it.
func TestTheNextCoordinatorFencesThePreviousOne(t *testing.T) {
	t.Parallel()

	w := enabled(t, taintedNode(peer))

	err := w.coord.fencePrevious(t.Context(), peer, []string{"/dev/sdb"})
	if err != nil {
		t.Fatal(err)
	}

	if !w.target.CanWrite(peer) {
		t.Fatal("no fence without the controller's decision")
	}

	w.fenceMember(t, peer)

	for range 2 {
		err = w.coord.fencePrevious(t.Context(), peer, []string{"/dev/sdb"})
		if err != nil {
			t.Fatal(err)
		}

		w.now = w.now.Add(DefaultSettleAfter + time.Second)
	}

	if e := w.observed(t, peer); !e.Preempted || w.target.CanWrite(peer) {
		t.Fatalf("the previous coordinator must be preempted before the claim, got %+v", e)
	}
}

// M1 of review r4: a term that steps down ends the election run, the
// Lease is released after coordinator.node was cleared, and the node
// holds off before it stands again. The Lease keeps the default timings:
// with short ones a renewal the scheduler delays loses the Lease, and the
// term ends without the step-down this test is about. The run has no
// timer of its own: it ends with the step-down or the test's timeout.
func TestASteppedDownTermReleasesTheLease(t *testing.T) {
	t.Parallel()

	w := enabled(t)
	w.setObserved(t, crdv1alpha1.SharedSpaceNodeReservation{
		Node: self, State: crdv1alpha1.SharedSpaceNodeUnregistered, KeyEpoch: 1, Reason: reservation.ReasonRegistrationLost,
	})

	cfg := w.coord.cfg
	cfg.Timings = DefaultTimings()
	cfg.Timings.StepDownAfter, cfg.Timings.Resync = 100*time.Millisecond, 20*time.Millisecond
	leases := kubefake.NewClientset().CoordinationV1()
	e := &Elector{Config: cfg, Namespace: "ns", Leases: leases}

	err := e.runOnce(t.Context())
	if err != nil || t.Context().Err() != nil {
		t.Fatalf("the run must end with the term: %v %v", err, t.Context().Err())
	}

	lease, err := leases.Leases("ns").Get(t.Context(), LeaseName(spaceID), metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}

	if d := lease.Spec.LeaseDurationSeconds; d == nil || *d != 1 {
		t.Fatalf("want the Lease released, got %+v", lease.Spec)
	}

	// Registered again, it still holds off for HoldOff.
	w.setObserved(t, crdv1alpha1.SharedSpaceNodeReservation{
		Node: self, State: crdv1alpha1.SharedSpaceNodeRegistered, KeyEpoch: 1,
	})

	if e.eligible(t.Context()) {
		t.Fatal("a node that stepped down must hold off")
	}
}

// M5 of review r1: on a space whose reservation is enforced only a node
// registered at its member epoch stands for the Lease.
func TestOnlyARegisteredNodeStands(t *testing.T) {
	t.Parallel()

	w := enabled(t)
	e := &Elector{Config: w.coord.cfg}

	if !e.eligible(t.Context()) {
		t.Fatal("a registered node must stand")
	}

	w.setObserved(t, crdv1alpha1.SharedSpaceNodeReservation{
		Node: self, State: crdv1alpha1.SharedSpaceNodeUnregistered, KeyEpoch: 1, Reason: reservation.ReasonRegistrationLost,
	})

	if e.eligible(t.Context()) {
		t.Fatal("a node without its key must not stand")
	}
}

// docs/storage-pool-lost.md 4.2: before any member registered, the
// coordinator records once the highest epoch of each blockstor-marked key
// a re-initialised LU still carries; a key that is not blockstor's is not
// counted.
func TestTheKeysOfTheLUAreScannedOnce(t *testing.T) {
	t.Parallel()

	w := newPRWorld(t, nil)

	for path, key := range map[string]uint64{
		"old-1": reservation.Key(peer, 5), "old-2": reservation.Key(peer, 3), "old-3": 0x1234,
	} {
		dev, _ := w.target.Opener(path).Open("")

		if err := dev.Register(0, key); err != nil {
			t.Fatal(err)
		}
	}

	mustPass(t, w)

	scan := getSpace(t, w.cli).Status.Reservations.KeyScan
	want := map[string]int64{reservation.FormatPrefix(peer): 5}

	if !scan.Done || !maps.Equal(scan.MaxEpochByPrefix, want) {
		t.Fatalf("scan %+v, want done with %v", scan, want)
	}

	dev, _ := w.target.Opener("old-4").Open("")
	if err := dev.Register(0, reservation.Key(self, 9)); err != nil {
		t.Fatal(err)
	}

	mustPass(t, w)

	if scan := getSpace(t, w.cli).Status.Reservations.KeyScan; !maps.Equal(scan.MaxEpochByPrefix, want) {
		t.Fatalf("the scan was taken again: %+v", scan)
	}
}

// A space with a member registered before the scan existed is recorded
// scanned with nothing found: its keys are its own.
func TestARegisteredSpaceIsScannedEmpty(t *testing.T) {
	t.Parallel()

	w := newPRWorld(t, func(s *crdv1alpha1.SharedSpace) {
		s.Status.Reservations = crdv1alpha1.SharedSpaceReservations{
			State: crdv1alpha1.SharedSpaceReservationsEnabling,
			Nodes: []crdv1alpha1.SharedSpaceNodeReservation{
				{Node: peer, State: crdv1alpha1.SharedSpaceNodeRegistered, KeyEpoch: 1},
			},
		}
	})

	dev, _ := w.target.Opener(peer).Open("")
	if err := dev.Register(0, reservation.Key(peer, 1)); err != nil {
		t.Fatal(err)
	}

	mustPass(t, w)

	if scan := getSpace(t, w.cli).Status.Reservations.KeyScan; !scan.Done || len(scan.MaxEpochByPrefix) != 0 {
		t.Fatalf("scan %+v, want done with nothing", scan)
	}
}

// keysDevice answers ReadKeys with keys in the order given, as a target
// may list them.
type keysDevice struct {
	reservation.Device

	keys []uint64
}

func (d keysDevice) ReadKeys() ([]uint64, error) { return d.keys, nil }

// The highest epoch of a prefix is kept whatever the order the target
// lists the keys in.
func TestTheScanKeepsTheHighestEpoch(t *testing.T) {
	t.Parallel()

	w := newPRWorld(t, nil)
	space := getSpace(t, w.cli)

	w.coord.scanKeys(t.Context(), keysDevice{keys: []uint64{reservation.Key(peer, 5), reservation.Key(peer, 3)}}, &space)

	got := getSpace(t, w.cli).Status.Reservations.KeyScan.MaxEpochByPrefix[reservation.FormatPrefix(peer)]
	if got != 5 {
		t.Fatalf("epoch %d, want 5", got)
	}
}

// A scan recorded is not read again: the LU's keys are then the space's
// own.
func TestARecordedScanReadsNothing(t *testing.T) {
	t.Parallel()

	w := newPRWorld(t, func(s *crdv1alpha1.SharedSpace) {
		s.Status.Reservations.KeyScan = crdv1alpha1.SharedSpaceKeyScan{Done: true}
	})
	space := getSpace(t, w.cli)
	dev := &countingDevice{}

	w.coord.scanKeys(t.Context(), dev, &space)

	if dev.reads != 0 {
		t.Fatalf("a recorded scan read the keys %d times", dev.reads)
	}
}

type countingDevice struct {
	reservation.Device

	reads int
}

func (d *countingDevice) ReadKeys() ([]uint64, error) {
	d.reads++

	return nil, nil
}

// A key at the last epoch leaves no epoch above it: the space reports
// KeyEpochExhausted and is not probed until an operator cleared the
// LU's keys; the next scan then records what is left.
func TestAKeyAtTheLastEpochHoldsTheSpace(t *testing.T) {
	t.Parallel()

	w := newPRWorld(t, nil)
	stale, _ := w.target.Opener("old").Open("")

	if err := stale.Register(0, reservation.Key(peer, reservation.MaxEpoch)); err != nil {
		t.Fatal(err)
	}

	mustPass(t, w)
	mustPass(t, w)

	space := getSpace(t, w.cli)
	cond := meta.FindStatusCondition(space.Status.Conditions, crdv1alpha1.SharedSpaceConditionReservations)

	if cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != ReasonKeyEpochExhausted ||
		!strings.Contains(cond.Message, reservation.FormatPrefix(peer)) {
		t.Fatalf("condition %+v", cond)
	}

	if space.Status.Reservations.State != "" {
		t.Fatalf("the space was probed over an exhausted key: %q", space.Status.Reservations.State)
	}

	// The operator clears the LU's keys.
	if err := stale.Clear(reservation.Key(peer, reservation.MaxEpoch)); err != nil {
		t.Fatal(err)
	}

	mustPass(t, w)

	space = getSpace(t, w.cli)
	if scan := space.Status.Reservations.KeyScan; !scan.Done || len(scan.MaxEpochByPrefix) != 0 {
		t.Fatalf("scan after the clear %+v", scan)
	}

	if space.Status.Reservations.State != crdv1alpha1.SharedSpaceReservationsEnabling {
		t.Fatalf("state after the clear %q", space.Status.Reservations.State)
	}
}
