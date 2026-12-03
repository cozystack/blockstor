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
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/naming"
	"github.com/cozystack/blockstor/pkg/sharedlun/reservation"
	"github.com/cozystack/blockstor/pkg/sharedlun/vg"
)

const peer = "node-b"

// prWorld is a space of node-a (the coordinator) and node-b on a fake
// target.
type prWorld struct {
	cli    client.Client
	target *reservation.FakeTarget
	coord  *Coordinator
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
	if mutate != nil {
		mutate(space)
	}

	objs = append(objs, space, pool(self), pool(peer), blockstorNode(self), blockstorNode(peer))
	cli := fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(&crdv1alpha1.SharedSpace{}, &crdv1alpha1.SharedVolume{}, &crdv1alpha1.Node{}).
		WithObjects(objs...).Build()

	target := reservation.NewFakeTarget()
	timings := DefaultTimings()
	deadline := NewDeadline(timings.HolderDeadline)
	deadline.renewed(time.Now())

	coord := New(&Config{
		Node: self, SpaceID: spaceID, Client: cli, LVM: &vg.Fake{}, Devices: staticDevices{"/dev/sdb"},
		BackupDir: t.TempDir(), Timings: timings, Log: logr.Discard(), Reservations: target.Opener(self),
	}, deadline)

	return &prWorld{cli: cli, target: target, coord: coord}
}

// pass runs the reservation part of one coordinator pass.
func (w *prWorld) pass(t *testing.T) error {
	t.Helper()

	space := getSpace(t, w.cli)

	return w.coord.reservations(t.Context(), &space, []string{"/dev/sdb"})
}

func (w *prWorld) entry(t *testing.T, node string) crdv1alpha1.SharedSpaceNodeReservation {
	t.Helper()

	space := getSpace(t, w.cli)

	i := entryIndex(space.Status.Reservations.Nodes, naming.Key(node))
	if i < 0 {
		t.Fatalf("no entry for %s in %+v", node, space.Status.Reservations)
	}

	return space.Status.Reservations.Nodes[i]
}

// registerPeer does what node-b's satellite does: register the key of its
// entry and write Registered.
func (w *prWorld) registerPeer(t *testing.T) {
	t.Helper()

	e := w.entry(t, peer)
	dev, _ := w.target.Opener(peer).Open("")

	err := dev.Register(0, reservation.Key(peer, e.KeyEpoch))
	if err != nil {
		t.Fatal(err)
	}

	next := e
	next.State = crdv1alpha1.SharedSpaceNodeRegistered

	_, err = w.coord.transition(t.Context(), peer, e, next)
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

// enabled is a world whose space is Enabled with both nodes registered.
func enabled(t *testing.T, objs ...client.Object) *prWorld {
	t.Helper()

	w := newPRWorld(t, nil, objs...)
	mustPass(t, w)
	w.registerPeer(t)

	if getSpace(t, w.cli).Status.Reservations.State != crdv1alpha1.SharedSpaceReservationsEnabled {
		t.Fatal("the space did not enable")
	}

	return w
}

func TestProbeEnablesASupportedLUN(t *testing.T) {
	t.Parallel()

	w := newPRWorld(t, nil)
	mustPass(t, w)

	space := getSpace(t, w.cli)
	r := space.Status.Reservations

	if r.State != crdv1alpha1.SharedSpaceReservationsEnabled || !r.PersistThroughPowerLoss || !w.target.Reserved() {
		t.Fatalf("want Enabled, persistent, reserved; got %+v reserved=%v", r, w.target.Reserved())
	}

	if w.entry(t, self).State != crdv1alpha1.SharedSpaceNodeRegistered ||
		w.entry(t, peer).State != crdv1alpha1.SharedSpaceNodeUnregistered || w.entry(t, peer).KeyEpoch != 1 {
		t.Fatalf("entries %+v", r.Nodes)
	}

	if !meta.IsStatusConditionTrue(space.Status.Conditions, crdv1alpha1.SharedSpaceConditionReservations) {
		t.Fatal("the Reservations condition must be True")
	}
}

func TestProbeReportsAnUnsupportedLUN(t *testing.T) {
	t.Parallel()

	for name, setup := range map[string]func(*reservation.FakeTarget){
		"refused":   func(f *reservation.FakeTarget) { f.Unsupported = true },
		"type-mask": func(f *reservation.FakeTarget) { f.Caps.WriteExclusiveAllRegistrants = false },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			w := newPRWorld(t, nil)
			setup(w.target)
			mustPass(t, w)

			r := getSpace(t, w.cli).Status.Reservations
			if r.State != crdv1alpha1.SharedSpaceReservationsUnsupported || r.Reason == "" || len(r.Nodes) != 0 {
				t.Fatalf("want Unsupported with a reason and no entries, got %+v", r)
			}

			if len(w.target.Keys()) != 0 || w.target.Reserved() {
				t.Fatal("an unsupported probe must leave no key and no reservation")
			}

			// No silent change afterwards: a later pass does not probe again.
			w.target.Unsupported, w.target.Caps = false, reservation.NewFakeTarget().Caps
			mustPass(t, w)

			if getSpace(t, w.cli).Status.Reservations.State != crdv1alpha1.SharedSpaceReservationsUnsupported {
				t.Fatal("Unsupported must change only through Disabled and back")
			}
		})
	}
}

func TestProbeWithoutPersistenceSaysSo(t *testing.T) {
	t.Parallel()

	w := newPRWorld(t, nil)
	w.target.Caps.PTPLActive = false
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
	w := newPRWorld(t, func(s *crdv1alpha1.SharedSpace) {
		s.Status.Reservations.State = crdv1alpha1.SharedSpaceReservationsStateDisabled
	}, vol)

	mustPass(t, w)

	if w.target.Reserved() || getSpace(t, w.cli).Status.Reservations.State == crdv1alpha1.SharedSpaceReservationsEnabled {
		t.Fatal("reserving now would cut node-b's writes to a mapped volume")
	}

	w.registerPeer(t)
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

func TestTheTaintFencesANodeInTheStorage(t *testing.T) {
	t.Parallel()

	w := enabled(t)

	err := w.cli.Create(t.Context(), taintedNode(peer))
	if err != nil {
		t.Fatal(err)
	}

	mustPass(t, w)

	e := w.entry(t, peer)
	if e.State != crdv1alpha1.SharedSpaceNodeFenced || !e.Preempted || !strings.Contains(e.Reason, OutOfServiceTaint) {
		t.Fatalf("want Fenced and preempted by the taint, got %+v", e)
	}

	if w.target.CanWrite(peer) || !w.target.CanWrite(self) {
		t.Fatal("the fenced node must no longer write; the coordinator must")
	}

	// The fenced node may not come back by itself.
	dev, _ := w.target.Opener(peer).Open("")
	if !errors.Is(dev.Register(reservation.Key(peer, e.KeyEpoch), reservation.Key(peer, e.KeyEpoch)), reservation.ErrConflict) {
		t.Fatal("the fenced node's registration check must fail")
	}
}

// failingPreempt is a device whose preempt fails.
type failingPreempt struct{ reservation.Device }

func (failingPreempt) PreemptAbort(uint64, uint64) error { return errors.New("path stalled") } //nolint:err113 // test

type failingOpener struct{ reservation.Opener }

func (o failingOpener) Open(path string) (reservation.Device, error) {
	dev, err := o.Opener.Open(path)

	return failingPreempt{dev}, err //nolint:wrapcheck // the fake's answer
}

func TestTheDecisionIsRecordedBeforeThePreemptAndNotMarkedDoneOnFailure(t *testing.T) {
	t.Parallel()

	w := enabled(t)

	err := w.cli.Create(t.Context(), taintedNode(peer))
	if err != nil {
		t.Fatal(err)
	}

	w.coord.cfg.Reservations = failingOpener{w.target.Opener(self)}

	if w.pass(t) == nil {
		t.Fatal("a failed preempt must be an error")
	}

	e := w.entry(t, peer)
	if e.State != crdv1alpha1.SharedSpaceNodeFenced || e.Preempted {
		t.Fatalf("want the decision recorded and not marked preempted, got %+v", e)
	}

	// The next coordinator repeats the half-done fence.
	w.coord.cfg.Reservations = w.target.Opener(self)
	mustPass(t, w)

	if !w.entry(t, peer).Preempted || w.target.CanWrite(peer) {
		t.Fatal("the fence must be completed by the next pass")
	}
}

// silentPreempt answers a preempt with success and does nothing, as a
// non-conforming target may.
type silentPreempt struct{ reservation.Device }

func (silentPreempt) PreemptAbort(uint64, uint64) error { return nil }

type silentOpener struct{ reservation.Opener }

func (o silentOpener) Open(path string) (reservation.Device, error) {
	dev, err := o.Opener.Open(path)

	return silentPreempt{dev}, err //nolint:wrapcheck // the fake's answer
}

func TestAPreemptIsVerifiedBeforeItCounts(t *testing.T) {
	t.Parallel()

	w := enabled(t)

	err := w.cli.Create(t.Context(), taintedNode(peer))
	if err != nil {
		t.Fatal(err)
	}

	w.coord.cfg.Reservations = silentOpener{w.target.Opener(self)}

	if w.pass(t) == nil || w.entry(t, peer).Preempted {
		t.Fatal("a preempt that left the key in place must not count")
	}
}

func TestDeletingTheKubernetesNodeIsNotEvidence(t *testing.T) {
	t.Parallel()

	w := enabled(t) // no Kubernetes Node object exists for node-b
	mustPass(t, w)

	if w.entry(t, peer).State != crdv1alpha1.SharedSpaceNodeRegistered || !w.target.CanWrite(peer) {
		t.Fatal("a missing Kubernetes Node must not fence")
	}
}

func TestTheBlockstorNodeGoneFences(t *testing.T) {
	t.Parallel()

	w := enabled(t)

	err := w.cli.Delete(t.Context(), blockstorNode(peer))
	if err != nil {
		t.Fatal(err)
	}

	mustPass(t, w)

	if e := w.entry(t, peer); e.State != crdv1alpha1.SharedSpaceNodeFenced || !e.Preempted || w.target.CanWrite(peer) {
		t.Fatalf("node lost must fence through the preempt, got %+v", e)
	}
}

func TestStaleAndFencedKeysArePreemptedForeignOnesKept(t *testing.T) {
	t.Parallel()

	w := enabled(t)
	stale := reservation.Key(peer, 7)
	foreign := uint64(0x1234)

	w.target.RegisterAs("old-port", stale)
	w.target.RegisterAs("someone", foreign)
	mustPass(t, w)

	keys := w.target.Keys()
	if slices.Contains(keys, stale) || !slices.Contains(keys, foreign) || !slices.Contains(keys, reservation.Key(peer, 1)) {
		t.Fatalf("want the stale key gone, the foreign and current ones kept; keys %x", keys)
	}
}

func TestALostRegistrationGetsANewEpoch(t *testing.T) {
	t.Parallel()

	w := enabled(t)
	w.target.Relogin(peer) // node-b on a new port; its key is still listed

	// node-b's satellite finds itself unregistered and says so.
	e := w.entry(t, peer)
	next := e
	next.State, next.Reason = crdv1alpha1.SharedSpaceNodeUnregistered, ReasonRegistrationLost

	_, err := w.coord.transition(t.Context(), peer, e, next)
	if err != nil {
		t.Fatal(err)
	}

	mustPass(t, w)

	got := w.entry(t, peer)
	if got.State != crdv1alpha1.SharedSpaceNodeUnregistered || got.KeyEpoch != 2 ||
		slices.Contains(w.target.Keys(), reservation.Key(peer, 1)) {
		t.Fatalf("want epoch 2 granted and the stale key preempted; entry %+v keys %x", got, w.target.Keys())
	}

	w.registerPeer(t)

	if !w.target.CanWrite(peer) {
		t.Fatal("node-b must write again once it registered the new key")
	}
}

func TestALostRegistrationWhoseKeyIsGoneGetsANewEpoch(t *testing.T) {
	t.Parallel()

	w := newPRWorld(t, nil)
	mustPass(t, w)

	// node-b registered, then lost its key, and said so before the
	// coordinator noticed.
	e := w.entry(t, peer)
	next := e
	next.Reason = ReasonRegistrationLost

	_, err := w.coord.transition(t.Context(), peer, e, next)
	if err != nil {
		t.Fatal(err)
	}

	mustPass(t, w)

	if got := w.entry(t, peer); got.KeyEpoch != 2 || got.Reason != "" {
		t.Fatalf("want the next epoch granted, got %+v", got)
	}
}

func TestAFencedNodeIsAdmittedAgainOnlyWhenBackAndClean(t *testing.T) {
	t.Parallel()

	vol := volume("pvc-1", func(v *crdv1alpha1.SharedVolume) {
		v.Spec.Attach = crdv1alpha1.SharedVolumeAttach{Epoch: 2, Fenced: []crdv1alpha1.SharedVolumeFence{{Node: peer, Epoch: 2}}}
	})
	w := enabled(t, vol)

	err := w.cli.Create(t.Context(), taintedNode(peer))
	if err != nil {
		t.Fatal(err)
	}

	mustPass(t, w)

	// Back, but the taint is still there and a volume still names it.
	mustPass(t, w)

	if w.entry(t, peer).State != crdv1alpha1.SharedSpaceNodeFenced {
		t.Fatal("not admitted while tainted and named in a volume")
	}

	err = w.cli.Delete(t.Context(), taintedNode(peer))
	if err != nil {
		t.Fatal(err)
	}

	mustPass(t, w)

	if w.entry(t, peer).State != crdv1alpha1.SharedSpaceNodeFenced {
		t.Fatal("not admitted while a volume still names it in fenced")
	}

	fresh := getVolume(t, w.cli, "pvc-1")
	fresh.Spec.Attach = crdv1alpha1.SharedVolumeAttach{Epoch: 3}

	err = w.cli.Update(t.Context(), &fresh)
	if err != nil {
		t.Fatal(err)
	}

	mustPass(t, w)

	if e := w.entry(t, peer); e.State != crdv1alpha1.SharedSpaceNodeUnregistered || e.KeyEpoch != 2 || e.Preempted {
		t.Fatalf("want admitted under epoch 2, got %+v", e)
	}
}

func TestTheReservationIsTakenAgainAfterATargetRestart(t *testing.T) {
	t.Parallel()

	w := enabled(t)
	w.target.Restart()

	mustPass(t, w) // node-b's key is gone: it gets a new epoch; the reservation waits for nothing mapped
	mustPass(t, w)

	if !w.target.Reserved() || w.entry(t, self).State != crdv1alpha1.SharedSpaceNodeRegistered {
		t.Fatal("the coordinator must register again and take the reservation again")
	}

	if e := w.entry(t, peer); e.State != crdv1alpha1.SharedSpaceNodeUnregistered || e.KeyEpoch != 2 {
		t.Fatalf("node-b must be asked to register under a new epoch, got %+v", e)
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

	if len(w.target.Keys()) != 0 || w.target.Reserved() ||
		getSpace(t, w.cli).Status.Reservations.State != crdv1alpha1.SharedSpaceReservationsStateDisabled {
		t.Fatal("Disabled must clear every key and the reservation")
	}
}

func TestTheNextCoordinatorFencesThePreviousOne(t *testing.T) {
	t.Parallel()

	w := enabled(t)

	space := getSpace(t, w.cli)
	space.Status.Coordinator = crdv1alpha1.SharedSpaceCoordinator{Node: peer}

	err := w.cli.Status().Update(t.Context(), &space)
	if err != nil {
		t.Fatal(err)
	}

	err = w.coord.fencePrevious(t.Context(), peer, []string{"/dev/sdb"})
	if err != nil {
		t.Fatal(err)
	}

	if w.entry(t, peer).State == crdv1alpha1.SharedSpaceNodeFenced {
		t.Fatal("no fence without evidence")
	}

	err = w.cli.Create(t.Context(), taintedNode(peer))
	if err != nil {
		t.Fatal(err)
	}

	err = w.coord.fencePrevious(t.Context(), peer, []string{"/dev/sdb"})
	if err != nil {
		t.Fatal(err)
	}

	if e := w.entry(t, peer); !e.Preempted || w.target.CanWrite(peer) {
		t.Fatalf("the previous coordinator must be preempted before the claim, got %+v", e)
	}
}

func TestAFencedCoordinatorStops(t *testing.T) {
	t.Parallel()

	w := enabled(t)

	e := w.entry(t, self)
	next := e
	next.State = crdv1alpha1.SharedSpaceNodeFenced

	_, err := w.coord.transition(t.Context(), self, e, next)
	if err != nil {
		t.Fatal(err)
	}

	if !errors.Is(w.pass(t), ErrFencedSelf) {
		t.Fatal("a fenced coordinator must stop")
	}
}
