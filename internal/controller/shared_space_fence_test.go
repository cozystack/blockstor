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

package controller_test

import (
	"maps"
	"strings"
	"testing"

	"github.com/go-logr/logr/funcr"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	controllerpkg "github.com/cozystack/blockstor/internal/controller"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/sharedlun/coordinator"
	sharedmember "github.com/cozystack/blockstor/pkg/sharedlun/member"
	"github.com/cozystack/blockstor/pkg/sharedlun/reservation"
	storek8s "github.com/cozystack/blockstor/pkg/store/k8s"
)

// fenceCase is one run of the fence reconciler over space san-a, whose
// pool sits on n1 (sharedFixture).
type fenceCase struct {
	state     blockstoriov1alpha1.SharedSpaceReservationsState
	members   []blockstoriov1alpha1.SharedSpaceMember
	observed  []blockstoriov1alpha1.SharedSpaceNodeReservation
	tainted   bool
	nodeGone  bool
	k8sGone   bool
	offline   bool
	volume    *blockstoriov1alpha1.SharedVolume
	coordNode string
	// enforced is spec.reservationsEnforced on top of what state implies;
	// disabled sets spec.reservations Disabled.
	enforced bool
	disabled bool
	// logs, when set, collects the reconciler's log.
	logs *strings.Builder
	// floor is the epoch the key scan found for n1, when set.
	floor int64
}

func (tc *fenceCase) run(t *testing.T) (client.Client, *blockstoriov1alpha1.SharedSpace) {
	t.Helper()

	space := &blockstoriov1alpha1.SharedSpace{
		ObjectMeta: metav1.ObjectMeta{Name: "san-a"},
		Spec: blockstoriov1alpha1.SharedSpaceSpec{
			VGName: "san_a", Members: tc.members,
			ReservationsEnforced: tc.enforced || tc.state == blockstoriov1alpha1.SharedSpaceReservationsEnabled,
		},
		Status: blockstoriov1alpha1.SharedSpaceStatus{
			Coordinator:  blockstoriov1alpha1.SharedSpaceCoordinator{Node: tc.coordNode},
			Reservations: blockstoriov1alpha1.SharedSpaceReservations{State: tc.state, Nodes: tc.observed},
		},
	}

	if tc.floor != 0 {
		space.Status.Reservations.KeyScan = blockstoriov1alpha1.SharedSpaceKeyScan{
			Done: true, MaxEpochByPrefix: map[string]int64{reservation.FormatPrefix("n1"): tc.floor},
		}
	}

	if tc.disabled {
		space.Spec.Reservations = blockstoriov1alpha1.SharedSpaceReservationsDisabled
	}

	objs := []client.Object{space}

	if !tc.k8sGone {
		kn := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "n1"}}
		if tc.tainted {
			kn.Spec.Taints = []corev1.Taint{{Key: controllerpkg.OutOfServiceTaint, Effect: corev1.TaintEffectNoExecute}}
		}

		objs = append(objs, kn)
	}

	if !tc.nodeGone {
		status := blockstoriov1alpha1.NodeConnectionStatusOnline
		if tc.offline {
			status = blockstoriov1alpha1.NodeConnectionStatusOffline
		}

		objs = append(objs, &blockstoriov1alpha1.Node{
			ObjectMeta: metav1.ObjectMeta{Name: "n1"},
			Status:     blockstoriov1alpha1.NodeStatus{ConnectionStatus: status},
		})
	}

	if tc.volume != nil {
		objs = append(objs, tc.volume)
	}

	cli := sharedFixture(t, objs...)
	r := &controllerpkg.FenceReconciler{Client: cli, Store: storek8s.New(cli)}

	ctx := t.Context()
	if tc.logs != nil {
		ctx = log.IntoContext(ctx, funcr.New(func(prefix, args string) {
			tc.logs.WriteString(prefix + " " + args + "\n")
		}, funcr.Options{}))
	}

	_, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKey{Name: "san-a"}})
	if err != nil {
		t.Fatal(err)
	}

	err = cli.Get(t.Context(), client.ObjectKey{Name: "san-a"}, space)
	if err != nil {
		t.Fatal(err)
	}

	return cli, space
}

func member(epoch int64, fenced bool) []blockstoriov1alpha1.SharedSpaceMember {
	m := blockstoriov1alpha1.SharedSpaceMember{Node: "n1", KeyEpoch: epoch, Fenced: fenced}
	if fenced {
		m.Evidence = "an earlier statement"
	}

	return []blockstoriov1alpha1.SharedSpaceMember{m}
}

func seen(state blockstoriov1alpha1.SharedSpaceNodeReservationState, epoch int64, preempted bool,
	reason string,
) []blockstoriov1alpha1.SharedSpaceNodeReservation {
	return []blockstoriov1alpha1.SharedSpaceNodeReservation{{Node: "n1", State: state, KeyEpoch: epoch, Preempted: preempted, Reason: reason}}
}

// checkFailing is n1 registered at epoch 1 with its checks failing.
func checkFailing(stuck bool) []blockstoriov1alpha1.SharedSpaceNodeReservation {
	out := seen(blockstoriov1alpha1.SharedSpaceNodeRegistered, 1, false, "")
	out[0].CheckFailing, out[0].CheckStuck = "path failed", stuck

	return out
}

// D51: the controller alone keeps the fence decision. It creates a member
// for every node with a pool, fences on evidence only where reservations
// run or are being enabled, raises the epoch after a lost registration,
// and admits a fenced node again only when it is back and clean.
func TestFenceDecision(t *testing.T) {
	t.Parallel()

	enabled, enabling := blockstoriov1alpha1.SharedSpaceReservationsEnabled, blockstoriov1alpha1.SharedSpaceReservationsEnabling
	registered := seen(blockstoriov1alpha1.SharedSpaceNodeRegistered, 1, false, "")
	verified := seen(blockstoriov1alpha1.SharedSpaceNodeFenced, 1, true, "")
	named := sharedVolumeNaming("n1")

	for name, tc := range map[string]struct {
		fenceCase

		wantEpoch  int64
		wantFenced bool
	}{
		"a pool makes a member":                  {fenceCase: fenceCase{state: enabled}, wantEpoch: 1},
		"taint fences where reservations run":    {fenceCase: fenceCase{state: enabled, members: member(1, false), tainted: true}, wantEpoch: 1, wantFenced: true},
		"taint fences while enabling":            {fenceCase: fenceCase{state: enabling, members: member(1, false), tainted: true}, wantEpoch: 1, wantFenced: true},
		"no fence decision without reservations": {fenceCase: fenceCase{state: blockstoriov1alpha1.SharedSpaceReservationsUnsupported, members: member(1, false), tainted: true}, wantEpoch: 1},
		"blockstor Node gone fences":             {fenceCase: fenceCase{state: enabled, members: member(1, false), nodeGone: true}, wantEpoch: 1, wantFenced: true},
		"Kubernetes Node gone is no evidence":    {fenceCase: fenceCase{state: enabled, members: member(1, false), k8sGone: true}, wantEpoch: 1},
		"registration lost: next epoch": {fenceCase: fenceCase{
			state: enabled, members: member(1, false),
			observed: seen(blockstoriov1alpha1.SharedSpaceNodeUnregistered, 1, false, reservation.ReasonRegistrationLost),
		}, wantEpoch: 2},
		"registered: nothing changes": {fenceCase: fenceCase{state: enabled, members: member(1, false), observed: registered}, wantEpoch: 1},
		"key rotation asked: next epoch": {fenceCase: fenceCase{
			state: enabled, members: member(1, false),
			observed: seen(blockstoriov1alpha1.SharedSpaceNodeRegistered, 1, false, reservation.ReasonKeyRotation),
		}, wantEpoch: 2},
		"key rotation asked at an older epoch": {fenceCase: fenceCase{
			state: enabled, members: member(2, false),
			observed: seen(blockstoriov1alpha1.SharedSpaceNodeRegistered, 1, false, reservation.ReasonKeyRotation),
		}, wantEpoch: 2},
		"back and clean: admitted":                  {fenceCase: fenceCase{state: enabled, members: member(1, true), observed: verified}, wantEpoch: 2},
		"back but not preempted":                    {fenceCase: fenceCase{state: enabled, members: member(1, true)}, wantEpoch: 1, wantFenced: true},
		"back, still tainted":                       {fenceCase: fenceCase{state: enabled, members: member(1, true), observed: verified, tainted: true}, wantEpoch: 1, wantFenced: true},
		"back, offline":                             {fenceCase: fenceCase{state: enabled, members: member(1, true), observed: verified, offline: true}, wantEpoch: 1, wantFenced: true},
		"back, named by a volume":                   {fenceCase: fenceCase{state: enabled, members: member(1, true), observed: verified, volume: named}, wantEpoch: 1, wantFenced: true},
		"a new member starts above the scanned key": {fenceCase: fenceCase{state: enabling, floor: 5}, wantEpoch: 6},
		"a member at the scanned key moves above":   {fenceCase: fenceCase{state: enabling, members: member(5, false), floor: 5}, wantEpoch: 6},
		"a member above the scanned key stays":      {fenceCase: fenceCase{state: enabling, members: member(7, false), floor: 5}, wantEpoch: 7},
		"no epoch above the last one":               {fenceCase: fenceCase{state: enabling, members: member(3, false), floor: reservation.MaxEpoch}, wantEpoch: 3},
		"a fenced member keeps its epoch":           {fenceCase: fenceCase{state: enabled, members: member(1, true), floor: 5}, wantEpoch: 1, wantFenced: true},
		"back, still the coordinator":               {fenceCase: fenceCase{state: enabled, members: member(1, true), observed: verified, coordNode: "n1"}, wantEpoch: 1, wantFenced: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			_, space := tc.run(t)
			if len(space.Spec.Members) != 1 {
				t.Fatalf("members %+v", space.Spec.Members)
			}

			got := space.Spec.Members[0]
			if got.Node != "n1" || got.KeyEpoch != tc.wantEpoch || got.Fenced != tc.wantFenced {
				t.Fatalf("member %+v, want epoch %d fenced %v", got, tc.wantEpoch, tc.wantFenced)
			}

			if got.Fenced && got.Evidence == "" {
				t.Fatalf("a fence without its evidence: %+v", got)
			}
		})
	}
}

// Every fence decision the controller writes is logged with the node,
// its key prefix and epoch, so an operator can reconstruct a fence
// (E12a retest).
func TestFenceDecisionsAreLogged(t *testing.T) {
	t.Parallel()

	enabled := blockstoriov1alpha1.SharedSpaceReservationsEnabled
	verified := seen(blockstoriov1alpha1.SharedSpaceNodeFenced, 1, true, "")

	for name, tc := range map[string]struct {
		fenceCase

		want string
	}{
		"fenced": {
			fenceCase: fenceCase{state: enabled, members: member(1, false), tainted: true},
			want:      `"msg"="shared space member fenced; the coordinator preempts its keys"`,
		},
		"preempt recorded": {
			fenceCase: fenceCase{state: enabled, members: member(1, true), observed: verified, tainted: true},
			want:      `"msg"="shared space member's preempt verified and recorded; its volumes are released"`,
		},
		"admitted again": {
			fenceCase: fenceCase{state: enabled, members: member(1, true), observed: verified},
			want:      `"msg"="fenced shared space member admitted again at a new epoch"`,
		},
		"registration lost": {fenceCase: fenceCase{
			state: enabled, members: member(1, false),
			observed: seen(blockstoriov1alpha1.SharedSpaceNodeUnregistered, 1, false, reservation.ReasonRegistrationLost),
		}, want: `"msg"="shared space member lost its registration; it registers again at a new epoch"`},
		"key rotation": {fenceCase: fenceCase{
			state: enabled, members: member(1, false),
			observed: seen(blockstoriov1alpha1.SharedSpaceNodeRegistered, 1, false, reservation.ReasonKeyRotation),
		}, want: `"msg"="shared space member's key is on dead nexuses; it moves its live paths to a new epoch"`},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			tc.logs = &strings.Builder{}
			tc.run(t)

			out := tc.logs.String()
			for _, want := range []string{
				tc.want, `"space"="san-a"`, `"node"="n1"`,
				`"keyPrefix"="` + reservation.FormatPrefix("n1") + `"`,
			} {
				if !strings.Contains(out, want) {
					t.Fatalf("log lacks %s:\n%s", want, out)
				}
			}
		})
	}
}

// M5 of review r2: the controller records Enabled and a verified preempt
// of the member's current epoch in spec, keeps both when the status is
// lost, and clears the enforcement only with reservations Disabled.
func TestTheVerdictIsDurable(t *testing.T) {
	t.Parallel()

	enabled := blockstoriov1alpha1.SharedSpaceReservationsEnabled
	verified := seen(blockstoriov1alpha1.SharedSpaceNodeFenced, 1, true, "")

	_, space := (&fenceCase{state: enabled, members: member(1, true), observed: verified, offline: true}).run(t)
	if !space.Spec.ReservationsEnforced || !space.Spec.Members[0].Preempted {
		t.Fatalf("want Enabled and the verified preempt in spec, got %+v", space.Spec)
	}

	_, space = (&fenceCase{state: enabled, members: member(2, true), observed: verified, offline: true}).run(t)
	if space.Spec.Members[0].Preempted {
		t.Fatal("a preempt verified at an older epoch must not be recorded")
	}

	lost := fenceCase{members: member(1, true), offline: true}
	lost.members[0].Preempted = true
	lost.enforced = true

	_, space = lost.run(t)
	if !space.Spec.ReservationsEnforced || !space.Spec.Members[0].Preempted {
		t.Fatalf("a lost status must keep the verdict, got %+v", space.Spec)
	}

	// Back and clean, the node is admitted again on the verdict in spec.
	lost.offline = false

	_, space = lost.run(t)
	if got := space.Spec.Members[0]; got.Fenced || got.Preempted || got.KeyEpoch != 2 {
		t.Fatalf("want the node admitted at epoch 2 on the recorded verdict, got %+v", got)
	}

	lost.disabled = true

	_, space = lost.run(t)
	if space.Spec.ReservationsEnforced {
		t.Fatal("reservations Disabled must clear the enforcement")
	}
}

// D45, B3 of the review: a fenced node's volumes are released only once
// the coordinator verified the preempt of its keys at the member's epoch.
func TestFenceReleasesOnlyAfterThePreempt(t *testing.T) {
	t.Parallel()

	enabled := blockstoriov1alpha1.SharedSpaceReservationsEnabled

	for name, tc := range map[string]struct {
		fenceCase

		released bool
	}{
		"verified":                    {fenceCase{state: enabled, members: member(1, true), observed: seen(blockstoriov1alpha1.SharedSpaceNodeFenced, 1, true, ""), offline: true}, true},
		"decided only":                {fenceCase{state: enabled, members: member(1, true), observed: seen(blockstoriov1alpha1.SharedSpaceNodeFenced, 1, false, ""), offline: true}, false},
		"verified for an older epoch": {fenceCase{state: enabled, members: member(2, true), observed: seen(blockstoriov1alpha1.SharedSpaceNodeFenced, 1, true, ""), offline: true}, false},
		"node lost, no coordinator":   {fenceCase{state: enabled, members: member(1, false), observed: seen(blockstoriov1alpha1.SharedSpaceNodeRegistered, 1, false, ""), nodeGone: true}, false},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			tc.volume = sharedVolumeNaming("n1")
			tc.coordNode = "n1"

			cli, space := tc.run(t)

			var vol blockstoriov1alpha1.SharedVolume

			err := cli.Get(t.Context(), client.ObjectKeyFromObject(tc.volume), &vol)
			if err != nil {
				t.Fatal(err)
			}

			if released := len(vol.Spec.Attach.Nodes) == 0; released != tc.released {
				t.Fatalf("attach %+v, want released %v", vol.Spec.Attach, tc.released)
			}

			if cleared := space.Status.Coordinator.Node == ""; cleared != tc.released {
				t.Fatalf("coordinator.node %q, want cleared %v", space.Status.Coordinator.Node, tc.released)
			}
		})
	}
}

// M7 of the review, D26, D50: the node property that linstor-csi turns
// into the node's topology reads false while the node cannot be given a
// volume of a space that fences with a reservation.
func TestFencePublishesTheTopologyKey(t *testing.T) {
	t.Parallel()

	enabled := blockstoriov1alpha1.SharedSpaceReservationsEnabled

	for name, tc := range map[string]struct {
		fenceCase

		want string
	}{
		"registered":         {fenceCase{state: enabled, members: member(1, false), observed: seen(blockstoriov1alpha1.SharedSpaceNodeRegistered, 1, false, "")}, "true"},
		"not registered yet": {fenceCase{state: enabled, members: member(1, false)}, "true"},
		"registration lost":  {fenceCase{state: enabled, members: member(1, false), observed: seen(blockstoriov1alpha1.SharedSpaceNodeUnregistered, 1, false, reservation.ReasonRegistrationLost)}, "true"},
		"key collision":      {fenceCase{state: enabled, members: member(1, false), observed: seen(blockstoriov1alpha1.SharedSpaceNodeUnregistered, 1, false, sharedmember.ReasonKeyCollision+"n2")}, "false"},
		"not supported":      {fenceCase{state: enabled, members: member(1, false), observed: seen(blockstoriov1alpha1.SharedSpaceNodeUnregistered, 1, false, sharedmember.ReasonNotSupported+"EOPNOTSUPP")}, "false"},
		"device-mapper":      {fenceCase{state: enabled, members: member(1, false), observed: seen(blockstoriov1alpha1.SharedSpaceNodeUnregistered, 1, false, reservation.ReasonDeviceMapper)}, "false"},
		"no persistence":     {fenceCase{state: enabled, members: member(1, false), observed: seen(blockstoriov1alpha1.SharedSpaceNodeUnregistered, 1, false, coordinator.ReasonNoPersistence+"refused")}, "false"},
		"fenced":             {fenceCase{state: enabled, members: member(1, true), observed: seen(blockstoriov1alpha1.SharedSpaceNodeFenced, 1, false, ""), tainted: true}, "false"},
		"no reservations":    {fenceCase{state: blockstoriov1alpha1.SharedSpaceReservationsUnsupported}, "true"},
		// m2 of review r5: checks failing for a while keep the node
		// offered; a long streak takes it out, still registered.
		"check failing":  {fenceCase{state: enabled, members: member(1, false), observed: checkFailing(false)}, "true"},
		"check stuck":    {fenceCase{state: enabled, members: member(1, false), observed: checkFailing(true)}, "false"},
		"still enabling": {fenceCase{state: blockstoriov1alpha1.SharedSpaceReservationsEnabling}, "true"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			cli, _ := tc.run(t)

			var node blockstoriov1alpha1.Node

			err := cli.Get(t.Context(), client.ObjectKey{Name: "n1"}, &node)
			if err != nil {
				t.Fatal(err)
			}

			if got := node.Spec.Props[apiv1.SharedSpaceNodeProp("san-a")]; got != tc.want {
				t.Fatalf("property %q, want %q", got, tc.want)
			}
		})
	}
}

// sharedVolumeNaming is a volume of san-a attached on node.
func sharedVolumeNaming(node string) *blockstoriov1alpha1.SharedVolume {
	return &blockstoriov1alpha1.SharedVolume{
		ObjectMeta: metav1.ObjectMeta{Name: "pvc-1-0"},
		Spec: blockstoriov1alpha1.SharedVolumeSpec{
			SharedSpaceID: "san-a", ResourceDefinition: "pvc-1", Format: "raw", VirtualSizeKib: 1024, PhysicalSizeKib: 1024,
			Attach: blockstoriov1alpha1.SharedVolumeAttach{Epoch: 1, Nodes: []string{node}},
		},
	}
}

// propNode is a blockstor Node with props.
func propNode(name string, props map[string]string) *blockstoriov1alpha1.Node {
	return &blockstoriov1alpha1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec:       blockstoriov1alpha1.NodeSpec{Props: props},
		Status:     blockstoriov1alpha1.NodeStatus{ConnectionStatus: blockstoriov1alpha1.NodeConnectionStatusOnline},
	}
}

func nodeProps(t *testing.T, cli client.Client, name string) map[string]string {
	t.Helper()

	var node blockstoriov1alpha1.Node

	err := cli.Get(t.Context(), client.ObjectKey{Name: name}, &node)
	if err != nil {
		t.Fatal(err)
	}

	return node.Spec.Props
}

func reconcileSpace(t *testing.T, r *controllerpkg.FenceReconciler) {
	t.Helper()

	_, err := r.Reconcile(t.Context(), reconcile.Request{NamespacedName: client.ObjectKey{Name: "san-a"}})
	if err != nil {
		t.Fatal(err)
	}
}

// D26, scenario S on the stand: the property of a space goes with the
// node's last pool of the space, under every namespace, also where the
// door that removed the pool did not take it, and when the space itself
// is gone; another space's property and a node with a pool keep theirs.
func TestTheTopologyKeyGoesWithTheLastPool(t *testing.T) {
	t.Parallel()

	stale := map[string]string{
		apiv1.SharedSpaceNodeProp("san-a"):             "true",
		"Aux/" + apiv1.SharedSpaceKeyDomain + "/san-a": "true",
		apiv1.SharedSpaceNodeProp("san-b"):             "true",
	}

	for name, gone := range map[string]bool{"space kept": false, "space gone": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			objs := []client.Object{propNode("n1", nil), propNode("n2", maps.Clone(stale)), propNode("n3", nil)}
			if !gone {
				objs = append(objs, &blockstoriov1alpha1.SharedSpace{ObjectMeta: metav1.ObjectMeta{Name: "san-a"}})
			}

			cli := sharedFixture(t, objs...)

			var before blockstoriov1alpha1.Node

			err := cli.Get(t.Context(), client.ObjectKey{Name: "n3"}, &before)
			if err != nil {
				t.Fatal(err)
			}

			reconcileSpace(t, &controllerpkg.FenceReconciler{Client: cli, Store: storek8s.New(cli)})

			var after blockstoriov1alpha1.Node

			err = cli.Get(t.Context(), client.ObjectKey{Name: "n3"}, &after)
			if err != nil || after.ResourceVersion != before.ResourceVersion {
				t.Fatalf("a node without the property was written: %v", err)
			}

			got := nodeProps(t, cli, "n2")
			if len(got) != 1 || got[apiv1.SharedSpaceNodeProp("san-b")] != "true" {
				t.Fatalf("n2 has no pool of san-a; props %v", got)
			}

			if !gone && nodeProps(t, cli, "n1")[apiv1.SharedSpaceNodeProp("san-a")] != "true" {
				t.Fatalf("n1 has a pool of san-a; props %v", nodeProps(t, cli, "n1"))
			}
		})
	}
}

// The cache may trail the delete of a pool, whose door removed the
// property already: the property is written only for a node whose pool a
// direct read still finds, and removed only from one whose pool a direct
// read no longer finds.
func TestTheTopologyKeyFollowsADirectRead(t *testing.T) {
	t.Parallel()

	// Its finalizer is there already: the two fakes stand in for one API
	// server, and a write to one would leave the other a version behind.
	space := &blockstoriov1alpha1.SharedSpace{ObjectMeta: metav1.ObjectMeta{
		Name: "san-a", Finalizers: []string{blockstoriov1alpha1.SharedSpaceFinalizer},
	}}
	pool := &blockstoriov1alpha1.StoragePool{
		ObjectMeta: metav1.ObjectMeta{Name: "san.n2"},
		Spec: blockstoriov1alpha1.StoragePoolSpec{
			NodeName: "n2", PoolName: "san", ProviderKind: apiv1.StoragePoolKindSharedLVMQcow2, SharedSpaceID: "san-a",
		},
	}

	// The cache still has n2's pool; the API server no longer has it.
	cached := sharedFixture(t, space, pool, propNode("n2", nil))
	direct := sharedFixture(t, space.DeepCopy(), propNode("n2", nil))
	reconcileSpace(t, &controllerpkg.FenceReconciler{Client: cached, Reader: direct, Store: storek8s.New(cached)})

	if _, ok := nodeProps(t, cached, "n2")[apiv1.SharedSpaceNodeProp("san-a")]; ok {
		t.Fatal("the property was written back for a pool the API server no longer has")
	}

	// The cache does not have n3's new pool yet; the API server has it.
	fresh := pool.DeepCopy()
	fresh.Name, fresh.Spec.NodeName = "san.n3", "n3"
	props := map[string]string{apiv1.SharedSpaceNodeProp("san-a"): "true"}
	cached = sharedFixture(t, space.DeepCopy(), propNode("n3", maps.Clone(props)))
	direct = sharedFixture(t, space.DeepCopy(), fresh, propNode("n3", nil))
	reconcileSpace(t, &controllerpkg.FenceReconciler{Client: cached, Reader: direct, Store: storek8s.New(cached)})

	if nodeProps(t, cached, "n3")[apiv1.SharedSpaceNodeProp("san-a")] != "true" {
		t.Fatal("the property was removed from a node whose pool the API server has")
	}
}
