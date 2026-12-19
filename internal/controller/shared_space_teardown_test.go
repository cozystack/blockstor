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
	"strings"
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/events"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	controllerpkg "github.com/cozystack/blockstor/internal/controller"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/sharedlun/coordinator"
	"github.com/cozystack/blockstor/pkg/sharedlun/vg"
	storek8s "github.com/cozystack/blockstor/pkg/store/k8s"
)

const teardownNamespace = "blockstor"

// teardownWorld is space san-a whose members are n1 and n2, with the
// node property of D26 on both and its coordinator Lease; extra adds
// pools, volumes or anything else.
type teardownWorld struct {
	cli      client.Client
	r        *controllerpkg.FenceReconciler
	recorder *events.FakeRecorder
	now      time.Time
}

func newTeardownWorld(t *testing.T, n2Status string, extra ...client.Object) *teardownWorld {
	t.Helper()

	scheme := newScheme(t)
	if err := coordinationv1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}

	prop := map[string]string{apiv1.SharedSpaceNodeProp("san-a"): "true"}
	n2 := propNode("n2", map[string]string{apiv1.SharedSpaceNodeProp("san-a"): "true"})
	n2.Status.ConnectionStatus = n2Status

	objs := append([]client.Object{
		&blockstoriov1alpha1.SharedSpace{
			ObjectMeta: metav1.ObjectMeta{Name: "san-a"},
			Spec: blockstoriov1alpha1.SharedSpaceSpec{
				VGName: "san_a", Members: []blockstoriov1alpha1.SharedSpaceMember{{Node: "n1", KeyEpoch: 1}, {Node: "n2", KeyEpoch: 1}},
			},
		},
		propNode("n1", prop), n2,
		&coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Name: coordinator.LeaseName("san-a"), Namespace: teardownNamespace}},
	}, extra...)

	cli := fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(&blockstoriov1alpha1.SharedVolume{}, &blockstoriov1alpha1.SharedSpace{}).
		WithObjects(objs...).Build()

	w := &teardownWorld{cli: cli, recorder: events.NewFakeRecorder(16), now: time.Now()}
	w.r = &controllerpkg.FenceReconciler{
		Client: cli, Store: storek8s.New(cli), Namespace: teardownNamespace, Recorder: w.recorder,
		Now: func() time.Time { return w.now },
	}

	return w
}

func (w *teardownWorld) space(t *testing.T) (blockstoriov1alpha1.SharedSpace, bool) {
	t.Helper()

	var space blockstoriov1alpha1.SharedSpace

	err := w.cli.Get(t.Context(), client.ObjectKey{Name: "san-a"}, &space)
	if apierrors.IsNotFound(err) {
		return space, false
	}

	if err != nil {
		t.Fatal(err)
	}

	return space, true
}

// report plays node's satellite reporting its part of the teardown done.
func (w *teardownWorld) report(t *testing.T, node, left string) {
	t.Helper()

	space, _ := w.space(t)
	space.Status.Teardown.Nodes = append(space.Status.Teardown.Nodes,
		blockstoriov1alpha1.SharedSpaceTeardownNode{Node: node, Done: true, LeftBehind: left})

	err := w.cli.Status().Update(t.Context(), &space)
	if err != nil {
		t.Fatal(err)
	}
}

func (w *teardownWorld) leaseGone(t *testing.T) bool {
	t.Helper()

	var lease coordinationv1.Lease

	err := w.cli.Get(t.Context(), client.ObjectKey{Name: coordinator.LeaseName("san-a"), Namespace: teardownNamespace}, &lease)

	return apierrors.IsNotFound(err)
}

func (w *teardownWorld) events() string {
	var out []string

	for {
		select {
		case e := <-w.recorder.Events:
			out = append(out, e)
		default:
			return strings.Join(out, "\n")
		}
	}
}

func teardownPool(node string) *blockstoriov1alpha1.StoragePool {
	return &blockstoriov1alpha1.StoragePool{
		ObjectMeta: metav1.ObjectMeta{Name: "san." + node},
		Spec: blockstoriov1alpha1.StoragePoolSpec{
			NodeName: node, PoolName: "san", ProviderKind: apiv1.StoragePoolKindSharedLVM, SharedSpaceID: "san-a",
		},
	}
}

// D61, as LINSTOR's `sp d` of a shared space's last pool: a space whose
// last pool is gone is deleted, its members remove their state, and once
// they reported it the Lease and the node properties go and the object
// with them.
func TestTheLastPoolEndsTheSpace(t *testing.T) {
	t.Parallel()

	w := newTeardownWorld(t, blockstoriov1alpha1.NodeConnectionStatusOnline)

	reconcileSpace(t, w.r)

	space, ok := w.space(t)
	if !ok || space.DeletionTimestamp.IsZero() || !slicesContains(space.Finalizers, blockstoriov1alpha1.SharedSpaceFinalizer) {
		t.Fatalf("want the space deleted and held by its finalizer, got %+v", space.ObjectMeta)
	}

	reconcileSpace(t, w.r)

	space, _ = w.space(t)
	if space.Status.Teardown.Since == nil {
		t.Fatal("the teardown must start once nothing names the space")
	}

	reconcileSpace(t, w.r)

	if _, ok = w.space(t); !ok || w.leaseGone(t) {
		t.Fatal("nothing is removed before the members reported")
	}

	w.report(t, "n1", "")
	w.report(t, "n2", "")
	reconcileSpace(t, w.r)

	if _, ok = w.space(t); ok || !w.leaseGone(t) {
		t.Fatalf("want the space and its Lease gone, space there %v", ok)
	}

	for _, node := range []string{"n1", "n2"} {
		if _, has := nodeProps(t, w.cli, node)[apiv1.SharedSpaceNodeProp("san-a")]; has {
			t.Fatalf("the property of the space is left on %s", node)
		}
	}

	if got := w.events(); !strings.Contains(got, "Removed") || strings.Contains(got, "TeardownLeftBehind") {
		t.Fatalf("events %q", got)
	}
}

// D61 with `sp lost` (docs/storage-pool-lost.md 4.2): a lost space goes
// only once no node reports devices of it, since the refusal of a new
// space with its volume group name reads them from its object; an entry
// of a node that no longer exists holds nothing.
func TestALostSpaceWaitsForItsLeftovers(t *testing.T) {
	t.Parallel()

	w := newTeardownWorld(t, blockstoriov1alpha1.NodeConnectionStatusOnline)

	space, _ := w.space(t)
	space.Spec.Lost = &blockstoriov1alpha1.StorageLost{At: metav1.Now(), Pool: "n1/san"}

	if err := w.cli.Update(t.Context(), &space); err != nil {
		t.Fatal(err)
	}

	space, _ = w.space(t)
	space.Status.LostLeftovers = []blockstoriov1alpha1.SharedSpaceLeftover{
		{Node: "n1", Devices: []string{"LVM-vguuidlvuuid"}}, {Node: "gone", VDUSE: []string{"bsq-pvc-1_00000"}},
	}

	if err := w.cli.Status().Update(t.Context(), &space); err != nil {
		t.Fatal(err)
	}

	reconcileSpace(t, w.r)
	reconcileSpace(t, w.r)
	w.report(t, "n1", "")
	w.report(t, "n2", "")
	reconcileSpace(t, w.r)

	space, ok := w.space(t)
	if !ok {
		t.Fatal("a lost space must stay while a node reports devices of it")
	}

	cond := meta.FindStatusCondition(space.Status.Conditions, blockstoriov1alpha1.SharedSpaceConditionTeardown)
	if cond == nil || !strings.Contains(cond.Message, "n1") || strings.Contains(cond.Message, "gone") {
		t.Fatalf("want the condition to name n1 only, got %+v", cond)
	}

	space.Status.LostLeftovers = space.Status.LostLeftovers[1:]

	if err := w.cli.Status().Update(t.Context(), &space); err != nil {
		t.Fatal(err)
	}

	reconcileSpace(t, w.r)

	if _, ok = w.space(t); ok || !w.leaseGone(t) {
		t.Fatalf("want the lost space gone once no node has devices of it, space there %v", ok)
	}
}

// D61: a space that a pool or a volume still names is not removed; a
// deletion made by hand (kubectl delete) is held, and nothing is torn
// down until nothing names it.
func TestARemovalWaitsWhileReferenced(t *testing.T) {
	t.Parallel()

	volume := sharedVolumeNaming("n1")
	volume.Spec.Attach = blockstoriov1alpha1.SharedVolumeAttach{}

	// A qcow2 pool and a qcow2 volume name the space as raw ones do.
	qcow2Pool := teardownPool("n1")
	qcow2Pool.Spec.ProviderKind = apiv1.StoragePoolKindSharedLVMQcow2
	qcow2Volume := volume.DeepCopy()
	qcow2Volume.Spec.Format = blockstoriov1alpha1.SharedVolumeFormatQcow2

	for name, ref := range map[string]client.Object{
		"pool": teardownPool("n1"), "volume": volume, "qcow2 pool": qcow2Pool, "qcow2 volume": qcow2Volume,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			w := newTeardownWorld(t, blockstoriov1alpha1.NodeConnectionStatusOnline, ref)

			reconcileSpace(t, w.r)

			space, _ := w.space(t)
			if !space.DeletionTimestamp.IsZero() {
				t.Fatal("a space still named must not be removed")
			}

			// kubectl delete: held by the finalizer.
			err := w.cli.Delete(t.Context(), &space)
			if err != nil {
				t.Fatal(err)
			}

			for range 3 {
				reconcileSpace(t, w.r)
			}

			space, ok := w.space(t)
			if !ok || space.Status.Teardown.Since != nil || w.leaseGone(t) {
				t.Fatalf("want the deletion held and nothing torn down, got %+v", space.Status.Teardown)
			}

			cond := meta.FindStatusCondition(space.Status.Conditions, blockstoriov1alpha1.SharedSpaceConditionTeardown)
			if cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != "Referenced" {
				t.Fatalf("want Teardown False Referenced, got %+v", cond)
			}

			err = w.cli.Delete(t.Context(), ref)
			if err != nil {
				t.Fatal(err)
			}

			reconcileSpace(t, w.r)

			if space, _ = w.space(t); space.Status.Teardown.Since == nil {
				t.Fatal("the teardown must start once the reference is gone")
			}
		})
	}
}

// D61: a member that does not report is waited for up to TeardownWait;
// then the space goes, and what it keeps is reported left behind. A
// member whose blockstor Node is gone is not waited for.
func TestARemovalWaitsForAnOfflineMemberUpToTheBound(t *testing.T) {
	t.Parallel()

	w := newTeardownWorld(t, blockstoriov1alpha1.NodeConnectionStatusOffline)

	reconcileSpace(t, w.r)
	reconcileSpace(t, w.r)
	w.report(t, "n1", "keys 0xb5 of this node are held by nexuses it no longer uses")

	w.now = w.now.Add(TeardownWaitForTest() / 2)
	reconcileSpace(t, w.r)

	space, ok := w.space(t)
	if !ok {
		t.Fatal("the space must wait for its offline member within the bound")
	}

	cond := meta.FindStatusCondition(space.Status.Conditions, blockstoriov1alpha1.SharedSpaceConditionTeardown)
	if cond == nil || !strings.Contains(cond.Message, "n2 (its node is offline)") {
		t.Fatalf("want the condition to name the offline member, got %+v", cond)
	}

	w.now = w.now.Add(TeardownWaitForTest())
	reconcileSpace(t, w.r)

	if _, ok = w.space(t); ok || !w.leaseGone(t) {
		t.Fatal("past the bound the space must go")
	}

	got := w.events()
	if !strings.Contains(got, "TeardownLeftBehind") || !strings.Contains(got, "n2 (its node is offline)") ||
		!strings.Contains(got, "n1: keys 0xb5") {
		t.Fatalf("want both members' leftovers in the event, got %q", got)
	}

	// A member whose blockstor Node is gone has nothing to report.
	w = newTeardownWorld(t, blockstoriov1alpha1.NodeConnectionStatusOffline)

	n2 := &blockstoriov1alpha1.Node{ObjectMeta: metav1.ObjectMeta{Name: "n2"}}
	if err := w.cli.Delete(t.Context(), n2); err != nil {
		t.Fatal(err)
	}

	reconcileSpace(t, w.r)
	reconcileSpace(t, w.r)
	w.report(t, "n1", "")
	reconcileSpace(t, w.r)

	if _, ok = w.space(t); ok {
		t.Fatal("a member whose Node is gone must not hold the removal")
	}
}

// D55, D61: a space the door has just created for adoption has no member
// yet and is not taken for one whose last pool is gone.
func TestANewSpaceIsNotRemoved(t *testing.T) {
	t.Parallel()

	w := newTeardownWorld(t, blockstoriov1alpha1.NodeConnectionStatusOnline)

	space, _ := w.space(t)
	space.Spec.Members = nil

	err := w.cli.Update(t.Context(), &space)
	if err != nil {
		t.Fatal(err)
	}

	reconcileSpace(t, w.r)

	space, ok := w.space(t)
	if !ok || !space.DeletionTimestamp.IsZero() || !slicesContains(space.Finalizers, blockstoriov1alpha1.SharedSpaceFinalizer) {
		t.Fatalf("want the new space kept with its finalizer, got %+v", space.ObjectMeta)
	}
}

func slicesContains(list []string, s string) bool {
	for _, v := range list {
		if v == s {
			return true
		}
	}

	return false
}

// TeardownWaitForTest is the bound of D61.
func TeardownWaitForTest() time.Duration { return controllerpkg.TeardownWait }

// D61, stand run 3 (lio-c): members that are online but find no device of
// the space's PV are reported as a LUN that no longer exists, not as
// members whose keys stay until they come back.
func TestARemovalOfAGoneLUNSaysNothingIsLeftOnADevice(t *testing.T) {
	t.Parallel()

	w := newTeardownWorld(t, blockstoriov1alpha1.NodeConnectionStatusOnline)

	reconcileSpace(t, w.r)
	reconcileSpace(t, w.r)

	space, _ := w.space(t)
	for _, n := range []string{"n1", "n2"} {
		space.Status.Teardown.Nodes = append(space.Status.Teardown.Nodes, blockstoriov1alpha1.SharedSpaceTeardownNode{
			Node: n, Reason: "resolve the PV of san-a: PV abc: " + vg.ErrDeviceNotFound.Error(),
		})
	}

	if err := w.cli.Status().Update(t.Context(), &space); err != nil {
		t.Fatal(err)
	}

	w.now = w.now.Add(2 * TeardownWaitForTest())
	reconcileSpace(t, w.r)

	if _, ok := w.space(t); ok {
		t.Fatal("past the bound the space must go")
	}

	got := w.events()
	if !strings.Contains(got, "TeardownLeftBehind") || !strings.Contains(got, "no longer exists") ||
		strings.Contains(got, "come back") || strings.Contains(got, "until the node returns") {
		t.Fatalf("want a gone LUN reported as such, got %q", got)
	}
}
