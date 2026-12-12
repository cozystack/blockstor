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
	"slices"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	controllerpkg "github.com/cozystack/blockstor/internal/controller"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/sharedlun/coordinator"
	storek8s "github.com/cozystack/blockstor/pkg/store/k8s"
)

func sharedFixture(t *testing.T, extra ...client.Object) client.Client {
	t.Helper()

	objs := make([]client.Object, 0, 4+len(extra))
	objs = append(objs,
		&blockstoriov1alpha1.ResourceDefinition{
			ObjectMeta: metav1.ObjectMeta{Name: "pvc-1", UID: "rd-uid"},
			Spec: blockstoriov1alpha1.ResourceDefinitionSpec{
				VolumeDefinitions: []blockstoriov1alpha1.ResourceDefinitionVolume{{VolumeNumber: 0, SizeKib: 1024}},
			},
		},
		&blockstoriov1alpha1.StoragePool{
			ObjectMeta: metav1.ObjectMeta{Name: "san.n1"},
			Spec: blockstoriov1alpha1.StoragePoolSpec{
				NodeName: "n1", PoolName: "san", ProviderKind: apiv1.StoragePoolKindSharedLVMQcow2, SharedSpaceID: "san-a",
			},
		},
		&blockstoriov1alpha1.StoragePool{
			ObjectMeta: metav1.ObjectMeta{Name: "thin.n1"},
			Spec:       blockstoriov1alpha1.StoragePoolSpec{NodeName: "n1", PoolName: "thin", ProviderKind: apiv1.StoragePoolKindLVMThin},
		},
	)

	// The space san-a, unless the test brings its own.
	if !slices.ContainsFunc(extra, func(o client.Object) bool { _, ok := o.(*blockstoriov1alpha1.SharedSpace); return ok }) {
		objs = append(objs, &blockstoriov1alpha1.SharedSpace{
			ObjectMeta: metav1.ObjectMeta{Name: "san-a"},
			Spec: blockstoriov1alpha1.SharedSpaceSpec{
				VGName: "san_a", Qcow2: blockstoriov1alpha1.SharedSpaceQcow2{
					ExtendBelowMiB: 2048, SuspendBelowMiB: 1024, MinExtendStepMiB: 2560, MaxExtendStepMiB: 2560,
					ExtendHorizonSeconds: 60, GrowthReservePercent: 0,
				},
			},
			Status: blockstoriov1alpha1.SharedSpaceStatus{ExtentSizeKib: 4096},
		})
	}

	return fake.NewClientBuilder().WithScheme(newScheme(t)).
		WithStatusSubresource(&blockstoriov1alpha1.SharedVolume{}, &blockstoriov1alpha1.SharedSpace{}).
		WithObjects(append(objs, extra...)...).Build()
}

func sharedReplica(name, pool string, deleting bool) *blockstoriov1alpha1.Resource {
	res := &blockstoriov1alpha1.Resource{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec:       blockstoriov1alpha1.ResourceSpec{ResourceDefinitionName: "pvc-1", NodeName: "n1", StoragePool: pool},
	}

	if deleting {
		now := metav1.NewTime(time.Now())
		res.DeletionTimestamp = &now
		res.Finalizers = []string{"test"}
	}

	return res
}

func reconcileReplica(t *testing.T, cli client.Client, name string) {
	t.Helper()

	r := &controllerpkg.SharedVolumeReconciler{Client: cli}

	_, err := r.ReconcileResource(t.Context(), reconcile.Request{NamespacedName: client.ObjectKey{Name: name}})
	if err != nil {
		t.Fatal(err)
	}
}

// 5.3: the first replica in a shared pool makes the definition's
// SharedVolume, qcow2 in a thin space, with the finalizer the coordinator's
// removal releases and the definition as owner; a replica in a local pool
// or one being deleted makes none.
func TestSharedVolumeFollowsTheFirstSharedReplica(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		res  *blockstoriov1alpha1.Resource
		want bool
	}{
		"shared pool": {sharedReplica("pvc-1.n1", "san", false), true},
		"local pool":  {sharedReplica("pvc-1.n1", "thin", false), false},
		"deleting":    {sharedReplica("pvc-1.n1", "san", true), false},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			cli := sharedFixture(t, tc.res)
			reconcileReplica(t, cli, "pvc-1.n1")

			var vol blockstoriov1alpha1.SharedVolume

			err := cli.Get(t.Context(), client.ObjectKey{Name: "pvc-1-00000"}, &vol)
			if tc.want != (err == nil) {
				t.Fatalf("get: %v", err)
			}

			if !tc.want {
				return
			}

			if vol.Spec.Format != blockstoriov1alpha1.SharedVolumeFormatQcow2 || vol.Spec.SharedSpaceID != "san-a" ||
				vol.Spec.VirtualSizeKib != 1024 || vol.Spec.ResourceDefinition != "pvc-1" ||
				!slices.Contains(vol.Finalizers, blockstoriov1alpha1.SharedVolumeFinalizer) ||
				len(vol.OwnerReferences) != 1 || vol.OwnerReferences[0].UID != "rd-uid" {
				t.Fatalf("shared volume %+v", vol)
			}

			// Q3: the cap is the fully allocated image plus suspendBelow,
			// 1 GiB, for leaked clusters; a volume below one step starts
			// there.
			if vol.Spec.MaxPhysicalSizeKib != 1052672 || vol.Spec.PhysicalSizeKib != 1052672 {
				t.Fatalf("sizes %+v", vol.Spec)
			}
		})
	}
}

// A resize of the definition reaches the SharedVolume; it never shrinks.
func TestSharedVolumeGrowsWithTheDefinition(t *testing.T) {
	t.Parallel()

	cli := sharedFixture(t, sharedReplica("pvc-1.n1", "san", false))
	reconcileReplica(t, cli, "pvc-1.n1")

	var rd blockstoriov1alpha1.ResourceDefinition
	_ = cli.Get(t.Context(), client.ObjectKey{Name: "pvc-1"}, &rd)
	rd.Spec.VolumeDefinitions[0].SizeKib = 4096

	err := cli.Update(t.Context(), &rd)
	if err != nil {
		t.Fatal(err)
	}

	reconcileReplica(t, cli, "pvc-1.n1")

	var vol blockstoriov1alpha1.SharedVolume
	_ = cli.Get(t.Context(), client.ObjectKey{Name: "pvc-1-00000"}, &vol)

	// A thin volume's LV grows with its writes: only the ceiling moves.
	if vol.Spec.VirtualSizeKib != 4096 || vol.Spec.PhysicalSizeKib != 1052672 || vol.Spec.MaxPhysicalSizeKib != 1056768 {
		t.Fatalf("spec %+v", vol.Spec)
	}
}

// S10, review r1 M11: a shared volume of another space or format, left by
// a restore, is not grown from a replica in this pool.
func TestSharedVolumeOfAnotherPoolIsNotGrown(t *testing.T) {
	t.Parallel()

	for name, spec := range map[string]blockstoriov1alpha1.SharedVolumeSpec{
		"another space":  {SharedSpaceID: "san-b", Format: blockstoriov1alpha1.SharedVolumeFormatQcow2},
		"another format": {SharedSpaceID: "san-a", Format: blockstoriov1alpha1.SharedVolumeFormatRaw},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			spec.ResourceDefinition, spec.VirtualSizeKib = "pvc-1", 512
			cli := sharedFixture(t, sharedReplica("pvc-1.n1", "san", false),
				&blockstoriov1alpha1.SharedVolume{ObjectMeta: metav1.ObjectMeta{Name: "pvc-1-00000"}, Spec: spec})
			reconcileReplica(t, cli, "pvc-1.n1")

			var vol blockstoriov1alpha1.SharedVolume
			if err := cli.Get(t.Context(), client.ObjectKey{Name: "pvc-1-00000"}, &vol); err != nil || vol.Spec.VirtualSizeKib != 512 {
				t.Fatalf("%+v, %v", vol.Spec, err)
			}
		})
	}
}

// 5.3: the finalizer stays until the coordinator reports the LV removed.
func TestSharedVolumeFinalizerWaitsForTheCoordinator(t *testing.T) {
	t.Parallel()

	for name, removed := range map[string]bool{"not removed": false, "removed": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			vol := &blockstoriov1alpha1.SharedVolume{
				ObjectMeta: metav1.ObjectMeta{Name: "pvc-1-00000", Finalizers: []string{blockstoriov1alpha1.SharedVolumeFinalizer}},
				Spec: blockstoriov1alpha1.SharedVolumeSpec{
					SharedSpaceID: "san-a", ResourceDefinition: "pvc-1", Format: blockstoriov1alpha1.SharedVolumeFormatRaw,
					VirtualSizeKib: 1024, PhysicalSizeKib: 1024,
				},
			}
			if removed {
				meta.SetStatusCondition(&vol.Status.Conditions, metav1.Condition{
					Type: coordinator.SharedVolumeConditionRemoved, Status: metav1.ConditionTrue, Reason: "Removed",
				})
			}

			cli := sharedFixture(t, vol)

			err := cli.Delete(t.Context(), vol)
			if err != nil {
				t.Fatal(err)
			}

			r := &controllerpkg.SharedVolumeReconciler{Client: cli}

			_, err = r.ReconcileSharedVolume(t.Context(), reconcile.Request{NamespacedName: client.ObjectKey{Name: vol.Name}})
			if err != nil {
				t.Fatal(err)
			}

			err = cli.Get(t.Context(), client.ObjectKey{Name: vol.Name}, vol)
			if gone := apierrors.IsNotFound(err); gone != removed {
				t.Fatalf("gone %v, removed %v (%v)", gone, removed, err)
			}
		})
	}
}

// 9.2 (owner's decision of 2026-12-03): the out-of-service taint is fence
// evidence on a space without reservations, trusted as given; on a space
// with them it is left to the coordinator, which preempts first.
func TestOutOfServiceTaintOverrulesWithoutReservations(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		enforced, tainted, cleared bool
	}{
		"no reservations, tainted":     {tainted: true, cleared: true},
		"no reservations, not tainted": {},
		"reservations, tainted":        {enforced: true, tainted: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "n1"}}
			if tc.tainted {
				node.Spec.Taints = []corev1.Taint{{Key: controllerpkg.OutOfServiceTaint, Effect: corev1.TaintEffectNoExecute}}
			}

			space := &blockstoriov1alpha1.SharedSpace{
				ObjectMeta: metav1.ObjectMeta{Name: "san-a"},
				Spec:       blockstoriov1alpha1.SharedSpaceSpec{VGName: "san_a"},
				Status: blockstoriov1alpha1.SharedSpaceStatus{
					Coordinator: blockstoriov1alpha1.SharedSpaceCoordinator{Node: "n1"},
				},
			}
			if tc.enforced {
				space.Spec.ReservationsEnforced = true
				space.Status.Reservations.State = blockstoriov1alpha1.SharedSpaceReservationsEnabled
			}

			cli := sharedFixture(t, node, space)
			r := &controllerpkg.OutOfServiceReconciler{Client: cli, Store: storek8s.New(cli)}

			_, err := r.Reconcile(t.Context(), reconcile.Request{NamespacedName: client.ObjectKey{Name: "n1"}})
			if err != nil {
				t.Fatal(err)
			}

			_ = cli.Get(t.Context(), client.ObjectKey{Name: "san-a"}, space)
			if cleared := space.Status.Coordinator.Node == ""; cleared != tc.cleared {
				t.Fatalf("coordinator.node %q, want cleared %v", space.Status.Coordinator.Node, tc.cleared)
			}
		})
	}
}

// docs/storage-pool-lost.md 4.2: a deleted volume of a lost space loses
// its finalizer without an lvremove once no node reports a mapping of
// it; a node that still does holds it, and is looked at again.
func TestSharedVolumeOfALostSpaceIsReleasedOnceUnmapped(t *testing.T) {
	t.Parallel()

	for name, state := range map[string]blockstoriov1alpha1.ResourceSharedState{
		"active":   blockstoriov1alpha1.ResourceSharedStateActive,
		"inactive": blockstoriov1alpha1.ResourceSharedStateInactive,
		"none":     "",
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			space := &blockstoriov1alpha1.SharedSpace{
				ObjectMeta: metav1.ObjectMeta{Name: "san-a"},
				Spec: blockstoriov1alpha1.SharedSpaceSpec{
					VGName: "san_a",
					Lost:   &blockstoriov1alpha1.StorageLost{At: metav1.Now(), Requester: "CN=ops", Pool: "n1/san"},
				},
			}
			vol := &blockstoriov1alpha1.SharedVolume{
				ObjectMeta: metav1.ObjectMeta{Name: "pvc-1-00000", Finalizers: []string{blockstoriov1alpha1.SharedVolumeFinalizer}},
				Spec: blockstoriov1alpha1.SharedVolumeSpec{
					SharedSpaceID: "san-a", ResourceDefinition: "pvc-1", Format: blockstoriov1alpha1.SharedVolumeFormatRaw,
					VirtualSizeKib: 1024, PhysicalSizeKib: 1024,
				},
			}
			replica := &blockstoriov1alpha1.Resource{
				ObjectMeta: metav1.ObjectMeta{Name: "pvc-1.n1"},
				Spec:       blockstoriov1alpha1.ResourceSpec{ResourceDefinitionName: "pvc-1", NodeName: "n1", StoragePool: "san"},
				Status: blockstoriov1alpha1.ResourceStatus{Shared: []blockstoriov1alpha1.ResourceSharedStatus{
					{VolumeNumber: 0, State: state},
				}},
			}
			// Another volume of the definition, mapped, holds nothing.
			replica.Status.Shared = append(replica.Status.Shared, blockstoriov1alpha1.ResourceSharedStatus{
				VolumeNumber: 1, State: blockstoriov1alpha1.ResourceSharedStateActive,
			})

			cli := sharedFixture(t, space, vol, replica)

			if err := cli.Delete(t.Context(), vol); err != nil {
				t.Fatal(err)
			}

			r := &controllerpkg.SharedVolumeReconciler{Client: cli}

			result, err := r.ReconcileSharedVolume(t.Context(), reconcile.Request{NamespacedName: client.ObjectKey{Name: vol.Name}})
			if err != nil {
				t.Fatal(err)
			}

			held := state == blockstoriov1alpha1.ResourceSharedStateActive
			err = cli.Get(t.Context(), client.ObjectKey{Name: vol.Name}, vol)

			if gone := apierrors.IsNotFound(err); gone == held || (result.RequeueAfter > 0) != held {
				t.Fatalf("gone %v, requeue %v, with a report %q (%v)", gone, result.RequeueAfter, state, err)
			}
		})
	}
}
