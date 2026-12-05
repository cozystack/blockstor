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

package controllers

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/sharedlun/attacher"
	"github.com/cozystack/blockstor/pkg/storage"
)

const (
	lostNode     = "n1"
	lostRD       = "pvc-lost"
	lostDevice   = "san_a-pvc--lost_00000"
	lostDMList   = "dmsetup info -c --noheadings --separator   -o name,open,uuid"
	lostLVDMUUID = "LVM-vguuidlvuuid"
)

// lostSharedRig is a replica of pvc-lost on n1 in pool san of the lost
// space san-a, whose LV's device is open on the first look and closed on
// the second.
type lostSharedRig struct {
	cli client.Client
	fx  *storage.FakeExec
	rec *ResourceReconciler
	req ctrl.Request
}

func newLostSharedRig(t *testing.T, deleting bool) *lostSharedRig {
	t.Helper()

	now := metav1.Now()
	lost := &blockstoriov1alpha1.StorageLost{At: now, Requester: "CN=ops", Pool: lostNode + "/san"}
	res := &blockstoriov1alpha1.Resource{
		ObjectMeta: metav1.ObjectMeta{Name: lostRD + "." + lostNode, Finalizers: []string{SatelliteResourceFinalizer}},
		Spec:       blockstoriov1alpha1.ResourceSpec{NodeName: lostNode, ResourceDefinitionName: lostRD, StoragePool: "san"},
		// The last report before the space was lost: attached and open.
		Status: blockstoriov1alpha1.ResourceStatus{InUse: true, Shared: []blockstoriov1alpha1.ResourceSharedStatus{{
			VolumeNumber: 0, ObservedEpoch: 3, State: blockstoriov1alpha1.ResourceSharedStateActive,
			ImageOpenEpoch: ptr.To[int64](3), Holder: blockstoriov1alpha1.ResourceSharedHolderWriteLocked,
			Waiting: true, ForwardEndpoint: "10.0.0.1:7000",
		}}},
	}

	if deleting {
		res.DeletionTimestamp = &now
	}

	objs := []client.Object{
		makeStorageOnlyRD(lostRD), res,
		&blockstoriov1alpha1.StoragePool{
			ObjectMeta: metav1.ObjectMeta{Name: "san." + lostNode},
			Spec: blockstoriov1alpha1.StoragePoolSpec{
				NodeName: lostNode, PoolName: "san", ProviderKind: "SHARED_LVM", SharedSpaceID: "san-a", Lost: lost,
			},
		},
		&blockstoriov1alpha1.SharedSpace{
			ObjectMeta: metav1.ObjectMeta{Name: "san-a"},
			Spec:       blockstoriov1alpha1.SharedSpaceSpec{VGName: "san_a", Lost: lost},
			Status:     blockstoriov1alpha1.SharedSpaceStatus{VGUUID: "vg-uuid", PVUUIDs: []string{"pv-uuid"}},
		},
		&blockstoriov1alpha1.SharedVolume{
			ObjectMeta: metav1.ObjectMeta{Name: "pvc-lost-00000"},
			Spec:       blockstoriov1alpha1.SharedVolumeSpec{SharedSpaceID: "san-a", ResourceDefinition: lostRD},
			Status:     blockstoriov1alpha1.SharedVolumeStatus{LVUUID: "lv-uu-id"},
		},
	}

	cli := fake.NewClientBuilder().WithScheme(newToggleDiskTestScheme(t)).WithObjects(objs...).
		WithStatusSubresource(&blockstoriov1alpha1.Resource{}).
		WithInterceptorFuncs(interceptor.Funcs{SubResourcePatch: applyAsUpdate}).Build()

	fx := storage.NewFakeExec()
	fx.ExpectSequence(lostDMList,
		storage.FakeResponse{Stdout: []byte(lostDevice + " 1 " + lostLVDMUUID + "\nbs-other 0\n")},
		storage.FakeResponse{Stdout: []byte(lostDevice + " 0 " + lostLVDMUUID + "\n")})
	fx.ExpectSequence("dmsetup table "+lostDevice,
		storage.FakeResponse{Stdout: []byte("0 8192 linear 8:16 2048\n")},
		storage.FakeResponse{Stdout: []byte("0 8192 error\n")})
	fx.Responses["dmsetup info -c --noheadings --separator   -o suspended,open,uuid "+lostDevice] = storage.FakeResponse{
		Stdout: []byte("Active 0 " + lostLVDMUUID + "\n"),
	}

	return &lostSharedRig{
		cli: cli, fx: fx,
		rec: &ResourceReconciler{Client: cli, Config: Config{NodeName: lostNode, Exec: fx, APIReader: cli}},
		req: ctrl.Request{NamespacedName: types.NamespacedName{Name: res.Name}},
	}
}

// applyAsUpdate stores what an apply patch of the status asks, which the
// fake client does not take.
func applyAsUpdate(
	ctx context.Context, cli client.Client, sub string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption,
) error {
	if patch.Type() != types.ApplyPatchType {
		return cli.SubResource(sub).Patch(ctx, obj, patch, opts...) //nolint:wrapcheck // the fake client's own answer
	}

	applied, _ := obj.(*blockstoriov1alpha1.Resource)

	var live blockstoriov1alpha1.Resource
	if err := cli.Get(ctx, client.ObjectKeyFromObject(obj), &live); err != nil {
		return fmt.Errorf("get: %w", err)
	}

	live.Status.Conditions = applied.Status.Conditions

	if err := cli.Status().Update(ctx, &live); err != nil {
		return fmt.Errorf("update: %w", err)
	}

	return nil
}

// checkLostTeardown asserts the device was failed, then removed once
// closed, and that nothing but dmsetup ran.
func (r *lostSharedRig) checkLostTeardown(t *testing.T) {
	t.Helper()

	calls := r.fx.CommandLines()
	want := []string{
		lostDMList, "dmsetup table " + lostDevice, "dmsetup wipe_table " + lostDevice,
		lostDMList, "dmsetup table " + lostDevice,
	}

	if len(calls) < len(want) || !slices.Equal(calls[:len(want)], want) ||
		!slices.Contains(calls, "dmsetup remove --noudevsync "+lostDevice) {
		t.Fatalf("commands %v", calls)
	}

	for _, call := range calls {
		if !strings.HasPrefix(call, "dmsetup ") {
			t.Fatalf("a command other than dmsetup ran on a lost space: %v", calls)
		}
	}
}

// docs/storage-pool-lost.md 4.2: the deletion of a replica of a lost
// shared space takes the LV's device down by its dm UUID, with no LVM,
// and drops the finalizer only once the device is gone.
func TestTheDeletionOfAReplicaOfALostSpaceTearsItsDeviceDown(t *testing.T) {
	t.Parallel()

	r := newLostSharedRig(t, true)

	result, err := r.rec.Reconcile(t.Context(), r.req)
	if err != nil || result.RequeueAfter != attacher.Poll {
		t.Fatalf("first pass: %+v %v", result, err)
	}

	var got blockstoriov1alpha1.Resource
	if err := r.cli.Get(t.Context(), r.req.NamespacedName, &got); err != nil {
		t.Fatalf("the replica went while its device is open: %v", err)
	}

	_, err = r.rec.Reconcile(t.Context(), r.req)
	if err != nil {
		t.Fatal(err)
	}

	if err := r.cli.Get(t.Context(), r.req.NamespacedName, &got); err == nil &&
		slices.Contains(got.Finalizers, SatelliteResourceFinalizer) {
		t.Fatalf("the finalizer stayed once the device is gone: %+v", got.Finalizers)
	}

	r.checkLostTeardown(t)
}

// A live replica of a lost shared space is held as on a local pool, and
// its mappings are taken down too: looked at again while its device is
// open, not once it is gone. It is reported in use and attached while
// its device is open, and neither once nothing is left, so that a
// DeleteVolume that waits for no replica to be in use goes on.
func TestALiveReplicaOfALostSpaceIsTornDown(t *testing.T) {
	t.Parallel()

	r := newLostSharedRig(t, false)

	result, err := r.rec.Reconcile(t.Context(), r.req)
	if err != nil || result.RequeueAfter != attacher.Poll {
		t.Fatalf("first pass: %+v %v", result, err)
	}

	var open blockstoriov1alpha1.Resource
	if err := r.cli.Get(t.Context(), r.req.NamespacedName, &open); err != nil ||
		!open.Status.InUse || open.Status.Shared[0].State != blockstoriov1alpha1.ResourceSharedStateActive {
		t.Fatalf("reported released while its device is open: %+v %v", open.Status, err)
	}

	result, err = r.rec.Reconcile(t.Context(), r.req)
	if err != nil || result.RequeueAfter != 0 {
		t.Fatalf("second pass: %+v %v", result, err)
	}

	var got blockstoriov1alpha1.Resource
	if err := r.cli.Get(t.Context(), r.req.NamespacedName, &got); err != nil ||
		!slices.Contains(got.Finalizers, SatelliteResourceFinalizer) {
		t.Fatalf("a live replica lost its finalizer: %+v %v", got.Finalizers, err)
	}

	shared := got.Status.Shared
	if got.Status.InUse || len(shared) != 1 || shared[0].State != blockstoriov1alpha1.ResourceSharedStateInactive ||
		shared[0].ImageOpenEpoch != nil || shared[0].Holder != "" || shared[0].Waiting || shared[0].ForwardEndpoint != "" {
		t.Fatalf("not reported released once nothing is left: %+v", got.Status)
	}

	if !meta.IsStatusConditionTrue(got.Status.Conditions, blockstoriov1alpha1.ConditionStorageLost) {
		t.Fatalf("the StorageLost condition went: %+v", got.Status.Conditions)
	}

	r.checkLostTeardown(t)
}
