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
	"context"
	"testing"

	"github.com/go-logr/logr"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	controllerpkg "github.com/cozystack/blockstor/internal/controller"
	"github.com/cozystack/blockstor/pkg/finalizers"
	"github.com/cozystack/blockstor/pkg/sharedlun/attacher"
	"github.com/cozystack/blockstor/pkg/sharedlun/vg"
	storek8s "github.com/cozystack/blockstor/pkg/store/k8s"
)

const (
	releaseRD     = "pvc-1"
	releaseVolume = "pvc-1-00000"
	releaseNode   = "n1"
)

type releaseDevices struct{}

func (releaseDevices) Resolve(context.Context, []string) ([]string, error) {
	return []string{"/dev/sdb"}, nil
}

// releaseFixture is a raw volume attached on n1 at epoch 4, in a space
// whose reservation is held and where n1's key is registered, so n1 may
// still write until it confirms (D45); n1's replica carries the
// satellite's finalizer.
func releaseFixture(t *testing.T) client.Client {
	t.Helper()

	objs := []client.Object{
		&blockstoriov1alpha1.ResourceDefinition{
			ObjectMeta: metav1.ObjectMeta{Name: releaseRD},
			Spec: blockstoriov1alpha1.ResourceDefinitionSpec{
				VolumeDefinitions: []blockstoriov1alpha1.ResourceDefinitionVolume{{VolumeNumber: 0, SizeKib: 4096}},
			},
		},
		&blockstoriov1alpha1.StoragePool{
			ObjectMeta: metav1.ObjectMeta{Name: "san." + releaseNode},
			Spec: blockstoriov1alpha1.StoragePoolSpec{
				NodeName: releaseNode, PoolName: "san", ProviderKind: "SHARED_LVM", SharedSpaceID: "san-a",
			},
		},
		&blockstoriov1alpha1.SharedSpace{
			ObjectMeta: metav1.ObjectMeta{Name: "san-a"},
			Spec: blockstoriov1alpha1.SharedSpaceSpec{
				VGName: "san_a", ReservationsEnforced: true,
				Members: []blockstoriov1alpha1.SharedSpaceMember{{Node: releaseNode, KeyEpoch: 1}},
			},
			Status: blockstoriov1alpha1.SharedSpaceStatus{
				VGUUID: "vg-uuid", PVUUIDs: []string{"pv-uuid"},
				Reservations: blockstoriov1alpha1.SharedSpaceReservations{
					Nodes: []blockstoriov1alpha1.SharedSpaceNodeReservation{{
						Node: releaseNode, State: blockstoriov1alpha1.SharedSpaceNodeRegistered, KeyEpoch: 1,
					}},
				},
			},
		},
		&blockstoriov1alpha1.SharedVolume{
			ObjectMeta: metav1.ObjectMeta{Name: releaseVolume},
			Spec: blockstoriov1alpha1.SharedVolumeSpec{
				SharedSpaceID: "san-a", ResourceDefinition: releaseRD, Format: blockstoriov1alpha1.SharedVolumeFormatRaw,
				VirtualSizeKib: 4096, PhysicalSizeKib: 4096,
				Attach: blockstoriov1alpha1.SharedVolumeAttach{Epoch: 4, Nodes: []string{releaseNode}},
			},
			Status: blockstoriov1alpha1.SharedVolumeStatus{Phase: blockstoriov1alpha1.SharedVolumePhaseReady},
		},
		&blockstoriov1alpha1.Resource{
			ObjectMeta: metav1.ObjectMeta{Name: releaseRD + "." + releaseNode, Finalizers: []string{finalizers.SatelliteResource}},
			Spec: blockstoriov1alpha1.ResourceSpec{
				ResourceDefinitionName: releaseRD, NodeName: releaseNode, StoragePool: "san",
			},
			Status: blockstoriov1alpha1.ResourceStatus{
				Shared: []blockstoriov1alpha1.ResourceSharedStatus{{
					VolumeNumber: 0, ObservedEpoch: 4, State: blockstoriov1alpha1.ResourceSharedStateInactive,
				}},
			},
		},
	}

	return fake.NewClientBuilder().WithScheme(newScheme(t)).
		WithStatusSubresource(&blockstoriov1alpha1.Resource{}, &blockstoriov1alpha1.SharedVolume{},
			&blockstoriov1alpha1.SharedSpace{}).
		WithIndex(&blockstoriov1alpha1.Resource{}, storek8s.FieldResourceDefinitionName, func(o client.Object) []string {
			return []string{o.(*blockstoriov1alpha1.Resource).Spec.ResourceDefinitionName}
		}).
		WithObjects(objs...).Build()
}

// D36 with D45: a replica being deleted on a space whose reservation is
// held goes only once the controller drained its node from
// attach.releasing. The controller drains on the release the replica
// reports, and a gone replica is no release there, so a satellite that
// dropped its finalizer right after reporting, before the controller
// read the report, left the node in releasing for good and the volume's
// LV in place (the stand's pvc-3604fc67, 2026-12-08). The controller
// runs here only after each whole pass of the satellite, the order in
// which that happened.
func TestADeletedSharedReplicaWaitsForItsReleaseToDrain(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	cli := releaseFixture(t)

	lvm := vg.NewFake()
	lvm.SetLV(&vg.LVInfo{
		Name: "pvc-1_00000", SizeKib: 4096, Tags: []string{vg.TagDefinitionPrefix + releaseRD, vg.TagVolumePrefix + "0"},
	})

	sat := &attacher.Attacher{
		Node: releaseNode, Client: cli, Reader: cli, LVM: lvm, Devices: releaseDevices{}, Log: logr.Discard(),
	}
	ctl := &controllerpkg.SharedAttachReconciler{Client: cli, Store: storek8s.New(cli)}

	settle := func() {
		t.Helper()

		_, err := ctl.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKey{Name: releaseVolume}})
		if err != nil {
			t.Fatal(err)
		}
	}

	// deleteShared of the satellite: a pass, then the finalizer once
	// the pass says the replica is released. It reports whether the
	// replica is gone.
	satellitePass := func() bool {
		t.Helper()

		var res blockstoriov1alpha1.Resource

		err := cli.Get(ctx, client.ObjectKey{Name: releaseRD + "." + releaseNode}, &res)
		if client.IgnoreNotFound(err) != nil {
			t.Fatal(err)
		}

		if err != nil {
			return true
		}

		result, err := sat.Sync(ctx, &res)
		if err != nil {
			t.Fatal(err)
		}

		if result.Released && controllerutil.RemoveFinalizer(&res, finalizers.SatelliteResource) {
			err = cli.Update(ctx, &res)
			if err != nil {
				t.Fatal(err)
			}
		}

		return false
	}

	err := cli.Delete(ctx, &blockstoriov1alpha1.Resource{
		ObjectMeta: metav1.ObjectMeta{Name: releaseRD + "." + releaseNode},
	})
	if err != nil {
		t.Fatal(err)
	}

	// The controller releases the deleted replica's node like an unmake.
	settle()

	vol := sharedVolume(t, cli)
	if vol.Spec.Attach.Epoch != 5 || len(vol.Spec.Attach.Nodes) != 0 || len(vol.Spec.Attach.Releasing) != 1 {
		t.Fatalf("attach after the delete: %+v", vol.Spec.Attach)
	}

	gone := false

	for range 5 {
		gone = satellitePass()
		settle()

		vol = sharedVolume(t, cli)
		if gone && len(vol.Spec.Attach.Releasing) > 0 {
			t.Fatalf("the replica went before its release drained; attach %+v stays for good", vol.Spec.Attach)
		}

		if gone {
			break
		}
	}

	if !gone || len(vol.Spec.Attach.Releasing) != 0 || len(vol.Spec.Attach.Nodes) != 0 {
		t.Fatalf("replica gone %v, attach %+v", gone, vol.Spec.Attach)
	}
}

func sharedVolume(t *testing.T, cli client.Client) blockstoriov1alpha1.SharedVolume {
	t.Helper()

	var vol blockstoriov1alpha1.SharedVolume

	err := cli.Get(t.Context(), client.ObjectKey{Name: releaseVolume}, &vol)
	if err != nil {
		t.Fatal(err)
	}

	return vol
}
