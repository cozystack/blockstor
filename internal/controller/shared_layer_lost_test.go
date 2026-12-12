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
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	controllerpkg "github.com/cozystack/blockstor/internal/controller"
)

func lostSpaceObject(devices ...string) *blockstoriov1alpha1.SharedSpace {
	space := &blockstoriov1alpha1.SharedSpace{ObjectMeta: metav1.ObjectMeta{Name: "san-a"}}
	space.Spec.Lost = &blockstoriov1alpha1.StorageLost{At: metav1.NewTime(time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)), Pool: "n1/san"}
	space.Status.VGUUID = "vg-uu-id"

	if len(devices) > 0 {
		space.Status.LostLeftovers = []blockstoriov1alpha1.SharedSpaceLeftover{{Node: "n1", Devices: devices}}
	}

	return space
}

// docs/shared-lun-snapshots.md, the lost space: no take completes in a
// lost space, so a layer that is still Freezing and that nothing names
// goes too; with no coordinator to remove its LV, its finalizer goes
// once no node lists a device of it.
func TestSharedLayerOfALostSpaceGoesWithoutTheLV(t *testing.T) {
	t.Parallel()

	space := lostSpaceObject("LVM-vguuidlayeruuid", "LVM-vguuidotheruuid")
	freezing := readyLayer("0000000a", blockstoriov1alpha1.SharedLayerPhaseFreezing)
	freezing.Status.LVUUID = "layer-uu-id"
	cli := layerClient(t, space, freezing)

	reconcileLayer(t, cli, "0000000a")

	item, ok := getLayer(t, cli, "0000000a")
	if !ok || item.DeletionTimestamp.IsZero() {
		t.Fatalf("the unnamed layer of a lost space was not deleted: %+v", item)
	}

	r := &controllerpkg.SharedLayerReconciler{Client: cli}

	result, err := r.Reconcile(t.Context(), reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&item)})
	if err != nil || result.RequeueAfter == 0 {
		t.Fatalf("while a node lists its device: %+v, %v", result, err)
	}

	if _, ok := getLayer(t, cli, "0000000a"); !ok {
		t.Fatal("the finalizer went while a node lists the layer's device")
	}

	space.Status.LostLeftovers[0].Devices = []string{"LVM-vguuidotheruuid"}
	if err := cli.Status().Update(t.Context(), space); err != nil {
		t.Fatal(err)
	}

	reconcileLayer(t, cli, "0000000a")

	if _, ok := getLayer(t, cli, "0000000a"); ok {
		t.Fatal("the finalizer stayed once no node lists the layer's device")
	}
}

// A layer of a lost space whose LV UUID was never recorded waits for
// every LV device of the space to go.
func TestSharedLayerOfALostSpaceWithoutAnLVUUID(t *testing.T) {
	t.Parallel()

	space := lostSpaceObject("LVM-vguuidotheruuid")
	cli := layerClient(t, space, readyLayer("0000000a", blockstoriov1alpha1.SharedLayerPhaseFreezing))

	reconcileLayer(t, cli, "0000000a")
	reconcileLayer(t, cli, "0000000a")

	if _, ok := getLayer(t, cli, "0000000a"); !ok {
		t.Fatal("the finalizer went while a device of the space is listed")
	}
}
