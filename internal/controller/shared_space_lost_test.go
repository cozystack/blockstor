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

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	controllerpkg "github.com/cozystack/blockstor/internal/controller"
)

func reconcileLostSpace(t *testing.T, cli client.Client) (blockstoriov1alpha1.SharedSpace, bool) {
	t.Helper()

	r := &controllerpkg.SharedSpaceLostReconciler{Client: cli}

	_, err := r.Reconcile(t.Context(), reconcile.Request{NamespacedName: client.ObjectKey{Name: "san-a"}})
	if err != nil {
		t.Fatal(err)
	}

	var space blockstoriov1alpha1.SharedSpace

	err = cli.Get(t.Context(), client.ObjectKey{Name: "san-a"}, &space)
	if apierrors.IsNotFound(err) {
		return space, false
	}

	if err != nil {
		t.Fatal(err)
	}

	return space, true
}

// docs/shared-lun-snapshots.md, the lost space: only a lost space gets
// the finalizer, and its deletion waits for each kind of object that
// names it.
func TestALostSpaceStaysWhileNamed(t *testing.T) {
	t.Parallel()

	working := &blockstoriov1alpha1.SharedSpace{ObjectMeta: metav1.ObjectMeta{Name: "san-a"}}
	cli := layerClient(t, working)

	if space, _ := reconcileLostSpace(t, cli); len(space.Finalizers) != 0 {
		t.Fatalf("a working space got %v", space.Finalizers)
	}

	pool := &blockstoriov1alpha1.StoragePool{
		ObjectMeta: metav1.ObjectMeta{Name: "san.n1"},
		Spec:       blockstoriov1alpha1.StoragePoolSpec{NodeName: "n1", PoolName: "san", SharedSpaceID: "san-a"},
	}
	vol := &blockstoriov1alpha1.SharedVolume{
		ObjectMeta: metav1.ObjectMeta{Name: "pvc-1-00000"},
		Spec:       blockstoriov1alpha1.SharedVolumeSpec{SharedSpaceID: "san-a", ResourceDefinition: "pvc-1"},
	}
	snap := &blockstoriov1alpha1.Snapshot{ObjectMeta: metav1.ObjectMeta{
		Name: "pvc-1.s1", Labels: map[string]string{blockstoriov1alpha1.SnapshotLabelSharedSpace: "san-a"},
	}}
	item := readyLayer("0000000a", blockstoriov1alpha1.SharedLayerPhaseReady)
	item.Finalizers = nil

	for _, obj := range []client.Object{pool, vol, snap, item} {
		cli = layerClient(t, lostSpaceObject(), obj.DeepCopyObject().(client.Object))

		space, _ := reconcileLostSpace(t, cli)
		if !slices.Contains(space.Finalizers, controllerpkg.SharedSpaceLostFinalizer) {
			t.Fatalf("a lost space has %v", space.Finalizers)
		}

		if err := cli.Delete(t.Context(), &space); err != nil {
			t.Fatal(err)
		}

		if _, ok := reconcileLostSpace(t, cli); !ok {
			t.Fatalf("the space went while %s names it", obj.GetName())
		}

		if err := cli.Delete(t.Context(), obj); err != nil {
			t.Fatal(err)
		}

		if _, ok := reconcileLostSpace(t, cli); ok {
			t.Fatalf("the space stayed once %s went", obj.GetName())
		}
	}
}
