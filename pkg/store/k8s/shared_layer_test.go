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

package k8s_test

import (
	"context"
	"errors"
	"slices"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/store"
	"github.com/cozystack/blockstor/pkg/store/k8s"
)

func sharedLayerStore(t *testing.T, objs ...*crdv1alpha1.Snapshot) *k8s.Store {
	t.Helper()

	scheme := runtime.NewScheme()
	if err := crdv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}

	builder := fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(&crdv1alpha1.SharedLayer{}, &crdv1alpha1.SharedVolume{})
	for _, obj := range objs {
		builder = builder.WithObjects(obj)
	}

	return k8s.New(builder.Build())
}

// A layer is created with its finalizer, and its spec writes go through
// the in-process copy of the CEL rules (S22).
func TestSharedLayerStore(t *testing.T) {
	t.Parallel()

	st := sharedLayerStore(t)
	ctx := context.Background()
	layers := st.SharedLayers()

	in := &crdv1alpha1.SharedLayer{
		ObjectMeta: metav1.ObjectMeta{Name: "san-a.0000000a"},
		Spec:       crdv1alpha1.SharedLayerSpec{SharedSpaceID: "san-a", ID: "0000000a", LVName: "bsl_0000000a", VirtualSizeKib: 1024},
	}
	if err := layers.Create(ctx, in); err != nil {
		t.Fatal(err)
	}

	if err := layers.Create(ctx, in); !errors.Is(err, store.ErrAlreadyExists) {
		t.Fatalf("second create: %v", err)
	}

	got, err := layers.GetDirect(ctx, in.Name)
	if err != nil || !slices.Contains(got.Finalizers, crdv1alpha1.SharedLayerFinalizer) {
		t.Fatalf("GetDirect = %v, %v; want the finalizer", got.Finalizers, err)
	}

	_, err = layers.Update(ctx, in.Name, func(l *crdv1alpha1.SharedLayer) (bool, error) {
		l.Spec.Removing, l.Spec.RemoveConfirmed = true, true

		return true, nil
	})
	if !errors.Is(err, store.ErrSharedLayerRefused) {
		t.Fatalf("a confirm in the write that marks: %v", err)
	}

	written, err := layers.Update(ctx, in.Name, func(l *crdv1alpha1.SharedLayer) (bool, error) {
		l.Spec.Removing = true

		return true, nil
	})
	if err != nil || !written.Spec.Removing {
		t.Fatalf("mark: %+v, %v", written.Spec, err)
	}

	err = layers.PatchStatus(ctx, in.Name, func(s *crdv1alpha1.SharedLayerStatus) { s.Phase = crdv1alpha1.SharedLayerPhaseReady })
	if err != nil {
		t.Fatal(err)
	}

	list, err := layers.ListDirect(ctx)
	if err != nil || len(list) != 1 || list[0].Status.Phase != crdv1alpha1.SharedLayerPhaseReady || !list[0].Spec.Removing {
		t.Fatalf("ListDirect = %+v, %v", list, err)
	}

	if _, err := layers.Get(ctx, "san-a.0000000b"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("Get of a missing layer: %v", err)
	}
}

// The layers a snapshot names are written into the Snapshot object and
// listed from it.
func TestSnapshotLayerStore(t *testing.T) {
	t.Parallel()

	snap := &crdv1alpha1.Snapshot{
		ObjectMeta: metav1.ObjectMeta{Name: "vm-a.s1"},
		Spec:       crdv1alpha1.SnapshotSpec{ResourceDefinitionName: "vm-a", SnapshotName: "s1"},
	}
	st := sharedLayerStore(t, snap)
	ctx := context.Background()

	set := []crdv1alpha1.SnapshotSharedLayer{{VolumeNumber: 0, Layer: "san-a.0000000a"}}
	if err := st.SnapshotLayers().Set(ctx, "vm-a", "s1", set); err != nil {
		t.Fatal(err)
	}

	if err := st.SnapshotLayers().Set(ctx, "vm-a", "s2", set); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("Set on a missing snapshot: %v", err)
	}

	want := []store.SnapshotLayerRef{{Definition: "vm-a", Snapshot: "s1", VolumeNumber: 0, Layer: "san-a.0000000a"}}

	got, err := st.SnapshotLayers().ListDirect(ctx)
	if err != nil || !slices.Equal(got, want) {
		t.Fatalf("ListDirect = %v, %v; want %v", got, err, want)
	}
}

// UpdateChain writes the fields under the epoch, checked against S3.
func TestSharedVolumeUpdateChain(t *testing.T) {
	t.Parallel()

	st := sharedLayerStore(t)
	ctx := context.Background()

	vol := &crdv1alpha1.SharedVolume{
		ObjectMeta: metav1.ObjectMeta{Name: "vm-a-00000"},
		Spec: crdv1alpha1.SharedVolumeSpec{
			SharedSpaceID: "san-a", ResourceDefinition: "vm-a", Format: crdv1alpha1.SharedVolumeFormatQcow2,
			VirtualSizeKib: 1 << 20, PhysicalSizeKib: 4096, Attach: crdv1alpha1.SharedVolumeAttach{Epoch: 3},
			Top: &crdv1alpha1.SharedVolumeTop{ID: "0000000a", LVName: "vm-a_00000", PhysicalSizeKib: 4096},
		},
	}
	if err := st.SharedVolumes().Create(ctx, vol); err != nil {
		t.Fatal(err)
	}

	snapshot := func(epoch int64) store.ChainDecision {
		return func(v *crdv1alpha1.SharedVolume) (store.ChainWrite, bool, error) {
			next := store.ChainOf(v)
			next.Chain = []crdv1alpha1.SharedChainEntry{{Layer: "san-a.0000000a", ID: "0000000a", LVName: "vm-a_00000"}}
			next.Top = &crdv1alpha1.SharedVolumeTop{ID: "0000000b", LVName: "bsl_0000000b", PhysicalSizeKib: 4096, Pristine: true}
			next.Attach.Epoch = epoch

			return next, true, nil
		}
	}

	if _, err := st.SharedVolumes().UpdateChain(ctx, vol.Name, snapshot(3)); !errors.Is(err, store.ErrSharedAttachRefused) {
		t.Fatalf("a chain change without an epoch: %v", err)
	}

	got, err := st.SharedVolumes().UpdateChain(ctx, vol.Name, snapshot(4))
	if err != nil || got.Spec.Top.ID != "0000000b" || len(got.Spec.Chain) != 1 || got.Spec.Attach.Epoch != 4 {
		t.Fatalf("UpdateChain = %+v, %v", got.Spec, err)
	}

	list, err := st.SharedVolumes().ListDirect(ctx)
	if err != nil || len(list) != 1 || list[0].Spec.Top.ID != "0000000b" {
		t.Fatalf("ListDirect = %+v, %v", list, err)
	}
}

// Review r2 MINOR 11: a delete guarded by the volume as it was read is
// refused once the volume was written since.
func TestSharedVolumeDeleteUnchanged(t *testing.T) {
	t.Parallel()

	st := sharedLayerStore(t)
	ctx := context.Background()

	vol := &crdv1alpha1.SharedVolume{
		ObjectMeta: metav1.ObjectMeta{Name: "vm-a-00000"},
		Spec: crdv1alpha1.SharedVolumeSpec{
			SharedSpaceID: "san-a", ResourceDefinition: "vm-a", Format: crdv1alpha1.SharedVolumeFormatQcow2,
			VirtualSizeKib: 1 << 20, PhysicalSizeKib: 4096,
			Top: &crdv1alpha1.SharedVolumeTop{ID: "0000000a", LVName: "vm-a_00000", PhysicalSizeKib: 4096, Pristine: true},
		},
	}
	if err := st.SharedVolumes().Create(ctx, vol); err != nil {
		t.Fatal(err)
	}

	seen, err := st.SharedVolumes().GetDirect(ctx, vol.Name)
	if err != nil {
		t.Fatal(err)
	}

	_, err = st.SharedVolumes().UpdateAttach(ctx, vol.Name,
		func(*crdv1alpha1.SharedVolume) (crdv1alpha1.SharedVolumeAttach, bool, error) {
			return crdv1alpha1.SharedVolumeAttach{Epoch: 1, Nodes: []string{"n1"}, WriterNode: "n1"}, true, nil
		})
	if err != nil {
		t.Fatal(err)
	}

	if err := st.SharedVolumes().DeleteUnchanged(ctx, &seen); !errors.Is(err, store.ErrChanged) {
		t.Fatalf("a delete of the volume as it was before a grant: %v", err)
	}

	seen, err = st.SharedVolumes().GetDirect(ctx, vol.Name)
	if err != nil {
		t.Fatal(err)
	}

	if err := st.SharedVolumes().DeleteUnchanged(ctx, &seen); err != nil {
		t.Fatalf("a delete of the volume as it is: %v", err)
	}

	if err := st.SharedVolumes().DeleteUnchanged(ctx, &seen); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("a delete of a gone volume: %v", err)
	}
}
