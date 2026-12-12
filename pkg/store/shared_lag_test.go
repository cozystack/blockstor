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

package store_test

import (
	"context"
	"errors"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/store"
	"github.com/cozystack/blockstor/pkg/validate"
)

// While the reads lag, Get and List of the shared objects answer as they
// were and the direct reads as they are; once caught up, both agree.
func TestLaggingSharedReads(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	mem := store.NewInMemory()

	must := func(err error) {
		t.Helper()

		if err != nil {
			t.Fatal(err)
		}
	}

	must(mem.SharedSpaces().Create(ctx, &crdv1alpha1.SharedSpace{ObjectMeta: metav1.ObjectMeta{Name: "san-a"}}))
	must(mem.SharedVolumes().Create(ctx, &crdv1alpha1.SharedVolume{
		ObjectMeta: metav1.ObjectMeta{Name: "vm-a-00000"},
		Spec:       crdv1alpha1.SharedVolumeSpec{SharedSpaceID: "san-a", ResourceDefinition: "vm-a", Format: crdv1alpha1.SharedVolumeFormatRaw},
	}))
	must(mem.SharedLayers().Create(ctx, &crdv1alpha1.SharedLayer{
		ObjectMeta: metav1.ObjectMeta{Name: "san-a.0000000a"},
		Spec:       crdv1alpha1.SharedLayerSpec{SharedSpaceID: "san-a", ID: "0000000a", LVName: "bsl_0000000a"},
	}))
	must(mem.Snapshots().Create(ctx, &apiv1.Snapshot{Name: "s1", ResourceName: "vm-a"}))

	mem.LagSharedReads()

	must(mem.SharedSpaces().PatchStatus(ctx, "san-a", func(s *crdv1alpha1.SharedSpaceStatus) { s.ExtentSizeKib = 4096 }))
	must(mem.SharedVolumes().Create(ctx, &crdv1alpha1.SharedVolume{
		ObjectMeta: metav1.ObjectMeta{Name: "vm-b-00000"},
		Spec:       crdv1alpha1.SharedVolumeSpec{SharedSpaceID: "san-a", ResourceDefinition: "vm-b", Format: crdv1alpha1.SharedVolumeFormatRaw},
	}))
	_, err := mem.SharedLayers().Update(ctx, "san-a.0000000a", func(l *crdv1alpha1.SharedLayer) (bool, error) {
		l.Spec.Removing = true

		return true, nil
	})
	must(err)
	must(mem.SharedLayers().Create(ctx, &crdv1alpha1.SharedLayer{
		ObjectMeta: metav1.ObjectMeta{Name: "san-a.0000000b"},
		Spec:       crdv1alpha1.SharedLayerSpec{SharedSpaceID: "san-a", ID: "0000000b", LVName: "bsl_0000000b"},
	}))
	must(mem.SnapshotLayers().Set(ctx, "vm-a", "s1", []crdv1alpha1.SnapshotSharedLayer{{Layer: "san-a.0000000a"}}))

	check := func(direct bool, wantNew bool) {
		t.Helper()

		var (
			space  crdv1alpha1.SharedSpace
			vols   []crdv1alpha1.SharedVolume
			layer  crdv1alpha1.SharedLayer
			layers []crdv1alpha1.SharedLayer
			refs   []store.SnapshotLayerRef
		)

		if direct {
			space, err = mem.SharedSpaces().GetDirect(ctx, "san-a")
			must(err)
			vols, err = mem.SharedVolumes().ListDirect(ctx)
			must(err)
			layer, err = mem.SharedLayers().GetDirect(ctx, "san-a.0000000a")
			must(err)
			layers, err = mem.SharedLayers().ListDirect(ctx)
			must(err)
			refs, err = mem.SnapshotLayers().ListDirect(ctx)
			must(err)
		} else {
			space, err = mem.SharedSpaces().Get(ctx, "san-a")
			must(err)
			vols, err = mem.SharedVolumes().List(ctx)
			must(err)
			layer, err = mem.SharedLayers().Get(ctx, "san-a.0000000a")
			must(err)
			layers, err = mem.SharedLayers().List(ctx)
			must(err)
			refs, err = mem.SnapshotLayers().List(ctx)
			must(err)
		}

		_, getErr := mem.SharedVolumes().Get(ctx, "vm-b-00000")
		if direct {
			_, getErr = mem.SharedVolumes().GetDirect(ctx, "vm-b-00000")
		}

		got := []bool{
			space.Status.ExtentSizeKib == 4096, len(vols) == 2, getErr == nil, layer.Spec.Removing, len(layers) == 2,
			len(refs) == 1,
		}
		for i, seen := range got {
			if seen != wantNew {
				t.Errorf("direct %v: read %d sees the new state %v, want %v", direct, i, seen, wantNew)
			}
		}
	}

	check(false, false)
	check(true, true)

	mem.CatchUpSharedReads()
	check(false, true)
}

// Review r1 minor 12: the in-memory store refuses on create the chain the
// CRD refuses, as it does on a change.
func TestSharedVolumeCreateChecksTheChain(t *testing.T) {
	t.Parallel()

	mem := store.NewInMemory()

	err := mem.SharedVolumes().Create(context.Background(), &crdv1alpha1.SharedVolume{
		ObjectMeta: metav1.ObjectMeta{Name: "vm-a-00000"},
		Spec: crdv1alpha1.SharedVolumeSpec{
			SharedSpaceID: "san-a", ResourceDefinition: "vm-a", Format: crdv1alpha1.SharedVolumeFormatRaw,
			Top: &crdv1alpha1.SharedVolumeTop{ID: "0000000a", LVName: "bsl_0000000a"},
		},
	})
	if !errors.Is(err, validate.ErrSharedChain) {
		t.Fatalf("a raw volume with a top: %v", err)
	}
}

// Review r1 MINOR 11: the in-memory store refuses a layer the CRD
// refuses, and a status write that lowers writeGeneration.
func TestSharedLayerWritesAreChecked(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	mem := store.NewInMemory()

	layer := func(name string) *crdv1alpha1.SharedLayer {
		return &crdv1alpha1.SharedLayer{
			ObjectMeta: metav1.ObjectMeta{Name: name},
			Spec:       crdv1alpha1.SharedLayerSpec{SharedSpaceID: "san-a", ID: "0000000a", LVName: "bsl_0000000a"},
		}
	}

	if err := mem.SharedLayers().Create(ctx, layer("san-b.0000000a")); !errors.Is(err, validate.ErrSharedLayer) {
		t.Fatalf("another name: %v", err)
	}

	if err := mem.SharedLayers().Create(ctx, layer("san-a.0000000a")); err != nil {
		t.Fatal(err)
	}

	err := mem.SharedLayers().PatchStatus(ctx, "san-a.0000000a", func(s *crdv1alpha1.SharedLayerStatus) {
		s.LVUUID, s.WriteGeneration = "u1", 2
	})
	if err != nil {
		t.Fatal(err)
	}

	err = mem.SharedLayers().PatchStatus(ctx, "san-a.0000000a", func(s *crdv1alpha1.SharedLayerStatus) {
		s.WriteGeneration = 1
	})
	if !errors.Is(err, validate.ErrSharedLayer) {
		t.Fatalf("a lower generation: %v", err)
	}

	if got, _ := mem.SharedLayers().GetDirect(ctx, "san-a.0000000a"); got.Status.WriteGeneration != 2 {
		t.Fatalf("a refused write was kept: %+v", got.Status)
	}
}
