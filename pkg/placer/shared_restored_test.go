// SPDX-License-Identifier: Apache-2.0

package placer_test

import (
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/placer"
	"github.com/cozystack/blockstor/pkg/store"
)

// restoredVolume is the shared volume a restore created for pvc-1 in
// space, in format, before any replica (S10).
func restoredVolume(t *testing.T, st *store.InMemory, space string, format crdv1alpha1.SharedVolumeFormat) {
	t.Helper()

	err := st.SharedVolumes().Create(t.Context(), &crdv1alpha1.SharedVolume{
		ObjectMeta: metav1.ObjectMeta{Name: store.SharedVolumeName("pvc-1", 0)},
		Spec: crdv1alpha1.SharedVolumeSpec{
			SharedSpaceID: space, ResourceDefinition: "pvc-1", Format: format, VirtualSizeKib: 1 << 20,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
}

// Review r2 M11, S10: an autoplace of a restored definition goes into
// the space of its shared volumes, though another space has more room,
// and into nothing when no pool has their format.
func TestPlaceKeepsARestoredDefinitionInItsVolumesSpace(t *testing.T) {
	t.Parallel()

	pools := map[string]struct {
		space string
		free  int64
	}{
		"n1": {"san-a", 1000}, "n2": {"san-a", 1000},
		"n3": {"san-b", 5000}, "n4": {"san-b", 5000},
	}

	st := store.NewInMemory()
	seedSpaces(t, st, pools)
	restoredVolume(t, st, "san-a", crdv1alpha1.SharedVolumeFormatRaw)

	placed, _, err := placer.New(st).Place(t.Context(), "pvc-1", &apiv1.AutoSelectFilter{PlaceCount: 2, StoragePool: "san"})
	if err != nil {
		t.Fatalf("Place: %v", err)
	}

	if on := replicaNodes(t, st, "pvc-1"); placed != 2 || !on["n1"] || !on["n2"] {
		t.Fatalf("placed %d on %v; want n1 and n2 of san-a", placed, on)
	}

	st = store.NewInMemory()
	seedSpaces(t, st, pools)
	restoredVolume(t, st, "san-a", crdv1alpha1.SharedVolumeFormatQcow2)

	placed, _, err = placer.New(st).Place(t.Context(), "pvc-1", &apiv1.AutoSelectFilter{PlaceCount: 2, StoragePool: "san"})
	if on := replicaNodes(t, st, "pvc-1"); placed != 0 || len(on) != 0 {
		t.Fatalf("a qcow2 volume placed into raw pools: %d on %v, %v", placed, on, err)
	}
}
