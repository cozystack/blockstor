// SPDX-License-Identifier: Apache-2.0

package layer_test

import (
	"context"
	"errors"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/sharedlun/layer"
	"github.com/cozystack/blockstor/pkg/store"
)

// S22, stand run Z5: a chain whose layer another volume lists over other
// layers is refused, whatever the backing links say: the restore of a
// layer whose link was cleared lists it alone, and would read zeros
// where the volume it came from reads its older data.
func TestReferencesAreCheckedAgainstTheRecordedChains(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	mem := deepStore(t)

	// The store refuses to clear a backing now; the stand's record had
	// it cleared, which the volume below stands in for by listing the
	// layer alone.
	_, err := mem.SharedLayers().Update(ctx, name("00000005"), func(item *crdv1alpha1.SharedLayer) (bool, error) {
		item.Spec.Backing = ""

		return true, nil
	})
	if !errors.Is(err, store.ErrSharedLayerRefused) {
		t.Fatalf("a backing cleared: %v", err)
	}

	short := &crdv1alpha1.SharedVolume{
		ObjectMeta: metav1.ObjectMeta{Name: "vm-r-0001"},
		Spec: crdv1alpha1.SharedVolumeSpec{
			SharedSpaceID: space, ResourceDefinition: "vm-r", Format: crdv1alpha1.SharedVolumeFormatQcow2,
			Chain: entries("00000005"),
		},
	}

	err = mem.SharedVolumes().Create(ctx, short)
	if err != nil {
		t.Fatal(err)
	}

	err = layer.CheckSegment(ctx, mem, entries("00000005"), short.Name)
	if !errors.Is(err, layer.ErrReferenceRefused) {
		t.Fatalf("a chain shorter than the source records: %v", err)
	}

	whole := entries("00000001", "00000002", "00000003", "00000004", "00000005")

	err = layer.CheckSegment(ctx, mem, whole, short.Name)
	if err != nil {
		t.Fatalf("the chain the source records: %v", err)
	}
}
