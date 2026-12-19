// SPDX-License-Identifier: Apache-2.0

package take_test

import (
	"errors"
	"testing"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/sharedlun/layer"
	"github.com/cozystack/blockstor/pkg/sharedlun/take"
	"github.com/cozystack/blockstor/pkg/store"
)

// Stand run Z5, S22: a layer whose backing link the result of a commit
// cleared builds a chain of that layer alone, which the links agree
// with. The restore checks the chain against the chain the source
// volume records, refuses it and writes nothing: a restored volume over
// it would read zeros where the source reads its older data.
func TestRestoreRefusesAChainShorterThanTheSourceRecords(t *testing.T) {
	t.Parallel()

	const idC, idD = "0000000c", "0000000d"

	st := setup(t, func(v *crdv1alpha1.SharedVolume) {
		v.Spec.Top = &crdv1alpha1.SharedVolumeTop{ID: idD, LVName: layer.LVName(idD), PhysicalSizeKib: 4096}
		v.Spec.Chain = []crdv1alpha1.SharedChainEntry{
			{Layer: layer.ObjectName(space, idA), ID: idA, LVName: layer.LVName(idA)},
			{Layer: layer.ObjectName(space, idB), ID: idB, LVName: layer.LVName(idB)},
			{Layer: layer.ObjectName(space, idC), ID: idC, LVName: layer.LVName(idC)},
		}
	})
	frozenLayer(t, st, idA, "", nil)
	frozenLayer(t, st, idB, layer.ObjectName(space, idA), nil)
	// The record the result left: C's backing cleared instead of B.
	frozenLayer(t, st, idC, "", nil)

	err := restore(t, st, idC)
	if !errors.Is(err, take.ErrRestoreRefused) {
		t.Fatalf("restore over a broken link: %v", err)
	}

	if _, err := st.SharedVolumes().Get(t.Context(), restored); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("a volume was written: %v", err)
	}

	// Once the link is repaired, the restore builds the whole chain.
	_, err = st.SharedLayers().Update(t.Context(), layer.ObjectName(space, idC), func(l *crdv1alpha1.SharedLayer) (bool, error) {
		l.Spec.Backing = layer.ObjectName(space, idB)

		return true, nil
	})
	if err != nil {
		t.Fatal(err)
	}

	chain, err := restoreChain(t, st, idC)
	if err != nil || len(chain) != 3 || chain[0].ID != idA || chain[2].ID != idC {
		t.Fatalf("restore after the repair: %+v, %v", chain, err)
	}
}
