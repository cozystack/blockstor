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

package layer

import (
	"context"
	"fmt"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/naming"
	"github.com/cozystack/blockstor/pkg/store"
)

// WaitSnapshotUnresolved: a taken snapshot of a shared volume names no
// layer, so which layers are hidden is not known (S14).
const WaitSnapshotUnresolved = "SnapshotUnresolved"

// unresolvedSnapshot is the first taken snapshot of a shared definition,
// one a volume or a layer's origin names, that names no layer. A taken
// snapshot of a shared qcow2 volume always names its layer; one that does
// not is read through a Snapshot schema without sharedLayers, and then
// every layer looks hidden to every reader, the cache and the API server
// alike: on stand run Z5 a chart's older CRD applied over the current one
// for seven minutes, and a layer a snapshot named was streamed into its
// volume's top. While one stands, no layer is merged or removed.
func unresolvedSnapshot(vols []crdv1alpha1.SharedVolume, layers []crdv1alpha1.SharedLayer,
	unresolved []store.SnapshotLayerRef,
) (store.SnapshotLayerRef, bool) {
	if len(unresolved) == 0 {
		return store.SnapshotLayerRef{}, false
	}

	shared := map[string]bool{}

	for i := range vols {
		shared[naming.Key(vols[i].Spec.ResourceDefinition)] = true
	}

	for i := range layers {
		if origin := layers[i].Spec.Origin; origin != nil {
			shared[naming.Key(origin.ResourceDefinition)] = true
		}
	}

	for _, ref := range unresolved {
		if shared[naming.Key(ref.Definition)] {
			return ref, true
		}
	}

	return store.SnapshotLayerRef{}, false
}

// unresolvedWaits is ErrMergeWaits when unresolvedSnapshot finds one.
func unresolvedWaits(vols []crdv1alpha1.SharedVolume, layers []crdv1alpha1.SharedLayer,
	unresolved []store.SnapshotLayerRef,
) error {
	ref, ok := unresolvedSnapshot(vols, layers, unresolved)
	if !ok {
		return nil
	}

	return waits(WaitSnapshotUnresolved, "the snapshot %s of %s names no layer", ref.Snapshot, ref.Definition)
}

// readResolved is readDirect, refused with ErrMergeWaits while a taken
// snapshot names no layer.
func readResolved(ctx context.Context, shared store.SharedStore,
) ([]crdv1alpha1.SharedVolume, []crdv1alpha1.SharedLayer, []store.SnapshotLayerRef, error) {
	vols, layers, snaps, err := readDirect(ctx, shared)
	if err != nil {
		return nil, nil, nil, err
	}

	unresolved, err := shared.SnapshotLayers().UnresolvedDirect(ctx)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("read the snapshots: %w", err)
	}

	err = unresolvedWaits(vols, layers, unresolved)
	if err != nil {
		return nil, nil, nil, err
	}

	return vols, layers, snaps, nil
}

// namesDirect reads every volume, layer and snapshot from the API server
// and refuses a merge of name while a snapshot names it or a taken
// snapshot names no layer: the last check before the volume's spec.merge
// is written.
func namesDirect(ctx context.Context, shared store.SharedStore, name string) error {
	vols, layers, snaps, err := readResolved(ctx, shared)
	if err != nil {
		return err
	}

	if !Build(vols, layers, snaps).Hidden(name) {
		return fmt.Errorf("%w: a snapshot names %s", ErrMergeWaits, name)
	}

	return nil
}
