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
	"errors"
	"fmt"
	"slices"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/store"
)

// Removal is how a TryRemove ended.
type Removal int

const (
	// Kept: something references the layer; removing is cleared.
	Kept Removal = iota
	// Confirmed: removeConfirmed is set; the coordinator removes the LV
	// once releasing is empty.
	Confirmed
)

// TryRemove is the removal side of S22. It sets removing on the layer,
// then reads every volume, layer and snapshot from the API server; if
// anything references the layer it clears removing, otherwise it sets
// removeConfirmed in a later write. A reference written before removing
// is seen by the read; one written after it sees removing in its own
// check (CheckReferences). Each write re-reads the layer, so a concurrent
// removal or reference is never written over.
func TryRemove(ctx context.Context, shared store.SharedStore, name string) (Removal, error) {
	marked, err := shared.SharedLayers().Update(ctx, name, func(layer *crdv1alpha1.SharedLayer) (bool, error) {
		if layer.Spec.Removing {
			return false, nil
		}

		layer.Spec.Removing = true

		return true, nil
	})
	if err != nil {
		return Kept, fmt.Errorf("mark %s removing: %w", name, err)
	}

	if marked.Spec.RemoveConfirmed {
		return Confirmed, nil
	}

	referenced, err := referencedDirect(ctx, shared, name)
	if err != nil {
		return Kept, err
	}

	if referenced {
		return Kept, keep(ctx, shared, name)
	}

	return confirm(ctx, shared, name)
}

// referencedDirect builds the graph from direct reads (S22): a pass over
// the cache only proposes a removal.
func referencedDirect(ctx context.Context, shared store.SharedStore, name string) (bool, error) {
	vols, err := shared.SharedVolumes().ListDirect(ctx)
	if err != nil {
		return true, fmt.Errorf("read the volumes for %s: %w", name, err)
	}

	layers, err := shared.SharedLayers().ListDirect(ctx)
	if err != nil {
		return true, fmt.Errorf("read the layers for %s: %w", name, err)
	}

	snaps, err := shared.SnapshotLayers().ListDirect(ctx)
	if err != nil {
		return true, fmt.Errorf("read the snapshots for %s: %w", name, err)
	}

	unresolved, err := shared.SnapshotLayers().UnresolvedDirect(ctx)
	if err != nil {
		return true, fmt.Errorf("read the snapshots for %s: %w", name, err)
	}

	// What the snapshots name is not known: the layer stays.
	if _, ok := unresolvedSnapshot(vols, layers, unresolved); ok {
		return true, nil
	}

	return Build(vols, layers, snaps).Referenced(name), nil
}

func keep(ctx context.Context, shared store.SharedStore, name string) error {
	_, err := shared.SharedLayers().Update(ctx, name, func(layer *crdv1alpha1.SharedLayer) (bool, error) {
		if !layer.Spec.Removing || layer.Spec.RemoveConfirmed {
			return false, nil
		}

		layer.Spec.Removing = false

		return true, nil
	})
	if err != nil {
		return fmt.Errorf("clear removing on %s: %w", name, err)
	}

	return nil
}

// confirm sets removeConfirmed, unless removing was cleared meanwhile by
// a removal that found a reference.
func confirm(ctx context.Context, shared store.SharedStore, name string) (Removal, error) {
	layer, err := shared.SharedLayers().Update(ctx, name, func(layer *crdv1alpha1.SharedLayer) (bool, error) {
		if !layer.Spec.Removing || layer.Spec.RemoveConfirmed {
			return false, nil
		}

		layer.Spec.RemoveConfirmed = true

		return true, nil
	})
	if err != nil {
		return Kept, fmt.Errorf("confirm the removal of %s: %w", name, err)
	}

	if layer.Spec.RemoveConfirmed {
		return Confirmed, nil
	}

	return Kept, nil
}

// ErrReferenceRefused: a reference to a layer was written that S22 does
// not let stand; the caller undoes it and answers FAIL_IN_USE.
var ErrReferenceRefused = errors.New("layer reference refused")

// ErrHeldByMerge: the reference was refused because a merge record
// holds the layer; the error is ErrReferenceRefused too. A take waits
// for the merge to be cancelled rather than fail (S25).
var ErrHeldByMerge = errors.New("held by a merge")

// Check is what a reference write asks of the layers it references.
type Check struct {
	// Layers are the layers the new object references.
	Layers []string
	// Chain, when set, is the chain the new object lists: each entry's
	// backing must be the entry below it, the bottom's empty.
	Chain []crdv1alpha1.SharedChainEntry
	// Volume is the volume a merge record may name.
	Volume string
	// Freezing are layers that may still be Freezing: the one the
	// reference write froze itself (5.1).
	Freezing []string
}

// CheckReferences is the reference side of S22: after a write that adds a
// reference to layers, a direct read of each. The write stands only if
// each layer exists, is Ready, is not removing, carries no merge record of
// another volume, and the chain is consistent with the backing links.
func CheckReferences(ctx context.Context, shared store.SharedStore, check *Check) error {
	read := map[string]crdv1alpha1.SharedLayer{}

	names := append(append([]string{}, check.Layers...), chainLayers(check.Chain)...)
	for _, name := range names {
		if _, ok := read[name]; ok {
			continue
		}

		layer, err := shared.SharedLayers().GetDirect(ctx, name)
		if errors.Is(err, store.ErrNotFound) {
			return fmt.Errorf("%w: layer %s is gone", ErrReferenceRefused, name)
		}

		if err != nil {
			return fmt.Errorf("read layer %s: %w", name, err)
		}

		err = usable(&layer, check)
		if err != nil {
			return err
		}

		read[name] = layer
	}

	err := consistent(check.Chain, read)
	if err != nil {
		return err
	}

	return CheckSegment(ctx, shared, check.Chain, check.Volume)
}

// CheckSegment checks a chain against the chains the volumes record, read
// directly: every other volume that lists a layer of the chain lists the
// same layers below it. The backing links alone do not do: a chain built
// from a broken link is consistent with that link, and on stand run Z5 a
// restore of a layer whose backing the result of a commit had cleared
// built a chain of that layer alone, which read zeros where the volume
// it came from read its older data. A layer's chain never differs
// between volumes, since a commit runs only on a segment one volume
// holds (S15). self is the volume the chain is written for.
func CheckSegment(ctx context.Context, shared store.SharedStore, chain []crdv1alpha1.SharedChainEntry, self string) error {
	if len(chain) == 0 {
		return nil
	}

	vols, err := shared.SharedVolumes().ListDirect(ctx)
	if err != nil {
		return fmt.Errorf("read the volumes: %w", err)
	}

	return segmentsAgree(chain, vols, self)
}

func segmentsAgree(chain []crdv1alpha1.SharedChainEntry, vols []crdv1alpha1.SharedVolume, self string) error {
	want := chainLayers(chain)

	for i := range vols {
		vol := &vols[i]
		if vol.Name == self {
			continue
		}

		recorded := chainLayers(vol.Spec.Chain)

		for depth, name := range recorded {
			under := slices.Index(want, name)
			if under < 0 || slices.Equal(recorded[:depth], want[:under]) {
				continue
			}

			return fmt.Errorf("%w: the chain lists %v under %s, volume %s records %v", ErrReferenceRefused,
				want[:under], name, vol.Name, recorded[:depth])
		}
	}

	return nil
}

func chainLayers(chain []crdv1alpha1.SharedChainEntry) []string {
	out := make([]string, 0, len(chain))
	for _, entry := range chain {
		out = append(out, entry.Layer)
	}

	return out
}

func usable(layer *crdv1alpha1.SharedLayer, check *Check) error {
	switch {
	case layer.Spec.Removing || layer.DeletionTimestamp != nil:
		return fmt.Errorf("%w: layer %s is being removed", ErrReferenceRefused, layer.Name)
	case layer.Status.Phase != crdv1alpha1.SharedLayerPhaseReady && !freezingAllowed(layer, check):
		return fmt.Errorf("%w: layer %s is not Ready (%q)", ErrReferenceRefused, layer.Name, layer.Status.Phase)
	case layer.Spec.Merge != nil && layer.Spec.Merge.Volume != check.Volume:
		return fmt.Errorf("%w: layer %s is %w of %s", ErrReferenceRefused, layer.Name, ErrHeldByMerge, layer.Spec.Merge.Volume)
	}

	return nil
}

func freezingAllowed(layer *crdv1alpha1.SharedLayer, check *Check) bool {
	if layer.Status.Phase != "" && layer.Status.Phase != crdv1alpha1.SharedLayerPhaseFreezing {
		return false
	}

	return slices.Contains(check.Freezing, layer.Name)
}

func consistent(chain []crdv1alpha1.SharedChainEntry, read map[string]crdv1alpha1.SharedLayer) error {
	below := ""

	for _, entry := range chain {
		layer := read[entry.Layer]
		if layer.Spec.Backing != below || layer.Spec.ID != entry.ID || layer.Spec.LVName != entry.LVName {
			return fmt.Errorf("%w: the chain does not match layer %s (backing %q, want %q)",
				ErrReferenceRefused, entry.Layer, layer.Spec.Backing, below)
		}

		below = entry.Layer
	}

	return nil
}

// ErrWritableLayer: a chain holds a layer whose LV is writable while no
// merge record names it (S5).
var ErrWritableLayer = errors.New("a layer of the chain is writable outside a merge")

// CheckGrant refuses a grant of a volume whose chain holds a layer the
// coordinator left with permission rw while no merge record names it: a
// lapse after a crash is closed before anything new maps it (S5). It
// also refuses a chain with a layer being removed (S22): a volume whose
// reference check failed, a restore's left behind among them, is never
// mapped over extents the removal frees.
func CheckGrant(chain []crdv1alpha1.SharedChainEntry, layers map[string]crdv1alpha1.SharedLayer) error {
	for _, entry := range chain {
		layer, ok := layers[entry.Layer]
		if !ok {
			return fmt.Errorf("%w: layer %s is unknown", ErrWritableLayer, entry.Layer)
		}

		if layer.Spec.Removing || layer.Spec.RemoveConfirmed || layer.DeletionTimestamp != nil {
			return fmt.Errorf("%w: layer %s is being removed", ErrReferenceRefused, entry.Layer)
		}

		if layer.Status.Permission == crdv1alpha1.SharedLayerPermissionReadWrite && layer.Spec.Merge == nil {
			return fmt.Errorf("%w: %s", ErrWritableLayer, entry.Layer)
		}
	}

	return nil
}
