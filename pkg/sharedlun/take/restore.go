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

package take

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/sharedlun/attach"
	"github.com/cozystack/blockstor/pkg/sharedlun/layer"
	"github.com/cozystack/blockstor/pkg/sharedlun/thin"
	"github.com/cozystack/blockstor/pkg/store"
)

// LabelRestoredFrom marks a SharedVolume a restore created with the layer
// it was restored from: a retried restore finds its own volume by it, and
// the volume controller adopts it instead of creating one.
const LabelRestoredFrom = "blockstor.org/restored-from"

// ErrRestoreRefused: the restore cannot reference the layer (S22) or the
// target volume exists and is not this restore's; the call answers
// FAIL_IN_USE.
var ErrRestoreRefused = errors.New("shared restore refused")

// Target is the volume a restore creates. Owner, when set, is the
// definition the volume goes with: its deletion takes the volume.
type Target struct {
	Definition     string
	VolumeNumber   int32
	VirtualSizeKib int64
	Owner          *metav1.OwnerReference
}

// Restore creates the SharedVolume of target over the layer named
// (docs/shared-lun-snapshots.md S10): its chain is the layer's chain
// followed by the layer, its top a new pristine top. The reference is
// written first and checked after (S22); a refused check deletes the
// restore's own volume, made by this call or by an earlier try of the
// same restore that died before its undo, while its top was never
// granted a writer and its chain is the one the restore wrote. A retry
// of the same restore finds the volume it created and checks it again.
// The chain returned is the one the restore wrote, for Unrestore.
func Restore(ctx context.Context, shared store.SharedStore, from string, target *Target, random io.Reader,
) ([]crdv1alpha1.SharedChainEntry, error) {
	src, err := shared.SharedLayers().GetDirect(ctx, from)
	if errors.Is(err, store.ErrNotFound) {
		return nil, fmt.Errorf("%w: layer %s is gone", ErrRestoreRefused, from)
	}

	if err != nil {
		return nil, fmt.Errorf("read layer %s: %w", from, err)
	}

	chain, err := chainOf(ctx, shared, &src)
	if err != nil {
		return nil, err
	}

	name := store.SharedVolumeName(target.Definition, target.VolumeNumber)

	// A chain the backing links make shorter than the volumes record is
	// refused before anything is written: the restore would read zeros
	// where the source reads its older data (stand run Z5).
	err = layer.CheckSegment(ctx, shared, chain, name)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrRestoreRefused, err)
	}

	vol, err := newVolume(ctx, shared, &src, chain, target, random)
	if err != nil {
		return nil, err
	}

	err = shared.SharedVolumes().Create(ctx, vol)
	if errors.Is(err, store.ErrAlreadyExists) {
		err = ours(ctx, shared, name, from, chain)
	}

	if err != nil {
		return nil, fmt.Errorf("create shared volume %s: %w", name, err)
	}

	err = layer.CheckReferences(ctx, shared, &layer.Check{Chain: chain, Volume: name})
	if err == nil {
		return chain, nil
	}

	refused := fmt.Errorf("%w: %w", ErrRestoreRefused, err)

	// The volume is this restore's, made now or by an earlier try that
	// died before its undo; it is taken back unless a node was granted
	// it since.
	undoErr := takeBack(ctx, shared, name, from, chain)

	// A merge that holds the chain for another volume is cancelled and
	// kept off it until the retry (S25, HolderPending).
	cancelErr := layer.CancelForHolder(ctx, shared, chain, name, time.Now().Add(layer.MergeHoldFor))

	return nil, errors.Join(refused, undoErr, cancelErr)
}

// chainOf is the chain of a volume restored from src: the layers below
// src by their backing links, bottom first, then src.
func chainOf(ctx context.Context, shared store.SharedStore, src *crdv1alpha1.SharedLayer) ([]crdv1alpha1.SharedChainEntry, error) {
	chain := []crdv1alpha1.SharedChainEntry{{Layer: src.Name, ID: src.Spec.ID, LVName: src.Spec.LVName}}
	below := src.Spec.Backing

	for below != "" {
		if len(chain) >= crdv1alpha1.MaxChainEntries {
			return nil, fmt.Errorf("%w: the chain under %s is longer than %d", ErrRestoreRefused, src.Name, crdv1alpha1.MaxChainEntries)
		}

		next, err := shared.SharedLayers().GetDirect(ctx, below)
		if errors.Is(err, store.ErrNotFound) {
			return nil, fmt.Errorf("%w: layer %s under %s is gone", ErrRestoreRefused, below, src.Name)
		}

		if err != nil {
			return nil, fmt.Errorf("read layer %s: %w", below, err)
		}

		chain = append(chain, crdv1alpha1.SharedChainEntry{Layer: next.Name, ID: next.Spec.ID, LVName: next.Spec.LVName})
		below = next.Spec.Backing
	}

	slices.Reverse(chain)

	return chain, nil
}

func newVolume(ctx context.Context, shared store.SharedStore, src *crdv1alpha1.SharedLayer,
	chain []crdv1alpha1.SharedChainEntry, target *Target, random io.Reader,
) (*crdv1alpha1.SharedVolume, error) {
	space, err := shared.SharedSpaces().Get(ctx, src.Spec.SharedSpaceID)
	if err != nil {
		return nil, fmt.Errorf("read shared space %s: %w", src.Spec.SharedSpaceID, err)
	}

	topID, err := layer.NewID(random)
	if err != nil {
		return nil, err //nolint:wrapcheck // the id's own error
	}

	virtualKib := max(target.VirtualSizeKib, src.Spec.VirtualSizeKib)
	initialKib, maxKib := thin.Sizes(&space.Spec.Qcow2, space.Status.ExtentSizeKib, virtualKib)

	var owners []metav1.OwnerReference
	if target.Owner != nil {
		owners = []metav1.OwnerReference{*target.Owner}
	}

	return &crdv1alpha1.SharedVolume{
		ObjectMeta: metav1.ObjectMeta{
			Name:            store.SharedVolumeName(target.Definition, target.VolumeNumber),
			Labels:          map[string]string{LabelRestoredFrom: src.Name},
			Finalizers:      []string{crdv1alpha1.SharedVolumeFinalizer},
			OwnerReferences: owners,
		},
		Spec: crdv1alpha1.SharedVolumeSpec{
			SharedSpaceID:      src.Spec.SharedSpaceID,
			ResourceDefinition: target.Definition,
			VolumeNumber:       target.VolumeNumber,
			Format:             crdv1alpha1.SharedVolumeFormatQcow2,
			VirtualSizeKib:     virtualKib,
			PhysicalSizeKib:    initialKib,
			MaxPhysicalSizeKib: maxKib,
			Top:                &crdv1alpha1.SharedVolumeTop{ID: topID, LVName: layer.LVName(topID), PhysicalSizeKib: initialKib, Pristine: true},
			Chain:              chain,
		},
	}, nil
}

// Unrestore takes back the volume a restore from the layer named made
// for target, while its top was never granted a writer and its chain is
// still chain, the one Restore returned: the undo of a restore of
// several volumes when a later one is refused (S10, S22). The chain is
// not read again, so what became of the layer since does not change the
// undo (review r5 MINOR 8). A volume that is not that restore's, or is
// gone, is left as it is.
func Unrestore(ctx context.Context, shared store.SharedStore, from string, chain []crdv1alpha1.SharedChainEntry,
	target *Target,
) error {
	return takeBack(ctx, shared, store.SharedVolumeName(target.Definition, target.VolumeNumber), from, chain)
}

// takeBackTries bounds the reads of a take-back that keeps losing its
// delete to writes that leave the top never granted a writer: a status
// write,
// as the coordinator's, changes the resourceVersion the delete holds to.
const takeBackTries = 5

// takeBack deletes the volume name a restore from the layer named from
// made, on a direct read, while its top was never granted a writer and
// its chain is still chain, the one the restore wrote: an offline
// snapshot leaves a pristine top too, over a longer chain (review r4
// MINOR 7). The delete holds only while the volume is still the one
// read, so a grant written in between keeps it (review r2 MINOR 11). A
// delete that lost to another write reads the volume again (review r3
// MINOR 7). A volume that is not that restore's, granted, snapshotted,
// or gone, is left as it is.
func takeBack(ctx context.Context, shared store.SharedStore, name, from string,
	chain []crdv1alpha1.SharedChainEntry,
) error {
	for range takeBackTries {
		found, err := shared.SharedVolumes().GetDirect(ctx, name)
		if errors.Is(err, store.ErrNotFound) {
			return nil
		}

		if err != nil {
			return fmt.Errorf("read shared volume %s: %w", name, err)
		}

		if found.Labels[LabelRestoredFrom] != from || !attach.Unwritten(&found) ||
			!slices.Equal(found.Spec.Chain, chain) {
			return nil
		}

		err = shared.SharedVolumes().DeleteUnchanged(ctx, &found)
		if err == nil || errors.Is(err, store.ErrNotFound) {
			return nil
		}

		if !errors.Is(err, store.ErrChanged) {
			return fmt.Errorf("take back shared volume %s: %w", name, err)
		}
	}

	return fmt.Errorf("take back shared volume %s: %w %d times", name, store.ErrChanged, takeBackTries)
}

// ours accepts a volume of that name only when an earlier try of this
// restore created it.
func ours(ctx context.Context, shared store.SharedStore, name, from string, chain []crdv1alpha1.SharedChainEntry) error {
	found, err := shared.SharedVolumes().Get(ctx, name)
	if err != nil {
		return fmt.Errorf("read shared volume %s: %w", name, err)
	}

	if found.Labels[LabelRestoredFrom] != from || !found.DeletionTimestamp.IsZero() || !slices.Equal(found.Spec.Chain, chain) {
		return fmt.Errorf("%w: shared volume %s exists and is not this restore's", ErrRestoreRefused, name)
	}

	return nil
}
