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
	"github.com/cozystack/blockstor/pkg/sharedlun/attach"
	"github.com/cozystack/blockstor/pkg/store"
)

// completed: the writer the records name reported, at the volume's
// current epoch, that the job of the volume's spec.merge completed.
func completed(vol *crdv1alpha1.SharedVolume, reports attach.Reports, m *Merge) bool {
	rep, ok := reports.Lookup(m.Node)
	if !ok || rep.Shared == nil || rep.Shared.ObservedEpoch != vol.Spec.Attach.Epoch {
		return false
	}

	job, want := rep.Shared.Merge, vol.Spec.Merge

	return job != nil && want != nil && job.State == crdv1alpha1.ResourceSharedMergeDone && job.Kind == want.Kind &&
		job.Layer == want.Layer && job.Into == want.Into
}

// dropped is the layer the result drops from the volume's chain: H for a
// stream, C for a commit.
func (m *Merge) dropped() string {
	if m.Kind == crdv1alpha1.SharedVolumeMergeStream {
		return m.Layer
	}

	return m.Into
}

// recordResult moves the record once the job completed (8.2, after the
// job), in this order: every snapshot that named C names H; the dropped
// layer gets the volume in its releasing at the next epoch (7.2); the
// volume's chain drops it and its spec.merge goes, under that epoch;
// then, when O is frozen, O's backing becomes H. The flow then clears
// the records once the writer reported the new epoch. Each write is one
// a pass can repeat. The chain's write decides: a cancel before it
// leaves a chain that still holds C under an O backed by C, which the
// records match, and the writes before it are harmless (a snapshot of C
// reads the same from H, a stale releasing drains); once it is written,
// the flow finishes O's backing whatever moved the epoch since
// (finishResult). Until O's backing is H, the chain [.., H, O] does not
// match the backing links, and a take or a restore of the volume is
// refused for that pass and retried (review r2 MINOR 7).
func recordResult(ctx context.Context, shared store.SharedStore, vol *crdv1alpha1.SharedVolume, m *Merge) error {
	if m.Kind == crdv1alpha1.SharedVolumeMergeCommit {
		err := repointSnapshots(ctx, shared, m.Into, m.Layer)
		if err != nil {
			return err
		}
	}

	next := vol.Spec.Attach.Epoch + 1
	drop := m.dropped()

	err := markReleasing(ctx, shared, drop, m.Volume, next)
	if err != nil {
		return err
	}

	_, err = shared.SharedVolumes().UpdateChain(ctx, m.Volume, func(fresh *crdv1alpha1.SharedVolume) (store.ChainWrite, bool, error) {
		out := store.ChainOf(fresh)
		out.Chain = slices.DeleteFunc(slices.Clone(fresh.Spec.Chain), func(e crdv1alpha1.SharedChainEntry) bool {
			return e.Layer == drop
		})
		out.Merge = nil
		// Written at the epoch planned: a write under the epoch since,
		// a cancel among them, moved it, and the epoch rule refuses this
		// one (S3).
		out.Attach = *fresh.Spec.Attach.DeepCopy()
		out.Attach.Epoch = next

		return out, true, nil
	})
	if err != nil {
		return fmt.Errorf("record the result of the merge of %s: %w", m.Volume, err)
	}

	return rebackAbove(ctx, shared, m)
}

// finishResult completes the result of a commit whose chain write went
// through, before the records go: O's backing becomes H. A chain that no
// longer lists C was written by the result alone; a stream has no O.
func finishResult(ctx context.Context, shared store.SharedStore, vol *crdv1alpha1.SharedVolume, m *Merge) error {
	if slices.ContainsFunc(vol.Spec.Chain, func(e crdv1alpha1.SharedChainEntry) bool { return e.Layer == m.Into }) {
		return nil
	}

	return rebackAbove(ctx, shared, m)
}

// repointSnapshots makes every snapshot that names dropped name kept instead,
// read directly: a snapshot the cache misses would keep dropped alive, which
// reads as kept does.
func repointSnapshots(ctx context.Context, shared store.SharedStore, dropped, kept string) error {
	refs, err := shared.SnapshotLayers().ListDirect(ctx)
	if err != nil {
		return fmt.Errorf("read the snapshots: %w", err)
	}

	type key struct{ definition, snapshot string }

	touched := map[key]bool{}

	for _, ref := range refs {
		if ref.Layer == dropped {
			touched[key{ref.Definition, ref.Snapshot}] = true
		}
	}

	var errs []error

	for snap := range touched {
		var layers []crdv1alpha1.SnapshotSharedLayer

		for _, ref := range refs {
			if ref.Definition != snap.definition || ref.Snapshot != snap.snapshot {
				continue
			}

			name := ref.Layer
			if name == dropped {
				name = kept
			}

			layers = append(layers, crdv1alpha1.SnapshotSharedLayer{VolumeNumber: ref.VolumeNumber, Layer: name})
		}

		err = shared.SnapshotLayers().Set(ctx, snap.definition, snap.snapshot, layers)
		if err != nil && !errors.Is(err, store.ErrNotFound) {
			errs = append(errs, fmt.Errorf("repoint the snapshot %s of %s to %s: %w", snap.snapshot, snap.definition, kept, err))
		}
	}

	return errors.Join(errs...)
}

// ErrRebackRefused: the result of a commit would make O's backing other
// than C's backing H; the backing links are what a restore builds its
// chain from, so a wrong one loses data silently (stand run Z5).
var ErrRebackRefused = errors.New("the layer above a commit is not rebacked")

// rebackAbove makes H the backing of a frozen O, whose header the commit
// rewrote. O's backing changes only from C to C's own backing, H, read
// directly: never to an empty or unknown layer.
func rebackAbove(ctx context.Context, shared store.SharedStore, m *Merge) error {
	if m.Above == "" {
		return nil
	}

	if m.Layer == "" || m.Into == "" {
		return fmt.Errorf("%w: the merge of %s does not name H and C for %s", ErrRebackRefused, m.Volume, m.Above)
	}

	// Rebacked already: C may be gone since.
	above, err := shared.SharedLayers().GetDirect(ctx, m.Above)
	if errors.Is(err, store.ErrNotFound) || err == nil && above.Spec.Backing == m.Layer {
		return nil
	}

	if err != nil {
		return fmt.Errorf("read %s: %w", m.Above, err)
	}

	top, err := shared.SharedLayers().GetDirect(ctx, m.Into)
	if err != nil {
		return fmt.Errorf("%w: read %s: %w", ErrRebackRefused, m.Into, err)
	}

	if top.Spec.Backing != m.Layer {
		return fmt.Errorf("%w: %s is backed by %q, not by %s", ErrRebackRefused, m.Into, top.Spec.Backing, m.Layer)
	}

	_, err = shared.SharedLayers().Update(ctx, m.Above, func(item *crdv1alpha1.SharedLayer) (bool, error) {
		switch item.Spec.Backing {
		case m.Layer:
			return false, nil
		case m.Into:
			item.Spec.Backing = m.Layer

			return true, nil
		}

		return false, fmt.Errorf("%w: %s is backed by %q, not by %s", ErrRebackRefused, m.Above, item.Spec.Backing, m.Into)
	})
	if err != nil {
		return fmt.Errorf("back %s by %s: %w", m.Above, m.Layer, err)
	}

	return nil
}

// markReleasing puts the volume in the layer's releasing since epoch
// (7.2), before the chain drops it, so that the layer never looks
// unheld.
func markReleasing(ctx context.Context, shared store.SharedStore, name, volume string, epoch int64) error {
	_, err := shared.SharedLayers().Update(ctx, name, func(item *crdv1alpha1.SharedLayer) (bool, error) {
		idx := slices.IndexFunc(item.Spec.Releasing, func(r crdv1alpha1.SharedLayerRelease) bool { return r.Volume == volume })
		if idx >= 0 {
			if item.Spec.Releasing[idx].SinceEpoch >= epoch {
				return false, nil
			}

			item.Spec.Releasing[idx].SinceEpoch = epoch

			return true, nil
		}

		item.Spec.Releasing = append(item.Spec.Releasing, crdv1alpha1.SharedLayerRelease{Volume: volume, SinceEpoch: epoch})

		return true, nil
	})
	if err != nil {
		return fmt.Errorf("mark %s released by %s: %w", name, volume, err)
	}

	return nil
}
