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

// ReportsOf reads the reports of a volume's nodes.
type ReportsOf func(ctx context.Context, vol *crdv1alpha1.SharedVolume) (attach.Reports, error)

// DrainReleasing removes from the layer's releasing every volume that
// confirmed the drop (7.2): the volume is gone, or every node it has
// attached or still releasing reported an observedEpoch or a
// releasedEpoch at or past the entry's sinceEpoch; a fenced node is in
// neither list. It
// reports whether entries are left.
func DrainReleasing(ctx context.Context, shared store.SharedStore, item *crdv1alpha1.SharedLayer, reportsOf ReportsOf,
) (bool, error) {
	var drained []crdv1alpha1.SharedLayerRelease

	for _, rel := range item.Spec.Releasing {
		done, err := confirmedDrop(ctx, shared, rel, reportsOf)
		if err != nil {
			return true, err
		}

		if done {
			drained = append(drained, rel)
		}
	}

	if len(drained) == 0 {
		return len(item.Spec.Releasing) > 0, nil
	}

	written, err := shared.SharedLayers().Update(ctx, item.Name, func(fresh *crdv1alpha1.SharedLayer) (bool, error) {
		before := len(fresh.Spec.Releasing)
		fresh.Spec.Releasing = slices.DeleteFunc(fresh.Spec.Releasing, func(r crdv1alpha1.SharedLayerRelease) bool {
			return slices.Contains(drained, r)
		})

		return len(fresh.Spec.Releasing) != before, nil
	})
	if errors.Is(err, store.ErrNotFound) {
		return false, nil
	}

	if err != nil {
		return true, fmt.Errorf("drain the releasing of %s: %w", item.Name, err)
	}

	return len(written.Spec.Releasing) > 0, nil
}

// confirmedDrop: the volume of the entry confirmed the drop.
func confirmedDrop(ctx context.Context, shared store.SharedStore, rel crdv1alpha1.SharedLayerRelease, reportsOf ReportsOf,
) (bool, error) {
	vol, err := shared.SharedVolumes().Get(ctx, rel.Volume)
	if errors.Is(err, store.ErrNotFound) {
		return true, nil
	}

	if err != nil {
		return false, fmt.Errorf("read the volume %s: %w", rel.Volume, err)
	}

	reports, err := reportsOf(ctx, &vol)
	if err != nil {
		return false, err
	}

	cur := &vol.Spec.Attach

	nodes := slices.Clone(cur.Nodes)
	for _, r := range cur.Releasing {
		nodes = append(nodes, r.Node)
	}

	// A fenced node left both lists (attach.Fence).
	for _, node := range nodes {
		rep, ok := reports.Lookup(node)
		if !ok || rep.Shared == nil ||
			(rep.Shared.ObservedEpoch < rel.SinceEpoch && rep.Shared.ReleasedEpoch < rel.SinceEpoch) {
			return false, nil
		}
	}

	return true, nil
}
