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

package coordinator

import (
	"context"
	"fmt"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/naming"
)

// growthOpen reports whether the coordinator extends the layer for its
// merge record: the record makes it a commit's base, the controller did
// not ask its growth closed, and it was not closed
// (docs/shared-lun-snapshots.md S25).
func growthOpen(item *crdv1alpha1.SharedLayer) bool {
	rec := item.Spec.Merge

	return rec != nil && rec.Role == crdv1alpha1.SharedLayerMergeRoleBase && !rec.CloseGrowth &&
		item.Status.GrowthClosedEpoch < rec.Epoch
}

// closeGrowth closes the growth of a commit's base under its record once
// the controller asked for it (S25), each step in a later update than the
// one before: the LV's final size, then a raised writeGeneration, then
// growthClosedEpoch with the record's epoch. No extension under the
// record runs any more: growthOpen is false from the request on, and a
// pass runs one command at a time. A pass that stops between the raise
// and the epoch raises the generation once more on the next; a higher
// generation only revives a daemon once more.
func (c *Coordinator) closeGrowth(ctx context.Context, item *crdv1alpha1.SharedLayer, lvs lvSet) error {
	rec := item.Spec.Merge
	if rec == nil || rec.Role != crdv1alpha1.SharedLayerMergeRoleBase || !rec.CloseGrowth ||
		item.Status.GrowthClosedEpoch >= rec.Epoch {
		return nil
	}

	if info, ok := lvs[item.Spec.LVName]; ok && item.Status.PhysicalSizeKib != info.SizeKib {
		err := c.setLayer(ctx, item, func(status *crdv1alpha1.SharedLayerStatus) {
			status.PhysicalSizeKib = info.SizeKib
		})
		if err != nil {
			return err
		}
	}

	err := c.setLayer(ctx, item, func(status *crdv1alpha1.SharedLayerStatus) { status.WriteGeneration++ })
	if err != nil {
		return err
	}

	return c.setLayer(ctx, item, func(status *crdv1alpha1.SharedLayerStatus) {
		status.GrowthClosedEpoch = max(status.GrowthClosedEpoch, rec.Epoch)
	})
}

// extendBase grows the LV of a commit's base to what the writer the
// record names asks for in its layers[] report, apart from the top's
// (8.2), never past the cap of the volume the merge runs in, and records
// the LV's size and the base's allocation. The volumes' requests were
// served before it in the pass: a paused guest costs more than a paused
// job.
func (c *Coordinator) extendBase(ctx context.Context, space *crdv1alpha1.SharedSpace, devs []string,
	item *crdv1alpha1.SharedLayer, lvs lvSet,
) error {
	if !growthOpen(item) {
		return nil
	}

	info, ok := lvs[item.Spec.LVName]
	if !ok {
		return nil
	}

	report, capKib, err := c.baseReport(ctx, item)
	if err != nil {
		return err
	}

	target := report.RequestedPhysicalSizeKib
	if capKib > 0 {
		target = min(target, capKib)
	}

	size := info.SizeKib

	if size < target {
		what := fmt.Sprintf("lvextend %s to %d KiB", info.Name, target)

		err = c.write(ctx, space, devs, what, func(ctx context.Context) error {
			return c.cfg.LVM.LVExtend(ctx, space.Spec.VGName, devs, info.Name, target)
		})
		if err != nil {
			return fmt.Errorf("%s: %w", what, err)
		}

		size = target
		// The rest of the pass sees the LV at its new size.
		info.SizeKib = size
		lvs[item.Spec.LVName] = info
	}

	st := item.Status
	if st.PhysicalSizeKib == size && st.AllocatedKib >= report.AllocatedKib {
		return nil
	}

	return c.setLayer(ctx, item, func(status *crdv1alpha1.SharedLayerStatus) {
		status.PhysicalSizeKib = size
		status.AllocatedKib = max(status.AllocatedKib, report.AllocatedKib)
	})
}

// baseReport is what the writer named by the base's record reports of
// the base, and the cap of the merge's volume; nothing while the volume
// is gone.
func (c *Coordinator) baseReport(ctx context.Context, item *crdv1alpha1.SharedLayer,
) (crdv1alpha1.ResourceSharedLayerStatus, int64, error) {
	rec := item.Spec.Merge
	out := crdv1alpha1.ResourceSharedLayerStatus{ID: item.Spec.ID}

	var vol crdv1alpha1.SharedVolume

	err := c.cfg.Client.Get(ctx, client.ObjectKey{Name: rec.Volume}, &vol)
	if apierrors.IsNotFound(err) {
		return out, 0, nil
	}

	if err != nil {
		return out, 0, fmt.Errorf("read the shared volume %s: %w", rec.Volume, err)
	}

	var list crdv1alpha1.ResourceList

	err = c.cfg.Client.List(ctx, &list)
	if err != nil {
		return out, 0, fmt.Errorf("list resources: %w", err)
	}

	for i := range list.Items {
		res := &list.Items[i]
		if !naming.Same(res.Spec.ResourceDefinitionName, vol.Spec.ResourceDefinition) || res.Spec.NodeName != rec.Node {
			continue
		}

		for j := range res.Status.Shared {
			shared := &res.Status.Shared[j]
			if shared.VolumeNumber != vol.Spec.VolumeNumber {
				continue
			}

			for _, reported := range shared.Layers {
				if reported.ID == item.Spec.ID {
					out.RequestedPhysicalSizeKib = max(out.RequestedPhysicalSizeKib, reported.RequestedPhysicalSizeKib)
					out.AllocatedKib = max(out.AllocatedKib, reported.AllocatedKib)
				}
			}
		}
	}

	return out, vol.Spec.MaxPhysicalSizeKib, nil
}
