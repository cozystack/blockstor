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
	"errors"
	"fmt"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/naming"
	"github.com/cozystack/blockstor/pkg/sharedlun/layer"
)

// SharedLayerConditionRemoved is True once the coordinator removed a
// confirmed layer's LV; the controller then drops the finalizer.
const SharedLayerConditionRemoved = "Removed"

// OrphanGrace is how long an LV of this phase stays after a direct read
// found nothing naming it, before the coordinator removes it
// (docs/shared-lun-snapshots.md S31). A create in flight is named by its
// volume's spec.nextTop or spec.top long before that.
const OrphanGrace = 15 * time.Minute

// reconcileLayers freezes the layers the controller made Ready (S5:
// permission r, layer tags) and removes the LVs of confirmed layers
// (S22), then sweeps the LVs of this phase that nothing names.
func (c *Coordinator) reconcileLayers(ctx context.Context, space *crdv1alpha1.SharedSpace, devs []string) error {
	var list crdv1alpha1.SharedLayerList

	err := c.cfg.Client.List(ctx, &list)
	if err != nil {
		return fmt.Errorf("list shared layers: %w", err)
	}

	lvs, err := c.lvs(ctx, space, devs)
	if err != nil {
		return err
	}

	var errs []error

	for i := range list.Items {
		item := &list.Items[i]
		if item.Spec.SharedSpaceID != space.Name {
			continue
		}

		if item.DeletionTimestamp.IsZero() {
			err = errors.Join(c.extendBase(ctx, space, devs, item, lvs), c.closeGrowth(ctx, item, lvs))
			if err == nil {
				err = c.freezeLayer(ctx, space, devs, item, lvs)
			}
		} else {
			err = c.removeLayer(ctx, space, devs, item, lvs)
		}

		if err != nil {
			errs = append(errs, fmt.Errorf("shared layer %s: %w", item.Name, err))
		}

		if errors.Is(err, ErrMetadataInconsistent) || errors.Is(err, ErrDeadline) {
			return errors.Join(errs...)
		}
	}

	return errors.Join(append(errs, c.sweepOrphans(ctx, space, devs, lvs))...)
}

// freezeLayer gives a Ready layer's LV the permission it should have
// (S5): rw while a rechecked merge record makes it a commit's base with
// its growth not asked closed, or the frozen layer above the commit's
// top; r otherwise. It gives the LV the layer's tags in place of a
// top's, and records what it set. A Freezing layer is left alone: its
// writer may still write it (5.2).
func (c *Coordinator) freezeLayer(ctx context.Context, space *crdv1alpha1.SharedSpace, devs []string,
	item *crdv1alpha1.SharedLayer, lvs lvSet,
) error {
	if item.Status.Phase != crdv1alpha1.SharedLayerPhaseReady {
		return nil
	}

	info, ok := lvs[item.Spec.LVName]
	if !ok {
		return nil
	}

	permission := crdv1alpha1.SharedLayerPermissionRead
	if writable(item) {
		permission = crdv1alpha1.SharedLayerPermissionReadWrite
	}

	if readOnly := permission == crdv1alpha1.SharedLayerPermissionRead; info.ReadOnly != readOnly {
		what := "lvchange --permission " + string(permission) + " " + info.Name

		err := c.write(ctx, space, devs, what, func(ctx context.Context) error {
			return c.cfg.LVM.LVPermission(ctx, space.Spec.VGName, devs, info.Name, readOnly)
		})
		if err != nil {
			return fmt.Errorf("permission %s on %s: %w", permission, info.Name, err)
		}
	}

	parent := ""
	if item.Spec.Backing != "" {
		_, parent, _ = layer.SplitObjectName(item.Spec.Backing)
	}

	add, del := layer.FreezeTags(info.Tags, space.Name, item.Spec.ID, parent)
	if len(add)+len(del) > 0 {
		err := c.write(ctx, space, devs, "lvchange --addtag/--deltag "+info.Name, func(ctx context.Context) error {
			return c.cfg.LVM.LVTags(ctx, space.Spec.VGName, devs, info.Name, add, del)
		})
		if err != nil {
			return fmt.Errorf("tag %s: %w", info.Name, err)
		}
	}

	st := item.Status
	if st.Permission == permission && st.LVUUID == info.UUID && st.PhysicalSizeKib == info.SizeKib {
		return nil
	}

	return c.setLayer(ctx, item, func(status *crdv1alpha1.SharedLayerStatus) {
		status.Permission = permission
		status.LVUUID = info.UUID
		status.PhysicalSizeKib = info.SizeKib
	})
}

// writable reports whether the layer's LV is to be writable for its
// merge (S5, 8.2): the record was rechecked (S25), and it makes the
// layer a commit's base whose growth was not asked closed, or the frozen
// layer above a commit's top. Every other layer, and every layer once
// its record goes, is read-only.
func writable(item *crdv1alpha1.SharedLayer) bool {
	rec := item.Spec.Merge
	if rec == nil || !rec.Rechecked {
		return false
	}

	switch rec.Role {
	case crdv1alpha1.SharedLayerMergeRoleBase:
		return !rec.CloseGrowth
	case crdv1alpha1.SharedLayerMergeRoleAbove:
		return true
	case crdv1alpha1.SharedLayerMergeRoleTop, crdv1alpha1.SharedLayerMergeRoleStreamed:
		return false
	}

	return false
}

// removeLayer removes the LV of a layer being deleted, only once the
// removal was confirmed on a direct read (S22) and every volume that
// dropped it confirmed the drop (7.2): no node may map it then (S13).
func (c *Coordinator) removeLayer(ctx context.Context, space *crdv1alpha1.SharedSpace, devs []string,
	item *crdv1alpha1.SharedLayer, lvs lvSet,
) error {
	if !item.Spec.RemoveConfirmed || len(item.Spec.Releasing) > 0 ||
		meta.IsStatusConditionTrue(item.Status.Conditions, SharedLayerConditionRemoved) {
		return nil
	}

	for _, name := range []string{item.Spec.LVName, creatingLV(item.Spec.LVName)} {
		err := c.removeLV(ctx, space, devs, lvs, name)
		if err != nil {
			return err
		}
	}

	return c.setLayer(ctx, item, func(status *crdv1alpha1.SharedLayerStatus) {
		status.Phase = crdv1alpha1.SharedLayerPhaseRemoving
		meta.SetStatusCondition(&status.Conditions, metav1.Condition{
			Type: SharedLayerConditionRemoved, Status: metav1.ConditionTrue, Reason: "Removed",
			Message: "the LV was removed by " + c.cfg.Node,
		})
	})
}

// removeLV unmaps an LV on this node and removes it; an absent one is
// gone already.
func (c *Coordinator) removeLV(ctx context.Context, space *crdv1alpha1.SharedSpace, devs []string,
	lvs lvSet, name string,
) error {
	lv, ok := lvs[name]
	if !ok {
		return nil
	}

	if lv.Active {
		err := c.cfg.LVM.LVDeactivate(ctx, space.Spec.VGName, devs, name)
		if err != nil {
			return fmt.Errorf("deactivate %s: %w", name, err)
		}
	}

	err := c.write(ctx, space, devs, "lvremove "+name, func(ctx context.Context) error {
		return c.cfg.LVM.LVRemove(ctx, space.Spec.VGName, devs, name)
	})
	if err != nil {
		return fmt.Errorf("lvremove %s: %w", name, err)
	}

	return nil
}

// sweepOrphans removes the LVs of this phase (bsl_*) that no volume's
// top or next top and no layer names, on a direct read, once they have
// been orphans for OrphanGrace (S31). While another node may still map
// an LV for a create (a volume's creatingNode names it), nothing is
// swept.
func (c *Coordinator) sweepOrphans(ctx context.Context, space *crdv1alpha1.SharedSpace, devs []string, lvs lvSet) error {
	var candidates []string

	for name := range lvs {
		if strings.HasPrefix(name, layer.LVPrefix) {
			candidates = append(candidates, name)
		}
	}

	if len(candidates) == 0 {
		c.orphanSince = nil

		return nil
	}

	named, busy, err := c.namedLVs(ctx, space.Name)
	if err != nil || busy {
		return err
	}

	now := c.clock()
	seen := map[string]time.Time{}

	var errs []error

	for _, name := range candidates {
		if named[name] {
			continue
		}

		since, ok := c.orphanSince[name]
		if !ok {
			since = now
		}

		if now.Sub(since) < OrphanGrace {
			seen[name] = since

			continue
		}

		c.cfg.Log.Info("removing an LV nothing names", "space", space.Name, "lv", name, "since", since)

		err = c.removeLV(ctx, space, devs, lvs, name)
		if err != nil {
			seen[name] = since

			errs = append(errs, err)
		}
	}

	c.orphanSince = seen

	return errors.Join(errs...)
}

// namedLVs reads the space's volumes and layers directly and returns the
// LV names they hold, and whether another node may be mapping an LV for
// a create.
func (c *Coordinator) namedLVs(ctx context.Context, spaceID string) (map[string]bool, bool, error) {
	var (
		vols   crdv1alpha1.SharedVolumeList
		layers crdv1alpha1.SharedLayerList
	)

	err := c.reader().List(ctx, &vols)
	if err != nil {
		return nil, false, fmt.Errorf("list shared volumes: %w", err)
	}

	err = c.reader().List(ctx, &layers)
	if err != nil {
		return nil, false, fmt.Errorf("list shared layers: %w", err)
	}

	named := map[string]bool{}
	add := func(name string) {
		named[name] = true
		named[creatingLV(name)] = true
	}

	for i := range vols.Items {
		vol := &vols.Items[i]
		if vol.Spec.SharedSpaceID != spaceID {
			continue
		}

		if creating := vol.Status.CreatingNode; creating != "" && !naming.Same(creating, c.cfg.Node) {
			return nil, true, nil
		}

		for _, name := range ownLVs(vol) {
			add(name)
		}

		for _, entry := range vol.Spec.Chain {
			add(entry.LVName)
		}
	}

	for i := range layers.Items {
		if layers.Items[i].Spec.SharedSpaceID == spaceID {
			add(layers.Items[i].Spec.LVName)
		}
	}

	return named, false, nil
}

// setLayer applies mutate to a fresh copy of the layer's status and
// writes it, retrying on conflict; item gets the written status.
func (c *Coordinator) setLayer(ctx context.Context, item *crdv1alpha1.SharedLayer,
	mutate func(*crdv1alpha1.SharedLayerStatus),
) error {
	var fresh crdv1alpha1.SharedLayer

	return updateStatus(ctx, c.cfg.Client, "shared layer", &fresh, item.Name,
		func() { mutate(&fresh.Status) }, func() { item.Status = fresh.Status })
}
