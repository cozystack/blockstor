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

package coordinator

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/naming"
	"github.com/cozystack/blockstor/pkg/sharedlun/layer"
	"github.com/cozystack/blockstor/pkg/sharedlun/thin"
	"github.com/cozystack/blockstor/pkg/sharedlun/vg"
)

// SharedVolumeConditionRemoved is True once the coordinator removed the
// LV of a volume being deleted; the controller then drops the finalizer,
// so satellites need no write access to SharedVolume objects (section 11).
const SharedVolumeConditionRemoved = "Removed"

// lvSet is the LVs of the volume group by name.
type lvSet map[string]vg.LVInfo

// reconcileVolumes creates, extends and removes the LVs of the space's
// SharedVolumes (5.3). It returns how many KiB the growth requests of
// the space still lack after the pass.
func (c *Coordinator) reconcileVolumes(ctx context.Context, space *crdv1alpha1.SharedSpace, devs []string) (int64, error) {
	var list crdv1alpha1.SharedVolumeList

	err := c.cfg.Client.List(ctx, &list)
	if err != nil {
		return 0, fmt.Errorf("list shared volumes: %w", err)
	}

	lvs, err := c.lvs(ctx, space, devs)
	if err != nil {
		return 0, err
	}

	var (
		errs    []error
		openKib int64
	)

	starved := starvedWriters(list.Items, space.Name)

	for i := range list.Items {
		vol := &list.Items[i]
		if vol.Spec.SharedSpaceID != space.Name {
			continue
		}

		switch {
		case !vol.DeletionTimestamp.IsZero():
			err = c.removeVolume(ctx, space, devs, vol, lvs)
		case vol.Status.Phase == crdv1alpha1.SharedVolumePhaseReady:
			var lacking int64

			lacking, err = c.extendVolume(ctx, space, devs, vol, lvs)
			openKib += lacking

			if err == nil {
				err = c.createNextTop(ctx, space, devs, vol, lvs)
			}
		default:
			err = c.createVolume(ctx, space, devs, vol, lvs, starved)
		}

		if err != nil {
			errs = append(errs, fmt.Errorf("shared volume %s: %w", vol.Name, err))
		}

		if errors.Is(err, ErrMetadataInconsistent) || errors.Is(err, ErrDeadline) {
			break
		}
	}

	return openKib, errors.Join(errs...)
}

func (c *Coordinator) lvs(ctx context.Context, space *crdv1alpha1.SharedSpace, devs []string) (lvSet, error) {
	list, err := c.cfg.LVM.LVs(ctx, space.Spec.VGName, devs)
	if err != nil {
		return nil, fmt.Errorf("list the LVs of %s: %w", space.Spec.VGName, err)
	}

	out := lvSet{}
	for _, lv := range list {
		out[lv.Name] = lv
	}

	return out, nil
}

// createVolume is the create of 5.3: lvcreate inactive under a temporary
// name with the creating tag; creatingNode is written, and only once that
// write is acknowledged is the LV mapped here, wiped, and unmapped again;
// creatingNode is cleared, the LV renamed and tagged, the volume Ready.
func (c *Coordinator) createVolume(ctx context.Context, space *crdv1alpha1.SharedSpace, devs []string,
	vol *crdv1alpha1.SharedVolume, lvs lvSet, starved []string,
) error {
	if vol.Spec.Format == crdv1alpha1.SharedVolumeFormatQcow2 && c.cfg.Images == nil {
		return c.setVolume(ctx, vol, func(status *crdv1alpha1.SharedVolumeStatus) {
			status.Phase = crdv1alpha1.SharedVolumePhaseCreating
			meta.SetStatusCondition(&status.Conditions, metav1.Condition{
				Type: crdv1alpha1.SharedVolumeConditionCreated, Status: metav1.ConditionFalse, Reason: "NotServed",
				Message: "the coordinator's node has no blockstor-qsd pod to format qcow2 images",
			})
		})
	}

	final := topLV(vol)
	if lv, ok := lvs[final]; ok {
		return c.finishVolume(ctx, space, devs, vol, &lv)
	}

	tmp := creatingLV(final)
	if lv, ok := lvs[tmp]; ok {
		removed, err := c.removeLeftover(ctx, space, devs, vol, &lv)
		if !removed || err != nil {
			return err
		}
	}

	err := c.createLV(ctx, space, devs, vol, tmp, floorKib(vol), crdv1alpha1.SharedVolumeConditionCreated)
	if err != nil {
		return err
	}

	c.tookSpace(vol, starved)

	err = c.setVolume(ctx, vol, func(status *crdv1alpha1.SharedVolumeStatus) {
		status.Phase = crdv1alpha1.SharedVolumePhaseCreating
		status.CreatingNode = c.cfg.Node
	})
	if err != nil {
		return err
	}

	err = c.wipe(ctx, space, devs, vol, tmp)
	if err != nil {
		return err
	}

	err = c.setVolume(ctx, vol, func(status *crdv1alpha1.SharedVolumeStatus) { status.CreatingNode = "" })
	if err != nil {
		return err
	}

	return c.renameVolume(ctx, space, devs, vol, tmp, final)
}

// createLV is the lvcreate of sizeKib under the name tmp; one that ran
// and failed is recorded on the volume as condType False.
func (c *Coordinator) createLV(ctx context.Context, space *crdv1alpha1.SharedSpace, devs []string,
	vol *crdv1alpha1.SharedVolume, tmp string, sizeKib int64, condType string,
) error {
	var createErr error

	err := c.write(ctx, space, devs, "lvcreate "+tmp, func(ctx context.Context) error {
		createErr = c.cfg.LVM.LVCreate(ctx, space.Spec.VGName, devs, tmp, sizeKib, []string{vg.TagCreating})

		return createErr //nolint:wrapcheck // wrapped with the LV below
	})
	if err == nil {
		return nil
	}

	err = fmt.Errorf("lvcreate %s: %w", tmp, err)
	if createErr != nil {
		return errors.Join(err, c.createFailed(ctx, space, devs, vol, err, sizeKib, condType))
	}

	return err
}

// createFailed records why the LV of vol could not be created: the
// Created condition False with the reason, InsufficientSpace with the
// sizes when the volume group has less free space than the LV needs, and
// a Warning Event when the reason or its message changes. The volume's
// phase stays as it was; the create is tried again on the next pass.
func (c *Coordinator) createFailed(ctx context.Context, space *crdv1alpha1.SharedSpace, devs []string,
	vol *crdv1alpha1.SharedVolume, cause error, sizeKib int64, condType string,
) error {
	cond := metav1.Condition{
		Type: condType, Status: metav1.ConditionFalse,
		Reason: "LVCreateFailed", Message: cause.Error(), ObservedGeneration: nextTopGeneration(vol, condType),
	}

	// The free space as the volume group has it now; the recorded one
	// is of the last pass.
	free := space.Status.FreeCapacity

	info, err := c.cfg.LVM.ReadVG(ctx, space.Spec.VGName, devs)
	if err == nil {
		free = info.FreeKib
	}

	if free < sizeKib {
		cond.Reason = ReasonInsufficientSpace
		cond.Message = fmt.Sprintf("the LV needs %d KiB and volume group %s has %d KiB free: %s",
			sizeKib, space.Spec.VGName, free, cause.Error())
	}

	if conditionHolds(vol.Status.Conditions, &cond) {
		return nil
	}

	if c.cfg.Events != nil {
		c.cfg.Events.Eventf(vol, nil, corev1.EventTypeWarning, EventCreateFailed, "Create", "%s: %s", cond.Reason, cond.Message)
	}

	return c.setVolume(ctx, vol, func(status *crdv1alpha1.SharedVolumeStatus) {
		meta.SetStatusCondition(&status.Conditions, cond)
	})
}

// starvedWriters names the volumes of the space whose LV could not be
// extended: their writers wait for room (7.4).
func starvedWriters(vols []crdv1alpha1.SharedVolume, spaceID string) []string {
	var out []string

	for i := range vols {
		if vols[i].Spec.SharedSpaceID == spaceID &&
			meta.IsStatusConditionTrue(vols[i].Status.Conditions, crdv1alpha1.SharedVolumeConditionExtendFailed) {
			out = append(out, vols[i].Name)
		}
	}

	return out
}

// tookSpace records a Warning Event on a volume whose LV was created
// while writers of the space wait for room: no space is reserved for
// them (QN5), so the create may take what they wait for.
func (c *Coordinator) tookSpace(vol *crdv1alpha1.SharedVolume, starved []string) {
	if len(starved) == 0 || c.cfg.Events == nil {
		return
	}

	c.cfg.Events.Eventf(vol, nil, corev1.EventTypeWarning, EventSpaceTaken, "Create",
		"created %d KiB while %s wait for room to extend", floorKib(vol), strings.Join(starved, ", "))
}

// renameVolume gives the new LV its name and finishes the create.
func (c *Coordinator) renameVolume(ctx context.Context, space *crdv1alpha1.SharedSpace, devs []string,
	vol *crdv1alpha1.SharedVolume, tmp, final string,
) error {
	err := c.write(ctx, space, devs, "lvrename "+tmp+" "+final, func(ctx context.Context) error {
		return c.cfg.LVM.LVRename(ctx, space.Spec.VGName, devs, tmp, final)
	})
	if err != nil {
		return fmt.Errorf("lvrename %s: %w", tmp, err)
	}

	lvs, err := c.lvs(ctx, space, devs)
	if err != nil {
		return err
	}

	renamed, ok := lvs[final]
	if !ok {
		return fmt.Errorf("lvrename %s: %w", final, errLVMissing)
	}

	return c.finishVolume(ctx, space, devs, vol, &renamed)
}

// errLVMissing is an LV the coordinator expects and does not find.
var errLVMissing = errors.New("the LV is not in the volume group")

// wipe maps the new LV on this node, erases what an earlier volume left on
// its extents' first blocks, writes the qcow2 header of a thin volume,
// and unmaps it. A raw volume gets no more: a thick volume is not
// zeroed, as on a local LVM pool (N6); a thin one cannot leak, since
// unallocated clusters read as zeros.
func (c *Coordinator) wipe(ctx context.Context, space *crdv1alpha1.SharedSpace, devs []string,
	vol *crdv1alpha1.SharedVolume, name string,
) error {
	err := c.cfg.LVM.LVActivate(ctx, space.Spec.VGName, devs, name)
	if err != nil {
		return fmt.Errorf("activate %s: %w", name, err)
	}

	path := "/dev/" + space.Spec.VGName + "/" + name

	err = c.cfg.LVM.Wipe(ctx, path)
	if err != nil {
		return fmt.Errorf("wipe %s: %w", name, err)
	}

	if vol.Spec.Format == crdv1alpha1.SharedVolumeFormatQcow2 {
		err = c.cfg.Images.Format(ctx, path, vol.Spec.VirtualSizeKib<<kibShift)
		if err != nil {
			return fmt.Errorf("format %s: %w", name, err)
		}
	}

	err = c.cfg.LVM.LVDeactivate(ctx, space.Spec.VGName, devs, name)
	if err != nil {
		return fmt.Errorf("deactivate %s: %w", name, err)
	}

	return nil
}

// finishVolume tags the LV with what it holds, drops the creating tag,
// and sets the volume Ready. It also finishes a create interrupted after
// the rename.
func (c *Coordinator) finishVolume(ctx context.Context, space *crdv1alpha1.SharedSpace, devs []string,
	vol *crdv1alpha1.SharedVolume, info *vg.LVInfo,
) error {
	tags := []string{
		vg.TagDefinitionPrefix + vol.Spec.ResourceDefinition,
		vg.TagVolumePrefix + strconv.Itoa(int(vol.Spec.VolumeNumber)),
		vg.TagFormatPrefix + string(vol.Spec.Format),
	}
	if vol.Spec.Top != nil {
		tags = layer.TopTags(space.Name, vol.Spec.ResourceDefinition, vol.Spec.VolumeNumber, vol.Spec.Top.ID, parentID(vol))
	}

	err := c.tag(ctx, space, devs, info, tags)
	if err != nil {
		return err
	}

	return c.setVolume(ctx, vol, func(status *crdv1alpha1.SharedVolumeStatus) {
		status.Phase = crdv1alpha1.SharedVolumePhaseReady
		status.CreatingNode = ""

		if top := vol.Spec.Top; top != nil {
			status.Top = &crdv1alpha1.SharedVolumeTopStatus{ID: top.ID, LVUUID: info.UUID, PhysicalSizeKib: info.SizeKib}
		} else {
			status.LVUUID = info.UUID
			status.PhysicalSizeKib = info.SizeKib
		}

		meta.SetStatusCondition(&status.Conditions, metav1.Condition{
			Type: crdv1alpha1.SharedVolumeConditionCreated, Status: metav1.ConditionTrue,
			Reason: "Created", Message: "LV " + space.Spec.VGName + "/" + info.Name,
		})
	})
}

// removeLeftover handles the LV an interrupted create left (5.3): it may
// still be mapped on the node in creatingNode, with a late write queued
// there, so rule 2 applies. It is removed only when creatingNode is empty
// or names this node, which deactivates it first. It reports whether the
// leftover is gone.
func (c *Coordinator) removeLeftover(ctx context.Context, space *crdv1alpha1.SharedSpace, devs []string,
	vol *crdv1alpha1.SharedVolume, leftover *vg.LVInfo,
) (bool, error) {
	creating := vol.Status.CreatingNode
	if creating != "" && !naming.Same(creating, c.cfg.Node) {
		return false, c.setVolume(ctx, vol, func(status *crdv1alpha1.SharedVolumeStatus) {
			meta.SetStatusCondition(&status.Conditions, metav1.Condition{
				Type: crdv1alpha1.SharedVolumeConditionCreated, Status: metav1.ConditionFalse, Reason: "LeftoverMapped",
				Message: fmt.Sprintf("an interrupted create left %s, which node %s may still map; "+
					"waiting for it to come back or be fenced", leftover.Name, creating),
			})
		})
	}

	if leftover.Active {
		err := c.cfg.LVM.LVDeactivate(ctx, space.Spec.VGName, devs, leftover.Name)
		if err != nil {
			return false, fmt.Errorf("deactivate the leftover %s: %w", leftover.Name, err)
		}
	}

	err := c.write(ctx, space, devs, "lvremove "+leftover.Name, func(ctx context.Context) error {
		return c.cfg.LVM.LVRemove(ctx, space.Spec.VGName, devs, leftover.Name)
	})
	if err != nil {
		return false, fmt.Errorf("lvremove the leftover %s: %w", leftover.Name, err)
	}

	return true, c.setVolume(ctx, vol, func(status *crdv1alpha1.SharedVolumeStatus) { status.CreatingNode = "" })
}

// kibShift converts KiB to bytes.
const kibShift = 10

// extendVolume grows the LV to the larger of spec.physicalSizeKib and
// the largest size a thin volume's writer asks for, capped at
// maxPhysicalSizeKib when that is set (5.3, 6.3). It returns how many
// KiB the volume still lacks when the extension failed.
func (c *Coordinator) extendVolume(ctx context.Context, space *crdv1alpha1.SharedSpace, devs []string,
	vol *crdv1alpha1.SharedVolume, lvs lvSet,
) (int64, error) {
	final := topLV(vol)

	current, ok := lvs[final]
	if !ok {
		// Never re-created: the volume had data.
		return 0, c.setVolume(ctx, vol, func(status *crdv1alpha1.SharedVolumeStatus) {
			meta.SetStatusCondition(&status.Conditions, metav1.Condition{
				Type: crdv1alpha1.SharedVolumeConditionCreated, Status: metav1.ConditionFalse, Reason: "LVMissing",
				Message: "LV " + space.Spec.VGName + "/" + final + " of a Ready volume is not in the volume group",
			})
		})
	}

	target := floorKib(vol)

	var image growth

	if vol.Spec.Format == crdv1alpha1.SharedVolumeFormatQcow2 {
		var err error

		image, err = c.growth(ctx, vol)
		if err != nil {
			return 0, err
		}

		target = max(target, image.requestedKib)
	}

	if vol.Spec.MaxPhysicalSizeKib > 0 {
		target = min(target, vol.Spec.MaxPhysicalSizeKib)
	}

	size := current.SizeKib

	if size < target {
		lacking, err := c.growLV(ctx, space, devs, vol, final, target)
		if err != nil {
			return min(lacking, target-size), err
		}

		lvs, err = c.lvs(ctx, space, devs)
		if err != nil {
			return 0, err
		}

		size = lvs[final].SizeKib
	}

	if vol.Spec.Top != nil {
		return 0, c.settleTop(ctx, space, devs, vol, lvs[final], image.allocatedKib)
	}

	return 0, c.settle(ctx, vol, size, image.allocatedKib)
}

// growLV extends final to target KiB. An lvextend that failed is 7.4's
// ExtendFailed and leaves the whole growth lacking. One that succeeded
// while only the record of the metadata failed (ErrNotRecorded, D58) is
// no failed extension and lacks nothing: the pending note lets the next
// write record it. A command that did not run (the deadline, the check
// of the metadata) lacks the growth too.
func (c *Coordinator) growLV(ctx context.Context, space *crdv1alpha1.SharedSpace, devs []string,
	vol *crdv1alpha1.SharedVolume, final string, target int64,
) (int64, error) {
	var extendErr error

	extended := false
	what := fmt.Sprintf("lvextend %s to %d KiB", final, target)
	err := c.write(ctx, space, devs, what, func(ctx context.Context) error {
		extendErr = c.cfg.LVM.LVExtend(ctx, space.Spec.VGName, devs, final, target)
		extended = extendErr == nil

		return extendErr //nolint:wrapcheck // wrapped with the LV below
	})

	switch {
	case extendErr != nil:
		err = fmt.Errorf("%s: %w", what, err)

		return target, errors.Join(err, c.extendFailed(ctx, vol, err))
	case extended && err != nil:
		return 0, fmt.Errorf("%s: %w", what, err)
	case err != nil:
		return target, fmt.Errorf("%s: %w", what, err)
	}

	return 0, nil
}

// settle records the LV's size and, for a qcow2 volume, whether its
// image is full, writing only what changed. An ExtendFailed of an
// earlier pass is cleared: the LV has the size it needs.
func (c *Coordinator) settle(ctx context.Context, vol *crdv1alpha1.SharedVolume, sizeKib, allocatedKib int64) error {
	full := imageFull(vol, sizeKib, allocatedKib)
	failed := meta.IsStatusConditionTrue(vol.Status.Conditions, crdv1alpha1.SharedVolumeConditionExtendFailed)

	if vol.Status.PhysicalSizeKib == sizeKib && !failed && (full == nil || conditionHolds(vol.Status.Conditions, full)) {
		return nil
	}

	return c.setVolume(ctx, vol, func(status *crdv1alpha1.SharedVolumeStatus) {
		status.PhysicalSizeKib = sizeKib
		if full != nil {
			meta.SetStatusCondition(&status.Conditions, *full)
		}

		if failed {
			meta.SetStatusCondition(&status.Conditions, metav1.Condition{
				Type: crdv1alpha1.SharedVolumeConditionExtendFailed, Status: metav1.ConditionFalse,
				Reason: "Extended", Message: fmt.Sprintf("the LV has the %d KiB it needs", sizeKib),
			})
		}
	})
}

// extendFailed is 7.4: an extension that failed sets ExtendFailed on
// the volume, records a Warning Event on it when the condition turns
// True or its cause changes, and counts the failure. The volume's
// writer stays paused at its mark until a pass gets the space.
func (c *Coordinator) extendFailed(ctx context.Context, vol *crdv1alpha1.SharedVolume, cause error) error {
	extendFailures.WithLabelValues(vol.Name).Inc()

	cond := metav1.Condition{
		Type: crdv1alpha1.SharedVolumeConditionExtendFailed, Status: metav1.ConditionTrue,
		Reason: "LVExtendFailed", Message: cause.Error(),
	}

	if cur := meta.FindStatusCondition(vol.Status.Conditions, cond.Type); cur != nil &&
		cur.Status == cond.Status && cur.Reason == cond.Reason && cur.Message == cond.Message {
		return nil
	}

	if c.cfg.Events != nil {
		c.cfg.Events.Eventf(vol, nil, corev1.EventTypeWarning, EventExtendFailed, "Extend", "%s", cause.Error())
	}

	return c.setVolume(ctx, vol, func(status *crdv1alpha1.SharedVolumeStatus) {
		meta.SetStatusCondition(&status.Conditions, cond)
	})
}

// imageFull is the ImageFull condition of a qcow2 volume (4.3): True
// when the LV is at its cap and the image has written past the size of
// a fully allocated image, so leaked clusters take the headroom. Nil for
// a raw volume.
func imageFull(vol *crdv1alpha1.SharedVolume, sizeKib, allocatedKib int64) *metav1.Condition {
	if vol.Spec.Format != crdv1alpha1.SharedVolumeFormatQcow2 {
		return nil
	}

	cond := &metav1.Condition{
		Type: crdv1alpha1.SharedVolumeConditionImageFull, Status: metav1.ConditionFalse, Reason: "Room",
		Message: "the image fits in its cap",
	}

	fullKib := (thin.Measure(vol.Spec.VirtualSizeKib<<kibShift) + 1<<kibShift - 1) >> kibShift
	if vol.Spec.MaxPhysicalSizeKib > 0 && sizeKib >= vol.Spec.MaxPhysicalSizeKib && allocatedKib > fullKib {
		cond.Status, cond.Reason = metav1.ConditionTrue, "LeakedClusters"
		cond.Message = fmt.Sprintf("the LV is at its cap and the image has written %d KiB, %d KiB past a fully "+
			"allocated image; detach it and run qemu-img check -r leaks", allocatedKib, allocatedKib-fullKib)
	}

	return cond
}

// conditionHolds reports whether conds has want with its status and
// reason.
func conditionHolds(conds []metav1.Condition, want *metav1.Condition) bool {
	cur := meta.FindStatusCondition(conds, want.Type)

	return cur != nil && cur.Status == want.Status && cur.Reason == want.Reason &&
		cur.ObservedGeneration == want.ObservedGeneration
}

// growth is what the attachments of a qcow2 volume report.
type growth struct {
	requestedKib, allocatedKib int64
}

// growth is the largest requestedPhysicalSizeKib and allocatedKib any
// attachment of the volume reports.
func (c *Coordinator) growth(ctx context.Context, vol *crdv1alpha1.SharedVolume) (growth, error) {
	var list crdv1alpha1.ResourceList

	err := c.cfg.Client.List(ctx, &list)
	if err != nil {
		return growth{}, fmt.Errorf("list resources: %w", err)
	}

	var out growth

	for i := range list.Items {
		res := &list.Items[i]
		if !naming.Same(res.Spec.ResourceDefinitionName, vol.Spec.ResourceDefinition) {
			continue
		}

		for j := range res.Status.Shared {
			if shared := &res.Status.Shared[j]; shared.VolumeNumber == vol.Spec.VolumeNumber && measuredOnTop(vol, shared) {
				out.requestedKib = max(out.requestedKib, shared.RequestedPhysicalSizeKib)
				out.allocatedKib = max(out.allocatedKib, shared.AllocatedKib)
			}
		}
	}

	return out, nil
}

// removeVolume is the delete of 5.3: only when the object is being deleted
// and rule 2 holds, attach.nodes and attach.releasing empty and no other
// node possibly mapping the LV for a create.
func (c *Coordinator) removeVolume(ctx context.Context, space *crdv1alpha1.SharedSpace, devs []string,
	vol *crdv1alpha1.SharedVolume, lvs lvSet,
) error {
	if meta.IsStatusConditionTrue(vol.Status.Conditions, SharedVolumeConditionRemoved) {
		return nil
	}

	creating := vol.Status.CreatingNode
	if len(vol.Spec.Attach.Nodes) > 0 || len(vol.Spec.Attach.Releasing) > 0 ||
		(creating != "" && !naming.Same(creating, c.cfg.Node)) {
		return c.setVolume(ctx, vol, func(status *crdv1alpha1.SharedVolumeStatus) {
			status.Phase = crdv1alpha1.SharedVolumePhaseDeleting
			meta.SetStatusCondition(&status.Conditions, metav1.Condition{
				Type: SharedVolumeConditionRemoved, Status: metav1.ConditionFalse, Reason: "StillMapped",
				Message: "the LV stays until every node in attach.nodes and attach.releasing has let go or is fenced",
			})
		})
	}

	for _, name := range ownLVs(vol) {
		lv, ok := lvs[name]
		if !ok {
			continue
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
	}

	return c.setVolume(ctx, vol, func(status *crdv1alpha1.SharedVolumeStatus) {
		status.Phase = crdv1alpha1.SharedVolumePhaseDeleting
		status.CreatingNode = ""
		meta.SetStatusCondition(&status.Conditions, metav1.Condition{
			Type: SharedVolumeConditionRemoved, Status: metav1.ConditionTrue, Reason: "Removed",
			Message: "the LV was removed by " + c.cfg.Node,
		})
	})
}

// setVolume applies mutate to a fresh copy of the volume's status and
// writes it, retrying on conflict; vol gets the written status.
func (c *Coordinator) setVolume(ctx context.Context, vol *crdv1alpha1.SharedVolume,
	mutate func(*crdv1alpha1.SharedVolumeStatus),
) error {
	var fresh crdv1alpha1.SharedVolume

	return updateStatus(ctx, c.cfg.Client, "shared volume", &fresh, vol.Name,
		func() { mutate(&fresh.Status) }, func() { vol.Status = fresh.Status })
}

// updateStatus reads the object called name into fresh, applies mutate
// and writes its status, retrying on conflict; written runs once the
// write went through. An object that is gone needs no status.
func updateStatus(ctx context.Context, cli client.Client, kind string, fresh client.Object, name string,
	mutate, written func(),
) error {
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		err := cli.Get(ctx, client.ObjectKey{Name: name}, fresh)
		if err != nil {
			return err //nolint:wrapcheck // wrapped below
		}

		mutate()

		return cli.Status().Update(ctx, fresh)
	})
	if err == nil {
		written()

		return nil
	}

	if apierrors.IsNotFound(err) {
		return nil
	}

	return fmt.Errorf("update the status of %s %s: %w", kind, name, err)
}
