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

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
)

// ErrDeviceNotBlank refuses to initialise a device that carries any
// signature other than the one an interrupted initialisation left.
var ErrDeviceNotBlank = errors.New("the device is not blank")

// errNoClaim means the space has no recorded PV UUID or device to
// initialise with: the claim of 4.3 did not finish.
var errNoClaim = errors.New("the space records no device or PV UUID to initialise")

// lvmLabel is blkid's type of a PV label.
const lvmLabel = "LVM2_member"

// initialize puts the volume group on the LUN, once, on the node named by
// the claim of 4.3: pvcreate with the UUID recorded before anything
// touched the disk, then vgcreate, with no --force anywhere. A device
// with any signature is refused, except a PV label with exactly the
// recorded UUID and no VG, which is what a node that died between the two
// commands left behind; then it continues with vgcreate.
func (c *Coordinator) initialize(ctx context.Context, space *crdv1alpha1.SharedSpace) error {
	dev := space.Annotations[crdv1alpha1.SharedSpaceInitDeviceAnnotation]
	if dev == "" || len(space.Status.PVUUIDs) != 1 {
		return fmt.Errorf("initialise %s: %w", space.Name, errNoClaim)
	}

	pvUUID := space.Status.PVUUIDs[0]

	labelled, err := c.checkBlank(ctx, dev, pvUUID)
	if err != nil {
		return err
	}

	if !labelled {
		err = c.unguarded(ctx, func(ctx context.Context) error { return c.cfg.LVM.PVCreate(ctx, dev, pvUUID) })
		if err != nil {
			return fmt.Errorf("pvcreate %s: %w", dev, err)
		}
	}

	err = c.unguarded(ctx, func(ctx context.Context) error { return c.cfg.LVM.VGCreate(ctx, space.Spec.VGName, dev) })
	if err != nil {
		return fmt.Errorf("vgcreate %s: %w", space.Spec.VGName, err)
	}

	info, err := c.cfg.LVM.ReadVG(ctx, space.Spec.VGName, []string{dev})
	if err != nil {
		return fmt.Errorf("read the new volume group %s: %w", space.Spec.VGName, err)
	}

	err = c.updateSpace(ctx, func(fresh *crdv1alpha1.SharedSpace) bool {
		fresh.Status.VGUUID = info.UUID
		fresh.Status.ExtentSizeKib = info.ExtentSizeKib
		fresh.Status.TotalCapacity = info.SizeKib
		fresh.Status.FreeCapacity = info.FreeKib
		meta.SetStatusCondition(&fresh.Status.Conditions, metav1.Condition{
			Type: crdv1alpha1.SharedSpaceConditionInitialized, Status: metav1.ConditionTrue,
			Reason: "Initialized", Message: "initialised by " + c.cfg.Node + " on " + dev,
		})

		return true
	})
	if err != nil {
		return err
	}

	space.Status.VGUUID = info.UUID

	return c.record(ctx, space, []string{dev})
}

// checkBlank refuses a device with a signature. It reports true when the
// device carries the recorded PV label and no VG: a resumable leftover.
func (c *Coordinator) checkBlank(ctx context.Context, dev, pvUUID string) (bool, error) {
	signature, err := c.cfg.LVM.Signature(ctx, dev)
	if err != nil {
		return false, fmt.Errorf("probe %s: %w", dev, err)
	}

	if signature == "" {
		return false, nil
	}

	if signature == lvmLabel {
		pvs, err := c.cfg.LVM.PVs(ctx, []string{dev})
		if err != nil {
			return false, fmt.Errorf("read the PV label on %s: %w", dev, err)
		}

		if len(pvs) == 1 && pvs[0].UUID == pvUUID && pvs[0].VGName == "" {
			return true, nil
		}
	}

	c.setCondition(ctx, crdv1alpha1.SharedSpaceConditionInitialized, metav1.ConditionFalse, "DeviceNotBlank",
		fmt.Sprintf("%s on %s carries a %s signature; blockstor initialises only a blank device "+
			"(docs/shared-lun.md 4.3)", dev, c.cfg.Node, signature))

	return false, fmt.Errorf("%s carries %s: %w", dev, signature, ErrDeviceNotBlank)
}

// unguarded runs an initialisation command, which writes no metadata of an
// existing volume group and so has nothing to compare, under the deadline
// and the command timeout.
func (c *Coordinator) unguarded(ctx context.Context, command func(ctx context.Context) error) error {
	if !c.deadline.Allows(c.cfg.Timings.CommandTimeout) {
		return ErrDeadline
	}

	cmdCtx, cancel := context.WithTimeout(ctx, c.cfg.Timings.CommandTimeout)
	defer cancel()

	return command(cmdCtx)
}
