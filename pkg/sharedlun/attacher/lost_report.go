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

package attacher

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/naming"
	"github.com/cozystack/blockstor/pkg/qsd/dm"
	"github.com/cozystack/blockstor/pkg/qsd/supervisor"
	"github.com/cozystack/blockstor/pkg/sharedlun/thin"
)

// ReportLostLeftovers writes, for every space declared lost, what this
// node still has of it into status.lostLeftovers, and drops the node's
// entry once it has nothing (docs/storage-pool-lost.md 4.2). Devices are
// found by their dm UUID, VDUSE devices by the qsd records of the
// space's volumes. It reads nothing of the LUN.
func (a *Attacher) ReportLostLeftovers(ctx context.Context) error {
	var spaces crdv1alpha1.SharedSpaceList

	err := a.Client.List(ctx, &spaces)
	if err != nil {
		return fmt.Errorf("list shared spaces: %w", err)
	}

	var (
		devices []dm.Device
		records []string
		listed  bool
		errs    []error
	)

	for i := range spaces.Items {
		space := &spaces.Items[i]
		if space.Spec.Lost == nil {
			continue
		}

		if !listed {
			devices, records, err = a.nodeDevices(ctx)
			if err != nil {
				return err
			}

			listed = true
		}

		devices = a.sweepLost(ctx, space, devices)

		left, err := a.leftovers(ctx, space, devices, records)
		if err != nil {
			errs = append(errs, err)

			continue
		}

		errs = append(errs, a.writeLeftovers(ctx, space.Name, left))
	}

	return errors.Join(errs...)
}

// sweepLost removes every LV device of a lost space that nothing has
// open, and returns the devices left. The teardown of a replica drops
// its volumes' own LVs, top and chain (TearDownLost); a frozen layer
// mapped for a volume whose object is already gone, or for one torn
// down before its chain was known, is named by no replica, and the
// orphan sweep skips a lost space (docs/storage-pool-lost.md 4.2). A
// device still open belongs to a teardown in progress, which fails its
// I/O first; a device that cannot be removed is left for the next pass.
func (a *Attacher) sweepLost(ctx context.Context, space *crdv1alpha1.SharedSpace, devices []dm.Device) []dm.Device {
	vgUUID := noDashes(space.Status.VGUUID)
	if vgUUID == "" || a.DM == nil {
		return devices
	}

	left := make([]dm.Device, 0, len(devices))

	for i := range devices {
		dev := &devices[i]
		if dev.OpenCount > 0 || !strings.HasPrefix(dev.UUID, lvmUUIDPrefix+vgUUID) {
			left = append(left, *dev)

			continue
		}

		err := a.DM.Remove(ctx, dev.Name)
		if err != nil {
			a.Log.Info("cannot remove a closed device of a lost space yet", "device", dev.Name, "err", err.Error())
			left = append(left, *dev)

			continue
		}

		a.Log.Info("removed a closed device of a lost space", "space", space.Name, "device", dev.Name, "uuid", dev.UUID)
	}

	return left
}

// nodeDevices lists the node's device-mapper devices and its qsd pod's
// volume records.
func (a *Attacher) nodeDevices(ctx context.Context) ([]dm.Device, []string, error) {
	var (
		devices []dm.Device
		records thin.Records
		err     error
	)

	if a.DM != nil {
		devices, err = a.DM.List(ctx)
		if err != nil {
			return nil, nil, fmt.Errorf("list the device-mapper devices: %w", err)
		}
	}

	if a.Thin != nil {
		records, err = a.Thin.Records(ctx)
		if err != nil {
			return nil, nil, fmt.Errorf("list the qsd records: %w", err)
		}
	}

	return devices, records.Volumes, nil
}

// leftovers is what this node has of space: the dm UUIDs of its devices
// and the VDUSE devices of its volumes the qsd pod has records of.
func (a *Attacher) leftovers(ctx context.Context, space *crdv1alpha1.SharedSpace, devices []dm.Device, records []string,
) (crdv1alpha1.SharedSpaceLeftover, error) {
	left := crdv1alpha1.SharedSpaceLeftover{Node: a.Node}

	if vgUUID := noDashes(space.Status.VGUUID); vgUUID != "" {
		for i := range devices {
			uuid := devices[i].UUID
			if strings.HasPrefix(uuid, lvmUUIDPrefix+vgUUID) || strings.HasPrefix(uuid, supervisor.ConsumerUUIDPrefix+vgUUID+"-") {
				left.Devices = append(left.Devices, uuid)
			}
		}
	}

	if len(records) > 0 {
		var vols crdv1alpha1.SharedVolumeList

		err := a.Client.List(ctx, &vols)
		if err != nil {
			return left, fmt.Errorf("list shared volumes: %w", err)
		}

		for i := range vols.Items {
			vol := &vols.Items[i]
			name := thin.VDUSEName(vol.Spec.ResourceDefinition, vol.Spec.VolumeNumber)

			if vol.Spec.SharedSpaceID == space.Name && slices.Contains(records, name) {
				left.VDUSE = append(left.VDUSE, name)
			}
		}
	}

	slices.Sort(left.Devices)
	slices.Sort(left.VDUSE)

	return left, nil
}

// writeLeftovers puts the node's entry, or takes it away when the node
// has nothing of the space.
func (a *Attacher) writeLeftovers(ctx context.Context, spaceID string, left crdv1alpha1.SharedSpaceLeftover) error {
	none := len(left.Devices) == 0 && len(left.VDUSE) == 0

	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var space crdv1alpha1.SharedSpace

		err := a.Client.Get(ctx, client.ObjectKey{Name: spaceID}, &space)
		if err != nil {
			return err //nolint:wrapcheck // wrapped below
		}

		entries := space.Status.LostLeftovers
		idx := slices.IndexFunc(entries, func(e crdv1alpha1.SharedSpaceLeftover) bool { return naming.Same(e.Node, a.Node) })

		switch {
		case none && idx < 0:
			return nil
		case none:
			entries = slices.Delete(entries, idx, idx+1)
		case idx < 0:
			entries = append(entries, left)
		case equality.Semantic.DeepEqual(entries[idx], left):
			return nil
		default:
			entries[idx] = left
		}

		space.Status.LostLeftovers = entries

		return a.Client.Status().Update(ctx, &space)
	})
	if err != nil {
		return fmt.Errorf("report the leftovers of lost space %s: %w", spaceID, err)
	}

	return nil
}
