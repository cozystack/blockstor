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
	"fmt"
	"strings"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/qsd/dm"
	"github.com/cozystack/blockstor/pkg/qsd/supervisor"
	"github.com/cozystack/blockstor/pkg/sharedlun/thin"
	"github.com/cozystack/blockstor/pkg/sharedlun/vg"
)

// Mapper is this node's device-mapper, read and changed without LVM
// (pkg/qsd/dm).
type Mapper interface {
	List(ctx context.Context) ([]dm.Device, error)
	Table(ctx context.Context, name string) (string, error)
	WipeTable(ctx context.Context, name string) error
	Remove(ctx context.Context, name string) error
}

// lvmUUIDPrefix starts the dm UUID LVM gives an LV's device: the VG's
// and the LV's UUIDs follow, without their dashes.
const lvmUUIDPrefix = "LVM-"

// TearDownLost takes down this node's mappings of res's volumes on a
// space declared lost (docs/storage-pool-lost.md 4.2), with no LVM
// command and no I/O on the LUN. A qcow2 volume's daemon is killed and
// its record waited for, which the pod drops once the consumer's and the
// VDUSE devices are gone; then the LV's device gets the error table and
// is removed once closed. Devices are found by their dm UUID, not by
// name. It reports whether nothing of the volumes is left on the node.
func (a *Attacher) TearDownLost(ctx context.Context, res *crdv1alpha1.Resource) (bool, error) {
	vgName, vgUUID, err := a.lostSpaceOf(ctx, res)
	if err != nil {
		return false, err
	}

	var devices []dm.Device

	if a.DM != nil {
		devices, err = a.DM.List(ctx)
		if err != nil {
			return false, fmt.Errorf("list the device-mapper devices: %w", err)
		}
	}

	numbers, err := a.volumeNumbers(ctx, res)
	if err != nil {
		return false, err
	}

	done := true

	for _, vn := range numbers {
		gone, err := a.tearDownLostVolume(ctx, res.Spec.ResourceDefinitionName, vn, lostIDs{vgName: vgName, vgUUID: vgUUID}, devices)
		if err != nil {
			return false, err
		}

		done = done && gone
	}

	return done, nil
}

// lostIDs names a volume's devices on a lost space.
type lostIDs struct {
	vgName, vgUUID string
	// consumerUUID is the consumer device's dm UUID (consumerUUID), empty
	// for a volume whose object is gone.
	consumerUUID string
	// lvs are the volume's LVs: its own, its top and the layers of its
	// chain (docs/shared-lun-snapshots.md S3).
	lvs []lostLV
}

// lostLV is one LV of a volume: its name, and its UUID when known.
type lostLV struct {
	name, uuid string
}

// lv reports whether dev is one of the volume's LV devices: its dm UUID
// carries the space's VG UUID and the LV's UUID. With the LV's UUID
// unknown, as for a volume whose object is gone, the VG UUID and the
// LV's dm name.
func (ids lostIDs) lv(dev *dm.Device) bool {
	if ids.vgUUID == "" {
		return false
	}

	rest, ok := strings.CutPrefix(dev.UUID, lvmUUIDPrefix+noDashes(ids.vgUUID))
	if !ok {
		return false
	}

	for _, lv := range ids.lvs {
		if lv.uuid != "" && strings.HasPrefix(rest, noDashes(lv.uuid)) ||
			lv.uuid == "" && dev.Name == vg.DMName(ids.vgName, lv.name) {
			return true
		}
	}

	return false
}

// consumer reports whether dev is the qcow2 consumer's device of the
// volume, by its BSQ- UUID, or with the volume's object gone, by the
// space's part of it and the device's name.
func (ids lostIDs) consumer(dev *dm.Device, rdName string, vn int32) bool {
	if ids.vgUUID == "" {
		return false
	}

	if ids.consumerUUID != "" {
		return dev.UUID == ids.consumerUUID
	}

	return strings.HasPrefix(dev.UUID, supervisor.ConsumerUUIDPrefix+noDashes(ids.vgUUID)+"-") &&
		dev.Name == thin.DMName(rdName, vn)
}

func noDashes(uuid string) string { return strings.ReplaceAll(uuid, "-", "") }

// tearDownLostVolume takes one step of one volume's teardown and reports
// whether nothing of it is left.
func (a *Attacher) tearDownLostVolume(ctx context.Context, rdName string, vn int32, ids lostIDs, devices []dm.Device) (bool, error) {
	vol, found, err := a.volume(ctx, rdName, vn)
	if err != nil {
		return false, err
	}

	ids.lvs = []lostLV{{name: vg.LVName(rdName, vn)}}

	if found {
		ids.consumerUUID = consumerUUID(ids.vgUUID, vol)
		ids.lvs[0].uuid = vol.Status.LVUUID

		ids.lvs, err = a.lostChainLVs(ctx, vol, ids.lvs)
		if err != nil {
			return false, err
		}
	}

	recorded := false

	if a.Thin != nil {
		recorded, err = a.Thin.Purge(ctx, rdName, vn)
		if err != nil {
			return false, fmt.Errorf("purge the qcow2 volume %s/%d: %w", rdName, vn, err)
		}
	}

	if recorded {
		// The pod is tearing the consumer's and the VDUSE devices
		// down; the LV's device, which its daemon held, comes after.
		return false, nil
	}

	done := true

	for i := range devices {
		dev := &devices[i]

		if !ids.consumer(dev, rdName, vn) && !ids.lv(dev) {
			continue
		}

		gone, err := a.dropDevice(ctx, dev)
		if err != nil {
			return false, err
		}

		done = done && gone
	}

	return done, nil
}

// lostChainLVs adds vol's top and the layers of its chain to lvs, with
// the UUIDs their objects record: on a node, a volume's frozen layers
// are mapped read-only under its top (docs/shared-lun-snapshots.md 6.1).
// A layer mapped for several volumes is dropped with the first of them
// torn down: every volume of the space is lost.
func (a *Attacher) lostChainLVs(ctx context.Context, vol *crdv1alpha1.SharedVolume, lvs []lostLV) ([]lostLV, error) {
	if top := vol.Spec.Top; top != nil {
		uuid := ""
		if vol.Status.Top != nil && vol.Status.Top.ID == top.ID {
			uuid = vol.Status.Top.LVUUID
		}

		lvs = append(lvs, lostLV{name: top.LVName, uuid: uuid})
	}

	for _, entry := range vol.Spec.Chain {
		var item crdv1alpha1.SharedLayer

		err := a.Reader.Get(ctx, client.ObjectKey{Name: entry.Layer}, &item)
		if err != nil && !apierrors.IsNotFound(err) {
			return nil, fmt.Errorf("read shared layer %s: %w", entry.Layer, err)
		}

		lvs = append(lvs, lostLV{name: entry.LVName, uuid: item.Status.LVUUID})
	}

	return lvs, nil
}

// dropDevice puts the error target under a device of a lost space and
// removes it once nothing has it open. A consumer's device whose record
// the pod no longer has is one no one else tears down.
func (a *Attacher) dropDevice(ctx context.Context, dev *dm.Device) (bool, error) {
	table, err := a.DM.Table(ctx, dev.Name)
	if err != nil {
		return false, fmt.Errorf("read the table of %s: %w", dev.Name, err)
	}

	if !vg.KilledTable(table) {
		a.Log.Info("failing the I/O of a device of a lost space", "device", dev.Name, "uuid", dev.UUID)

		err = a.DM.WipeTable(ctx, dev.Name)
		if err != nil {
			return false, fmt.Errorf("fail the I/O of %s: %w", dev.Name, err)
		}
	}

	if dev.OpenCount > 0 {
		return false, nil
	}

	err = a.DM.Remove(ctx, dev.Name)
	if err != nil {
		return false, fmt.Errorf("remove %s: %w", dev.Name, err)
	}

	a.Log.Info("removed a device of a lost space", "device", dev.Name, "uuid", dev.UUID)

	return true, nil
}

// lostSpaceOf reads the VG name and UUID of the replica's space, without
// resolving its PVs: nothing is read of the LUN.
func (a *Attacher) lostSpaceOf(ctx context.Context, res *crdv1alpha1.Resource) (string, string, error) {
	pool, err := a.poolOf(ctx, res)
	if err != nil {
		return "", "", err
	}

	var sp crdv1alpha1.SharedSpace

	err = a.Client.Get(ctx, client.ObjectKey{Name: pool.Spec.SharedSpaceID}, &sp)
	if err != nil {
		return "", "", fmt.Errorf("get shared space %s: %w", pool.Spec.SharedSpaceID, err)
	}

	return sp.Spec.VGName, sp.Status.VGUUID, nil
}
