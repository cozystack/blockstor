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

// Package sharedlvm is the satellite's provider for the shared-LUN pool
// kinds SHARED_LVM and SHARED_LVM_QCOW2 (docs/shared-lun.md).
//
// On a shared pool the volume belongs to the shared space, not to the
// node: the LV is created, extended and removed only by the coordinator
// of the space, and a satellite only activates, refreshes and
// deactivates the LVs it is allowed to map. So this provider has no code
// that creates or removes an LV, and its DeleteVolume, which the
// satellite calls when a replica is deleted or toggled to diskless, is a
// deactivation.
//
// The satellite does not route a replica of a shared pool through this
// provider: the coordinator creates and extends the LVs, and
// pkg/sharedlun/attacher maps and unmaps them as the volume's attach
// value permits. The provider stays as the guard for any path that still
// reaches it: every operation that would touch the LUN reports
// ErrNotServed, and a deletion maps nothing, so it has nothing to do.
package sharedlvm

import (
	"context"
	"errors"
	"fmt"

	"github.com/cozystack/blockstor/pkg/storage"
)

// ErrNotServed is returned by every operation a shared pool cannot serve
// yet.
var ErrNotServed = errors.New("shared-LUN pools are not served yet")

// Provider is the satellite side of a shared-LUN pool.
type Provider struct {
	kind        string
	volumeGroup string
}

var _ storage.Provider = (*Provider)(nil)

// New returns the provider for a pool of kind (SHARED_LVM or
// SHARED_LVM_QCOW2) on volumeGroup.
func New(kind, volumeGroup string) *Provider {
	return &Provider{kind: kind, volumeGroup: volumeGroup}
}

// Kind returns the pool's provider kind.
func (p *Provider) Kind() string { return p.kind }

// PoolStatus fails until the coordinator stage reports the VG's
// capacity; the pool therefore reads as missing and is never placed on.
func (p *Provider) PoolStatus(context.Context) (storage.PoolStatus, error) {
	return storage.PoolStatus{}, fmt.Errorf("%w: capacity of volume group %s comes with the coordinator", ErrNotServed, p.volumeGroup)
}

// CreateVolume refuses: a shared LV is created by the coordinator of its
// space, never by the satellite of a replica.
func (p *Provider) CreateVolume(_ context.Context, vol storage.Volume) error {
	return fmt.Errorf("%w: %s/%d in volume group %s is created by the coordinator of its space",
		ErrNotServed, vol.ResourceName, vol.VolumeNumber, p.volumeGroup)
}

// DeleteVolume is a deactivation, never a removal: the LV goes only with
// its SharedVolume. No LV is ever activated by this provider yet, so
// there is nothing to deactivate and nothing is run.
func (*Provider) DeleteVolume(context.Context, storage.Volume) error {
	return nil
}

// ResizeVolume refuses: the coordinator extends a shared LV.
func (p *Provider) ResizeVolume(_ context.Context, vol storage.Volume) error {
	return fmt.Errorf("%w: %s/%d is extended by the coordinator of its space", ErrNotServed, vol.ResourceName, vol.VolumeNumber)
}

// VolumeStatus refuses until attaching is served.
func (*Provider) VolumeStatus(_ context.Context, vol storage.Volume) (storage.VolumeStatus, error) {
	return storage.VolumeStatus{}, fmt.Errorf("%w: %s/%d cannot be attached yet", ErrNotServed, vol.ResourceName, vol.VolumeNumber)
}

// CreateSnapshot refuses: shared pools have no snapshots
// (docs/shared-lun.md D16).
func (*Provider) CreateSnapshot(_ context.Context, snap storage.Snapshot) error {
	return fmt.Errorf("%w: snapshot %s: shared pools have no snapshots", ErrNotServed, snap.SnapshotName)
}

// DeleteSnapshot has nothing to delete: no snapshot is ever created.
func (*Provider) DeleteSnapshot(context.Context, storage.Snapshot) error {
	return nil
}

// RestoreVolumeFromSnapshot refuses: shared pools have no snapshots.
func (*Provider) RestoreVolumeFromSnapshot(_ context.Context, target storage.Volume, _ storage.Snapshot) error {
	return fmt.Errorf("%w: restore into %s/%d: shared pools have no snapshots", ErrNotServed, target.ResourceName, target.VolumeNumber)
}
