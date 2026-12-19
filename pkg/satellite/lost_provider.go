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

package satellite

import (
	"context"

	"github.com/cockroachdb/errors"

	"github.com/cozystack/blockstor/pkg/storage"
)

// ErrPoolLost is the answer of every storage operation on a pool whose
// storage was declared lost (docs/storage-pool-lost.md 4.1).
var ErrPoolLost = errors.New("the storage pool was declared lost; nothing is created, resized or read on it")

// LostProvider stands for a pool whose storage was declared lost. It runs
// no command and reads no device: the volumes of the pool are absent, so
// their deletion and the deletion of their snapshots are done at once,
// as upstream takes the delete of an LV that is not there, and every
// other operation fails with ErrPoolLost. A volume that cannot be
// created is never attached, so its DRBD volume stays detached.
type LostProvider struct {
	kind string
}

var _ storage.Provider = LostProvider{}

// NewLostProvider returns the provider of a lost pool of kind.
func NewLostProvider(kind string) LostProvider { return LostProvider{kind: kind} }

// Kind implements storage.Provider.
func (p LostProvider) Kind() string { return p.kind }

// PoolStatus implements storage.Provider.
func (LostProvider) PoolStatus(context.Context) (storage.PoolStatus, error) {
	return storage.PoolStatus{}, ErrPoolLost
}

// CreateVolume implements storage.Provider.
func (LostProvider) CreateVolume(context.Context, storage.Volume) error { return ErrPoolLost }

// DeleteVolume implements storage.Provider: the volume is absent.
func (LostProvider) DeleteVolume(context.Context, storage.Volume) error { return nil }

// ResizeVolume implements storage.Provider.
func (LostProvider) ResizeVolume(context.Context, storage.Volume) error { return ErrPoolLost }

// VolumeStatus implements storage.Provider.
func (LostProvider) VolumeStatus(context.Context, storage.Volume) (storage.VolumeStatus, error) {
	return storage.VolumeStatus{}, ErrPoolLost
}

// CreateSnapshot implements storage.Provider.
func (LostProvider) CreateSnapshot(context.Context, storage.Snapshot) error { return ErrPoolLost }

// DeleteSnapshot implements storage.Provider: the snapshot volume is
// absent.
func (LostProvider) DeleteSnapshot(context.Context, storage.Snapshot) error { return nil }

// RestoreVolumeFromSnapshot implements storage.Provider.
func (LostProvider) RestoreVolumeFromSnapshot(context.Context, storage.Volume, storage.Snapshot) error {
	return ErrPoolLost
}
