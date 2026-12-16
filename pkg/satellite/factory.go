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
	"strings"

	"github.com/cockroachdb/errors"

	"github.com/cozystack/blockstor/pkg/storage"
	"github.com/cozystack/blockstor/pkg/storage/file"
	"github.com/cozystack/blockstor/pkg/storage/lvm"
	"github.com/cozystack/blockstor/pkg/storage/sharedlvm"
	"github.com/cozystack/blockstor/pkg/storage/zfs"
)

// Upstream-LINSTOR provider kind string constants. Match the wire
// format `DesiredStoragePool.provider_kind` carries — keep them in
// sync with `pkg/api/v1.StoragePool.ProviderKind` strings.
const (
	ProviderKindLVM      = "LVM"
	ProviderKindLVMThin  = "LVM_THIN"
	ProviderKindZFS      = "ZFS"
	ProviderKindZFSThin  = "ZFS_THIN"
	ProviderKindFile     = "FILE"
	ProviderKindFileThin = "FILE_THIN"
	ProviderKindDiskless = "DISKLESS"

	ProviderKindSharedLVM      = "SHARED_LVM"
	ProviderKindSharedLVMQcow2 = "SHARED_LVM_QCOW2"
)

// Upstream LINSTOR property keys used to configure each provider
// kind. Mirrored verbatim so existing operators / piraeus-operator
// manifests round-trip.
const (
	propLvmVG        = "StorDriver/LvmVg"
	propThinPool     = "StorDriver/ThinPool"
	propZPool        = "StorDriver/ZPool"
	propZPoolThin    = "StorDriver/ZPoolThin"
	propFileDir      = "StorDriver/FileDir"
	propStorPoolName = "StorDriver/StorPoolName"
)

// ServedProviderKinds are the pool kinds NewProviderFromKind serves. The
// heartbeat reports them on the Node, so a pool of a kind an older
// satellite does not know is not created on its node (docs/shared-lun.md
// 11).
func ServedProviderKinds() []string {
	return []string{
		ProviderKindLVM, ProviderKindLVMThin, ProviderKindZFS, ProviderKindZFSThin,
		ProviderKindFile, ProviderKindFileThin, ProviderKindSharedLVM, ProviderKindSharedLVMQcow2,
		ProviderKindDiskless,
	}
}

// NewProviderFromKind instantiates the matching `storage.Provider`
// for the upstream-LINSTOR provider kind, reading kind-specific
// configuration from the props bag. Phase 10.5: replaces the
// satellite's startup-CLI-flag-only Provider registry with dynamic
// pool registration via `ApplyStoragePools`.
//
// Returns (nil, nil) for `DISKLESS` — that kind has no underlying
// storage and the satellite's reconciler short-circuits its volume
// path. Unknown kinds and missing-config-key cases return a wrapped
// error so the per-pool ApplyStoragePools result surfaces a
// readable message rather than a silent skip.
func NewProviderFromKind(kind string, props map[string]string, exec storage.Exec) (storage.Provider, error) {
	switch kind {
	case ProviderKindLVM:
		return newLVMThick(props, exec)
	case ProviderKindLVMThin:
		return newLVMThin(props, exec)
	case ProviderKindZFS:
		return newZFS(props, exec, false)
	case ProviderKindZFSThin:
		return newZFS(props, exec, true)
	case ProviderKindFile:
		return newFile(props, exec, false)
	case ProviderKindFileThin:
		return newFile(props, exec, true)
	case ProviderKindSharedLVM, ProviderKindSharedLVMQcow2:
		// The shared-LUN kinds never get an LVM provider that can
		// create or remove an LV: on a shared VG the LV is the only
		// copy, owned by the space, and the satellite's delete and
		// diskless-toggle paths call DeleteVolume (docs/shared-lun.md
		// 10.3, rows 1-2). The shared provider's delete deactivates.
		return newShared(kind, props)
	case ProviderKindDiskless:
		// DISKLESS pools never own local storage — they exist as
		// allocator targets only. Returning nil tells the caller
		// "valid kind, nothing to register".
		return nil, nil //nolint:nilnil // intentional: see comment
	}

	return nil, errors.Errorf("unknown provider kind %q", kind)
}

func newLVMThick(props map[string]string, exec storage.Exec) (storage.Provider, error) {
	vg := props[propLvmVG]
	if vg == "" {
		// Same generic-key fallback as newZFS: a real LINSTOR database
		// records the backing volume group under
		// `StorDriver/StorPoolName` and leaves the kind-specific
		// `StorDriver/LvmVg` blank, so an adopted LVM pool would
		// otherwise never register a provider.
		vg = props[propStorPoolName]
	}

	if vg == "" {
		return nil, errors.Errorf("LVM provider requires %q or %q in props", propLvmVG, propStorPoolName)
	}

	return lvm.NewThick(lvm.ThickConfig{VolumeGroup: vg}, exec), nil
}

func newShared(kind string, props map[string]string) (storage.Provider, error) {
	vg := props[propLvmVG]
	if vg == "" {
		vg = props[propStorPoolName]
	}

	if vg == "" {
		return nil, errors.Errorf("%s provider requires %q or %q in props", kind, propLvmVG, propStorPoolName)
	}

	return sharedlvm.New(kind, vg), nil
}

func newLVMThin(props map[string]string, exec storage.Exec) (storage.Provider, error) {
	vg := props[propLvmVG]
	thinPool := props[propThinPool]

	// Same generic-key fallback as newZFS / newLVMThick. A real LINSTOR
	// database records an LVM_THIN pool as `<vg>/<thinpool>` in the
	// single generic `StorDriver/StorPoolName` key and leaves both
	// kind-specific keys blank; split it so an adopted thin pool
	// registers instead of failing at cutover.
	vg, thinPool = fillLVMThinFromGeneric(vg, thinPool, props[propStorPoolName])

	if vg == "" {
		return nil, errors.Errorf("LVM_THIN provider requires %q or %q in props", propLvmVG, propStorPoolName)
	}

	if thinPool == "" {
		return nil, errors.Errorf("LVM_THIN provider requires %q, or %q as \"<vg>/<thinpool>\"", propThinPool, propStorPoolName)
	}

	return lvm.NewThin(lvm.ThinConfig{VolumeGroup: vg, ThinPool: thinPool}, exec), nil
}

// fillLVMThinFromGeneric fills whichever of (vg, thinPool) is still
// empty from LINSTOR's generic `StorDriver/StorPoolName` value, which
// an LVM_THIN pool records as `<vg>/<thinpool>` (or just `<vg>` when
// the thin pool lives under the kind-specific key).
func fillLVMThinFromGeneric(vg, thinPool, generic string) (string, string) {
	if generic == "" || (vg != "" && thinPool != "") {
		return vg, thinPool
	}

	genericVG, genericThin, hasSeparator := strings.Cut(generic, "/")
	if !hasSeparator {
		if vg == "" {
			vg = generic
		}

		return vg, thinPool
	}

	if vg == "" {
		vg = genericVG
	}

	if thinPool == "" {
		thinPool = genericThin
	}

	return vg, thinPool
}

func newZFS(props map[string]string, exec storage.Exec, thin bool) (storage.Provider, error) {
	// Upstream LINSTOR uses distinct prop keys per provider kind:
	// `StorDriver/ZPool` for ZFS and `StorDriver/ZPoolThin` for
	// ZFS_THIN. The python-linstor-client `sp l` PoolName column
	// renders from the kind-specific key — if a ZFS_THIN pool only
	// carries `ZPool`, the column stays blank. We accept both for
	// each kind (kind-specific key wins) to keep CRDs that were
	// written before the rename and operators who copy-paste from
	// LVM examples both working.
	//
	// A real LINSTOR ≥1.x database (and its k8s-backend dump) stores
	// the zpool name under the generic `StorDriver/StorPoolName`
	// instead, leaving both ZPool keys blank — so an adopted ZFS pool
	// carries ONLY StorPoolName. Accept it as the final fallback,
	// otherwise a migrated ZFS pool never registers a provider and no
	// diskful resource on it can be served.
	primary, secondary := propZPool, propZPoolThin
	if thin {
		primary, secondary = propZPoolThin, propZPool
	}

	pool := props[primary]
	if pool == "" {
		pool = props[secondary]
	}

	if pool == "" {
		pool = props[propStorPoolName]
	}

	if pool == "" {
		kind := ProviderKindZFS
		if thin {
			kind = ProviderKindZFSThin
		}

		return nil, errors.Errorf("%s provider requires %q, %q or %q in props", kind, primary, secondary, propStorPoolName)
	}

	return zfs.NewProvider(zfs.Config{Pool: pool, Thin: thin}, exec), nil
}

func newFile(props map[string]string, exec storage.Exec, thin bool) (storage.Provider, error) {
	dir := props[propFileDir]
	if dir == "" {
		kind := ProviderKindFile
		if thin {
			kind = ProviderKindFileThin
		}

		return nil, errors.Errorf("%s provider requires %q in props", kind, propFileDir)
	}

	return file.NewProvider(file.Config{Dir: dir, Thin: thin}, exec), nil
}
