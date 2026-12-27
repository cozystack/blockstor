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

package lvm

import (
	"context"
	"fmt"
	"strings"

	"github.com/cockroachdb/errors"

	"github.com/cozystack/blockstor/pkg/storage"
)

// ThickConfig parametrises a Thick (LINSTOR `LVM`) provider with just
// the volume group — there's no thin pool. The VG must already exist
// on the host.
type ThickConfig struct {
	VolumeGroup string
}

// Thick implements storage.Provider for LINSTOR's classic `LVM` kind.
// Differs from Thin: no thin pool, no `--virtualsize`, allocates real
// extents up-front, no snapshot via copy-on-write.
type Thick struct {
	cfg  ThickConfig
	exec storage.Exec
}

// NewThick constructs a Thick provider.
func NewThick(cfg ThickConfig, ex storage.Exec) *Thick {
	return &Thick{cfg: cfg, exec: ex}
}

// Kind returns the upstream LINSTOR provider kind string.
func (*Thick) Kind() string { return "LVM" }

// ResizeZeroFills reports false: classic thick LVM does NOT zero on
// allocate. `lvextend` exposes recycled VG extents whose prior content
// differs per node, so a grown region [old_size, new_size) is NOT
// guaranteed identical across replicas. The satellite therefore omits
// `drbdadm resize --assume-clean` for this provider and lets DRBD
// resync the grown region from the UpToDate source (Bug 395, P1 data
// integrity). See storage.ResizeZeroFiller.
func (*Thick) ResizeZeroFills() bool { return false }

// CreateVolume allocates a thick LV with nothing on it. Idempotent: an LV
// already under the volume's name is the volume and is left alone.
//
// A thick LV is allocated without zeroing (-Wn -Zn, below), so it starts
// with whatever the extents held: the filesystem, DRBD metadata or LUKS
// header of a volume deleted earlier. Left there, a LUKS header is opened
// with the cluster passphrase every volume shares and hands the new
// volume the old one's contents, and any other signature makes the LUKS
// layer refuse to format a volume that holds nothing. So the LV is
// created under a temporary name (freshLVName), wiped there, and only
// then renamed to the volume's name: nothing ever finds an unwiped LV
// under a name it treats as a volume, this satellite after a crash or an
// older one after a rollback. A temporary LV left by a crash was never
// exposed, so the next call removes it and creates the LV again, at the
// size the volume has now rather than whatever the crashed call asked.
func (t *Thick) CreateVolume(ctx context.Context, vol storage.Volume) error {
	final := volumeLVName(vol)
	fresh := freshLVName(final)

	names, err := t.lvNames(ctx)
	if err != nil {
		return err
	}

	if names[final] {
		return nil
	}

	if names[fresh] {
		_, err = t.exec.Run(ctx, "lvremove", Args("--force", t.cfg.VolumeGroup+"/"+fresh)...)
		if err != nil {
			return errors.Wrapf(err, "lvremove the leftover %s", fresh)
		}
	}

	size := storage.SizeArg(vol.SizeKib)

	// Skip the optional zero-on-create step (-Wn -Zn) — the satellite
	// container has no udev daemon, and the wipe trips on the missing
	// /dev/<vg>/<lv> symlink. Same trick as install-pools.sh. Bug 305:
	// the udev-less activation section rides in the SAME single
	// `--config` as the device filter (ArgsUdevless) — a separate
	// `--config activation{…}` would be a repeated `--config`, which
	// the LVM CLI rejects.
	_, err = t.exec.Run(ctx, "lvcreate",
		ArgsUdevless("--size", size,
			"--name", fresh,
			"-Wn", "-Zn",
			t.cfg.VolumeGroup)...)
	if err != nil {
		return errors.Wrapf(err, "lvcreate %s", fresh)
	}

	device := "/dev/" + t.cfg.VolumeGroup + "/" + fresh

	_, err = t.exec.Run(ctx, "wipefs", "--all", "--force", device)
	if err != nil {
		return errors.Wrapf(err, "wipefs %s", device)
	}

	_, err = t.exec.Run(ctx, "lvrename",
		ArgsUdevless(t.cfg.VolumeGroup, fresh, final)...)
	if err != nil {
		return errors.Wrapf(err, "lvrename %s to %s", fresh, final)
	}

	return nil
}

// freshLVName is where CreateVolume allocates and wipes an LV before it
// takes the volume's name. The suffix after the last underscore is not
// the five-digit volume number, so a lookup of the volume's own name
// never matches it.
func freshLVName(final string) string {
	return final + ".bsnew"
}

// ResizeVolume grows the LV to vol.SizeKib. Bug 269 (P1): inherits
// the udev-less workaround CreateVolume uses; satellite container
// has no udev daemon so `activation{udev_sync=0 udev_rules=0}` keeps
// `lvextend` from blocking on a sync that never completes (see
// Thin.ResizeVolume doc for the @drbd_ru repro chain).
//
// Bug 305 (P1): the udev-less activation section MUST share the same
// single `--config` as the device filter — ArgsUdevless merges both.
// A separate `--config activation{…}` produced a repeated `--config`,
// which the LVM CLI rejects ("Option --config may not be repeated."),
// so lvextend never ran and the resize hot-looped forever.
func (t *Thick) ResizeVolume(ctx context.Context, vol storage.Volume) error {
	size := storage.SizeArg(vol.SizeKib)

	_, err := t.exec.Run(ctx, "lvextend",
		ArgsUdevless("--size", size,
			t.cfg.VolumeGroup+"/"+volumeLVName(vol))...)
	if err != nil {
		return errors.Wrapf(err, "lvextend %s", volumeLVName(vol))
	}

	return nil
}

// DeleteVolume idempotently removes the LV, and a temporary LV a crashed
// CreateVolume left for it. Nothing is wiped here: an LV that lvremove
// refuses, because it is still open, keeps its data, and the next
// CreateVolume over these extents wipes them anyway.
//
// An LV that still has snapshots is refused: thick snapshots are
// copy-on-write over their origin and `lvremove --force` would remove them
// with it. LINSTOR does not take snapshots on thick LVM at all, so it never
// meets this case; the refusal keeps the delete pending until the snapshots
// are deleted. A probe that fails is an error, never "missing".
func (t *Thick) DeleteVolume(ctx context.Context, vol storage.Volume) error {
	for _, name := range []string{volumeLVName(vol), freshLVName(volumeLVName(vol))} {
		present, err := lvPresent(ctx, t.exec, t.cfg.VolumeGroup, name)
		if err != nil {
			return err
		}

		if !present {
			continue
		}

		snapshots, err := lvSnapshots(ctx, t.exec, t.cfg.VolumeGroup, name)
		if err != nil {
			return err
		}

		if len(snapshots) > 0 {
			return errors.Wrapf(errOriginHasSnapshots, "%s/%s: %s", t.cfg.VolumeGroup, name, strings.Join(snapshots, ", "))
		}

		_, err = t.exec.Run(ctx, "lvremove",
			Args("--force",
				t.cfg.VolumeGroup+"/"+name)...)
		if err != nil {
			return errors.Wrapf(err, "lvremove %s", name)
		}
	}

	return nil
}

// VolumeStatus reports observed disk state via lvs.
func (t *Thick) VolumeStatus(ctx context.Context, vol storage.Volume) (storage.VolumeStatus, error) {
	return volumeStatusViaLVS(ctx, t.exec, t.cfg.VolumeGroup+"/"+volumeLVName(vol))
}

// PoolStatus reports the VG's free/total capacity. Bug 270: bounded
// ctx so a stuck `vgs` can't wedge the satellite — see
// withProbeTimeout in lvm_common.go.
func (t *Thick) PoolStatus(ctx context.Context) (storage.PoolStatus, error) {
	ctx, cancel := withProbeTimeout(ctx)
	defer cancel()

	out, err := t.exec.Run(ctx, "vgs",
		Args("--noheadings",
			"--separator", "|",
			"-o", "vg_size,vg_free",
			"--units", "k",
			"--nosuffix",
			t.cfg.VolumeGroup)...)
	if err != nil {
		return storage.PoolStatus{}, errors.Wrap(err, "vgs")
	}

	line := strings.TrimSpace(string(out))
	if line == "" {
		// Bug 282: tag with ErrPoolGone so writeCapacity flips
		// PoolMissing=true. Transient vgs errors (timeout, locked)
		// MUST NOT carry this tag.
		return storage.PoolStatus{}, errors.Wrapf(storage.ErrPoolGone,
			"vg %s not found", t.cfg.VolumeGroup)
	}

	parts := strings.SplitN(line, "|", lvsCols)
	if len(parts) != lvsCols {
		return storage.PoolStatus{}, errors.Errorf("vgs: unexpected line %q", line)
	}

	totalKib, err := parseFloatToInt64(parts[0])
	if err != nil {
		return storage.PoolStatus{}, errors.Wrap(err, "parse vg_size")
	}

	freeKib, err := parseFloatToInt64(parts[1])
	if err != nil {
		return storage.PoolStatus{}, errors.Wrap(err, "parse vg_free")
	}

	return storage.PoolStatus{
		FreeCapacityKib:   freeKib,
		TotalCapacityKib:  totalKib,
		SupportsSnapshots: false, // LVM-classic: no copy-on-write
	}, nil
}

// CreateSnapshot is `lvcreate --snapshot --size <N>` for thick LV.
// We allocate the snapshot at 25 % of the source LV's size — bigger
// snapshots waste extents, smaller ones overflow on heavy churn.
//
// Idempotent: pre-existing snapshot LV → no-op (Bug 216). See
// Thin.CreateSnapshot for rationale; the reconcile-loop trap is the
// same on LVM-classic.
func (t *Thick) CreateSnapshot(ctx context.Context, snap storage.Snapshot) error {
	if t.lvExists(ctx, snapshotLVName(snap)) {
		return nil
	}

	source := fmt.Sprintf("%s_%05d", snap.ResourceName, 0)

	_, err := t.exec.Run(ctx, "lvcreate",
		Args("--snapshot",
			"--extents", "25%ORIGIN",
			"--name", snapshotLVName(snap),
			t.cfg.VolumeGroup+"/"+source)...)
	if err != nil {
		return errors.Wrapf(err, "lvcreate --snapshot %s", snapshotLVName(snap))
	}

	return nil
}

// HasSnapshot reports whether this pool holds the snapshot LV.
func (t *Thick) HasSnapshot(ctx context.Context, snap storage.Snapshot) (bool, error) {
	return t.lvExists(ctx, snapshotLVName(snap)), nil
}

// DeleteSnapshot mirrors Thin's, including the missing-LV idempotency
// short-circuit so the satellite reconciler can strip the Snapshot
// CRD's finalizer instead of looping on a "not found" surface error.
func (t *Thick) DeleteSnapshot(ctx context.Context, snap storage.Snapshot) error {
	present, err := lvPresent(ctx, t.exec, t.cfg.VolumeGroup, snapshotLVName(snap))
	if err != nil || !present {
		return err
	}

	_, err = t.exec.Run(ctx, "lvremove",
		Args("--force",
			t.cfg.VolumeGroup+"/"+snapshotLVName(snap))...)
	if err != nil {
		return errors.Wrapf(err, "lvremove -f %s", snapshotLVName(snap))
	}

	return nil
}

// RestoreVolumeFromSnapshot materialises target as an independent,
// fully-allocated thick LV holding the snapshot's bytes.
//
// Bug 245 (P1): the previous implementation used
// `lvcreate --snapshot --extents 25%ORIGIN`, producing a COW overlay
// capped at 25 % of origin size. Writes exceeding that silently
// invalidated the LV (lv_attr → I), corrupting the restored PV.
// The thin variant can do this because thin snapshots are uncapped
// CoW; thick has no such shortcut.
//
// Canonical thick-restore path:
//  1. `lvcreate --size <origin_size> --addtag @blockstor-restore-incomplete
//     --name <new>` — fully-allocated independent LV tagged
//     mid-operation.
//  2. `dd if=/dev/<vg>/<snap> of=/dev/<vg>/<new> bs=1M conv=fsync,nocreat` —
//     copy the snapshot bytes onto the new LV.
//  3. `lvchange --deltag @blockstor-restore-incomplete <vg>/<new>` —
//     clear the sentinel.
//
// Heavy I/O, but the correct semantic for "restore snapshot to a new
// independent volume on thick LVM". The new volume survives arbitrary
// write volume because it isn't a COW overlay.
//
// Bug 257 (P1, data integrity): the pre-fix idempotency check was a
// bare lvExists — a crash BETWEEN lvcreate and dd left the LV existing
// with garbage content, and the next reconcile mis-trusted it as the
// restored volume. The fix is a completion sentinel: the lvcreate
// carries `--addtag @blockstor-restore-incomplete` inline so the
// sentinel is present from the first byte of the LV's existence, and
// only the post-dd deltag clears it. Idempotent-skip checks the tag:
// present → previous run crashed mid-dd, re-run the dd; absent →
// previous run completed cleanly, short-circuit.
func (t *Thick) RestoreVolumeFromSnapshot(ctx context.Context, target storage.Volume, src storage.Snapshot) error {
	tgtName := volumeLVName(target)
	srcName := snapshotLVName(src)

	present, err := lvPresent(ctx, t.exec, t.cfg.VolumeGroup, tgtName)
	if err != nil {
		return err
	}

	if present {
		// Bug 257: idempotent-skip is conditional on the sentinel
		// being absent. Present → previous run crashed mid-dd; re-run
		// just the dd + deltag steps (lvcreate is skipped since the LV
		// already holds an allocation).
		incomplete, err := lvHasRestoreIncompleteTag(ctx, t.exec, t.cfg.VolumeGroup, tgtName)
		if err != nil {
			return err
		}

		if !incomplete {
			return nil
		}

		err = needSnapshotLV(ctx, t.exec, t.cfg.VolumeGroup, srcName)
		if err != nil {
			return err
		}

		err = activateUnfinished(ctx, t.exec, t.cfg.VolumeGroup, tgtName)
		if err != nil {
			return err
		}

		return t.copyAndClearSentinel(ctx, srcName, tgtName)
	}

	err = needSnapshotLV(ctx, t.exec, t.cfg.VolumeGroup, srcName)
	if err != nil {
		return err
	}

	// Size the new LV at the origin snapshot's full size — the restored
	// volume must hold every byte the snapshot could have, regardless
	// of what the caller passed in vol.SizeKib (CSI controllers usually
	// pre-fill it to match, but we trust the source size to keep dd's
	// dst large enough for the copy).
	srcStatus, err := volumeStatusViaLVS(ctx, t.exec, t.cfg.VolumeGroup+"/"+srcName)
	if err != nil {
		return errors.Wrapf(err, "lvs %s for restore-size lookup", srcName)
	}

	size := storage.SizeArg(srcStatus.UsableKib)

	// lvcreate carries `--addtag` inline (Bug 257): the sentinel is set
	// in the same LVM transaction that allocates the LV, so a crash
	// BEFORE dd cannot leave an un-tagged LV that would be mis-trusted
	// on the next reconcile.
	// Same udev-less satellite workaround as CreateVolume; Bug 305:
	// ArgsUdevless folds it into the single device-filter `--config`.
	_, err = t.exec.Run(ctx, "lvcreate",
		ArgsUdevless("--size", size,
			"--name", tgtName,
			"--addtag", RestoreIncompleteTag,
			"--addtag", RestoredFromTag(src),
			"-Wn", "-Zn",
			t.cfg.VolumeGroup)...)
	if err != nil {
		return errors.Wrapf(err, "lvcreate --size %s for restore", tgtName)
	}

	return t.copyAndClearSentinel(ctx, srcName, tgtName)
}

// RestoredFrom reports whether a restore of source created the LV.
func (t *Thick) RestoredFrom(ctx context.Context, target storage.Volume, source storage.Snapshot) (bool, error) {
	return lvRestoredFrom(ctx, t.exec, t.cfg.VolumeGroup, volumeLVName(target), source)
}

// copyAndClearSentinel runs the dd byte-copy and, on success, clears
// the completion sentinel (Bug 257). Failure of the dd leaves the
// sentinel in place so the next reconcile re-runs the sequence; failure
// of the deltag itself is propagated because a successful dd with a
// surviving tag would re-trigger the dd on every subsequent reconcile.
func (t *Thick) copyAndClearSentinel(ctx context.Context, srcName, tgtName string) error {
	srcPath := "/dev/" + t.cfg.VolumeGroup + "/" + srcName
	tgtPath := "/dev/" + t.cfg.VolumeGroup + "/" + tgtName

	err := needBlockDevice(ctx, t.exec, tgtPath)
	if err != nil {
		return err
	}

	_, err = t.exec.Run(ctx, "dd",
		"if="+srcPath,
		"of="+tgtPath,
		"bs=1M",
		"conv=fsync,nocreat")
	if err != nil {
		return errors.Wrapf(err, "dd %s → %s for restore", srcName, tgtName)
	}

	_, err = t.exec.Run(ctx, "lvchange",
		Args("--deltag", RestoreIncompleteTag,
			t.cfg.VolumeGroup+"/"+tgtName)...)
	if err != nil {
		return errors.Wrapf(err, "lvchange --deltag %s/%s", t.cfg.VolumeGroup, tgtName)
	}

	return nil
}

// lvNames lists every LV in the VG. Unlike lvExists it does not fold an
// error into "absent": CreateVolume decides from it whether an LV is a
// volume it must leave alone.
func (t *Thick) lvNames(ctx context.Context) (map[string]bool, error) {
	ctx, cancel := withProbeTimeout(ctx)
	defer cancel()

	out, err := t.exec.Run(ctx, "lvs",
		Args("--noheadings",
			"-o", "lv_name",
			t.cfg.VolumeGroup)...)
	if err != nil {
		return nil, errors.Wrapf(err, "lvs %s", t.cfg.VolumeGroup)
	}

	names := make(map[string]bool)

	for line := range strings.SplitSeq(string(out), "\n") {
		if name := strings.TrimSpace(line); name != "" {
			names[name] = true
		}
	}

	return names, nil
}

// lvExists is the same idempotency primitive Thin uses. Bug 270:
// bounded ctx so a stuck `lvs` cannot block the create/delete path.
func (t *Thick) lvExists(ctx context.Context, lvName string) bool {
	ctx, cancel := withProbeTimeout(ctx)
	defer cancel()

	out, err := t.exec.Run(ctx, "lvs",
		Args("--noheadings",
			"-o", "lv_name",
			t.cfg.VolumeGroup+"/"+lvName)...)
	if err != nil {
		return false
	}

	return strings.TrimSpace(string(out)) != ""
}
