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
	"slices"
	"strings"
	"time"

	"github.com/cockroachdb/errors"

	"github.com/cozystack/blockstor/pkg/storage"
)

// probeTimeout bounds every read-only LVM probe (lvs/vgs/pvs) so a
// stuck backend can't wedge the satellite reconcile loop forever.
//
// Bug 270 (P1, @drbd_ru #22302 et al): a satellite that lost its
// LVM metadata cache reports `ERROR Failed to query 'lvs' info`
// and all subsequent REST operations on the affected node block
// indefinitely until reboot. controller-runtime hands Reconcile a
// ctx with no deadline; without an explicit bound the os/exec
// child inherits "wait forever" semantics and the worker thread
// is consumed.
//
// 30 s is comfortably above any healthy lvs response time (typical
// well under 1 s) but below controller-runtime's per-worker
// reconcile budget (~5 min default), so a stuck probe surfaces as
// an ordinary reconcile error and the next requeue retries —
// the satellite stays responsive instead of going REST-blackout.
const probeTimeout = 30 * time.Second

// withProbeTimeout derives a bounded child context for a probe
// call. If the caller already supplied a deadline (e.g. a unit
// test passing a fixture ctx), we preserve theirs — never
// shorten — so explicit overrides remain authoritative.
func withProbeTimeout(ctx context.Context) (context.Context, context.CancelFunc) {
	if _, ok := ctx.Deadline(); ok {
		return ctx, func() {}
	}

	return context.WithTimeout(ctx, probeTimeout)
}

// State strings shared between Thin / Thick. Match the upstream LINSTOR
// values that REST clients display via `linstor v list`.
const (
	stateProvisioned    = "PROVISIONED"
	stateNotProvisioned = storage.StateNotProvisioned
)

// ConfigFilter is the inline `--config` argument passed to every
// LVM CLI invocation (lvs, pvs, vgs, lvcreate, lvextend, lvremove,
// vgcreate, vgremove). Mirrors upstream LINSTOR's
// `LinstorVlmLayer.java` defensive filter:
//
//	devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] }
//
// Rejects `/dev/drbdN` and ZFS zvol paths so LVM doesn't:
//   - scan its own LVs through their exposed DRBD device, which
//     would let it see the same VG twice and surface duplicate-VG
//     warnings at best, corrupt metadata at worst;
//   - try to inspect ZFS-managed block devices (zvols).
//
// Phase 10.5+ : every shell-out via `Exec.Run("lvX", …)` MUST
// include `--config ConfigFilter` as its first arg. The
// `Args(...)` helper enforces this.
const ConfigFilter = `devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] }`

// activationUdevless is the udev-less activation section appended to
// the SAME `--config` string the device filter lives in, for write
// commands that materialise a `/dev/<vg>/<lv>` node (lvcreate,
// lvrename). The satellite container has no udev daemon; without
// `udev_sync=0 udev_rules=0` an lvcreate blocks waiting for a
// udev cookie that never arrives, then races the node symlink the next
// reconcile dereferences (Bug 269, P1, @drbd_ru #17589/#13568).
//
// Bug 305 (P1, this fix): the LVM CLI rejects a repeated `--config`
// ("Option --config may not be repeated."). Passing the device filter
// via Args(...) AND a second `--config activation{…}` at the call site
// produced TWO `--config` flags, so lvextend never ran — every resize
// hot-looped and the LV / DRBD device stayed at the old size while the
// API/CRD already reported the new one. A single `--config` accepts
// multiple top-level sections, so we merge both into one string.
const activationUdevless = `activation { udev_sync=0 udev_rules=0 }`

// resizeActivation is the activation section of lvextend. It does not wait
// for udev either, but it leaves the udev rules on, unlike
// activationUdevless. The links of an LV created with the rules on belong to
// udev on the host. An event that says "no rules" makes udev remove them,
// /dev/<vg>/<lv> and /dev/mapper/<name> both, and nothing brings them back.
const resizeActivation = `activation { udev_sync=0 }`

// Args prepends the inline config filter onto the caller's
// argument list. Use this as the variadic args sent to
// `Exec.Run("lvs", lvm.Args(extra...)...)`. Centralising the
// filter in one place keeps every LVM invocation in lock-step
// with upstream's defensive scan-rejection rules.
func Args(extra ...string) []string {
	out := make([]string, 0, 2+len(extra))
	out = append(out, "--config", ConfigFilter)
	out = append(out, extra...)

	return out
}

// ArgsUdevless is Args for write commands (lvcreate, lvrename) that
// must run with the udev-less activation workaround. It emits exactly
// ONE `--config` whose value carries BOTH the device filter and the
// `activation { udev_sync=0 udev_rules=0 }` section. The LVM CLI
// forbids a repeated `--config`, so callers MUST NOT add their own
// second `--config activation{…}` on top of this (Bug 305).
func ArgsUdevless(extra ...string) []string {
	out := make([]string, 0, 2+len(extra))
	out = append(out, "--config", ConfigFilter+" "+activationUdevless)
	out = append(out, extra...)

	return out
}

// ArgsResize is ArgsUdevless for lvextend, see resizeActivation.
func ArgsResize(extra ...string) []string {
	return append([]string{"--config", ConfigFilter + " " + resizeActivation}, extra...)
}

// RestoreIncompleteTag is the LV tag used as a completion sentinel for
// the two-step restore/recv operations (Bug 257). It is set inline on
// the lvcreate that allocates the target LV BEFORE the dd byte-copy and
// removed via `lvchange --deltag` after the dd succeeds. The
// idempotent-skip on subsequent reconciles inspects the tag:
//
//   - tag absent → previous run completed cleanly, short-circuit.
//   - tag present → previous run crashed mid-dd, re-run the whole
//     sequence (the dd overwrites the garbage left behind).
//
// Without this sentinel a crash between lvcreate and dd would leave the
// LV existing but holding garbage; the next reconcile's bare
// "lvExists?" check would mis-trust it as the restored volume — silent
// data loss.
//
// Bug 259: the constant MUST be a bare tag name without the `@` prefix.
// `--addtag X` / `--deltag X` accept bare names; `@X` is reserved for
// tag *references* in select/filter expressions. Upstream LINSTOR uses
// the same convention (LvmCommands.java's LVM_TAG_CLONE_SNAPSHOT is the
// bare `linstor_clone_snapshot`). `lvs -o lv_tags` reports tags as
// comma-separated bare names so the match logic strips both the `@`
// and any surrounding tags.
const RestoreIncompleteTag = "blockstor-restore-incomplete"

// lvHasRestoreIncompleteTag reports whether the named LV carries the
// completion sentinel (Bug 257). Used by the idempotent-skip path of
// Thick.RestoreVolumeFromSnapshot and Thin.RecvSnapshot to decide
// between "previous run completed, skip" and "previous run crashed,
// re-run the dd step". If lvs fails, the caller cannot certify the copy.
//
// Bug 259 fix: `lvs -o lv_tags` emits a comma-separated list of bare
// tag names (e.g. `blockstor-restore-incomplete,linstor_other_tag`),
// not the `@`-prefixed reference form. Split on commas and match
// whole-token to avoid substring false-positives (e.g. a sibling tag
// `blockstor-restore-incomplete-v2` would have matched a bare
// `strings.Contains` check).
func lvHasRestoreIncompleteTag(ctx context.Context, ex storage.Exec, vg, lvName string) (bool, error) {
	return lvHasTag(ctx, ex, vg, lvName, RestoreIncompleteTag)
}

// RestoredFromTag is the LV tag that says which snapshot the volume was
// restored from. The lvcreate that makes the LV sets it, so the LV never exists
// without it: not if the satellite dies right after, and not if lvcreate
// reports an error for an LV it did create. It stays for the life of the LV.
// RestoreIncompleteTag is the one that says whether the copy is complete.
func RestoredFromTag(source storage.Snapshot) string {
	return "blockstor-restored-from=" + snapshotLVName(source)
}

// lvRestoredFrom reports whether a restore of source created the LV. A
// satellite that did not set RestoredFromTag yet still left
// RestoreIncompleteTag on a copy it had not finished.
func lvRestoredFrom(ctx context.Context, ex storage.Exec, vg, lvName string, source storage.Snapshot) (bool, error) {
	return lvHasTag(ctx, ex, vg, lvName, RestoredFromTag(source), RestoreIncompleteTag)
}

// needSnapshotLV returns storage.ErrNotFound when LVM says the snapshot is not
// here. The caller makes the volume blank for good once nobody has the
// snapshot, so a lookup that failed is returned as it is.
func needSnapshotLV(ctx context.Context, ex storage.Exec, vg, srcName string) error {
	present, err := lvPresent(ctx, ex, vg, srcName)
	if err != nil {
		return err
	}

	if !present {
		return errors.Wrapf(storage.ErrNotFound, "snapshot LV %s/%s", vg, srcName)
	}

	return nil
}

// needBlockDevice fails unless path is a block device, giving udev a few
// seconds to make the link of a new LV. A copy to a path with no device behind
// it would succeed into a regular file, and the restore would count as done.
func needBlockDevice(ctx context.Context, ex storage.Exec, path string) error {
	_, err := ex.Run(ctx, "sh", "-c",
		`for i in $(seq 50); do test -b "$1" && exit 0; sleep 0.1; done; exit 1`, "sh", path)

	return errors.Wrapf(err, "%s is not a block device", path)
}

// lvHasTag reports whether the LV carries any of the tags.
func lvHasTag(ctx context.Context, ex storage.Exec, vg, lvName string, tags ...string) (bool, error) {
	ctx, cancel := withProbeTimeout(ctx)
	defer cancel()

	out, err := ex.Run(ctx, "lvs",
		Args("--noheadings",
			"-o", "lv_tags",
			vg+"/"+lvName)...)
	if err != nil {
		return false, errors.Wrapf(err, "read tags of %s/%s", vg, lvName)
	}

	for got := range strings.SplitSeq(strings.TrimSpace(string(out)), ",") {
		if slices.Contains(tags, strings.TrimSpace(got)) {
			return true, nil
		}
	}

	return false, nil
}

// lvMissingMessage is what LVM prints when it is asked for an LV that does
// not exist, together with exit status 5.
const lvMissingMessage = "Failed to find logical volume"

// volumeStatusViaLVS runs `lvs <vg>/<lv>` and parses the resulting
// (path, size) pair into a storage.VolumeStatus. Empty output → the
// LV doesn't exist; surface NOT_PROVISIONED so the satellite reconciler's
// next pass triggers a CreateVolume.
func volumeStatusViaLVS(ctx context.Context, exec storage.Exec, vgLV string) (storage.VolumeStatus, error) {
	ctx, cancel := withProbeTimeout(ctx)
	defer cancel()

	out, err := exec.Run(ctx, "lvs",
		Args("--noheadings",
			"--separator", "|",
			"-o", "lv_path,lv_size",
			"--units", "k",
			"--nosuffix",
			vgLV)...)
	if err != nil {
		// Told apart from a probe that failed: a restore asks before it
		// creates the LV and has to know that nothing is there yet.
		if strings.Contains(err.Error(), lvMissingMessage) {
			return storage.VolumeStatus{}, errors.Wrapf(storage.ErrNotFound, "lvs %s", vgLV)
		}

		return storage.VolumeStatus{}, errors.Wrap(err, "lvs")
	}

	line := strings.TrimSpace(string(out))
	if line == "" {
		return storage.VolumeStatus{State: stateNotProvisioned}, nil
	}

	parts := strings.SplitN(line, "|", lvsCols)
	if len(parts) != lvsCols {
		return storage.VolumeStatus{}, errors.Errorf("lvs: unexpected line %q", line)
	}

	sizeKib, err := parseFloatToInt64(parts[1])
	if err != nil {
		return storage.VolumeStatus{}, errors.Wrap(err, "parse lv_size")
	}

	return storage.VolumeStatus{
		DevicePath:   strings.TrimSpace(parts[0]),
		AllocatedKib: sizeKib,
		UsableKib:    sizeKib,
		State:        stateProvisioned,
	}, nil
}

// errOriginHasSnapshots refuses to remove a thick LV that still has
// snapshots: they are copy-on-write over the origin and lvremove would take
// them with it.
var errOriginHasSnapshots = errors.New("thick LV still has snapshots")

// lvPresent is lvExists for the paths that delete: only LVM saying the LV is
// not there counts as absent. A probe that times out or fails otherwise is an
// error, because a delete that took it for "absent" would report storage gone
// that is still there.
func lvPresent(ctx context.Context, ex storage.Exec, vg, lvName string) (bool, error) {
	ctx, cancel := withProbeTimeout(ctx)
	defer cancel()

	out, err := ex.Run(ctx, "lvs",
		Args("--noheadings",
			"-o", "lv_name",
			vg+"/"+lvName)...)
	if err != nil {
		if strings.Contains(err.Error(), lvMissingMessage) {
			return false, nil
		}

		return false, errors.Wrapf(err, "lvs %s/%s", vg, lvName)
	}

	return strings.TrimSpace(string(out)) != "", nil
}

// lvSnapshots lists the snapshots taken of the LV.
func lvSnapshots(ctx context.Context, ex storage.Exec, vg, lvName string) ([]string, error) {
	ctx, cancel := withProbeTimeout(ctx)
	defer cancel()

	out, err := ex.Run(ctx, "lvs",
		Args("--noheadings",
			"-o", "lv_name",
			"-S", "origin="+lvName,
			vg)...)
	if err != nil {
		return nil, errors.Wrapf(err, "lvs snapshots of %s/%s", vg, lvName)
	}

	var names []string

	for line := range strings.SplitSeq(string(out), "\n") {
		if name := strings.TrimSpace(line); name != "" {
			names = append(names, name)
		}
	}

	return names, nil
}
