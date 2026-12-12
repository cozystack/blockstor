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
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/cockroachdb/errors"

	"github.com/cozystack/blockstor/pkg/qsd/hostdev"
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
// `use_devicesfile=0` keeps a host's LVM devices file, which lists
// the host's own PVs, from hiding or adding devices: the satellite
// decides what is scanned with the filter alone.
//
// Phase 10.5+ : every shell-out via `Exec.Run("lvX", …)` MUST
// include `--config ConfigFilter` as its first arg. The
// `Args(...)` helper enforces this, and adds to the filter the loop
// devices kubelet attached for block volumes and the devices of qcow2
// volumes (hostFilter).
const ConfigFilter = "devices { filter=[" + filterRejects + "] use_devicesfile=0 }"

// filterRejects are the patterns every filter rejects.
const filterRejects = `'r|^/dev/drbd|','r|^/dev/zd|'`

// sysBlock is where the kernel lists block devices.
const sysBlock = "/sys/block"

// kubeletVolumeDevices is in the backing file of every loop device
// kubelet attaches for a block volume
// (/var/lib/kubelet/plugins/kubernetes.io/csi/volumeDevices/...).
const kubeletVolumeDevices = "/volumeDevices/"

// devMapper is where device-mapper devices are named.
const devMapper = "/dev/mapper"

// filter is the device filter with rejects ahead of filterRejects.
// Every filter an LVM command of the satellite runs with is built
// here, so use_devicesfile=0 is set once and no reject is lost to an
// edit of another filter's text; without rejects it is ConfigFilter.
func filter(rejects []string) string {
	all := make([]string, 0, len(rejects)+1)
	all = append(all, rejects...)
	all = append(all, filterRejects)

	return "devices { filter=[" + strings.Join(all, ",") + "] use_devicesfile=0 }"
}

// hostFilter is the filter on this host: filterIn over its sysfs and
// /dev/mapper.
func hostFilter() string {
	return filterIn(sysBlock, "", devMapper)
}

// filterIn is ConfigFilter with two more kinds of rejects: the loop
// devices of sysBlockDir that kubelet attached for block volumes
// (loopRejects), and the devices of the qcow2 volumes this node serves,
// the VDUSE disks listed under sysRoot and the consumer devices in
// mapperDir (qcow2Rejects). The devices are looked up on every call,
// because they come and go with attachments; a node without any gets
// ConfigFilter unchanged.
func filterIn(sysBlockDir, sysRoot, mapperDir string) string {
	mappers, _ := filepath.Glob(filepath.Join(mapperDir, hostdev.DMPrefix+"*"))

	rejects := loopRejects(kubeletLoops(sysBlockDir))
	rejects = append(rejects, qcow2Rejects(hostdev.Disks(sysRoot), len(mappers) > 0)...)

	return filter(rejects)
}

// loopRejects rejects each loop device kubelet attached for a block
// volume. Such a device shows the guest's data: its LVM metadata would
// give the host duplicate or foreign VGs, and a scan of one whose
// volume has no server behind it hangs in D, holding LVM's global
// lock. Other loop devices, the files of loop-backed pools, stay
// scanned. Only sysfs is read, so the kubelet path need not be visible
// here.
func loopRejects(loops []string) []string {
	rejects := make([]string, 0, len(loops))
	for _, loop := range loops {
		rejects = append(rejects, "'r|^/dev/"+loop+"$|'")
	}

	return rejects
}

// qcow2Rejects rejects the devices of qcow2 volumes
// (docs/shared-lun-qcow2.md 9.2, R1): the consumer devices when
// mappers is set, and each VDUSE disk with its partitions, by kernel
// name. A scan of a standby node's device is a request that takes the
// image from the node that runs the VM; a stand without the rejects
// saw 433 such takeovers in 169 s. A VDUSE disk is a /dev/vdX like a
// host's own virtio disk, so only the disks of volumes are named, never
// /dev/vd as a whole.
func qcow2Rejects(disks []string, mappers bool) []string {
	if len(disks) == 0 && !mappers {
		return nil
	}

	rejects := []string{`'r|` + hostdev.MapperPattern + `|'`}
	for _, disk := range disks {
		rejects = append(rejects, `'r|^/dev/`+disk+`[0-9]*$|'`)
	}

	return rejects
}

// kubeletLoops are the loop devices of sysBlockDir whose backing file
// is a kubelet block volume. A device that cannot be read is left out:
// a loop with no backing file has nothing to scan.
func kubeletLoops(sysBlockDir string) []string {
	entries, err := os.ReadDir(sysBlockDir)
	if err != nil {
		return nil
	}

	var loops []string

	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasPrefix(name, "loop") {
			continue
		}

		backing, err := os.ReadFile(filepath.Join(sysBlockDir, name, "loop", "backing_file"))
		if err != nil {
			continue
		}

		if strings.Contains(string(backing), kubeletVolumeDevices) {
			loops = append(loops, name)
		}
	}

	return loops
}

// activationUdevless is the udev-less activation section appended to
// the SAME `--config` string the device filter lives in, for write
// commands that materialise a `/dev/<vg>/<lv>` node (lvcreate,
// lvextend). The satellite container has no udev daemon; without
// `udev_sync=0 udev_rules=0` an lvcreate/lvextend blocks waiting for a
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

// Args prepends the inline config filter onto the caller's
// argument list. Use this as the variadic args sent to
// `Exec.Run("lvs", lvm.Args(extra...)...)`. Centralising the
// filter in one place keeps every LVM invocation in lock-step
// with upstream's defensive scan-rejection rules.
func Args(extra ...string) []string {
	return argsIn(hostFilter(), "", extra...)
}

// ArgsUdevless is Args for write commands (lvcreate, lvextend) that
// must run with the udev-less activation workaround. It emits exactly
// ONE `--config` whose value carries BOTH the device filter and the
// `activation { udev_sync=0 udev_rules=0 }` section. The LVM CLI
// forbids a repeated `--config`, so callers MUST NOT add their own
// second `--config activation{…}` on top of this (Bug 305).
func ArgsUdevless(extra ...string) []string {
	return argsIn(hostFilter(), " "+activationUdevless, extra...)
}

// argsIn is Args with the filter devices, followed by sections in the
// one `--config`.
func argsIn(devices, sections string, extra ...string) []string {
	out := make([]string, 0, 2+len(extra))
	out = append(out, "--config", devices+sections)
	out = append(out, extra...)

	return out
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
// re-run the dd step". Errors from `lvs` are folded into false — the
// caller's subsequent op surfaces the real cause if the LV is gone.
//
// Bug 259 fix: `lvs -o lv_tags` emits a comma-separated list of bare
// tag names (e.g. `blockstor-restore-incomplete,linstor_other_tag`),
// not the `@`-prefixed reference form. Split on commas and match
// whole-token to avoid substring false-positives (e.g. a sibling tag
// `blockstor-restore-incomplete-v2` would have matched a bare
// `strings.Contains` check).
func lvHasRestoreIncompleteTag(ctx context.Context, ex storage.Exec, vg, lvName string) bool {
	return lvHasTag(ctx, ex, vg, lvName, RestoreIncompleteTag)
}

// lvHasTag reports whether the named LV carries tag, matching whole
// tokens of the comma-separated `lv_tags` list. Errors fold into false.
func lvHasTag(ctx context.Context, ex storage.Exec, vg, lvName, tag string) bool {
	ctx, cancel := withProbeTimeout(ctx)
	defer cancel()

	out, err := ex.Run(ctx, "lvs",
		Args("--noheadings",
			"-o", "lv_tags",
			vg+"/"+lvName)...)
	if err != nil {
		return false
	}

	for got := range strings.SplitSeq(strings.TrimSpace(string(out)), ",") {
		if strings.TrimSpace(got) == tag {
			return true
		}
	}

	return false
}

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
		if strings.Contains(err.Error(), "Failed to find logical volume") {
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
