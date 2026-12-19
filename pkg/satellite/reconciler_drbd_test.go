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

package satellite_test

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/cozystack/blockstor/pkg/drbd"
	"github.com/cozystack/blockstor/pkg/luks"
	"github.com/cozystack/blockstor/pkg/satellite"
	intent "github.com/cozystack/blockstor/pkg/satellite/intent"
	"github.com/cozystack/blockstor/pkg/storage"
	"github.com/cozystack/blockstor/pkg/storage/lvm"
	"github.com/cozystack/blockstor/pkg/storage/zfs"
)

var (
	errNotALUKSDevice      = errors.New("not a luks device")
	errLUKSOpenAlready     = errors.New("device pvc-luks-only-0-luks already exists")
	errDrbdadmAdjustFail   = errors.New("drbdadm: simulated mid-Apply abort")
	errDrbdadmResizeFail   = errors.New("drbdadm: resize failed (peer disconnected)")
	errDrbdsetupNoResource = errors.New("drbdsetup: exit status 10")
	// errInconclusiveProbe mirrors the generic non-zero exit drbdsetup
	// returns under cold-satellite timing (netlink hiccup / status
	// timeout). The Bug 350 fail-closed down-veto treats it as
	// INCONCLUSIVE — distinct from the verbatim "No such resource"
	// not-loaded branch — and defers the down.
	errInconclusiveProbe = errors.New("drbdsetup: exit status 1")
	// errDrbdadmDownNotInConfig mirrors the verbatim stderr drbdadm
	// emits when the .res file is missing from /etc/drbd.d — the
	// state the orphan-sweeper / DeleteResource-after-restart path
	// hits whenever the satellite wiped the .res file before the
	// kernel slot was torn down (issue 288).
	errDrbdadmDownNotInConfig = errors.New("pvc-leak not defined in your config for this host")
	// errDrbdadmAdjust158 mirrors the verbatim stderr drbdadm-9 emits
	// when `drbdsetup new-minor` fires on a kernel slot that vanished
	// between the satellite's IsLoaded probe and adjust's own exec
	// (Bug 287 / scenario 5.32 race). isUnknownResourceErr's substring
	// match keys on the parenthesised errno + verb.
	errDrbdadmAdjust158 = errors.New("pvc-down158: Failure: (158) Unknown resource\n" +
		"additional info from kernel:\nunknown resource\n" +
		"Command 'drbdsetup new-minor pvc-down158 1000 0' terminated with exit code 10: exit status 1")
	// errDrbdadmAdjust162BitmapBothDisks mirrors the verbatim stderr
	// drbdadm-9 emits when the controller has just re-allocated a
	// returning TIE_BREAKER onto a peer-slot whose v09 metadata reads
	// `peer-disk:Outdated` (default-initialised bitmap-uuid) and
	// adjust's declarative `--bitmap=no` reaches the kernel before
	// any handshake has reset the peer-disk view. Captured live from
	// the dev stand during the wedge repro; the substring
	// "Can not drop the bitmap" is the disambiguator
	// IsBitmapDropBothDisksErr matches on top of the (162) code.
	errDrbdadmAdjust162BitmapBothDisks = errors.New(
		"pvc-tb-relocate: Failure: (162) Invalid configuration request\n" +
			"additional info from kernel:\nCan not drop the bitmap when both sides have a disk\n" +
			"Command 'drbdsetup peer-device-options pvc-tb-relocate 2 0 --set-defaults --bitmap=no' terminated with exit code 10: exit status 1")
	// errDrbdadmAdjust162OtherReason mirrors a (162) failure mode
	// whose kernel-info trailer is unrelated to the bitmap drop —
	// the bitmap-bothdisks predicate must reject this so unrelated
	// 162-class errors don't trigger the down + up + adjust
	// recovery (which would needlessly bounce the resource).
	errDrbdadmAdjust162OtherReason = errors.New("pvc-x: Failure: (162) Invalid configuration request\n" +
		"additional info from kernel:\nsome other reason")
	// errDrbdadmBitmapTrailerOnlyNoCode is the symmetric reject:
	// a "Can not drop the bitmap" diagnostic that doesn't carry
	// the (162) errno prefix. drbdsetup is consistent about
	// emitting both together, so the bitmap-bothdisks predicate
	// must refuse to fire on the kernel-info trailer alone.
	errDrbdadmBitmapTrailerOnlyNoCode = errors.New("pvc-x: some other failure\n" +
		"additional info from kernel:\nCan not drop the bitmap")
	// errDrbdadmPrimaryStateChange mirrors the verbatim stderr drbdadm
	// emits when `drbdadm primary --force` races the initial-sync
	// handshake on a fresh diskful replica (Bug 311 reproducer):
	// the kernel rejects the role flip while the disk is still
	// being claimed by an internal handle.
	errDrbdadmPrimaryStateChange = errors.New(
		"drbdadm: State change failed: (-12) Device is held open by someone")
	// errMkfsExt4Failed mirrors the wrapped-error shape RealExec
	// returns when `mkfs.ext4` exits non-zero (Bug 311 multi-volume
	// retry scenario: vol-1 mkfs trips a transient kernel error
	// while vol-0 already succeeded).
	errMkfsExt4Failed = errors.New("mkfs.ext4: superblock write failure")
	// errDrbdadmDumpMdNoMeta mirrors the verbatim stderr drbdadm
	// emits when `dump-md <res>/<vol>` is run against a volume whose
	// lower disk carries no on-disk DRBD-9 metadata block (the
	// late-VD vol-1 case before its create-md fires). Bug 332.
	errDrbdadmDumpMdNoMeta = errors.New("drbdadm: No valid meta data found")
)

// skipInitTrue / skipInitFalse build the *bool the controller stamps
// into Resource.Spec.SkipInitialSync (threaded onto DesiredResource).
// Since the skip-init-sync hardening, resolveVolumeSeed treats this
// flag as the AUTHORITATIVE skip decision: a fresh-deployment test that
// expects the day0 skip / winner set-gi seed must mark its fixture
// SkipInitialSync=true (the controller decided this is a genuinely-fresh
// RD), exactly as the real controller stamps it on the initial set.

// anyBlockDevice takes every path for a block device, since the LUKS
// devices these tests format exist only in the fake Exec.
func anyBlockDevice() luks.Option {
	return luks.WithBlockDeviceCheck(func(string) (bool, error) { return true, nil })
}

func skipInitTrue() *bool  { v := true; return &v }
func skipInitFalse() *bool { v := false; return &v }

// TestApplyWritesResFile: Apply leaves a /etc/drbd.d/<name>.res file
// (here under StateDir) reflecting the DesiredResource. The reconciler
// owns this file — controller never touches it directly.
func TestApplyWritesResFile(t *testing.T) {
	dir := t.TempDir()
	fx := storage.NewFakeExec()
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-1_00000",
		storage.FakeResponse{Stdout: []byte("")})

	thin := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "tp"}, fx)
	rec := satellite.NewReconciler(satellite.ReconcilerConfig{
		Providers: map[string]storage.Provider{"thin1": thin},
		Adm:       drbd.NewAdm(fx),
		StateDir:  dir,
		NodeName:  "n1",
	})

	_, err := rec.Apply(t.Context(), []*intent.DesiredResource{
		{
			Name:     "pvc-1",
			NodeName: "n1",
			Volumes: []*intent.DesiredVolume{
				{VolumeNumber: 0, SizeKib: 1024 * 1024, StoragePool: "thin1"},
			},
			Peers:           []intent.DesiredPeer{{Name: "n2"}},
			SkipInitialSync: skipInitTrue(),
			DrbdOptions: map[string]string{
				"port":            "7000",
				"node-id":         "0",
				"address":         "10.0.0.1",
				"minor":           "1000",
				"peer.n2.address": "10.0.0.2",
				"peer.n2.node-id": "1",
				"peer.n2.port":    "7000",
			},
		},
	})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}

	resPath := filepath.Join(dir, "pvc-1.res")

	body, err := os.ReadFile(resPath)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}

	got := string(body)

	for _, want := range []string{
		"resource pvc-1 {",
		"on n1 {",
		"address 10.0.0.1:7000;",
		"on n2 {",
		"address 10.0.0.2:7000;",
		"connection {",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("missing %q in:\n%s", want, got)
		}
	}
}

// TestApplyMultiVolumeRDRendersOneResourceWithVolumes pins scenario
// 4.W25 (wave2-04-lifecycle.md): an RD that carries multiple
// VolumeDefinitions is ONE DRBD resource = one consistency group.
// The reconciler must render a SINGLE `resource <name> { ... }`
// block whose `on <node> { ... }` body has a `volume <N>` sub-block
// per VolumeNumber, with kernel minors offset from the resource's
// base minor (vol 0 → minor, vol 1 → minor+1, …).
//
// This is the .res-renderer contract that lets DRBD treat the
// volumes as a write-order-preserving consistency group: snapshots
// against the resource capture every volume atomically and primary
// state is shared. The test guards against a regression where the
// dispatcher / reconciler accidentally fans one RD out into
// separate single-volume resources, breaking that guarantee.
//
// Scenario 4.W26 (per-VD storage pool) is exercised alongside —
// vol 0 lands on `fast` (NVMe-ish pool) and vol 1 on `slow` (HDD
// pool) — so the .res shows the per-volume backing-disk routing
// the dispatcher's per-VD `StorPoolName` override produces.
func TestApplyMultiVolumeRDRendersOneResourceWithVolumes(t *testing.T) {
	dir := t.TempDir()
	fx := storage.NewFakeExec()
	// Two distinct pools, two distinct LV names — vol 0 on `fast`,
	// vol 1 on `slow`. lvs returns empty (fresh create) for both.
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name fast/pvc-multi_00000",
		storage.FakeResponse{Stdout: []byte("")})
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name slow/pvc-multi_00001",
		storage.FakeResponse{Stdout: []byte("")})

	fast := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "fast", ThinPool: "tp"}, fx)
	slow := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "slow", ThinPool: "tp"}, fx)
	rec := satellite.NewReconciler(satellite.ReconcilerConfig{
		Providers: map[string]storage.Provider{"fast": fast, "slow": slow},
		Adm:       drbd.NewAdm(fx),
		StateDir:  dir,
		NodeName:  "n1",
	})

	_, err := rec.Apply(t.Context(), []*intent.DesiredResource{
		{
			Name:     "pvc-multi",
			NodeName: "n1",
			Volumes: []*intent.DesiredVolume{
				// 4.W26: per-VD pool routing — vol 0 fast, vol 1 slow.
				{VolumeNumber: 0, SizeKib: 1024 * 1024, StoragePool: "fast"},
				{VolumeNumber: 1, SizeKib: 2 * 1024 * 1024, StoragePool: "slow"},
			},
			Peers:           []intent.DesiredPeer{{Name: "n2"}},
			SkipInitialSync: skipInitTrue(),
			DrbdOptions: map[string]string{
				"port":            "7000",
				"node-id":         "0",
				"address":         "10.0.0.1",
				"minor":           "1000",
				"peer.n2.address": "10.0.0.2",
				"peer.n2.node-id": "1",
				"peer.n2.port":    "7000",
			},
		},
	})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}

	body, err := os.ReadFile(filepath.Join(dir, "pvc-multi.res"))
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}

	got := string(body)

	// One DRBD resource block — NOT two. If the reconciler fanned
	// the RD out into per-volume resources, we'd see no
	// `resource pvc-multi {` (and instead `pvc-multi_0`/`pvc-multi_1`).
	if c := strings.Count(got, "resource pvc-multi {"); c != 1 {
		t.Fatalf("want exactly 1 `resource pvc-multi {`, got %d in:\n%s", c, got)
	}

	// Two `volume <N> {` sub-blocks per `on <node> {}` block, one
	// each for local and peer = 4 total volume blocks across the
	// whole resource. This is the consistency-group shape.
	for _, want := range []string{
		"volume 0 {",
		"volume 1 {",
		// Per-VD pool routing — vol 0 on `fast`, vol 1 on `slow`
		// (scenario 4.W26). The local diskful host renders the
		// real backing path; peer renders the placeholder, which
		// stays the same across pools.
		"disk /dev/fast/pvc-multi_00000;",
		"disk /dev/slow/pvc-multi_00001;",
		// Kernel minors offset from base — vol 0 → minor 1000,
		// vol 1 → minor 1001. The renderer wires this in lockstep
		// with /dev/drbd<N> device-node names.
		"device /dev/drbd1000 minor 1000;",
		"device /dev/drbd1001 minor 1001;",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("missing %q in:\n%s", want, got)
		}
	}

	// Per `on {}` block: two volume sub-blocks each, one for
	// local (`on n1`) and one for peer (`on n2`) = 4 occurrences
	// of `volume ` in the rendered file.
	if c := strings.Count(got, "    volume "); c != 4 {
		t.Errorf("want 4 `volume` sub-blocks (2 vols x 2 hosts), got %d in:\n%s", c, got)
	}

	// `drbdadm create-md <rd>/<volNumber>` initialises metadata per
	// volume — Bug B.4 changed the per-RD walk to a per-volume probe
	// + create-md loop. Upstream LINSTOR's DrbdLayer.adjustResource
	// matches: hasMetaData per-volume, createMd per-volume for those
	// that lack it. Per-volume scoping is also a safety invariant —
	// an RD-scoped `create-md --force` would walk every volume and
	// wipe vol-0's existing GI + bitmap state on a late-add path.
	for _, want := range []string{
		"drbdadm create-md --force --max-peers=15 pvc-multi/0",
		"drbdadm create-md --force --max-peers=15 pvc-multi/1",
	} {
		if !slices.Contains(fx.CommandLines(), want) {
			t.Errorf("want %q; cmds:\n%v", want, fx.CommandLines())
		}
	}

	// Per-RD `drbdadm create-md ... pvc-multi` (no `/<vol>` suffix)
	// MUST NOT run — it would EBUSY against an already-attached
	// volume's minor and hot-loop the reconciler (Bug B.4 surface).
	forbidden := "drbdadm create-md --force --max-peers=15 pvc-multi"
	if slices.Contains(fx.CommandLines(), forbidden) {
		t.Errorf("per-RD create-md MUST NOT run (Bug B.4 regression); cmds:\n%v", fx.CommandLines())
	}

	// adjust runs against the resource name too — DRBD applies the
	// new .res to every volume in the consistency group atomically.
	if !slices.Contains(fx.CommandLines(), "drbdadm adjust pvc-multi") {
		t.Errorf("want `drbdadm adjust pvc-multi`; cmds:\n%v", fx.CommandLines())
	}
}

// TestApplyInvokesDrbdadmAdjust: writing the .res isn't enough — DRBD
// needs `adjust` to pick up changes. Apply must call it.
func TestApplyInvokesDrbdadmAdjust(t *testing.T) {
	dir := t.TempDir()
	fx := storage.NewFakeExec()
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-1_00000",
		storage.FakeResponse{Stdout: []byte("")})

	thin := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "tp"}, fx)
	rec := satellite.NewReconciler(satellite.ReconcilerConfig{
		Providers: map[string]storage.Provider{"thin1": thin},
		Adm:       drbd.NewAdm(fx),
		StateDir:  dir,
		NodeName:  "n1",
	})

	_, err := rec.Apply(t.Context(), []*intent.DesiredResource{
		{
			Name:     "pvc-1",
			NodeName: "n1",
			Volumes: []*intent.DesiredVolume{
				{VolumeNumber: 0, SizeKib: 1024 * 1024, StoragePool: "thin1"},
			},
			SkipInitialSync: skipInitTrue(),
			DrbdOptions: map[string]string{
				"port":    "7000",
				"node-id": "0",
				"address": "10.0.0.1",
				"minor":   "1000",
			},
		},
	})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}

	if !slices.Contains(fx.CommandLines(), "drbdadm adjust pvc-1") {
		t.Errorf("expected drbdadm adjust; got %v", fx.CommandLines())
	}
}

// TestApplyDisklessNoCreateMD: DISKLESS replicas have no metadata to
// initialise. Even though they get a .res file (DRBD still needs to
// know how to reach them), create-md must not run.
func TestApplyDisklessNoCreateMD(t *testing.T) {
	dir := t.TempDir()
	fx := storage.NewFakeExec()

	rec := satellite.NewReconciler(satellite.ReconcilerConfig{
		Providers: map[string]storage.Provider{},
		Adm:       drbd.NewAdm(fx),
		StateDir:  dir,
		NodeName:  "n1",
	})

	_, err := rec.Apply(t.Context(), []*intent.DesiredResource{
		{
			Name:     "pvc-1",
			NodeName: "n1",
			Flags:    []string{"DISKLESS"},
			DrbdOptions: map[string]string{
				"port":    "7000",
				"node-id": "0",
				"address": "10.0.0.1",
				"minor":   "1000",
			},
		},
	})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}

	for _, line := range fx.CommandLines() {
		if strings.HasPrefix(line, "drbdadm create-md") {
			t.Errorf("DISKLESS issued create-md: %s", line)
		}
	}
}

// TestApplyDisklessReportsDRBDDevicePath pins the device path of a
// diskless DRBD replica: /dev/drbd<minor>, as LINSTOR reports it. The
// REST view copies it into the volume linstor-csi reads on a remote
// attach; without it ControllerPublishVolume fails with "could not
// determine device path" on every attempt.
func TestApplyDisklessReportsDRBDDevicePath(t *testing.T) {
	fx := storage.NewFakeExec()

	rec := satellite.NewReconciler(satellite.ReconcilerConfig{
		Providers: map[string]storage.Provider{},
		Adm:       drbd.NewAdm(fx),
		StateDir:  t.TempDir(),
		NodeName:  "n1",
	})

	results, err := rec.Apply(t.Context(), []*intent.DesiredResource{
		{
			Name:     "pvc-remote",
			NodeName: "n1",
			Flags:    []string{"DISKLESS"},
			Volumes: []*intent.DesiredVolume{
				{VolumeNumber: 0, SizeKib: 1 << 20},
				{VolumeNumber: 1, SizeKib: 1 << 20, Minor: 1007},
			},
			DrbdOptions: map[string]string{
				"port":    "7000",
				"node-id": "0",
				"address": "10.0.0.1",
				"minor":   "1000",
			},
		},
	})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}

	if len(results) != 1 || !results[0].GetOk() {
		t.Fatalf("Apply results: %+v", results)
	}

	got := map[int32]string{}
	for _, v := range results[0].GetVolumes() {
		got[v.GetVolumeNumber()] = v.GetDevicePath()
	}

	want := map[int32]string{0: "/dev/drbd1000", 1: "/dev/drbd1007"}
	if !maps.Equal(got, want) {
		t.Errorf("diskless device paths: got %v, want %v", got, want)
	}
}

// TestApplyTriggersResizeOnGrow simulates the satellite picking up a
// VolumeDefinition update that grew the volume: lvs reports the LV
// already exists at 1 GiB, the desired size is 2 GiB → reconciler
// must call lvextend then drbdadm resize. Pins the upstream-style
// growth-path semantics CSI ControllerExpandVolume relies on.
//
// Bug 395 (P1, data integrity): this case uses an LVM_THIN pool — a
// zero-fill provider — so the fast path is preserved: the drbdadm
// resize KEEPS `--assume-clean` (the grown thin chunks read back as
// zeros on every replica, so no resync is needed). The non-zero-fill
// (thick LVM) counterpart is TestApplyThickResizeOmitsAssumeClean
// below, which asserts `--assume-clean` is dropped so DRBD resyncs.
func TestApplyTriggersResizeOnGrow(t *testing.T) {
	dir := t.TempDir()
	fx := storage.NewFakeExec()
	// Volume already exists.
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-grow_00000",
		storage.FakeResponse{Stdout: []byte("pvc-grow_00000\n")})
	// VolumeStatus: 1 GiB on disk (1024*1024 KiB).
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings --separator | -o lv_path,lv_size --units k --nosuffix vg/pvc-grow_00000",
		storage.FakeResponse{Stdout: []byte("/dev/vg/pvc-grow_00000|1048576\n")})

	thin := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "tp"}, fx)
	rec := satellite.NewReconciler(satellite.ReconcilerConfig{
		Providers: map[string]storage.Provider{"thin1": thin},
		Adm:       drbd.NewAdm(fx),
		StateDir:  dir,
		NodeName:  "n1",
	})

	// Desired: 2 GiB.
	_, err := rec.Apply(t.Context(), []*intent.DesiredResource{
		{
			Name:     "pvc-grow",
			NodeName: "n1",
			Volumes: []*intent.DesiredVolume{
				{VolumeNumber: 0, SizeKib: 2 * 1024 * 1024, StoragePool: "thin1"},
			},
			SkipInitialSync: skipInitTrue(),
			DrbdOptions: map[string]string{
				"port": "7000", "node-id": "0", "address": "10.0.0.1", "minor": "1000",
			},
		},
	})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}

	// Bug 305: the udev-less activation section shares the single
	// `--config` that carries the device filter — a repeated `--config`
	// is rejected by the LVM CLI, which had blocked the resize.
	//
	// 2098152k, not 2 GiB: the backing grows to the definition size
	// plus DRBD's internal metadata, as LINSTOR sizes it, so the DRBD
	// device ends at the definition size rather than short of it.
	want := []string{
		"lvextend --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } activation { udev_sync=0 udev_rules=0 } --size 2098152k vg/pvc-grow_00000",
		"drbdadm resize --assume-clean pvc-grow",
	}

	for _, w := range want {
		if !slices.Contains(fx.CommandLines(), w) {
			t.Errorf("expected %q in calls; got %v", w, fx.CommandLines())
		}
	}
}

// TestApplyThickResizeOmitsAssumeClean is the Bug 395 (P1, data
// integrity) regression: growing a thick-LVM-backed volume MUST issue
// `drbdadm resize` WITHOUT `--assume-clean`. Thick `LVM` is NOT
// zero-on-allocate — `lvextend` exposes recycled VG extents whose prior
// content differs per node — so the only way the grown region
// [old_size, new_size) ends up byte-identical across replicas is for
// DRBD to mark it out-of-sync and resync it from the UpToDate source.
// `--assume-clean` would skip that resync and silently diverge the
// replicas (0xA1 on w1 vs 0xB2 on w2, confirmed on the stand) with no
// out-of-sync flag.
//
// Mirror of TestApplyTriggersResizeOnGrow but with lvm.NewThick instead
// of lvm.NewThin — the lvextend/lvs command shapes are identical; only
// the drbdadm resize argv differs (no --assume-clean).
func TestApplyThickResizeOmitsAssumeClean(t *testing.T) {
	dir := t.TempDir()
	fx := storage.NewFakeExec()
	// Volume already exists (thick CreateVolume idempotent-skip probe).
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-grow_00000",
		storage.FakeResponse{Stdout: []byte("pvc-grow_00000\n")})
	// VolumeStatus: 1 GiB on disk (1024*1024 KiB).
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings --separator | -o lv_path,lv_size --units k --nosuffix vg/pvc-grow_00000",
		storage.FakeResponse{Stdout: []byte("/dev/vg/pvc-grow_00000|1048576\n")})

	thick := lvm.NewThick(lvm.ThickConfig{VolumeGroup: "vg"}, fx)
	rec := satellite.NewReconciler(satellite.ReconcilerConfig{
		Providers: map[string]storage.Provider{"thick1": thick},
		Adm:       drbd.NewAdm(fx),
		StateDir:  dir,
		NodeName:  "n1",
	})

	// Desired: 2 GiB.
	_, err := rec.Apply(t.Context(), []*intent.DesiredResource{
		{
			Name:     "pvc-grow",
			NodeName: "n1",
			Volumes: []*intent.DesiredVolume{
				{VolumeNumber: 0, SizeKib: 2 * 1024 * 1024, StoragePool: "thick1"},
			},
			SkipInitialSync: skipInitTrue(),
			DrbdOptions: map[string]string{
				"port": "7000", "node-id": "0", "address": "10.0.0.1", "minor": "1000",
			},
		},
	})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}

	// lvextend must run (the grow happened, to the definition size plus
	// DRBD's metadata) and drbdadm resize must follow WITHOUT
	// --assume-clean.
	wantLvextend := "lvextend --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } activation { udev_sync=0 udev_rules=0 } --size 2098152k vg/pvc-grow_00000"
	if !slices.Contains(fx.CommandLines(), wantLvextend) {
		t.Errorf("expected %q in calls; got %v", wantLvextend, fx.CommandLines())
	}

	wantResize := "drbdadm resize pvc-grow"
	if !slices.Contains(fx.CommandLines(), wantResize) {
		t.Errorf("expected %q in calls; got %v", wantResize, fx.CommandLines())
	}

	// Bug 395: the grown region MUST NOT be marked clean — assert no
	// drbdadm resize carries --assume-clean for the thick provider.
	for _, cl := range fx.CommandLines() {
		if strings.HasPrefix(cl, "drbdadm resize") && strings.Contains(cl, "--assume-clean") {
			t.Errorf("thick-LVM resize must omit --assume-clean (Bug 395); got %q", cl)
		}
	}
}

// TestApplyNoResizeOnFreshCreate: when the volume doesn't exist yet
// CreateVolume runs but ResizeVolume must NOT — there's nothing to
// grow. drbdadm resize is also skipped.
func TestApplyNoResizeOnFreshCreate(t *testing.T) {
	dir := t.TempDir()
	fx := storage.NewFakeExec()
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-new_00000",
		storage.FakeResponse{Stdout: []byte("")})

	thin := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "tp"}, fx)
	rec := satellite.NewReconciler(satellite.ReconcilerConfig{
		Providers: map[string]storage.Provider{"thin1": thin},
		Adm:       drbd.NewAdm(fx),
		StateDir:  dir,
		NodeName:  "n1",
	})

	_, err := rec.Apply(t.Context(), []*intent.DesiredResource{
		{
			Name:     "pvc-new",
			NodeName: "n1",
			Volumes: []*intent.DesiredVolume{
				{VolumeNumber: 0, SizeKib: 2 * 1024 * 1024, StoragePool: "thin1"},
			},
			SkipInitialSync: skipInitTrue(),
			DrbdOptions: map[string]string{
				"port": "7000", "node-id": "0", "address": "10.0.0.1", "minor": "1000",
			},
		},
	})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}

	for _, line := range fx.CommandLines() {
		if strings.HasPrefix(line, "lvextend --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } ") {
			t.Errorf("fresh create issued lvextend: %s", line)
		}

		if strings.HasPrefix(line, "drbdadm resize") {
			t.Errorf("fresh create issued drbdadm resize: %s", line)
		}
	}
}

// TestApplyDisklessReplicaSkipsResizeFanout is the U48 (P1) regression:
// a `vd set-size` grow MUST NOT fan `drbdadm resize` (nor any storage
// `lvextend`) out to a DISKLESS / TieBreaker replica. Upstream LINSTOR
// reportedly issued `drbdadm resize` on the diskless peer, which the
// kernel rejected with "requires a local disk" and wedged the volume
// mid-resize.
//
// In blockstor the gate is structural: applyStorageIfDiskful short-
// circuits for diskless replicas and returns resized=false, so the
// downstream `if resized { Adm.Resize() }` in finishDRBDApply never
// fires. This test pins that contract from the operator-visible side:
// a diskless replica whose desired Volume carries a GROWN SizeKib (the
// exact shape the controller stamps after a `vd s` on a resource with a
// diskless peer present) must produce ZERO lvextend and ZERO
// `drbdadm resize` calls. The desired Volume keeps a StoragePool set —
// this is the post-`r td --diskless` shape (Spec.Flags=[DISKLESS] but
// the Volume still carries its old pool), the worst case for an
// accidental resize fan-out.
func TestApplyDisklessReplicaSkipsResizeFanout(t *testing.T) {
	dir := t.TempDir()
	fx := storage.NewFakeExec()

	// No storage-provider expectations are registered: a diskless
	// replica must not touch the storage layer at all, so any lvs /
	// lvextend shell-out would surface as an unexpected-command panic
	// from the FakeExec (or, at minimum, the assertions below).
	thin := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "tp"}, fx)
	rec := satellite.NewReconciler(satellite.ReconcilerConfig{
		Providers: map[string]storage.Provider{"thin1": thin},
		Adm:       drbd.NewAdm(fx),
		StateDir:  dir,
		NodeName:  "n1",
	})

	// Desired: DISKLESS replica, Volume grown to 2 GiB (controller has
	// already propagated the new VolumeDefinition size into every
	// Resource's Volumes[], diskless ones included).
	_, err := rec.Apply(t.Context(), []*intent.DesiredResource{
		{
			Name:     "pvc-diskless-grow",
			NodeName: "n1",
			Flags:    []string{"DISKLESS"},
			Volumes: []*intent.DesiredVolume{
				{VolumeNumber: 0, SizeKib: 2 * 1024 * 1024, StoragePool: "thin1"},
			},
			SkipInitialSync: skipInitTrue(),
			DrbdOptions: map[string]string{
				"port": "7000", "node-id": "0", "address": "10.0.0.1", "minor": "1000",
			},
		},
	})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}

	for _, line := range fx.CommandLines() {
		if strings.HasPrefix(line, "lvextend ") {
			t.Errorf("U48: diskless replica issued lvextend (resize fanned to diskless): %s", line)
		}

		if strings.HasPrefix(line, "drbdadm resize") {
			t.Errorf("U48: diskless replica issued drbdadm resize "+
				"(\"requires a local disk\" wedge): %s", line)
		}
	}
}

// TestApplyRendersAllowTwoPrimaries verifies the option-hierarchy
// pipeline lands `allow-two-primaries yes;` in the generated .res
// file. Required for Ganesha-RWX (NFS export flips Primary on
// failover) and KubeVirt live-migration (both nodes Primary briefly).
func TestApplyRendersAllowTwoPrimaries(t *testing.T) {
	dir := t.TempDir()
	fx := storage.NewFakeExec()
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-rwx_00000",
		storage.FakeResponse{Stdout: []byte("")})

	thin := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "tp"}, fx)
	rec := satellite.NewReconciler(satellite.ReconcilerConfig{
		Providers: map[string]storage.Provider{"thin1": thin},
		Adm:       drbd.NewAdm(fx),
		StateDir:  dir,
		NodeName:  "n1",
	})

	_, err := rec.Apply(t.Context(), []*intent.DesiredResource{
		{
			Name:     "pvc-rwx",
			NodeName: "n1",
			Volumes: []*intent.DesiredVolume{
				{VolumeNumber: 0, SizeKib: 1024 * 1024, StoragePool: "thin1"},
			},
			SkipInitialSync: skipInitTrue(),
			DrbdOptions: map[string]string{
				"port": "7000", "node-id": "0", "address": "10.0.0.1", "minor": "1000",

				// The controller-side resolver folds this in from
				// `linstor c sp DrbdOptions/Net/allow-two-primaries yes`.
				"DrbdOptions/Net/allow-two-primaries": "yes",
			},
		},
	})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}

	body, err := os.ReadFile(filepath.Join(dir, "pvc-rwx.res"))
	if err != nil {
		t.Fatalf("read .res: %v", err)
	}

	if !strings.Contains(string(body), "allow-two-primaries yes;") {
		t.Errorf(".res missing allow-two-primaries; body=%s", body)
	}
}

// TestApplyDropsLinstorOnlyOptions: section-less DrbdOptions/* keys
// (e.g. DrbdOptions/AutoEvictAllowEviction set by piraeus-operator
// via /v1/controller/properties) must NOT land in the rendered .res
// — they're LINSTOR-controller-only knobs and drbdadm rejects the
// whole file with "Parse error: ... but got 'AutoEvictAllowEviction'"
// on the next `drbdadm primary`. Regression for stand-side smoke
// failure observed 2026-05-09.
func TestApplyDropsLinstorOnlyOptions(t *testing.T) {
	dir := t.TempDir()
	fx := storage.NewFakeExec()
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-noeviction_00000",
		storage.FakeResponse{Stdout: []byte("")})

	thin := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "tp"}, fx)
	rec := satellite.NewReconciler(satellite.ReconcilerConfig{
		Providers: map[string]storage.Provider{"thin1": thin},
		Adm:       drbd.NewAdm(fx),
		StateDir:  dir,
		NodeName:  "n1",
	})

	_, err := rec.Apply(t.Context(), []*intent.DesiredResource{
		{
			Name:     "pvc-noeviction",
			NodeName: "n1",
			Volumes: []*intent.DesiredVolume{
				{VolumeNumber: 0, SizeKib: 1024 * 1024, StoragePool: "thin1"},
			},
			SkipInitialSync: skipInitTrue(),
			DrbdOptions: map[string]string{
				"port": "7000", "node-id": "0", "address": "10.0.0.1", "minor": "1000",

				// Section-less: must be dropped
				"DrbdOptions/AutoEvictAllowEviction": "false",
				// Section-less: must be dropped
				"DrbdOptions/AutoplaceTarget": "3",
				// Real DRBD option: must land in net{} block
				"DrbdOptions/Net/rr-conflict": "retry-connect",
				// Real DRBD option: must land in options{} block
				"DrbdOptions/Resource/on-no-quorum": "suspend-io",
			},
		},
	})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}

	body, err := os.ReadFile(filepath.Join(dir, "pvc-noeviction.res"))
	if err != nil {
		t.Fatalf("read .res: %v", err)
	}

	if strings.Contains(string(body), "AutoEvictAllowEviction") {
		t.Errorf("LINSTOR-only key leaked into .res; body=%s", body)
	}

	if strings.Contains(string(body), "AutoplaceTarget") {
		t.Errorf("LINSTOR-only key (AutoplaceTarget) leaked into .res; body=%s", body)
	}

	if !strings.Contains(string(body), "rr-conflict retry-connect;") {
		t.Errorf("real DRBD net option missing; body=%s", body)
	}

	if !strings.Contains(string(body), "on-no-quorum suspend-io;") {
		t.Errorf("real DRBD resource option missing; body=%s", body)
	}
}

// TestApplyRendersRDProtocolIntoNetBlock: scenario 5.W01 — an RD-scope
// `DrbdOptions/Net/protocol=C` set by `linstor rd drbd-options
// --protocol C <rd>` reaches the satellite as a flat entry in
// DesiredResource.DrbdOptions and must land verbatim as
// `protocol C;` inside the rendered `net { }` block. Pinning the
// `net {` framing (not just the bare `protocol C;` substring) keeps
// the assertion honest — the renderer also stamps `protocol C;` at
// the resource-top level via the legacy Net.ProtocolC default, so a
// regression that drops the prop from splitDRBDOptions would still
// leave the substring present at the wrong scope.
func TestApplyRendersRDProtocolIntoNetBlock(t *testing.T) {
	dir := t.TempDir()
	fx := storage.NewFakeExec()
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/backups_00000",
		storage.FakeResponse{Stdout: []byte("")})

	thin := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "tp"}, fx)
	rec := satellite.NewReconciler(satellite.ReconcilerConfig{
		Providers: map[string]storage.Provider{"thin1": thin},
		Adm:       drbd.NewAdm(fx),
		StateDir:  dir,
		NodeName:  "n1",
	})

	_, err := rec.Apply(t.Context(), []*intent.DesiredResource{
		{
			Name:     "backups",
			NodeName: "n1",
			Volumes: []*intent.DesiredVolume{
				{VolumeNumber: 0, SizeKib: 1024 * 1024, StoragePool: "thin1"},
			},
			SkipInitialSync: skipInitTrue(),
			DrbdOptions: map[string]string{
				"port": "7000", "node-id": "0", "address": "10.0.0.1", "minor": "1000",

				// RD-scope prop the controller stamped onto the
				// effective DRBD options bag after `linstor rd
				// drbd-options --protocol C backups`.
				"DrbdOptions/Net/protocol": "C",
			},
		},
	})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}

	body, err := os.ReadFile(filepath.Join(dir, "backups.res"))
	if err != nil {
		t.Fatalf("read .res: %v", err)
	}

	got := string(body)

	// Must contain a `net { … protocol C; … }` block — the
	// scenario's load-bearing assertion against `grep protocol
	// /var/lib/linstor.d/backups.res`.
	if !strings.Contains(got, "net {") {
		t.Errorf(".res missing net{} block; body=%s", got)
	}

	netStart := strings.Index(got, "net {")
	netEnd := strings.Index(got[netStart:], "}")

	if netStart < 0 || netEnd < 0 {
		t.Fatalf("net{} block not delimited; body=%s", got)
	}

	netBlock := got[netStart : netStart+netEnd]
	if !strings.Contains(netBlock, "protocol C;") {
		t.Errorf("net{} block missing `protocol C;`; net-block=%q\nfull=%s", netBlock, got)
	}
}

// TestApplySkipsDRBDWhenLayerStackOmits: a Resource with explicit
// LayerStack=["STORAGE"] must NOT render a .res file or invoke
// drbdadm. Storage provider still runs (volume is created); the
// DRBD half is skipped wholesale.
//
// This is the foundation of Phase 9 single-replica local-storage
// mode: a PVC that doesn't need DRBD (e.g. ephemeral cache, single
// replica scratch space) provisions just an LV and the consumer Pod
// mounts it directly without a DRBD layer.
func TestApplySkipsDRBDWhenLayerStackOmits(t *testing.T) {
	dir := t.TempDir()
	fx := storage.NewFakeExec()
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-no-drbd_00000",
		storage.FakeResponse{Stdout: []byte("")})

	thin := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "tp"}, fx)
	rec := satellite.NewReconciler(satellite.ReconcilerConfig{
		Providers: map[string]storage.Provider{"thin1": thin},
		Adm:       drbd.NewAdm(fx),
		StateDir:  dir,
		NodeName:  "n1",
	})

	_, err := rec.Apply(t.Context(), []*intent.DesiredResource{
		{
			Name:     "pvc-no-drbd",
			NodeName: "n1",
			Volumes: []*intent.DesiredVolume{
				{VolumeNumber: 0, SizeKib: 1024 * 1024, StoragePool: "thin1"},
			},
			LayerStack:      []string{"STORAGE"},
			SkipInitialSync: skipInitTrue(),
			DrbdOptions:     map[string]string{},
		},
	})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}

	resPath := filepath.Join(dir, "pvc-no-drbd.res")
	if _, statErr := os.Stat(resPath); statErr == nil {
		t.Errorf(".res file rendered despite LayerStack=[STORAGE]: %s", resPath)
	}

	for _, line := range fx.CommandLines() {
		if strings.HasPrefix(line, "drbdadm ") || strings.HasPrefix(line, "drbdsetup ") {
			t.Errorf("DRBD command issued despite LayerStack=[STORAGE]: %s", line)
		}
	}
}

// TestApplyLayersLUKS: a Resource with LayerStack=["LUKS","STORAGE"]
// must run cryptsetup luksFormat (first activation) + luksOpen, then
// hand the /dev/mapper/<rd>-<vol>-luks path to the DRBD layer (when
// DRBD is also in the stack — here we omit it to isolate the LUKS
// path). Pins the Phase 9 LUKS plumbing.
func TestApplyLayersLUKS(t *testing.T) {
	dir := t.TempDir()
	fx := storage.NewFakeExec()
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-luks_00000",
		storage.FakeResponse{Stdout: []byte("")})
	// VolumeStatus query → reports the LV at a known path so the LUKS
	// layer has a non-empty device to format/open.
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings --separator | -o lv_path,lv_size --units k --nosuffix vg/pvc-luks_00000",
		storage.FakeResponse{Stdout: []byte("/dev/vg/pvc-luks_00000|1048576\n")})
	// cryptsetup isLuks fails on a fresh device → format runs.
	fx.Expect("cryptsetup isLuks /dev/vg/pvc-luks_00000",
		storage.FakeResponse{Err: errNotALUKSDevice})
	fx.Expect("blkid -p -o export /dev/vg/pvc-luks_00000",
		storage.FakeResponse{Err: storage.FakeExitError{Code: 2}})

	thin := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "tp"}, fx)
	rec := satellite.NewReconciler(satellite.ReconcilerConfig{
		Providers:  map[string]storage.Provider{"thin1": thin},
		Adm:        drbd.NewAdm(fx),
		StateDir:   dir,
		NodeName:   "n1",
		Cryptsetup: luks.NewCryptsetup(fx, anyBlockDevice()),
	})
	rec.SetLUKSKeys(storedLUKSKey("topsecret"))

	_, err := rec.Apply(t.Context(), []*intent.DesiredResource{
		{
			Name:     "pvc-luks",
			NodeName: "n1",
			Volumes: []*intent.DesiredVolume{
				{VolumeNumber: 0, SizeKib: 1024 * 1024, StoragePool: "thin1"},
			},
			LayerStack: []string{"LUKS", "STORAGE"},
		},
	})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}

	saw := func(needle string) bool {
		for _, line := range fx.CommandLines() {
			if strings.Contains(line, needle) {
				return true
			}
		}

		return false
	}

	if !saw("luksFormat") {
		t.Errorf("expected cryptsetup luksFormat call; got %v", fx.CommandLines())
	}

	if !saw("luksOpen") {
		t.Errorf("expected cryptsetup luksOpen call; got %v", fx.CommandLines())
	}
}

// TestApplyLUKSFailsUnderALockedMasterKey: explicit LUKS in stack but
// the master key is locked → apply fails fast rather than silently
// producing an unencrypted volume.
func TestApplyLUKSFailsUnderALockedMasterKey(t *testing.T) {
	dir := t.TempDir()
	fx := storage.NewFakeExec()
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-luks-empty_00000",
		storage.FakeResponse{Stdout: []byte("")})

	thin := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "tp"}, fx)
	rec := satellite.NewReconciler(satellite.ReconcilerConfig{
		Providers:  map[string]storage.Provider{"thin1": thin},
		Adm:        drbd.NewAdm(fx),
		StateDir:   dir,
		NodeName:   "n1",
		Cryptsetup: luks.NewCryptsetup(fx, anyBlockDevice()),
	})
	rec.SetLUKSKeys(&fakeLUKSKeys{err: luks.ErrMasterKeyLocked})

	results, err := rec.Apply(t.Context(), []*intent.DesiredResource{
		{
			Name:     "pvc-luks-empty",
			NodeName: "n1",
			Volumes: []*intent.DesiredVolume{
				{VolumeNumber: 0, SizeKib: 1024 * 1024, StoragePool: "thin1"},
			},
			LayerStack: []string{"LUKS", "STORAGE"},
		},
	})
	if err != nil {
		t.Fatalf("Apply outer error: %v", err)
	}

	if len(results) != 1 {
		t.Fatalf("results: got %d, want 1", len(results))
	}

	if results[0].GetOk() {
		t.Errorf("expected LUKS under a locked master key to fail")
	}

	if !strings.Contains(results[0].GetMessage(), luks.ErrMasterKeyLocked.Error()) {
		t.Errorf("error message should say the master key is locked; got %q", results[0].GetMessage())
	}
}

// TestApplyLUKSStorageNeverDRBD pins the satellite contract for
// `[LUKS,STORAGE]`: cryptsetup luksFormat on first activation,
// cryptsetup luksOpen on every reconcile, and *never* drbdadm /
// drbdsetup. Pairs with TestApplySkipsDRBDWhenLayerStackOmits — both
// are exit criteria for Phase 9.
func TestApplyLUKSStorageNeverDRBD(t *testing.T) {
	dir := t.TempDir()
	fx := storage.NewFakeExec()
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-luks-only_00000",
		storage.FakeResponse{Stdout: []byte("")})
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings --separator | -o lv_path,lv_size --units k --nosuffix vg/pvc-luks-only_00000",
		storage.FakeResponse{Stdout: []byte("/dev/vg/pvc-luks-only_00000|1048576\n")})
	// First reconcile: not yet a LUKS device → luksFormat will run.
	fx.Expect("cryptsetup isLuks /dev/vg/pvc-luks-only_00000",
		storage.FakeResponse{Err: errNotALUKSDevice})
	fx.Expect("blkid -p -o export /dev/vg/pvc-luks-only_00000",
		storage.FakeResponse{Err: storage.FakeExitError{Code: 2}})

	thin := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "tp"}, fx)
	rec := satellite.NewReconciler(satellite.ReconcilerConfig{
		Providers:  map[string]storage.Provider{"thin1": thin},
		Adm:        drbd.NewAdm(fx),
		StateDir:   dir,
		NodeName:   "n1",
		Cryptsetup: luks.NewCryptsetup(fx, anyBlockDevice()),
	})
	rec.SetLUKSKeys(storedLUKSKey("topsecret"))

	dr := []*intent.DesiredResource{
		{
			Name:     "pvc-luks-only",
			NodeName: "n1",
			Volumes: []*intent.DesiredVolume{
				{VolumeNumber: 0, SizeKib: 1024 * 1024, StoragePool: "thin1"},
			},
			LayerStack: []string{"LUKS", "STORAGE"},
		},
	}

	_, err := rec.Apply(t.Context(), dr)
	if err != nil {
		t.Fatalf("Apply (1st): %v", err)
	}

	// Second reconcile: device is now LUKS-formatted (probe succeeds);
	// luksOpen returns "already exists" because the mapper is still
	// open from the previous reconcile. Format must NOT run again.
	fx.Reset()
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-luks-only_00000",
		storage.FakeResponse{Stdout: []byte("pvc-luks-only_00000\n")})
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings --separator | -o lv_path,lv_size --units k --nosuffix vg/pvc-luks-only_00000",
		storage.FakeResponse{Stdout: []byte("/dev/vg/pvc-luks-only_00000|1048576\n")})
	fx.Expect("cryptsetup isLuks /dev/vg/pvc-luks-only_00000",
		storage.FakeResponse{}) // success — already a LUKS device
	fx.Expect("cryptsetup luksOpen /dev/vg/pvc-luks-only_00000 pvc-luks-only-0-luks --key-file -",
		storage.FakeResponse{Err: errLUKSOpenAlready})

	_, err = rec.Apply(t.Context(), dr)
	if err != nil {
		t.Fatalf("Apply (2nd): %v", err)
	}

	saw := func(needle string) bool {
		for _, line := range fx.CommandLines() {
			if strings.Contains(line, needle) {
				return true
			}
		}

		return false
	}

	if saw("luksFormat") {
		t.Errorf("idempotent reconcile re-ran luksFormat: %v", fx.CommandLines())
	}

	if !saw("luksOpen") {
		t.Errorf("idempotent reconcile must still call luksOpen (re-attach mapper after restart): %v",
			fx.CommandLines())
	}

	for _, line := range fx.CommandLines() {
		if strings.HasPrefix(line, "drbdadm ") || strings.HasPrefix(line, "drbdsetup ") {
			t.Errorf("DRBD command issued despite LayerStack=[LUKS,STORAGE]: %s", line)
		}
	}

	if _, statErr := os.Stat(filepath.Join(dir, "pvc-luks-only.res")); statErr == nil {
		t.Errorf(".res file rendered despite LayerStack=[LUKS,STORAGE]")
	}
}

// TestApplyDRBDLUKSStorageStack pins `[DRBD,LUKS,STORAGE]`: the .res
// file's `disk` line must point at /dev/mapper/<rd>-<vol>-luks (the
// LUKS mapper), NOT the raw LV path. Pointing DRBD at the mapper is
// what makes each peer encrypt its OWN storage independently: the
// mapper is the plaintext side, so what DRBD ships over the wire is
// pre-LUKS and only the underlying LV holds ciphertext. Encryption
// here is at-rest per node, not on the replication link.
func TestApplyDRBDLUKSStorageStack(t *testing.T) {
	dir := t.TempDir()
	fx := storage.NewFakeExec()
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-stack_00000",
		storage.FakeResponse{Stdout: []byte("")})
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings --separator | -o lv_path,lv_size --units k --nosuffix vg/pvc-stack_00000",
		storage.FakeResponse{Stdout: []byte("/dev/vg/pvc-stack_00000|1048576\n")})
	fx.Expect("cryptsetup isLuks /dev/vg/pvc-stack_00000",
		storage.FakeResponse{Err: errNotALUKSDevice})
	fx.Expect("blkid -p -o export /dev/vg/pvc-stack_00000",
		storage.FakeResponse{Err: storage.FakeExitError{Code: 2}})

	thin := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "tp"}, fx)
	rec := satellite.NewReconciler(satellite.ReconcilerConfig{
		Providers:  map[string]storage.Provider{"thin1": thin},
		Adm:        drbd.NewAdm(fx),
		StateDir:   dir,
		NodeName:   "n1",
		Cryptsetup: luks.NewCryptsetup(fx, anyBlockDevice()),
	})
	rec.SetLUKSKeys(storedLUKSKey("topsecret"))

	_, err := rec.Apply(t.Context(), []*intent.DesiredResource{
		{
			Name:     "pvc-stack",
			NodeName: "n1",
			Volumes: []*intent.DesiredVolume{
				{VolumeNumber: 0, SizeKib: 1024 * 1024, StoragePool: "thin1"},
			},
			LayerStack:      []string{"DRBD", "LUKS", "STORAGE"},
			SkipInitialSync: skipInitTrue(),
			DrbdOptions: map[string]string{
				"port": "7000", "node-id": "0", "address": "10.0.0.1", "minor": "1000",
			},
		},
	})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}

	body, err := os.ReadFile(filepath.Join(dir, "pvc-stack.res"))
	if err != nil {
		t.Fatalf("read .res: %v", err)
	}

	if !strings.Contains(string(body), "/dev/mapper/pvc-stack-0-luks") {
		t.Errorf(".res must point disk at the LUKS mapper, not the raw LV; body=%s", body)
	}

	if strings.Contains(string(body), "/dev/vg/pvc-stack_00000") {
		t.Errorf(".res must NOT point disk at the raw LV when LUKS is in the stack; body=%s", body)
	}

	saw := func(needle string) bool {
		for _, line := range fx.CommandLines() {
			if strings.Contains(line, needle) {
				return true
			}
		}

		return false
	}

	if !saw("luksFormat") {
		t.Errorf("expected cryptsetup luksFormat in [DRBD,LUKS,STORAGE] apply; got %v", fx.CommandLines())
	}

	if !saw("luksOpen") {
		t.Errorf("expected cryptsetup luksOpen in [DRBD,LUKS,STORAGE] apply; got %v", fx.CommandLines())
	}
}

// TestApplyDRBDResizeErrorSurfaces: when storage grew and `drbdadm
// resize` then fails, the per-resource result must reflect Ok=false
// with the resize error in the message. The .res file has already
// been written by this point — the next reconcile picks up where
// this one left off (same firstActivation=false / no double-create-md
// invariant the abort-mid-Apply test pins).
func TestApplyDRBDResizeErrorSurfaces(t *testing.T) {
	dir := t.TempDir()
	fx := storage.NewFakeExec()

	// LV already exists — triggers the resize path in applyStorage.
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-resize-fail_00000",
		storage.FakeResponse{Stdout: []byte("pvc-resize-fail_00000\n")})
	// VolumeStatus reports current size 1 GiB; desired is 2 GiB.
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings --separator | -o lv_path,lv_size --units k --nosuffix vg/pvc-resize-fail_00000",
		storage.FakeResponse{Stdout: []byte("/dev/vg/pvc-resize-fail_00000|1048576\n")})
	// drbdadm resize fails (e.g. peer not connected).
	fx.Expect("drbdadm resize --assume-clean pvc-resize-fail",
		storage.FakeResponse{Err: errDrbdadmResizeFail})

	thin := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "tp"}, fx)
	rec := satellite.NewReconciler(satellite.ReconcilerConfig{
		Providers: map[string]storage.Provider{"thin1": thin},
		Adm:       drbd.NewAdm(fx),
		StateDir:  dir,
		NodeName:  "n1",
	})

	results, err := rec.Apply(t.Context(), []*intent.DesiredResource{
		{
			Name:     "pvc-resize-fail",
			NodeName: "n1",
			Volumes: []*intent.DesiredVolume{
				{VolumeNumber: 0, SizeKib: 2 * 1024 * 1024, StoragePool: "thin1"},
			},
			SkipInitialSync: skipInitTrue(),
			DrbdOptions: map[string]string{
				"port": "7000", "node-id": "0", "address": "10.0.0.1", "minor": "1000",
			},
		},
	})
	if err != nil {
		t.Fatalf("Apply outer error: %v", err)
	}

	if results[0].GetOk() {
		t.Errorf("Ok=true on drbdadm resize failure; want false")
	}

	if !strings.Contains(strings.ToLower(results[0].GetMessage()), "resize") {
		t.Errorf("error message must mention resize; got %q", results[0].GetMessage())
	}

	// .res file must already be on disk so the next reconcile sees
	// firstActivation=false. Pins the same convergence guarantee the
	// abort-mid-Apply test relies on.
	if _, statErr := os.Stat(filepath.Join(dir, "pvc-resize-fail.res")); statErr != nil {
		t.Errorf(".res file should be written before drbdadm resize; got %v", statErr)
	}
}

// TestApplyUnknownStoragePool: a DesiredVolume pointing at a pool
// not registered with the satellite must surface as a per-resource
// Ok=false with a clear "unknown storage pool" message — never as a
// gRPC error. The controller distinguishes pool-misconfiguration
// (operator visible, retryable) from transport faults; conflating
// the two would break the ApplyResources batch contract.
func TestApplyUnknownStoragePool(t *testing.T) {
	dir := t.TempDir()
	fx := storage.NewFakeExec()

	thin := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "tp"}, fx)
	rec := satellite.NewReconciler(satellite.ReconcilerConfig{
		// Only "thin1" is registered; the test asks for "ghost-pool".
		Providers: map[string]storage.Provider{"thin1": thin},
		Adm:       drbd.NewAdm(fx),
		StateDir:  dir,
		NodeName:  "n1",
	})

	results, err := rec.Apply(t.Context(), []*intent.DesiredResource{
		{
			Name:     "pvc-bad-pool",
			NodeName: "n1",
			Volumes: []*intent.DesiredVolume{
				{VolumeNumber: 0, SizeKib: 1024 * 1024, StoragePool: "ghost-pool"},
			},
			SkipInitialSync: skipInitTrue(),
			DrbdOptions: map[string]string{
				"port": "7000", "node-id": "0", "address": "10.0.0.1", "minor": "1000",
			},
		},
	})
	if err != nil {
		t.Fatalf("Apply outer error: %v", err)
	}

	if len(results) != 1 {
		t.Fatalf("results: got %d, want 1", len(results))
	}

	if results[0].GetOk() {
		t.Errorf("Ok=true on unknown pool; want false")
	}

	if !strings.Contains(strings.ToLower(results[0].GetMessage()), "ghost-pool") {
		t.Errorf("error message must mention the missing pool name; got %q",
			results[0].GetMessage())
	}

	if results[0].GetWaitingForController() {
		t.Errorf("a named pool this node has no provider for read as a wait; want a failed apply")
	}

	// No DRBD commands should fire — we bail before applyDRBD.
	for _, line := range fx.CommandLines() {
		if strings.HasPrefix(line, "drbdadm ") {
			t.Errorf("drbdadm should not run when storage step fails: %s", line)
		}
	}
}

// A diskful replica whose volumes name no pool yet waits for it, like
// the other stamps a fresh replica can be seen without: no storage is
// touched and the result is a wait, not a failed apply. Reported as a
// failure, it put an ApplyFailed Warning on a replica that came up a
// second later.
func TestApplyWithoutAPoolYetWaits(t *testing.T) {
	dir := t.TempDir()
	fx := storage.NewFakeExec()

	thin := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "tp"}, fx)
	rec := satellite.NewReconciler(satellite.ReconcilerConfig{
		Providers: map[string]storage.Provider{"thin1": thin},
		Adm:       drbd.NewAdm(fx),
		StateDir:  dir,
		NodeName:  "n1",
	})

	results, err := rec.Apply(t.Context(), []*intent.DesiredResource{
		{
			Name:     "pvc-no-pool-yet",
			NodeName: "n1",
			Volumes: []*intent.DesiredVolume{
				{VolumeNumber: 0, SizeKib: 1024 * 1024},
			},
			SkipInitialSync: skipInitTrue(),
			DrbdOptions: map[string]string{
				"port": "7000", "node-id": "0", "address": "10.0.0.1", "minor": "1000",
			},
		},
	})
	if err != nil {
		t.Fatalf("Apply outer error: %v", err)
	}

	if len(results) != 1 {
		t.Fatalf("results: got %d, want 1", len(results))
	}

	if results[0].GetOk() || !results[0].GetWaitingForController() {
		t.Fatalf("result Ok=%v WaitingForController=%v (%q); want a wait",
			results[0].GetOk(), results[0].GetWaitingForController(), results[0].GetMessage())
	}

	if lines := fx.CommandLines(); len(lines) != 0 {
		t.Errorf("a replica without a pool ran %v; want nothing run", lines)
	}
}

// TestApplyInactiveOnlyDownsDRBD: a Resource with the INACTIVE flag
// (the operator called `linstor r deactivate`) must NOT touch storage
// or render the .res file — just `drbdadm down` to remove the kernel
// resource. Pins the node-maintenance path piraeus-operator uses:
// later activate restores without losing port/node-id allocations or
// having to re-sync.
func TestApplyInactiveOnlyDownsDRBD(t *testing.T) {
	dir := t.TempDir()
	fx := storage.NewFakeExec()

	// Bug 350 fail-closed down-veto: the operator deactivated a
	// steady-state replica, so the kernel probe reports a quiescent
	// (Established, no resync) slot — a CONCLUSIVE result that lets the
	// down proceed. Without a registered probe response the FakeExec
	// would return empty output, which the fail-closed veto correctly
	// treats as inconclusive and defers; a genuine deactivate of a live
	// resource has an observable, quiescent kernel slot.
	fx.Expect("drbdsetup status pvc-inactive --json", storage.FakeResponse{
		Stdout: []byte(`[{"name":"pvc-inactive","connections":[
			{"name":"worker-1","connection-state":"Connected","peer_devices":[
				{"volume":0,"replication-state":"Established","peer-disk-state":"UpToDate"}]}]}]`),
	})

	thin := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "tp"}, fx)
	rec := satellite.NewReconciler(satellite.ReconcilerConfig{
		Providers: map[string]storage.Provider{"thin1": thin},
		Adm:       drbd.NewAdm(fx),
		StateDir:  dir,
		NodeName:  "n1",
	})

	results, err := rec.Apply(t.Context(), []*intent.DesiredResource{
		{
			Name:     "pvc-inactive",
			NodeName: "n1",
			Flags:    []string{"INACTIVE"},
			Volumes: []*intent.DesiredVolume{
				{VolumeNumber: 0, SizeKib: 1024 * 1024, StoragePool: "thin1"},
			},
			DrbdOptions: map[string]string{
				"port": "7000", "node-id": "0", "address": "10.0.0.1", "minor": "1000",
			},
		},
	})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}

	if !results[0].GetOk() {
		t.Errorf("Ok=false on INACTIVE: %s", results[0].GetMessage())
	}

	saw := func(needle string) bool {
		for _, line := range fx.CommandLines() {
			if strings.Contains(line, needle) {
				return true
			}
		}

		return false
	}

	if !saw("drbdadm down pvc-inactive") {
		t.Errorf("INACTIVE must run drbdadm down; got %v", fx.CommandLines())
	}

	if saw("lvcreate") {
		t.Errorf("INACTIVE must not touch storage; got %v", fx.CommandLines())
	}

	if saw("drbdadm adjust") || saw("drbdadm create-md") {
		t.Errorf("INACTIVE must skip the rest of the DRBD cycle; got %v",
			fx.CommandLines())
	}

	// .res file must NOT have been touched (deactivate preserves
	// the on-disk artefact for later activation).
	if _, statErr := os.Stat(filepath.Join(dir, "pvc-inactive.res")); statErr == nil {
		t.Errorf("INACTIVE must not write a .res file")
	}
}

// TestApplyInactiveVetoesDownDuringResync (Bug 350): the INACTIVE
// flag must NOT trigger `drbdadm down` while the kernel reports an
// in-flight resync (SyncTarget here). This is the defense-in-depth
// veto: a stale INACTIVE flag slipping past the controller's uncached
// flag adoption would otherwise abort the resync of a just-reactivated
// replica, wedging the peer Inconsistent forever. The veto surfaces a
// transient failure (Ok=false) so the reconcile requeues and the next
// pass re-evaluates against authoritative flags / a finished resync.
func TestApplyInactiveVetoesDownDuringResync(t *testing.T) {
	dir := t.TempDir()
	fx := storage.NewFakeExec()

	// Kernel truth: a resync is in flight on volume 0 (SyncTarget).
	fx.Expect("drbdsetup status pvc-inactive --json", storage.FakeResponse{
		Stdout: []byte(`[{"name":"pvc-inactive","connections":[
			{"name":"worker-1","connection-state":"Connected","peer_devices":[
				{"volume":0,"replication-state":"SyncTarget","peer-disk-state":"UpToDate"}]}]}]`),
	})

	thin := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "tp"}, fx)
	rec := satellite.NewReconciler(satellite.ReconcilerConfig{
		Providers: map[string]storage.Provider{"thin1": thin},
		Adm:       drbd.NewAdm(fx),
		StateDir:  dir,
		NodeName:  "n1",
	})

	results, err := rec.Apply(t.Context(), []*intent.DesiredResource{
		{
			Name:     "pvc-inactive",
			NodeName: "n1",
			Flags:    []string{"INACTIVE"},
			Volumes: []*intent.DesiredVolume{
				{VolumeNumber: 0, SizeKib: 1024 * 1024, StoragePool: "thin1"},
			},
			DrbdOptions: map[string]string{
				"port": "7000", "node-id": "0", "address": "10.0.0.1", "minor": "1000",
			},
		},
	})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}

	if results[0].GetOk() {
		t.Errorf("veto must surface Ok=false to requeue; got Ok=true")
	}

	for _, line := range fx.CommandLines() {
		if strings.Contains(line, "drbdadm down") {
			t.Errorf("veto must NOT run drbdadm down during resync; got %v", fx.CommandLines())
		}
	}
}

// TestApplyInactiveDefersDownOnInconclusiveProbe (Bug 350 cold-start):
// on a freshly-booted satellite the kernel probe (`drbdsetup status
// --json`) can error/time out or return truncated output. That is an
// INCONCLUSIVE result — NOT the verbatim "resource not loaded" branch —
// so the fail-closed veto must DEFER the down (Ok=false to requeue) and
// run NO `drbdadm down`. Pre-fix this failed OPEN and a spurious down
// aborted a just-reactivated replica's resync at ~5%.
func TestApplyInactiveDefersDownOnInconclusiveProbe(t *testing.T) {
	dir := t.TempDir()
	fx := storage.NewFakeExec()

	// Cold-satellite timing: the probe exits non-zero with output that
	// is NOT a not-loaded sentinel (a timeout / netlink hiccup).
	fx.Expect("drbdsetup status pvc-inactive --json", storage.FakeResponse{
		Stdout: []byte("error receiving netlink message\n"),
		Err:    errInconclusiveProbe,
	})

	thin := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "tp"}, fx)
	rec := satellite.NewReconciler(satellite.ReconcilerConfig{
		Providers: map[string]storage.Provider{"thin1": thin},
		Adm:       drbd.NewAdm(fx),
		StateDir:  dir,
		NodeName:  "n1",
	})

	results, err := rec.Apply(t.Context(), []*intent.DesiredResource{
		{
			Name:     "pvc-inactive",
			NodeName: "n1",
			Flags:    []string{"INACTIVE"},
			Volumes: []*intent.DesiredVolume{
				{VolumeNumber: 0, SizeKib: 1024 * 1024, StoragePool: "thin1"},
			},
			DrbdOptions: map[string]string{
				"port": "7000", "node-id": "0", "address": "10.0.0.1", "minor": "1000",
			},
		},
	})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}

	if results[0].GetOk() {
		t.Errorf("inconclusive probe must surface Ok=false to requeue; got Ok=true")
	}

	for _, line := range fx.CommandLines() {
		if strings.Contains(line, "drbdadm down") {
			t.Errorf("fail-closed veto must NOT run drbdadm down on inconclusive probe; got %v", fx.CommandLines())
		}
	}
}

// TestApplyInactiveDownsWhenSlotConclusivelyGone (Bug 350 anti-
// infinite-defer): once the slot has actually been downed (or was
// never up), `drbdsetup status` returns the verbatim "No such
// resource" not-loaded message. That is CONCLUSIVE absence, so the
// veto must allow the down to proceed (a no-op `drbdadm down`) rather
// than defer forever. This bounds the fail-closed defer: a genuinely
// idle INACTIVE replica still converges.
func TestApplyInactiveDownsWhenSlotConclusivelyGone(t *testing.T) {
	dir := t.TempDir()
	fx := storage.NewFakeExec()

	// Conclusive not-loaded: the slot is gone.
	fx.Expect("drbdsetup status pvc-inactive --json", storage.FakeResponse{
		Stdout: []byte("No such resource: pvc-inactive\n"),
		Err:    errInconclusiveProbe,
	})

	thin := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "tp"}, fx)
	rec := satellite.NewReconciler(satellite.ReconcilerConfig{
		Providers: map[string]storage.Provider{"thin1": thin},
		Adm:       drbd.NewAdm(fx),
		StateDir:  dir,
		NodeName:  "n1",
	})

	results, err := rec.Apply(t.Context(), []*intent.DesiredResource{
		{
			Name:     "pvc-inactive",
			NodeName: "n1",
			Flags:    []string{"INACTIVE"},
			Volumes: []*intent.DesiredVolume{
				{VolumeNumber: 0, SizeKib: 1024 * 1024, StoragePool: "thin1"},
			},
			DrbdOptions: map[string]string{
				"port": "7000", "node-id": "0", "address": "10.0.0.1", "minor": "1000",
			},
		},
	})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}

	if !results[0].GetOk() {
		t.Errorf("conclusively-gone slot must allow the down (Ok=true); got Ok=false: %s", results[0].GetMessage())
	}

	var sawDown bool

	for _, line := range fx.CommandLines() {
		if strings.Contains(line, "drbdadm down pvc-inactive") {
			sawDown = true
		}
	}

	if !sawDown {
		t.Errorf("conclusively-gone slot must still attempt the down; got %v", fx.CommandLines())
	}
}

// TestApplyLUKSWithoutCryptsetupWrapper: LayerStack contains LUKS
// but the satellite was configured without a Cryptsetup wrapper
// (e.g. cryptsetup binary missing). applyLUKS must fail loudly with
// a clear message rather than silently produce an unencrypted
// volume — pinning the second of two "fail loud, never silent" gates
// (the first is the empty-passphrase gate).
func TestApplyLUKSWithoutCryptsetupWrapper(t *testing.T) {
	dir := t.TempDir()
	fx := storage.NewFakeExec()
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-no-cs_00000",
		storage.FakeResponse{Stdout: []byte("")})

	thin := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "tp"}, fx)
	rec := satellite.NewReconciler(satellite.ReconcilerConfig{
		Providers: map[string]storage.Provider{"thin1": thin},
		Adm:       drbd.NewAdm(fx),
		StateDir:  dir,
		NodeName:  "n1",
		// Cryptsetup intentionally nil.
	})

	results, err := rec.Apply(t.Context(), []*intent.DesiredResource{
		{
			Name:     "pvc-no-cs",
			NodeName: "n1",
			Volumes: []*intent.DesiredVolume{
				{VolumeNumber: 0, SizeKib: 1024 * 1024, StoragePool: "thin1"},
			},
			LayerStack: []string{"LUKS", "STORAGE"},
		},
	})
	if err != nil {
		t.Fatalf("Apply outer error: %v", err)
	}

	if len(results) != 1 {
		t.Fatalf("results: got %d, want 1", len(results))
	}

	if results[0].GetOk() {
		t.Errorf("expected LUKS-without-cryptsetup-wrapper to fail; got Ok=true")
	}

	if !strings.Contains(strings.ToLower(results[0].GetMessage()), "cryptsetup") {
		t.Errorf("error message should mention cryptsetup; got %q", results[0].GetMessage())
	}
}

// TestApplyLUKSResizeChainsThroughMapper: when the storage layer just
// grew (existing LV resized to a larger SizeKib), applyLUKS must run
// `cryptsetup resize` on the mapper so DRBD's subsequent resize sees
// the full grown device. Without this step the consumer's view stays
// at the original LUKS-mapped portion.
//
// Pins the chain: storage grow → cryptsetup resize → drbdadm resize.
// Critical for ControllerExpandVolume on encrypted PVCs.
func TestApplyLUKSResizeChainsThroughMapper(t *testing.T) {
	dir := t.TempDir()
	fx := storage.NewFakeExec()
	// LV already exists (resize path, not first create).
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-luks-grow_00000",
		storage.FakeResponse{Stdout: []byte("pvc-luks-grow_00000\n")})
	// VolumeStatus reports current size (1 GiB) — desired is 2 GiB.
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings --separator | -o lv_path,lv_size --units k --nosuffix vg/pvc-luks-grow_00000",
		storage.FakeResponse{Stdout: []byte("/dev/vg/pvc-luks-grow_00000|1048576\n")})
	// isLuks succeeds → already a LUKS device, format skipped.
	fx.Expect("cryptsetup isLuks /dev/vg/pvc-luks-grow_00000",
		storage.FakeResponse{})
	// luksOpen returns "already exists" — mapper carried over from
	// previous reconcile.
	fx.Expect("cryptsetup luksOpen /dev/vg/pvc-luks-grow_00000 pvc-luks-grow-0-luks --key-file -",
		storage.FakeResponse{Err: errLUKSOpenAlready})

	thin := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "tp"}, fx)
	rec := satellite.NewReconciler(satellite.ReconcilerConfig{
		Providers:  map[string]storage.Provider{"thin1": thin},
		Adm:        drbd.NewAdm(fx),
		StateDir:   dir,
		NodeName:   "n1",
		Cryptsetup: luks.NewCryptsetup(fx, anyBlockDevice()),
	})
	rec.SetLUKSKeys(storedLUKSKey("topsecret"))

	_, err := rec.Apply(t.Context(), []*intent.DesiredResource{
		{
			Name:     "pvc-luks-grow",
			NodeName: "n1",
			Volumes: []*intent.DesiredVolume{
				{VolumeNumber: 0, SizeKib: 2 * 1024 * 1024, StoragePool: "thin1"},
			},
			LayerStack: []string{"LUKS", "STORAGE"},
		},
	})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}

	saw := func(needle string) bool {
		for _, line := range fx.CommandLines() {
			if strings.Contains(line, needle) {
				return true
			}
		}

		return false
	}

	if !saw("lvextend") {
		t.Errorf("storage layer must run lvextend on grow; got %v", fx.CommandLines())
	}

	// The cryptsetup resize is the chain link between storage grow
	// and DRBD resize — without it the consumer's view stays at the
	// original LUKS-mapped portion. Post-Issue 175 runWithKey calls
	// cryptsetup directly (no `sh -c`), so the recorded line is
	// `cryptsetup resize pvc-luks-grow-0-luks --key-file -`.
	if !saw("cryptsetup resize pvc-luks-grow-0-luks") {
		t.Errorf("expected cryptsetup resize on the LUKS mapper; got %v",
			fx.CommandLines())
	}
}

// TestApplyLUKSConvergeResizeAfterCrashRecovery pins the
// convergence-path resize trigger: when a prior reconcile widened
// the underlying LV but the satellite never reached `cryptsetup
// resize` (process killed mid-flight, OOM, evict + reschedule), the
// next pass observes Spec.SizeKib == status.UsableKib, so the
// applyStorage `resized` predicate goes false and the legacy code
// path skipped LUKS resize forever — pinning the mapper at the old
// size and starving DRBD's view of the grown disk.
//
// The fix probes the mapper vs underlying device with
// `blockdev --getsize64`: if the underlying outgrew the mapper by
// more than the 1 MiB drift tolerance, fire cryptsetup resize even
// though applyStorage didn't grow anything this pass. The OR-chain
// in applyOne then folds the LUKS-grew bool back into the resized
// signal so `drbdadm resize` also fires.
//
// Repro on a real stand: e2e6 with FILE_THIN pool, the file was
// truncated to 128 MiB out-of-band, the REST resize to 128 MiB
// returned 200 OK, and the satellite then never re-fired cryptsetup
// resize because vol.SizeKib already matched the file size — the
// mapper stayed at 48 MiB while the file held 128 MiB.
func TestApplyLUKSConvergeResizeAfterCrashRecovery(t *testing.T) {
	dir := t.TempDir()
	fx := storage.NewFakeExec()
	// LV already exists at spec size — storage layer is in sync.
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-luks-conv_00000",
		storage.FakeResponse{Stdout: []byte("pvc-luks-conv_00000\n")})
	// VolumeStatus reports the LV already at 2 GiB — matches Spec —
	// so applyStorage's grow predicate goes false, resized=false.
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings --separator | -o lv_path,lv_size --units k --nosuffix vg/pvc-luks-conv_00000",
		storage.FakeResponse{Stdout: []byte("/dev/vg/pvc-luks-conv_00000|2097152\n")})
	// isLuks succeeds → already formatted.
	fx.Expect("cryptsetup isLuks /dev/vg/pvc-luks-conv_00000",
		storage.FakeResponse{})
	// luksOpen returns "already exists" — mapper held over from a
	// previous reconcile.
	fx.Expect("cryptsetup luksOpen /dev/vg/pvc-luks-conv_00000 pvc-luks-conv-0-luks --key-file -",
		storage.FakeResponse{Err: errLUKSOpenAlready})
	// Drift probe: underlying device is at 2 GiB.
	fx.Expect("blockdev --getsize64 /dev/vg/pvc-luks-conv_00000",
		storage.FakeResponse{Stdout: []byte("2147483648\n")})
	// Mapper still at 1 GiB - LUKS-header — stuck small from a
	// previous reconcile that crashed after applyStorage but
	// before cryptsetup resize. The 16 MiB carve-out below
	// matches LUKS2's default header size.
	fx.Expect("blockdev --getsize64 /dev/mapper/pvc-luks-conv-0-luks",
		storage.FakeResponse{Stdout: []byte("1056964608\n")})

	thin := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "tp"}, fx)
	rec := satellite.NewReconciler(satellite.ReconcilerConfig{
		Providers:  map[string]storage.Provider{"thin1": thin},
		Adm:        drbd.NewAdm(fx),
		StateDir:   dir,
		NodeName:   "n1",
		Cryptsetup: luks.NewCryptsetup(fx, anyBlockDevice()),
		Exec:       fx,
	})
	rec.SetLUKSKeys(storedLUKSKey("topsecret"))

	_, err := rec.Apply(t.Context(), []*intent.DesiredResource{
		{
			Name:     "pvc-luks-conv",
			NodeName: "n1",
			Volumes: []*intent.DesiredVolume{
				{VolumeNumber: 0, SizeKib: 2 * 1024 * 1024, StoragePool: "thin1"},
			},
			LayerStack: []string{"DRBD", "LUKS", "STORAGE"},
			// Bug 360: an already-converged resource (this is a
			// crash-recovery convergence pass) always carries the
			// controller-allocated local node-id — the dispatcher
			// only omits it pre-allocation, which a previously-resized
			// resource is well past. Without it the Bug 360 first-
			// activation gate (correctly) defers the whole DRBD path.
			SkipInitialSync: skipInitTrue(),
			DrbdOptions: map[string]string{
				"port":    "7000",
				"node-id": "0",
				"address": "10.0.0.1",
				"minor":   "1000",
			},
		},
	})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}

	saw := func(needle string) bool {
		for _, line := range fx.CommandLines() {
			if strings.Contains(line, needle) {
				return true
			}
		}

		return false
	}

	// Storage layer must NOT have run lvextend — the LV is already
	// at spec size on this reconcile pass.
	if saw("lvextend") {
		t.Errorf("storage layer must NOT extend (already at spec); got %v", fx.CommandLines())
	}

	// The convergence path MUST run cryptsetup resize: the mapper is
	// still stuck small from a prior partial reconcile. Without this
	// the mapper would stay at the old size forever (no further
	// resized=true event ever fires).
	if !saw("cryptsetup resize pvc-luks-conv-0-luks") {
		t.Errorf("convergence path must run cryptsetup resize when mapper lags underlying; got %v",
			fx.CommandLines())
	}

	// AND drbdadm resize must follow — applyOne ORs luksGrew into
	// resized so DRBD's lower-disk re-read fires too. The `--assume-
	// clean` flag is the resize.go-wrapper-applied default — we
	// substring-match to avoid pinning the exact arg shape.
	if !saw("drbdadm resize") || !saw("pvc-luks-conv") {
		t.Errorf("convergence path must chain into drbdadm resize; got %v",
			fx.CommandLines())
	}
}

// TestApplyLUKSConvergeNoOpWhenMapperMatches: counterpart of the
// crash-recovery test above — when the mapper is already at the
// expected size (steady state, every reconcile after the first), the
// drift probe MUST report no drift and cryptsetup resize MUST NOT
// fire. Without this guard every reconcile would shell out to
// cryptsetup once per volume.
func TestApplyLUKSConvergeNoOpWhenMapperMatches(t *testing.T) {
	dir := t.TempDir()
	fx := storage.NewFakeExec()
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-luks-steady_00000",
		storage.FakeResponse{Stdout: []byte("pvc-luks-steady_00000\n")})
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings --separator | -o lv_path,lv_size --units k --nosuffix vg/pvc-luks-steady_00000",
		storage.FakeResponse{Stdout: []byte("/dev/vg/pvc-luks-steady_00000|1048576\n")})
	fx.Expect("cryptsetup isLuks /dev/vg/pvc-luks-steady_00000",
		storage.FakeResponse{})
	fx.Expect("cryptsetup luksOpen /dev/vg/pvc-luks-steady_00000 pvc-luks-steady-0-luks --key-file -",
		storage.FakeResponse{Err: errLUKSOpenAlready})
	// Both probes report sizes that differ only by the LUKS header
	// (16 MiB) — steady-state, no drift.
	fx.Expect("blockdev --getsize64 /dev/vg/pvc-luks-steady_00000",
		storage.FakeResponse{Stdout: []byte("1073741824\n")})
	fx.Expect("blockdev --getsize64 /dev/mapper/pvc-luks-steady-0-luks",
		storage.FakeResponse{Stdout: []byte("1056964608\n")})

	thin := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "tp"}, fx)
	rec := satellite.NewReconciler(satellite.ReconcilerConfig{
		Providers:  map[string]storage.Provider{"thin1": thin},
		Adm:        drbd.NewAdm(fx),
		StateDir:   dir,
		NodeName:   "n1",
		Cryptsetup: luks.NewCryptsetup(fx, anyBlockDevice()),
		Exec:       fx,
	})
	rec.SetLUKSKeys(storedLUKSKey("topsecret"))

	_, err := rec.Apply(t.Context(), []*intent.DesiredResource{
		{
			Name:     "pvc-luks-steady",
			NodeName: "n1",
			Volumes: []*intent.DesiredVolume{
				{VolumeNumber: 0, SizeKib: 1 * 1024 * 1024, StoragePool: "thin1"},
			},
			LayerStack: []string{"DRBD", "LUKS", "STORAGE"},
		},
	})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}

	for _, line := range fx.CommandLines() {
		if strings.Contains(line, "cryptsetup resize") {
			t.Errorf("steady state must NOT run cryptsetup resize (no drift); got %s", line)
		}
		if strings.Contains(line, "drbdadm resize") {
			t.Errorf("steady state must NOT run drbdadm resize (no grow); got %s", line)
		}
	}
}

// TestApplyAutoPrimaryWinnerReachesUpToDateViaSetGI: the elected
// initial-UpToDate winner (`auto-primary=true`, fresh first
// activation, no data-bearing peer) reaches UpToDate by WRITING GI
// metadata — NOT by `drbdadm primary --force`. When the RD requests
// no filesystem (no `FileSystem/Type`), the satellite must:
//
//   - stamp every node-id slot with the SAME uniform GI tuple: a
//     Consistent + UpToDate seed whose current-UUID is the day0 GID and
//     whose bitmap-base is EMPTY (`<day0>:0:0:0:1:1` — positional
//     consistent+uptodate, index-1 bitmap-base = literal "0" =
//     bitmap-uuid 0x0). The current-UUID and flags are device-level
//     (shared) in v09, so the uniform stamp leaves the device with the
//     intended shared current+flags and every peer slot's bitmap-uuid
//     = 0x0 — matching upstream LINSTOR's working-skip metadata
//     (captured live via `drbdmeta dump-md`);
//   - run NO `drbdadm primary --force` and NO `drbdadm secondary` —
//     the old promote-to-UpToDate is exactly the bug (it minted a
//     divergent current-UUID and forced a full initial sync of empty
//     thin volumes).
//
// The EMPTY bitmap-base is the load-bearing field: a previous iteration
// stamped bitmap-base = day0 (non-zero) into every slot, which DRBD
// read as a live out-of-sync anchor and SyncTargeted a full ~1 GiB
// resync of an empty thin volume. Upstream's metadata carries
// bitmap-uuid 0x0 in every slot and skips on the same kernel.
//
// On subsequent reconciles (firstActivation=false) the seed must NOT
// fire again.
func TestApplyAutoPrimaryWinnerReachesUpToDateViaSetGI(t *testing.T) {
	dir := t.TempDir()
	fx := storage.NewFakeExec()
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-seed_00000",
		storage.FakeResponse{Stdout: []byte("")})
	// Device path resolution after CreateVolume → drives the set-gi seed.
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings --separator | -o lv_path,lv_size --units k --nosuffix vg/pvc-seed_00000",
		storage.FakeResponse{Stdout: []byte("/dev/vg/pvc-seed_00000|1048576\n")})

	thin := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "tp"}, fx)
	rec := satellite.NewReconciler(satellite.ReconcilerConfig{
		Providers: map[string]storage.Provider{"thin1": thin},
		Adm:       drbd.NewAdm(fx),
		StateDir:  dir,
		NodeName:  "n1",
	})

	dr := []*intent.DesiredResource{
		{
			Name:            "pvc-seed",
			NodeName:        "n1",
			SkipInitialSync: skipInitTrue(),
			Volumes: []*intent.DesiredVolume{
				{VolumeNumber: 0, SizeKib: 1024 * 1024, StoragePool: "thin1"},
			},
			DrbdOptions: map[string]string{
				"port": "7000", "node-id": "0", "address": "10.0.0.1", "minor": "1000",
				"auto-primary": "true",
			},
		},
	}

	_, err := rec.Apply(t.Context(), dr)
	if err != nil {
		t.Fatalf("Apply (1st): %v", err)
	}

	first := fx.CommandLines()

	saw := func(lines []string, needle string) int {
		n := 0
		for _, line := range lines {
			if strings.Contains(line, needle) {
				n++
			}
		}

		return n
	}

	// THE FIX: no promote, no demote — UpToDate comes from set-gi.
	if saw(first, "drbdadm primary --force pvc-seed") != 0 {
		t.Errorf("winner must reach UpToDate via set-gi, NOT primary --force; got %v", first)
	}

	if saw(first, "drbdadm secondary pvc-seed") != 0 {
		t.Errorf("no promote → no demote expected; got %v", first)
	}

	// Local slot (node-id 0) must carry the Consistent+UpToDate winner
	// seed: current=day0, bitmap-base EMPTY (positional "0").
	var localSlot string
	for _, line := range first {
		if strings.Contains(line, "set-gi --node-id 0 ") {
			localSlot = line
		}
	}

	if localSlot == "" {
		t.Fatalf("missing set-gi for local node-id 0; got %v", first)
	}

	// Extract the GI tuple argument (last token). The v09 GI string is
	// fully positional: current:bitmap:hist0:hist1:consistent:uptodate
	// — flags are 0/1 ints, NOT name:value pairs.
	day0 := satellite.Day0GiForTest("pvc-seed", 0)
	fields := strings.Fields(localSlot)
	gi := fields[len(fields)-1]
	parts := strings.Split(gi, ":")
	if len(parts) < 6 {
		t.Fatalf("winner local slot must carry positional consistent+uptodate flags; got %q", gi)
	}

	current, base := parts[0], parts[1]
	if parts[4] != "1" || parts[5] != "1" {
		t.Errorf("winner local slot must be Consistent(idx4=1)+UpToDate(idx5=1); got %q", gi)
	}

	// Winner current-UUID is day0 (the shared lineage anchor) — so a
	// staggered late replica seeing this winner's CurrentGI==day0
	// recognises it as a day0 sibling and may also skip the initial
	// sync (and a dual-winner race agrees rather than split-brains).
	if current != day0 {
		t.Errorf("winner current-UUID must equal day0 (shared lineage); got current=%s day0=%s", current, day0)
	}

	// Winner bitmap-base must be EMPTY (positional "0" = bitmap-uuid
	// 0x0). This is the load-bearing field: it matches upstream
	// LINSTOR's working-skip metadata so DRBD reads a clean bitmap and
	// skips the resync. A non-zero base (e.g. day0) triggered a full
	// SyncTarget — the bug.
	if base != "0" {
		t.Errorf("winner bitmap-base must be empty (positional 0 = bitmap-uuid 0x0); got base=%s", base)
	}

	// Every slot gets the SAME uniform GI string. The current-UUID and
	// the consistent/up-to-date flags are device-level (shared) in v09
	// metadata, so stamping them identically on every node-id is what
	// leaves the device with the intended shared current+flags; the
	// per-peer bitmap-uuid (0x0, from the empty bitmap-base) is also
	// identical. A peer slot (node-id 1) therefore carries the exact
	// same tuple as the local slot — its bitmap-uuid is 0x0, the clean
	// bitmap that makes the peer skip the sync.
	wantGI := gi // the local-slot GI tuple extracted above
	var peerSlot string
	for _, line := range first {
		if strings.Contains(line, "set-gi --node-id 1 ") {
			peerSlot = line
		}
	}

	if peerSlot == "" {
		t.Fatalf("missing set-gi for peer node-id 1; got %v", first)
	}

	if !strings.HasSuffix(peerSlot, " "+wantGI) {
		t.Errorf("winner peer slot must carry the same uniform GI %q (empty bitmap-base → bitmap-uuid 0x0); got %q", wantGI, peerSlot)
	}

	// Second Apply: .res persists → firstActivation=false → seed
	// must NOT fire again.
	fx.Reset()
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-seed_00000",
		storage.FakeResponse{Stdout: []byte("pvc-seed_00000\n")})
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings --separator | -o lv_path,lv_size --units k --nosuffix vg/pvc-seed_00000",
		storage.FakeResponse{Stdout: []byte("/dev/vg/pvc-seed_00000|1048576\n")})

	_, err = rec.Apply(t.Context(), dr)
	if err != nil {
		t.Fatalf("Apply (2nd): %v", err)
	}

	second := fx.CommandLines()
	if saw(second, "primary --force") != 0 {
		t.Errorf("idempotent reconcile must NOT re-seed; got %v", second)
	}

	if saw(second, "set-gi") != 0 {
		t.Errorf("idempotent reconcile must NOT re-stamp GI; got %v", second)
	}
}

// TestApplyAutoPrimaryWinnerSeedsUpToDateOnThickLVM pins that the
// elected winner reaches UpToDate via set-gi on THICK LVM too — case
// B is gated on "this node is the elected source", not on the backing
// kind. The winner's local slot still gets the random+day0+Consistent
// +UpToDate seed; a non-winner thick replica (covered by
// TestApplyFirstActivationNoSkipOnLVMThick) gets NO set-gi and resyncs.
// This is the contrast: thick winner declares itself UpToDate from
// metadata; thick non-winner stays Inconsistent for a real resync.
func TestApplyAutoPrimaryWinnerSeedsUpToDateOnThickLVM(t *testing.T) {
	dir := t.TempDir()
	fx := storage.NewFakeExec()
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-tw_00000",
		storage.FakeResponse{Stdout: []byte("")})
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings --separator | -o lv_path,lv_size --units k --nosuffix vg/pvc-tw_00000",
		storage.FakeResponse{Stdout: []byte("/dev/vg/pvc-tw_00000|1048576\n")})

	thick := lvm.NewThick(lvm.ThickConfig{VolumeGroup: "vg"}, fx)
	rec := satellite.NewReconciler(satellite.ReconcilerConfig{
		Providers: map[string]storage.Provider{"thick1": thick},
		Adm:       drbd.NewAdm(fx),
		StateDir:  dir,
		NodeName:  "n1",
	})

	_, err := rec.Apply(t.Context(), []*intent.DesiredResource{
		{
			Name:            "pvc-tw",
			NodeName:        "n1",
			SkipInitialSync: skipInitTrue(),
			Volumes: []*intent.DesiredVolume{
				{VolumeNumber: 0, SizeKib: 1024 * 1024, StoragePool: "thick1"},
			},
			DrbdOptions: map[string]string{
				"port": "7000", "node-id": "0", "address": "10.0.0.1", "minor": "1000",
				"auto-primary": "true",
			},
		},
	})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}

	calls := fx.CommandLines()

	var localSlot string
	for _, line := range calls {
		if strings.Contains(line, "set-gi --node-id 0 ") {
			localSlot = line
		}

		if strings.Contains(line, "drbdadm primary --force") {
			t.Errorf("thick winner must reach UpToDate via set-gi, not primary --force; got %s", line)
		}
	}

	if localSlot == "" {
		t.Fatalf("thick winner must seed its local slot UpToDate via set-gi; got %v", calls)
	}

	day0 := satellite.Day0GiForTest("pvc-tw", 0)
	fields := strings.Fields(localSlot)
	gi := fields[len(fields)-1]
	parts := strings.Split(gi, ":")
	if len(parts) < 6 {
		t.Fatalf("thick winner local slot must carry positional consistent+uptodate; got %q", gi)
	}

	if parts[4] != "1" || parts[5] != "1" {
		t.Errorf("thick winner local slot must be Consistent(idx4=1)+UpToDate(idx5=1); got %q", gi)
	}

	if parts[0] != day0 {
		t.Errorf("thick winner current-UUID must be day0 (shared lineage); got %s want %s", parts[0], day0)
	}

	if parts[1] != "0" {
		t.Errorf("thick winner bitmap-base must be empty (positional 0 = bitmap-uuid 0x0); got %s", parts[1])
	}
}

// TestApplyAutoPrimarySkippedWhenConnectedPeerHasData (Bug 342
// force-promote gate) pins the kernel-truth backstop: even when the
// dispatcher leaked `auto-primary=true` onto a fresh replica (the
// CRD-status race after `r d` then `r c`), the satellite MUST NOT run
// `drbdadm primary --force` if the kernel reports a connected peer that
// already holds committed data (peer-disk-state UpToDate). Forcing
// primary there mints an unrelated Current UUID and wedges the
// handshake in StandAlone. The fresh replica must stay Inconsistent and
// SyncTarget from the peer instead.
func TestApplyAutoPrimarySkippedWhenConnectedPeerHasData(t *testing.T) {
	dir := t.TempDir()
	fx := storage.NewFakeExec()
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-relo_00000",
		storage.FakeResponse{Stdout: []byte("")})
	// The force-promote gate probes `drbdsetup status <rd> --json`. Hand
	// back a connection whose peer-device is UpToDate so the gate fires.
	fx.Expect("drbdsetup status pvc-relo --json",
		storage.FakeResponse{Stdout: []byte(`[{"node-id":0,"connections":[{"peer-node-id":1,"name":"n2","connection-state":"Connected","peer_devices":[{"volume":0,"peer-disk-state":"UpToDate"}]}]}]`)})

	thin := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "tp"}, fx)
	rec := satellite.NewReconciler(satellite.ReconcilerConfig{
		Providers: map[string]storage.Provider{"thin1": thin},
		Adm:       drbd.NewAdm(fx),
		StateDir:  dir,
		NodeName:  "n1",
	})

	_, err := rec.Apply(t.Context(), []*intent.DesiredResource{
		{
			Name:        "pvc-relo",
			NodeName:    "n1",
			PeerHasData: true,
			Peers:       []intent.DesiredPeer{{Name: "n2"}},
			Volumes: []*intent.DesiredVolume{
				{VolumeNumber: 0, SizeKib: 1024 * 1024, StoragePool: "thin1"},
			},
			SkipInitialSync: skipInitTrue(),
			DrbdOptions: map[string]string{
				"port": "7000", "node-id": "0", "address": "10.0.0.1", "minor": "1000",
				"peer.n2.port": "7000", "peer.n2.node-id": "1", "peer.n2.address": "10.0.0.2",
				"auto-primary": "true",
			},
		},
	})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}

	for _, line := range fx.CommandLines() {
		if strings.Contains(line, "primary --force") {
			t.Errorf("force-primary must be skipped when a connected peer has data: %s", line)
		}

		if strings.Contains(line, "set-gi") {
			t.Errorf("no GI seed when a peer has data (PeerHasData gate): %s", line)
		}
	}
}

// TestMigrateDstDisklessToDiskfulFlipRefusesDay0Skip pins the
// lifecycle-toggle-migrate regression (CI run 26475612774 lane-6).
//
// A `linstor r td --migrate-from` destination joins an existing RD as a
// connected diskless client, then flips diskful (firstActivation=false,
// diskfulFlip=true). Since PR #20 the migrate SOURCE reaches UpToDate
// via `set-gi` at current-uuid == day0 and STAYS there (no write
// advances it on an empty volume; `primary --force` mints no new UUID on
// an already-UpToDate node — verified on DRBD 9.3.2). The dispatcher's
// CRD-status gate (PeerHasData) then mis-classifies that day0 Primary as
// a never-written day0 sibling (isDay0SeededVolume: CurrentGI == day0)
// and reports PeerHasData=false, so resolveVolumeSeed reaches its case-A
// skip branch. The flagless day0 skip seed (clean bitmap, no UpToDate)
// would leave the destination Inconsistent with nothing to SyncTarget →
// permanent Inconsistent latch.
//
// THE FIX: resolveVolumeSeed gates the case-A skip on the kernel-truth
// AnyConnectedPeerHasData probe. The flip dst's slot is already
// connected, so the probe sees the UpToDate peer and REFUSES the skip →
// no `drbdmeta set-gi` is stamped → the freshly-created metadata stays
// Inconsistent → DRBD runs a real SyncTarget from the peer → UpToDate.
//
// Assertion: NO `drbdmeta ... set-gi` fires (the day0 skip is refused).
func TestMigrateDstDisklessToDiskfulFlipRefusesDay0Skip(t *testing.T) {
	dir := t.TempDir()
	fx := storage.NewFakeExec()

	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-mig_00000",
		storage.FakeResponse{Stdout: []byte("")})
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings --separator | -o lv_path,lv_size --units k --nosuffix vg/pvc-mig_00000",
		storage.FakeResponse{Stdout: []byte("/dev/vg/pvc-mig_00000|1048576\n")})

	// Kernel slot is loaded as intentional-Diskless (the connected
	// diskless client the migrate dst was before the flip), with the
	// migrate source connected and UpToDate. Drives the diskfulFlip
	// detection AND the new AnyConnectedPeerHasData seed gate.
	kernelDump := []byte(`pvc-mig role:Secondary
  volume:0 disk:Diskless client:yes
  n2 role:Primary
    volume:0 replication:Established peer-disk:UpToDate
`)
	fx.Expect("drbdsetup status pvc-mig",
		storage.FakeResponse{Stdout: kernelDump})
	fx.Expect("drbdsetup status --verbose pvc-mig",
		storage.FakeResponse{Stdout: kernelDump})
	// The seed gate's kernel-truth probe: a connected peer-device that
	// is UpToDate must veto the day0 skip seed.
	fx.Expect("drbdsetup status pvc-mig --json",
		storage.FakeResponse{Stdout: []byte(`[{"node-id":0,"connections":[{"peer-node-id":1,"name":"n2","connection-state":"Connected","peer_devices":[{"volume":0,"peer-disk-state":"UpToDate"}]}]}]`)})

	thin := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "tp"}, fx)
	rec := satellite.NewReconciler(satellite.ReconcilerConfig{
		Providers: map[string]storage.Provider{"thin1": thin},
		Adm:       drbd.NewAdm(fx),
		StateDir:  dir,
		NodeName:  "n1",
	})

	// Diskful DesiredResource as the dispatcher emits after the migrate
	// REST handler cleared DISKLESS. PeerHasData is FALSE — exactly the
	// mis-classification (the day0 Primary looks like a fresh sibling).
	dr := &intent.DesiredResource{
		Name:        "pvc-mig",
		NodeName:    "n1",
		Flags:       []string{},
		PeerHasData: false,
		Volumes: []*intent.DesiredVolume{
			{VolumeNumber: 0, SizeKib: 1024 * 1024, StoragePool: "thin1"},
		},
		Peers:           []intent.DesiredPeer{{Name: "n2"}},
		SkipInitialSync: skipInitTrue(),
		DrbdOptions: map[string]string{
			"port": "7000", "node-id": "0", "address": "10.0.0.1", "minor": "1000",
			"peer.n2.address": "10.0.0.2", "peer.n2.node-id": "1", "peer.n2.port": "7000",
		},
	}

	results, err := rec.Apply(t.Context(), []*intent.DesiredResource{dr})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if len(results) != 1 || !results[0].GetOk() {
		t.Fatalf("apply result not ok: %+v", results)
	}

	for _, line := range fx.CommandLines() {
		if strings.HasPrefix(line, "drbdmeta") && strings.Contains(line, "set-gi") {
			t.Errorf("migrate dst joining a connected UpToDate peer must NOT day0-skip "+
				"(would latch Inconsistent); the seed must be refused so DRBD SyncTargets. got: %s", line)
		}
	}
}

// TestFreshThinReplicaStillDay0SkipsWhenNoPeerConnected pins the
// other side of TestMigrateDstDisklessToDiskfulFlipRefusesDay0Skip: the
// genuinely-fresh skip-init-sync (criterion A) must NOT regress. A fresh
// thin replica's kernel slot is not yet connected at seed time (the
// connection establishes during the later `drbdadm adjust`), so the
// AnyConnectedPeerHasData probe finds nothing and the day0 skip seed
// still fires — DRBD reads the clean bitmap + shared current and skips
// the resync.
func TestFreshThinReplicaStillDay0SkipsWhenNoPeerConnected(t *testing.T) {
	dir := t.TempDir()
	fx := storage.NewFakeExec()

	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-fresh_00000",
		storage.FakeResponse{Stdout: []byte("")})
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings --separator | -o lv_path,lv_size --units k --nosuffix vg/pvc-fresh_00000",
		storage.FakeResponse{Stdout: []byte("/dev/vg/pvc-fresh_00000|1048576\n")})

	// AnyConnectedPeerHasData probe: NO connection yet on a fresh
	// replica → empty connections list → no data peer → skip proceeds.
	fx.Expect("drbdsetup status pvc-fresh --json",
		storage.FakeResponse{Stdout: []byte(`[{"node-id":0,"connections":[]}]`)})

	thin := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "tp"}, fx)
	rec := satellite.NewReconciler(satellite.ReconcilerConfig{
		Providers: map[string]storage.Provider{"thin1": thin},
		Adm:       drbd.NewAdm(fx),
		StateDir:  dir,
		NodeName:  "n1",
	})

	dr := &intent.DesiredResource{
		Name:            "pvc-fresh",
		NodeName:        "n1",
		PeerHasData:     false,
		SkipInitialSync: skipInitTrue(),
		Volumes: []*intent.DesiredVolume{
			{VolumeNumber: 0, SizeKib: 1024 * 1024, StoragePool: "thin1"},
		},
		Peers: []intent.DesiredPeer{{Name: "n2"}},
		DrbdOptions: map[string]string{
			"port": "7000", "node-id": "0", "address": "10.0.0.1", "minor": "1000",
			"peer.n2.address": "10.0.0.2", "peer.n2.node-id": "1", "peer.n2.port": "7000",
		},
	}

	_, err := rec.Apply(t.Context(), []*intent.DesiredResource{dr})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}

	day0 := satellite.Day0GiForTest("pvc-fresh", 0)
	var sawDay0Skip bool
	for _, line := range fx.CommandLines() {
		if strings.HasPrefix(line, "drbdmeta") && strings.Contains(line, "set-gi") &&
			strings.Contains(line, day0) {
			sawDay0Skip = true
			break
		}
	}
	if !sawDay0Skip {
		t.Errorf("fresh thin replica with no connected data peer must still day0-skip "+
			"(criterion A: skip-init-sync preserved); expected a set-gi carrying day0=%s, got: %v",
			day0, fx.CommandLines())
	}
}

// TestDeleteResourceClosesLUKSMapper: when the satellite tears down a
// LUKS-encrypted resource, it must `cryptsetup luksClose` the mapper
// BEFORE DeleteVolume removes the underlying LV — otherwise the
// dangling /dev/mapper/<rd>-<vol>-luks node prevents a clean
// re-create with the same name on the next provision cycle. Pins the
// last open Phase 9 LUKS gap (luks.Close on teardown).
func TestDeleteResourceClosesLUKSMapper(t *testing.T) {
	dir := t.TempDir()
	fx := storage.NewFakeExec()
	// DeleteVolume's idempotency probe sees the LV exists.
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-luks-del_00000",
		storage.FakeResponse{Stdout: []byte("pvc-luks-del_00000\n")})

	thin := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "tp"}, fx)
	rec := satellite.NewReconciler(satellite.ReconcilerConfig{
		Providers:  map[string]storage.Provider{"thin1": thin},
		Adm:        drbd.NewAdm(fx),
		StateDir:   dir,
		NodeName:   "n1",
		Cryptsetup: luks.NewCryptsetup(fx, anyBlockDevice()),
	})
	rec.SetLUKSKeys(storedLUKSKey("topsecret"))

	resp, err := rec.DeleteResource(t.Context(), &intent.DeleteResourceRequest{
		Name:          "pvc-luks-del",
		StoragePool:   "thin1",
		VolumeNumbers: []int32{0},
	})
	if err != nil {
		t.Fatalf("DeleteResource: %v", err)
	}

	if !resp.GetOk() {
		t.Fatalf("DeleteResource Ok=false: %s", resp.GetMessage())
	}

	calls := fx.CommandLines()

	closeIdx := -1
	removeIdx := -1
	for i, line := range calls {
		if strings.Contains(line, "luksClose pvc-luks-del-0-luks") {
			closeIdx = i
		}
		if strings.HasPrefix(line, "lvremove") {
			removeIdx = i
		}
	}

	if closeIdx < 0 {
		t.Errorf("expected cryptsetup luksClose pvc-luks-del-0-luks; got %v", calls)
	}

	if removeIdx < 0 {
		t.Errorf("expected lvremove; got %v", calls)
	}

	if closeIdx >= 0 && removeIdx >= 0 && closeIdx > removeIdx {
		t.Errorf("luksClose must run BEFORE lvremove (mapper would dangle on a missing LV); got close@%d remove@%d in %v",
			closeIdx, removeIdx, calls)
	}
}

// TestDeleteResourceFallsBackToDrbdsetupDown pins the .res-less
// teardown fallback (issue 288). When the .res file in
// /etc/drbd.d/<rsc>.res has already been wiped (e.g. by a prior
// partial DeleteResource pass, or by cleanStateDir at satellite
// startup), `drbdadm down` exits non-zero with "not defined in
// your config (for this host)" because drbdadm enumerates
// resources from the .res file. DeleteResource MUST then fall
// back to `drbdsetup down` (kernel-direct, no .res lookup) so
// the kernel slot doesn't leak past CRD deletion — a leaked
// slot pins the resource's minor in the kernel, blocking
// every subsequent RD that lands on that minor with
// "Device '<minor>' is configured!" on create-md.
//
// Without this fallback, a single failed `drbdadm down` on a
// .res-less resource strands the kernel slot forever; the
// orphan sweeper at 5-min cadence (also routed through
// SetupDown now) eventually cleans it, but the
// fast-rebuild path the e2e suite exercises (delete + recreate
// with the same name) hits the leaked-minor wall first.
func TestDeleteResourceFallsBackToDrbdsetupDown(t *testing.T) {
	dir := t.TempDir()
	fx := storage.NewFakeExec()

	// Simulate the .res-less state: drbdadm down fails with
	// the diagnostic the kernel actually prints when no .res
	// file is on disk for the resource. Real shape (paraphrased
	// from a live e2e capture):
	//   `'pvc-leak' not defined in your config (for this host).`
	// or
	//   `no resources defined!`
	fx.Expect("drbdadm down pvc-leak",
		storage.FakeResponse{
			Err: errDrbdadmDownNotInConfig,
		})
	// drbdsetup down succeeds — kernel-direct, no .res file
	// needed. This is what tears down the leaked slot.
	fx.Expect("drbdsetup down pvc-leak", storage.FakeResponse{})

	rec := satellite.NewReconciler(satellite.ReconcilerConfig{
		Adm:      drbd.NewAdm(fx),
		StateDir: dir,
		NodeName: "n1",
	})

	resp, err := rec.DeleteResource(t.Context(), &intent.DeleteResourceRequest{
		Name:          "pvc-leak",
		VolumeNumbers: []int32{0},
	})
	if err != nil {
		t.Fatalf("DeleteResource: %v", err)
	}

	// DeleteResource keeps Ok=true even when drbdadm fails —
	// the fallback succeeded; the drbdadm error is surfaced in
	// the message field for operator visibility.
	if !resp.GetOk() {
		t.Fatalf("DeleteResource Ok=false: %s", resp.GetMessage())
	}

	calls := fx.CommandLines()

	// Load-bearing: drbdsetup down MUST be in the call stream.
	// Without it the kernel slot would leak past CRD deletion.
	if !slices.Contains(calls, "drbdsetup down pvc-leak") {
		t.Errorf("DeleteResource did not fall back to drbdsetup down on .res-less drbdadm failure; calls=%v",
			calls)
	}

	// Sanity: the message should mention both attempts so an
	// operator triaging a leaked slot can see what was tried.
	if !strings.Contains(resp.GetMessage(), "drbdadm down") {
		t.Errorf("expected message to mention drbdadm down attempt; got %q",
			resp.GetMessage())
	}
}

// TestApplyConvergesAfterMidApplyAbort: simulates a hard satellite kill
// (SIGKILL of the daemonset pod) between applyStorage and applyDRBD.
// On the first Apply, drbdadm adjust fails — equivalent to "got SIGKILL
// before the drbdadm child finished" — and the result reports Ok=false.
// The next Apply must converge: storage was already provisioned (LV
// idempotency keeps it intact), the .res file from the failed first
// pass is still on disk so firstActivation flips to false, and the
// re-run drbdadm adjust now succeeds. No double-create, no double-md,
// just the same result the controller would see if Apply had completed
// the first time.
//
// Pins the Phase 8 item "Hard satellite kill mid-Apply —
// reconcile must be idempotent". This is the unit-level proof; the
// stand-side scenario is the same retry path under SIGKILL pressure.
func TestApplyConvergesAfterMidApplyAbort(t *testing.T) {
	dir := t.TempDir()
	fx := storage.NewFakeExec()

	// applyStorage path (lvs idempotency probe + lvcreate).
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-abort_00000",
		storage.FakeResponse{Stdout: []byte("")})
	// VolumeStatus query for the .res builder.
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings --separator | -o lv_path,lv_size --units k --nosuffix vg/pvc-abort_00000",
		storage.FakeResponse{Stdout: []byte("/dev/vg/pvc-abort_00000|1048576\n")})
	// First Apply: drbdadm adjust fails — the simulated mid-Apply abort.
	fx.Expect("drbdadm adjust pvc-abort", storage.FakeResponse{Err: errDrbdadmAdjustFail})

	thin := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "tp"}, fx)
	rec := satellite.NewReconciler(satellite.ReconcilerConfig{
		Providers: map[string]storage.Provider{"thin1": thin},
		Adm:       drbd.NewAdm(fx),
		StateDir:  dir,
		NodeName:  "n1",
	})

	dr := []*intent.DesiredResource{
		{
			Name:     "pvc-abort",
			NodeName: "n1",
			Volumes: []*intent.DesiredVolume{
				{VolumeNumber: 0, SizeKib: 1024 * 1024, StoragePool: "thin1"},
			},
			SkipInitialSync: skipInitTrue(),
			DrbdOptions: map[string]string{
				"port": "7000", "node-id": "0", "address": "10.0.0.1", "minor": "1000",
			},
		},
	}

	results, err := rec.Apply(t.Context(), dr)
	if err != nil {
		t.Fatalf("Apply (1st) outer error: %v", err)
	}

	if len(results) != 1 || results[0].GetOk() {
		t.Fatalf("expected Ok=false on first Apply (drbdadm aborted); got results=%+v", results)
	}

	saw := func(lines []string, needle string) int {
		n := 0
		for _, line := range lines {
			if strings.Contains(line, needle) {
				n++
			}
		}

		return n
	}

	first := fx.CommandLines()
	if saw(first, "lvcreate") < 1 {
		t.Errorf("first Apply must run lvcreate; got %v", first)
	}

	if _, statErr := os.Stat(filepath.Join(dir, "pvc-abort.res")); os.IsNotExist(statErr) {
		t.Errorf(".res file must persist across an aborted Apply; the next reconcile relies on it to skip create-md")
	}

	// Second Apply: clear the drbdadm error so the same desired state
	// converges. lvs probe reports the LV exists this time → no
	// second lvcreate. The reconciler must see firstActivation=false
	// (the .res file lingers from the aborted first pass) and skip
	// create-md.
	fx.Reset()
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-abort_00000",
		storage.FakeResponse{Stdout: []byte("pvc-abort_00000\n")})
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings --separator | -o lv_path,lv_size --units k --nosuffix vg/pvc-abort_00000",
		storage.FakeResponse{Stdout: []byte("/dev/vg/pvc-abort_00000|1048576\n")})
	// Steady-state kernel probe (Bug 47 / scenario 5.32): the first
	// pass succeeded in loading the kernel slot via the original
	// `drbdadm adjust`; the second pass uses `drbdsetup status` to
	// detect it's already loaded and emits a fresh `adjust`. Stage
	// a non-empty status output so the probe reads as "loaded".
	fx.Expect("drbdsetup status pvc-abort", storage.FakeResponse{
		Stdout: []byte("pvc-abort role:Secondary\n  volume:0 disk:UpToDate\n"),
	})
	// Overwrite the previously-failing drbdadm response with a clean
	// success — the simulated SIGKILL window has passed.
	fx.Expect("drbdadm adjust pvc-abort", storage.FakeResponse{})

	results, err = rec.Apply(t.Context(), dr)
	if err != nil {
		t.Fatalf("Apply (2nd) outer error: %v", err)
	}

	if len(results) != 1 || !results[0].GetOk() {
		t.Fatalf("expected Ok=true on retry; got results=%+v", results)
	}

	second := fx.CommandLines()
	if saw(second, "lvcreate") != 0 {
		t.Errorf("retry must NOT re-run lvcreate (idempotency); got %v", second)
	}

	if saw(second, "create-md") != 0 {
		t.Errorf("retry must NOT re-run create-md (.res persists across abort, firstActivation=false); got %v", second)
	}

	// Phase 11.2.c Stage 3d: shadow-dispatch fires `drbdadm adjust`
	// once via the FSM router and once via the legacy chain. Both
	// calls are content-idempotent (drbdadm adjust on a converged
	// kernel slot is a no-op against the kernel), so the doubled
	// shell-out is harmless. Pin `>= 1` rather than `== 1` — the
	// invariant we care about is "retry MUST re-run adjust", not
	// "exactly once".
	if saw(second, "drbdadm adjust pvc-abort") < 1 {
		t.Errorf("retry must re-run drbdadm adjust to pick up where the abort left off; got %v", second)
	}
}

// TestApplyLUKSFormatErrorWraps pins the Format error-wrap path of
// applyLUKS (was 81.8%). When `cryptsetup luksFormat` fails (disk
// busy, hardware lock, etc.), applyOne must surface the error
// tagged with the "luks format" wrap keyword in the per-resource
// ApplyResources reply, NOT bubble it as a transport-level gRPC
// error.
//
// The dispatcher distinguishes "satellite said no" (Ok=false body-
// level) from "transport failed". Without the wrap keyword, an
// operator can't grep the satellite log to identify a stuck format
// vs. e.g. a stuck open.
func TestApplyLUKSFormatErrorWraps(t *testing.T) {
	dir := t.TempDir()
	fx := storage.NewFakeExec()

	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-luks-format_00000",
		storage.FakeResponse{Stdout: []byte("")})
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings --separator | -o lv_path,lv_size --units k --nosuffix vg/pvc-luks-format_00000",
		storage.FakeResponse{Stdout: []byte("/dev/vg/pvc-luks-format_00000|1048576\n")})
	fx.Expect("cryptsetup isLuks /dev/vg/pvc-luks-format_00000",
		storage.FakeResponse{Err: errNotALUKSDevice})
	fx.Expect("blkid -p -o export /dev/vg/pvc-luks-format_00000",
		storage.FakeResponse{Err: storage.FakeExitError{Code: 2}})
	// luksFormat fails: simulate the device being busy. Post-Issue
	// 175 the cryptsetup invocation is direct, so the Expect key is
	// the cryptsetup argv verbatim with no shell pipeline wrapping.
	fx.Expect("cryptsetup luksFormat --batch-mode --type luks2 --pbkdf pbkdf2 --pbkdf-force-iterations 1000 /dev/vg/pvc-luks-format_00000 --key-file -",
		storage.FakeResponse{Err: errLUKSFormatBusy})

	thin := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "tp"}, fx)
	rec := satellite.NewReconciler(satellite.ReconcilerConfig{
		Providers:  map[string]storage.Provider{"thin1": thin},
		Adm:        drbd.NewAdm(fx),
		StateDir:   dir,
		NodeName:   "n1",
		Cryptsetup: luks.NewCryptsetup(fx, anyBlockDevice()),
	})
	rec.SetLUKSKeys(storedLUKSKey("topsecret"))

	results, err := rec.Apply(t.Context(), []*intent.DesiredResource{
		{
			Name:     "pvc-luks-format",
			NodeName: "n1",
			Volumes: []*intent.DesiredVolume{
				{VolumeNumber: 0, SizeKib: 1024 * 1024, StoragePool: "thin1"},
			},
			LayerStack: []string{"LUKS", "STORAGE"},
		},
	})
	if err != nil {
		t.Fatalf("Apply: got transport error %v, want per-resource Ok=false", err)
	}

	if len(results) != 1 {
		t.Fatalf("results: got %d, want 1", len(results))
	}

	if results[0].GetOk() {
		t.Errorf("Ok: got true, want false on luksFormat failure")
	}

	if !strings.Contains(results[0].GetMessage(), errLUKSFormatBusy.Error()) {
		t.Errorf("message %q is not the luksFormat failure", results[0].GetMessage())
	}

	if !strings.Contains(results[0].GetMessage(), "luks format") {
		t.Errorf("message: got %q, want substring \"luks format\"", results[0].GetMessage())
	}
}

var errLUKSFormatBusy = errors.New("cryptsetup: device busy")

// TestApplyDRBDCreateMDErrorWraps pins the create-md error-wrap
// branch of applyDRBD (was 82.1%): on first activation of a
// diskful replica, when `drbdadm create-md` fails (metadata area
// unwritable, kernel module missing), applyOne must surface
// the error tagged with "create-md" in the per-resource
// ApplyResources reply. The dispatcher needs to see this as
// Ok=false body-level so it doesn't tear down the entire batch.
func TestApplyDRBDCreateMDErrorWraps(t *testing.T) {
	dir := t.TempDir()
	fx := storage.NewFakeExec()

	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-md-fail_00000",
		storage.FakeResponse{Stdout: []byte("")})
	// drbdadm create-md fails. Bug B.4: per-volume target.
	fx.Expect(fmt.Sprintf("drbdadm create-md --force --max-peers=%d pvc-md-fail/0", drbd.LegacyPeerSlots),
		storage.FakeResponse{Err: errCreateMDFailed})

	thin := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "tp"}, fx)
	rec := satellite.NewReconciler(satellite.ReconcilerConfig{
		Providers: map[string]storage.Provider{"thin1": thin},
		Adm:       drbd.NewAdm(fx),
		StateDir:  dir,
		NodeName:  "n1",
	})

	results, err := rec.Apply(t.Context(), []*intent.DesiredResource{
		{
			Name:     "pvc-md-fail",
			NodeName: "n1",
			Volumes: []*intent.DesiredVolume{
				{VolumeNumber: 0, SizeKib: 1024 * 1024, StoragePool: "thin1"},
			},
			SkipInitialSync: skipInitTrue(),
			DrbdOptions: map[string]string{
				"port": "7000", "node-id": "0", "address": "10.0.0.1", "minor": "1000",
			},
		},
	})
	if err != nil {
		t.Fatalf("Apply: got transport error %v, want Ok=false body-level", err)
	}

	if results[0].GetOk() {
		t.Errorf("Ok: got true, want false on create-md failure")
	}

	if !strings.Contains(results[0].GetMessage(), "create-md") {
		t.Errorf("message: got %q, want substring \"create-md\"", results[0].GetMessage())
	}
}

var errCreateMDFailed = errors.New("drbdadm: create-md kernel module missing")

// A resource whose last volume was deleted keeps no .res naming that
// volume: `drbdadm adjust` of any resource parses every .res in the
// directory, and the stale minor would refuse the adjust of whichever
// resource gets that minor next. Nothing runs drbdadm for it either.
func TestApplyDRBDWithoutVolumesDropsTheStaleResFile(t *testing.T) {
	dir := t.TempDir()
	fx := storage.NewFakeExec()

	resPath := dir + "/pvc-novol.res"
	if err := os.WriteFile(resPath, []byte("resource \"pvc-novol\" { volume 0 { device minor 1000; } }\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	rec := satellite.NewReconciler(satellite.ReconcilerConfig{Adm: drbd.NewAdm(fx), StateDir: dir, NodeName: "n1"})

	results, err := rec.Apply(t.Context(), []*intent.DesiredResource{{
		Name:            "pvc-novol",
		NodeName:        "n1",
		SkipInitialSync: skipInitTrue(),
		DrbdOptions:     map[string]string{"port": "7000", "node-id": "0", "address": "10.0.0.1", "minor": "1000"},
	}})
	if err != nil || !results[0].GetOk() {
		t.Fatalf("Apply: %v %v", err, results)
	}

	if _, err := os.Stat(resPath); !os.IsNotExist(err) {
		t.Errorf(".res of a resource without volumes is still there (stat: %v)", err)
	}

	for _, line := range fx.CommandLines() {
		if strings.HasPrefix(line, "drbdadm ") {
			t.Errorf("ran %q for a resource without volumes", line)
		}
	}
}

// TestApplyDRBDLateVDDoesNotPinDiskless pins Bug 79: an operator
// who creates an RD and Resources before adding any VolumeDefinition
// must not get stuck in "Unintentional Diskless" once the VD lands.
//
// The empty-volume first pass MUST NOT write the .md-created marker
// (or run create-md, since there is nothing to create metadata on).
// Otherwise the second pass — after the VD is added — sees the
// marker, treats it as a non-first activation, skips create-md, and
// `drbdadm adjust` finds no on-disk metadata for the newly-present
// volume. The kernel then reports disk:Diskless even though
// Spec.Flags lacks DISKLESS — exactly the "Unintentional Diskless"
// runtime drift that surprised the operator on the production
// cluster.
//
// The contract pinned here: Apply with Volumes=nil is a no-op
// reconcile; a follow-up Apply with one volume triggers a full
// firstActivation (create-md + marker write + adjust).
func TestApplyDRBDLateVDDoesNotPinDiskless(t *testing.T) {
	dir := t.TempDir()
	fx := storage.NewFakeExec()

	// Second pass (with a volume) expectations: lvs probe + create-md
	// + drbdadm adjust. No drbdadm calls at all on the first pass.
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-late-vd_00000",
		storage.FakeResponse{Stdout: []byte("")})
	fx.Expect(fmt.Sprintf("drbdadm create-md --force --max-peers=%d pvc-late-vd", drbd.LegacyPeerSlots),
		storage.FakeResponse{})
	fx.Expect("drbdadm adjust pvc-late-vd", storage.FakeResponse{})

	thin := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "tp"}, fx)
	rec := satellite.NewReconciler(satellite.ReconcilerConfig{
		Providers: map[string]storage.Provider{"thin1": thin},
		Adm:       drbd.NewAdm(fx),
		StateDir:  dir,
		NodeName:  "n1",
	})

	// First pass: RD + Resource exist but no VolumeDefinition yet.
	results, err := rec.Apply(t.Context(), []*intent.DesiredResource{
		{
			Name:            "pvc-late-vd",
			NodeName:        "n1",
			Volumes:         nil, // ← Bug 79 repro: empty volumes on first apply
			SkipInitialSync: skipInitTrue(),
			DrbdOptions: map[string]string{
				"port": "7000", "node-id": "0", "address": "10.0.0.1", "minor": "1000",
			},
		},
	})
	if err != nil {
		t.Fatalf("Apply (empty-volume pass): transport error %v", err)
	}

	if !results[0].GetOk() {
		t.Fatalf("Apply (empty-volume pass): Ok=false, message=%q", results[0].GetMessage())
	}

	// The marker MUST NOT exist after the empty-volume pass. If it
	// does, the second pass will skip create-md and the kernel
	// reports the new volume as Diskless.
	markerPath := dir + "/pvc-late-vd.md-created"
	if _, err := os.Stat(markerPath); err == nil {
		t.Fatalf("md-created marker written on empty-volume pass — would pin late VD to Diskless on next reconcile")
	}

	// .res should also not be present yet — we have nothing to
	// render. Even if a partial render slipped through, the kernel
	// has no use for a 0-volume .res file.
	if _, err := os.Stat(dir + "/pvc-late-vd.res"); err == nil {
		t.Fatalf("written .res on empty-volume pass; expected satellite to leave the resource un-rendered until a VD arrives")
	}

	// Second pass: VD has been added, the volume now appears in the
	// desired state. firstActivation must fire (create-md + marker).
	results, err = rec.Apply(t.Context(), []*intent.DesiredResource{
		{
			Name:     "pvc-late-vd",
			NodeName: "n1",
			Volumes: []*intent.DesiredVolume{
				{VolumeNumber: 0, SizeKib: 1024 * 1024, StoragePool: "thin1"},
			},
			SkipInitialSync: skipInitTrue(),
			DrbdOptions: map[string]string{
				"port": "7000", "node-id": "0", "address": "10.0.0.1", "minor": "1000",
			},
		},
	})
	if err != nil {
		t.Fatalf("Apply (VD-added pass): transport error %v", err)
	}

	if !results[0].GetOk() {
		t.Fatalf("Apply (VD-added pass): Ok=false, message=%q", results[0].GetMessage())
	}

	if _, err := os.Stat(markerPath); err != nil {
		t.Fatalf("md-created marker missing after VD-added pass: %v — late VD should run firstActivation", err)
	}
}

// TestApplyDRBDAllocatesBackingForLateAddedVolume pins Bug 332
// (regression of Bug 79): when an RD already has vol-0 UpToDate on
// a 3-replica spec and `linstor vd c <rd> 1G` adds vol-1 to the
// VolumeDefinitions[], the next reconcile pass MUST:
//
//   - (a) allocate the backing LV for vol-1 on each diskful replica
//     (idempotent for vol-0),
//   - (b) run `drbdadm create-md <rd>/1` per-volume so the new
//     volume's lower disk carries valid DRBD-9 metadata before
//     `drbdadm adjust` reads the slot,
//   - (c) render .res with both `volume 0 { ... }` and
//     `volume 1 { ... }` sub-blocks so the kernel new-minor for vol-1
//     has a defined disk path, and
//   - (d) NOT mark vol-1 "Unintentional Diskless".
//
// Bug 332 surface: Phase 11.3 Stage 1 introduced the per-RD
// `MetadataCreated=True` Status Condition. The legacy
// `firstActivation` predicate flips false on the second reconcile
// pass (Condition cached on the parent CRD), so the create-md path
// is short-circuited — but `drbdmeta create-md` is per-volume, not
// per-RD. The new vol-1 has NO on-disk metadata; without a per-
// volume re-entry into create-md, `drbdadm adjust` brings vol-1 up
// as Diskless (kernel: "No valid meta data found") while
// Spec.Flags lacks DISKLESS, surfacing as "Unintentional
// Diskless" in `linstor r l`.
//
// The fix mirrors upstream LINSTOR DrbdLayer.adjustResource:
// per-volume `hasMetaData` check, per-volume `createMd` for those
// that lack it. Stays inside the upstream invariant — does not
// add closed-loop recovery beyond the per-volume create-md gate.
func TestApplyDRBDAllocatesBackingForLateAddedVolume(t *testing.T) {
	dir := t.TempDir()
	fx := storage.NewFakeExec()

	// vol-0 already exists on disk from the first activation pass:
	// lvs probe reports the LV present (idempotency short-circuit).
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-late_00000",
		storage.FakeResponse{Stdout: []byte("pvc-late_00000\n")})
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings --separator | -o lv_path,lv_size --units k --nosuffix vg/pvc-late_00000",
		storage.FakeResponse{Stdout: []byte("/dev/vg/pvc-late_00000|1048576\n")})

	// vol-1 is NEW — lvs reports nothing, the satellite's CreateVolume
	// flow then issues an lvcreate. After it lands, the next lvs
	// query (issued by VolumeStatus to learn the device path) returns
	// the freshly-created LV.
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-late_00001",
		storage.FakeResponse{Stdout: []byte("")})
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings --separator | -o lv_path,lv_size --units k --nosuffix vg/pvc-late_00001",
		storage.FakeResponse{Stdout: []byte("/dev/vg/pvc-late_00001|1048576\n")})

	// Per-volume HasMD probe (drbdadm dump-md <rd>/<vol>):
	//   - vol-0: returns a parseable dump → HasMD=true → skip create-md
	//   - vol-1: returns non-zero (no metadata) → HasMD=false → create-md
	fx.Expect("drbdadm dump-md pvc-late/0",
		storage.FakeResponse{Stdout: []byte("version \"v09\";\nla-size-sect 2048;\n")})
	fx.Expect("drbdadm dump-md pvc-late/1",
		storage.FakeResponse{Err: errDrbdadmDumpMdNoMeta})

	// Per-volume create-md for vol-1 only — vol-0 keeps its existing
	// GI + bitmap state untouched.
	fx.Expect(fmt.Sprintf("drbdadm create-md --force --max-peers=%d pvc-late/1", drbd.LegacyPeerSlots),
		storage.FakeResponse{})

	// Kernel slot already loaded (vol-0 is UpToDate from the
	// first-activation pass). Phase==Running → FSM dispatches
	// ActionAdjust. The non-empty status drives KernelLoaded=true.
	fx.Expect("drbdsetup status pvc-late",
		storage.FakeResponse{Stdout: []byte("pvc-late role:Secondary\n  volume:0 disk:UpToDate\n")})
	// HasDisklessVolume probe (drbdsetup status --verbose): vol-0 is
	// UpToDate, so no Diskless volume to coerce SkipDisk on.
	fx.Expect("drbdsetup status --verbose pvc-late",
		storage.FakeResponse{Stdout: []byte("pvc-late role:Secondary\n  volume:0 disk:UpToDate\n")})

	// drbdadm adjust to converge kernel state with the new .res +
	// freshly-stamped vol-1 metadata.
	fx.Expect("drbdadm adjust pvc-late", storage.FakeResponse{})

	thin := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "tp"}, fx)
	rec := satellite.NewReconciler(satellite.ReconcilerConfig{
		Providers: map[string]storage.Provider{"thin1": thin},
		Adm:       drbd.NewAdm(fx),
		StateDir:  dir,
		NodeName:  "n1",
	})

	// Pre-seed the steady state: .res file (single-volume) + md-created
	// marker from the first-activation pass, mirroring what's on disk
	// when the operator runs the late `vd c`.
	resPath := filepath.Join(dir, "pvc-late.res")
	if err := os.WriteFile(resPath, []byte("resource pvc-late {\n  on n1 {\n    volume 0 {\n    }\n  }\n}\n"), 0o600); err != nil {
		t.Fatalf("seed .res: %v", err)
	}

	if err := os.WriteFile(filepath.Join(dir, "pvc-late.md-created"), nil, 0o600); err != nil {
		t.Fatalf("seed md-created: %v", err)
	}

	// Second Apply: VolumeDefinitions has grown from [vol-0] to
	// [vol-0, vol-1]. MetadataCreated=true (Condition cached on the
	// parent Resource CRD). This is the exact shape the dispatcher
	// hands to the satellite after `linstor vd c <rd> 1G` lands.
	dr := []*intent.DesiredResource{
		{
			Name:            "pvc-late",
			NodeName:        "n1",
			MetadataCreated: true,
			Volumes: []*intent.DesiredVolume{
				{VolumeNumber: 0, SizeKib: 1024 * 1024, StoragePool: "thin1"},
				{VolumeNumber: 1, SizeKib: 1024 * 1024, StoragePool: "thin1"},
			},
			SkipInitialSync: skipInitTrue(),
			DrbdOptions: map[string]string{
				"port": "7000", "node-id": "0", "address": "10.0.0.1", "minor": "1000",
			},
		},
	}

	results, err := rec.Apply(t.Context(), dr)
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}

	if len(results) != 1 || !results[0].GetOk() {
		t.Fatalf("Apply: expected Ok=true; got results=%+v", results)
	}

	calls := fx.CommandLines()

	// (a) backing LV allocated for vol-1 (lvcreate fired once).
	sawLVCreateVol1 := false

	for _, line := range calls {
		if strings.HasPrefix(line, "lvcreate") && strings.Contains(line, "pvc-late_00001") {
			sawLVCreateVol1 = true

			break
		}
	}

	if !sawLVCreateVol1 {
		t.Errorf("lvcreate for vol-1 missing — late-added volume has no backing storage; cmds=%v", calls)
	}

	// (b) per-volume create-md for vol-1 (the Bug 332 fix).
	wantCreateMD := fmt.Sprintf("drbdadm create-md --force --max-peers=%d pvc-late/1", drbd.LegacyPeerSlots)

	var sawCreateMDVol1 bool

	for _, line := range calls {
		if line == wantCreateMD {
			sawCreateMDVol1 = true

			break
		}
	}

	if !sawCreateMDVol1 {
		t.Errorf("per-volume create-md for vol-1 missing — Bug 332 unfixed; want %q in %v", wantCreateMD, calls)
	}

	// vol-0's metadata MUST NOT be re-created (would wipe GI + bitmap
	// → loses claim on replicated data). The per-volume HasMD probe
	// returned true for vol-0, so create-md on vol-0 is forbidden.
	forbiddenCreateMD := fmt.Sprintf("drbdadm create-md --force --max-peers=%d pvc-late/0", drbd.LegacyPeerSlots)
	for _, line := range calls {
		if line == forbiddenCreateMD {
			t.Errorf("re-ran create-md on vol-0 despite HasMD=true (would wipe operator-stamped metadata): %v", calls)
		}
	}

	rdScopedCreateMD := fmt.Sprintf("drbdadm create-md --force --max-peers=%d pvc-late", drbd.LegacyPeerSlots)
	for _, line := range calls {
		if line == rdScopedCreateMD {
			t.Errorf("RD-scoped create-md ran (would wipe vol-0 metadata); per-volume scoping required: %v", calls)
		}
	}

	// (c) .res rendered with both volume blocks (the dispatcher's
	// VolumeDefinitions[] grew, so the renderer MUST include vol-1).
	body, err := os.ReadFile(resPath)
	if err != nil {
		t.Fatalf("ReadFile .res: %v", err)
	}

	got := string(body)
	for _, want := range []string{
		"resource pvc-late {",
		"volume 0 {",
		"volume 1 {",
		"disk /dev/vg/pvc-late_00000;",
		"disk /dev/vg/pvc-late_00001;",
		"device /dev/drbd1000 minor 1000;",
		"device /dev/drbd1001 minor 1001;",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("missing %q in rendered .res:\n%s", want, got)
		}
	}

	// (d) drbdadm adjust MUST fire — without it the kernel never
	// picks up the new vol-1 metadata block. The per-volume create-md
	// only stamps the lower disk; adjust loads the new volume into
	// the kernel slot and brings it to UpToDate.
	if !slices.Contains(calls, "drbdadm adjust pvc-late") {
		t.Errorf("drbdadm adjust missing after per-volume create-md; vol-1 stays unloaded in kernel: %v", calls)
	}

	// Ordering invariant: per-volume create-md MUST run BEFORE adjust.
	// If adjust fires before metadata is stamped, the kernel reads the
	// new vol-1 slot as Diskless ("No valid meta data found") and the
	// Unintentional Diskless regression resurfaces.
	createMDIdx, adjustIdx := -1, -1

	for i, line := range calls {
		if line == wantCreateMD && createMDIdx < 0 {
			createMDIdx = i
		}

		if line == "drbdadm adjust pvc-late" && adjustIdx < 0 {
			adjustIdx = i
		}
	}

	if createMDIdx >= 0 && adjustIdx >= 0 && createMDIdx > adjustIdx {
		t.Errorf("per-volume create-md for vol-1 ran AFTER adjust (idx %d > %d) — adjust would see Diskless vol-1; cmds=%v",
			createMDIdx, adjustIdx, calls)
	}
}

// TestApplyLateAddedVolumePerVolumeMetadataRunsDespitePreRenderedRes pins
// BUG-048 (P1, availability): the per-volume create-md + winner-seed pass
// MUST fire for a late-added volume EVEN WHEN the on-disk .res already
// carries the new volume's `volume N {` block.
//
// Root cause: the gate that admitted ensurePerVolumeMetadata used to be
// hasLateAddedVolume(resPath, dr) — a comparison of the desired volume
// set against the `volume N {` blocks rendered in the OLD .res. But the
// FSM dispatch runs renderResFile as a preamble for every adjust/up, so
// on a concurrent late vd-add an EARLIER reconcile's adjust re-rendered
// .res to include the new volume's block BEFORE this gate read it. The
// gate then saw "no late volume" → SKIPPED create-md + the winner seed
// → the new volume came up via the kernel adjust with no metadata and no
// elected SyncSource → Inconsistent on every replica, permanently
// wedged. The gate now keys off the race-free MetadataCreated signal
// (this RD is past first activation), and the idempotent per-volume
// HasMD probe inside ensurePerVolumeMetadata is the sole authority for
// which volumes actually need create-md.
//
// Distinguishing factor vs TestApplyDRBDAllocatesBackingForLateAddedVolume:
// here the seeded .res ALREADY contains `volume 1 { ... }` (simulating
// the pre-render race). Under the old .res-count gate this Apply did
// NOTHING for vol-1; under the fix it still create-md's + seeds it.
func TestApplyLateAddedVolumePerVolumeMetadataRunsDespitePreRenderedRes(t *testing.T) {
	dir := t.TempDir()
	fx := storage.NewFakeExec()

	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-race_00000",
		storage.FakeResponse{Stdout: []byte("pvc-race_00000\n")})
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings --separator | -o lv_path,lv_size --units k --nosuffix vg/pvc-race_00000",
		storage.FakeResponse{Stdout: []byte("/dev/vg/pvc-race_00000|1048576\n")})
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-race_00001",
		storage.FakeResponse{Stdout: []byte("pvc-race_00001\n")})
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings --separator | -o lv_path,lv_size --units k --nosuffix vg/pvc-race_00001",
		storage.FakeResponse{Stdout: []byte("/dev/vg/pvc-race_00001|1048576\n")})

	// vol-0 already has metadata; vol-1 does NOT (the late-added volume).
	fx.Expect("drbdadm dump-md pvc-race/0",
		storage.FakeResponse{Stdout: []byte("version \"v09\";\nla-size-sect 2048;\n")})
	fx.Expect("drbdadm dump-md pvc-race/1",
		storage.FakeResponse{Err: errDrbdadmDumpMdNoMeta})

	// The fix MUST still create-md vol-1 despite the pre-rendered .res.
	fx.Expect(fmt.Sprintf("drbdadm create-md --force --max-peers=%d pvc-race/1", drbd.LegacyPeerSlots),
		storage.FakeResponse{})

	fx.Expect("drbdsetup status pvc-race",
		storage.FakeResponse{Stdout: []byte("pvc-race role:Secondary\n  volume:0 disk:UpToDate\n")})
	fx.Expect("drbdsetup status --verbose pvc-race",
		storage.FakeResponse{Stdout: []byte("pvc-race role:Secondary\n  volume:0 disk:UpToDate\n")})
	fx.Expect("drbdadm adjust pvc-race", storage.FakeResponse{})

	thin := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "tp"}, fx)
	rec := satellite.NewReconciler(satellite.ReconcilerConfig{
		Providers: map[string]storage.Provider{"thin1": thin},
		Adm:       drbd.NewAdm(fx),
		StateDir:  dir,
		NodeName:  "n1",
	})

	// THE RACE: the .res ALREADY carries volume 1 (the FSM render-preamble
	// of a prior reconcile pre-populated it). The old hasLateAddedVolume
	// gate would see both blocks present and skip create-md for vol-1.
	resPath := filepath.Join(dir, "pvc-race.res")
	preRendered := "resource pvc-race {\n" +
		"  on n1 {\n" +
		"    volume 0 {\n    }\n" +
		"    volume 1 {\n    }\n" +
		"  }\n}\n"
	if err := os.WriteFile(resPath, []byte(preRendered), 0o600); err != nil {
		t.Fatalf("seed .res: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "pvc-race.md-created"), nil, 0o600); err != nil {
		t.Fatalf("seed md-created: %v", err)
	}

	dr := []*intent.DesiredResource{
		{
			Name:            "pvc-race",
			NodeName:        "n1",
			MetadataCreated: true,
			Volumes: []*intent.DesiredVolume{
				{VolumeNumber: 0, SizeKib: 1024 * 1024, StoragePool: "thin1"},
				{VolumeNumber: 1, SizeKib: 1024 * 1024, StoragePool: "thin1"},
			},
			SkipInitialSync: skipInitTrue(),
			DrbdOptions: map[string]string{
				"port": "7000", "node-id": "0", "address": "10.0.0.1", "minor": "1000",
			},
		},
	}

	results, err := rec.Apply(t.Context(), dr)
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if len(results) != 1 || !results[0].GetOk() {
		t.Fatalf("Apply: expected Ok=true; got results=%+v", results)
	}

	calls := fx.CommandLines()

	wantCreateMD := fmt.Sprintf("drbdadm create-md --force --max-peers=%d pvc-race/1", drbd.LegacyPeerSlots)
	if !slices.Contains(calls, wantCreateMD) {
		t.Errorf("BUG-048: per-volume create-md for vol-1 SKIPPED despite pre-rendered .res — "+
			"the late-added volume gets no metadata + no winner seed and wedges Inconsistent; "+
			"want %q in %v", wantCreateMD, calls)
	}

	// vol-0 must NOT be re-created (would wipe its GI + bitmap).
	forbidden := fmt.Sprintf("drbdadm create-md --force --max-peers=%d pvc-race/0", drbd.LegacyPeerSlots)
	if slices.Contains(calls, forbidden) {
		t.Errorf("re-ran create-md on vol-0 (would wipe operator-stamped metadata): %v", calls)
	}
}

// TestApplyLateAddedVolumeWinnerSeedsUpToDate pins Bug 384 (P0, data
// integrity — regression of Bug 79/332): when `linstor vd c <rd> 1G`
// adds vol-1 to a multi-replica RD whose vol-0 already reached
// UpToDate, the lowest-node-id diskful replica MUST seed the new
// volume Consistent+UpToDate (the case-B winner shape) so it converges
// — NOT take the case-A skip-init-sync seed (clean bitmap, no UpToDate
// flag), which leaves the new volume Inconsistent on EVERY replica
// with no SyncSource to recover from.
//
// Root cause: the late-add seed path runs with firstActivation=false
// on the parent RD (the RD is already Initialized by the time the
// `vd c` lands), so the dispatcher's first-activation auto-primary
// winner election never fires. seedFreshVolumes previously passed
// isWinner=false unconditionally → every replica took case-A → no
// UpToDate authority → vol-1 latched Inconsistent forever (verbatim
// operator repro on a 2-diskful lvm-thin RD).
//
// The fix recomputes the lowest-node-id election locally per fresh
// volume (isLateAddWinner). This fixture is the lowest-id node
// (local node-id 0, peer node-id 1) so it is the elected winner: its
// vol-1 set-gi MUST carry the positional Consistent(idx4=1)+
// UpToDate(idx5=1) flags at current=day0. vol-0's metadata MUST NOT be
// re-seeded (HasMD=true short-circuits create-md, so it never enters
// the fresh-seed set).
func TestApplyLateAddedVolumeWinnerSeedsUpToDate(t *testing.T) {
	dir := t.TempDir()
	fx := storage.NewFakeExec()

	// vol-0 already provisioned (idempotent lvs short-circuit).
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-late-win_00000",
		storage.FakeResponse{Stdout: []byte("pvc-late-win_00000\n")})
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings --separator | -o lv_path,lv_size --units k --nosuffix vg/pvc-late-win_00000",
		storage.FakeResponse{Stdout: []byte("/dev/vg/pvc-late-win_00000|1048576\n")})

	// vol-1 is NEW — lvs reports nothing, CreateVolume lvcreates it,
	// then the path read returns the freshly-carved LV.
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-late-win_00001",
		storage.FakeResponse{Stdout: []byte("")})
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings --separator | -o lv_path,lv_size --units k --nosuffix vg/pvc-late-win_00001",
		storage.FakeResponse{Stdout: []byte("/dev/vg/pvc-late-win_00001|1048576\n")})

	// Per-volume HasMD probe: vol-0 stamped, vol-1 missing.
	fx.Expect("drbdadm dump-md pvc-late-win/0",
		storage.FakeResponse{Stdout: []byte("version \"v09\";\nla-size-sect 2048;\n")})
	fx.Expect("drbdadm dump-md pvc-late-win/1",
		storage.FakeResponse{Err: errDrbdadmDumpMdNoMeta})

	// Per-volume create-md for vol-1 only.
	fx.Expect(fmt.Sprintf("drbdadm create-md --force --max-peers=%d pvc-late-win/1", drbd.LegacyPeerSlots),
		storage.FakeResponse{})

	// Kernel slot already loaded (vol-0 UpToDate). drbdsetup status
	// (no --json) drives FSM dispatch; the --json variant
	// AnyConnectedPeerHasDataForVolume probes returns empty → "no peer
	// holds data for vol-1" → the seed proceeds.
	fx.Expect("drbdsetup status pvc-late-win",
		storage.FakeResponse{Stdout: []byte("pvc-late-win role:Secondary\n  volume:0 disk:UpToDate\n")})
	fx.Expect("drbdsetup status --verbose pvc-late-win",
		storage.FakeResponse{Stdout: []byte("pvc-late-win role:Secondary\n  volume:0 disk:UpToDate\n")})

	fx.Expect("drbdadm adjust pvc-late-win", storage.FakeResponse{})

	thin := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "tp"}, fx)
	rec := satellite.NewReconciler(satellite.ReconcilerConfig{
		Providers: map[string]storage.Provider{"thin1": thin},
		Adm:       drbd.NewAdm(fx),
		StateDir:  dir,
		NodeName:  "n1",
	})

	// Steady state: single-volume .res + md-created marker from the
	// first-activation pass, the on-disk shape when `vd c` lands.
	resPath := filepath.Join(dir, "pvc-late-win.res")
	if err := os.WriteFile(resPath, []byte("resource pvc-late-win {\n  on n1 {\n    volume 0 {\n    }\n  }\n}\n"), 0o600); err != nil {
		t.Fatalf("seed .res: %v", err)
	}

	if err := os.WriteFile(filepath.Join(dir, "pvc-late-win.md-created"), nil, 0o600); err != nil {
		t.Fatalf("seed md-created: %v", err)
	}

	// 2-diskful RD: local n1 node-id 0 (the lowest → late-add winner),
	// peer n2 node-id 1. MetadataCreated=true (RD already Initialized),
	// SkipInitialSync=true (replicas were stamped pre-init), late-add
	// vol-1. This is the exact wire shape the operator repro produced.
	peerID := int32(1)
	dr := []*intent.DesiredResource{
		{
			Name:            "pvc-late-win",
			NodeName:        "n1",
			MetadataCreated: true,
			SkipInitialSync: skipInitTrue(),
			Volumes: []*intent.DesiredVolume{
				{VolumeNumber: 0, SizeKib: 1024 * 1024, StoragePool: "thin1"},
				{VolumeNumber: 1, SizeKib: 1024 * 1024, StoragePool: "thin1"},
			},
			Peers: []intent.DesiredPeer{{Name: "n2", NodeID: &peerID}},
			DrbdOptions: map[string]string{
				"port": "7000", "node-id": "0", "address": "10.0.0.1", "minor": "1000",
				"peer.n2.address": "10.0.0.2", "peer.n2.node-id": "1", "peer.n2.port": "7000",
			},
		},
	}

	results, err := rec.Apply(t.Context(), dr)
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}

	if len(results) != 1 || !results[0].GetOk() {
		t.Fatalf("Apply: expected Ok=true; got results=%+v", results)
	}

	calls := fx.CommandLines()
	day0 := satellite.Day0GiForTest("pvc-late-win", 1)

	// THE FIX: vol-1's local-slot set-gi MUST carry the winner shape —
	// current=day0, Consistent(idx4=1)+UpToDate(idx5=1). The set-gi
	// goes to vol-1's backing device only; vol-0 is never re-seeded.
	var vol1LocalSlot string

	for _, line := range calls {
		if strings.Contains(line, "pvc-late-win_00001 ") && strings.Contains(line, "set-gi --node-id 0 ") {
			vol1LocalSlot = line
		}
	}

	if vol1LocalSlot == "" {
		t.Fatalf("Bug 384: late-added vol-1 got NO winner set-gi on the lowest-id local slot — it would latch Inconsistent forever; cmds=%v", calls)
	}

	fields := strings.Fields(vol1LocalSlot)
	gi := fields[len(fields)-1]
	parts := strings.Split(gi, ":")

	if len(parts) < 6 {
		t.Fatalf("late-add winner vol-1 slot must carry positional consistent+uptodate flags; got %q", gi)
	}

	if parts[0] != day0 {
		t.Errorf("late-add winner vol-1 current-UUID must equal day0 (shared lineage); got current=%s day0=%s", parts[0], day0)
	}

	if parts[1] != "0" {
		t.Errorf("late-add winner vol-1 bitmap-base must be empty (0 = bitmap-uuid 0x0); got base=%s", parts[1])
	}

	if parts[4] != "1" || parts[5] != "1" {
		t.Errorf("Bug 384: late-add winner vol-1 slot must be Consistent(idx4=1)+UpToDate(idx5=1); got %q — vol-1 would come up Inconsistent on every replica", gi)
	}

	// vol-0's metadata MUST NOT be touched by the late-add seed — it is
	// HasMD=true, so it never joins the fresh-seed set. A set-gi against
	// `<rd>/0` would wipe vol-0's live GI + bitmap state.
	for _, line := range calls {
		if strings.Contains(line, "pvc-late-win_00000 ") && strings.Contains(line, "set-gi") {
			t.Errorf("late-add seed re-stamped vol-0 GI (would wipe its live metadata): %s", line)
		}
	}
}

// TestApplyLateAddedVolumeNonWinnerTakesSkipInitSync pins the
// complementary Bug 384 invariant: a late-add replica that is NOT the
// lowest node-id (a peer holds a lower id) MUST take the case-A
// skip-init-sync seed (current=day0, clean bitmap, NO UpToDate flag),
// never the winner seed. Exactly one replica wins; the rest SyncTarget
// from it. Here local n1 is node-id 2 with peers at 0 and 1, so n1 is
// NOT the winner.
func TestApplyLateAddedVolumeNonWinnerTakesSkipInitSync(t *testing.T) {
	dir := t.TempDir()
	fx := storage.NewFakeExec()

	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-late-lose_00000",
		storage.FakeResponse{Stdout: []byte("pvc-late-lose_00000\n")})
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings --separator | -o lv_path,lv_size --units k --nosuffix vg/pvc-late-lose_00000",
		storage.FakeResponse{Stdout: []byte("/dev/vg/pvc-late-lose_00000|1048576\n")})
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-late-lose_00001",
		storage.FakeResponse{Stdout: []byte("")})
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings --separator | -o lv_path,lv_size --units k --nosuffix vg/pvc-late-lose_00001",
		storage.FakeResponse{Stdout: []byte("/dev/vg/pvc-late-lose_00001|1048576\n")})
	fx.Expect("drbdadm dump-md pvc-late-lose/0",
		storage.FakeResponse{Stdout: []byte("version \"v09\";\nla-size-sect 2048;\n")})
	fx.Expect("drbdadm dump-md pvc-late-lose/1",
		storage.FakeResponse{Err: errDrbdadmDumpMdNoMeta})
	fx.Expect(fmt.Sprintf("drbdadm create-md --force --max-peers=%d pvc-late-lose/1", drbd.LegacyPeerSlots),
		storage.FakeResponse{})
	fx.Expect("drbdsetup status pvc-late-lose",
		storage.FakeResponse{Stdout: []byte("pvc-late-lose role:Secondary\n  volume:0 disk:UpToDate\n")})
	fx.Expect("drbdsetup status --verbose pvc-late-lose",
		storage.FakeResponse{Stdout: []byte("pvc-late-lose role:Secondary\n  volume:0 disk:UpToDate\n")})
	fx.Expect("drbdadm adjust pvc-late-lose", storage.FakeResponse{})

	thin := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "tp"}, fx)
	rec := satellite.NewReconciler(satellite.ReconcilerConfig{
		Providers: map[string]storage.Provider{"thin1": thin},
		Adm:       drbd.NewAdm(fx),
		StateDir:  dir,
		NodeName:  "n3",
	})

	resPath := filepath.Join(dir, "pvc-late-lose.res")
	if err := os.WriteFile(resPath, []byte("resource pvc-late-lose {\n  on n3 {\n    volume 0 {\n    }\n  }\n}\n"), 0o600); err != nil {
		t.Fatalf("seed .res: %v", err)
	}

	if err := os.WriteFile(filepath.Join(dir, "pvc-late-lose.md-created"), nil, 0o600); err != nil {
		t.Fatalf("seed md-created: %v", err)
	}

	peer0, peer1 := int32(0), int32(1)
	dr := []*intent.DesiredResource{
		{
			Name:            "pvc-late-lose",
			NodeName:        "n3",
			MetadataCreated: true,
			SkipInitialSync: skipInitTrue(),
			Volumes: []*intent.DesiredVolume{
				{VolumeNumber: 0, SizeKib: 1024 * 1024, StoragePool: "thin1"},
				{VolumeNumber: 1, SizeKib: 1024 * 1024, StoragePool: "thin1"},
			},
			Peers: []intent.DesiredPeer{
				{Name: "n1", NodeID: &peer0},
				{Name: "n2", NodeID: &peer1},
			},
			DrbdOptions: map[string]string{
				"port": "7000", "node-id": "2", "address": "10.0.0.3", "minor": "1000",
				"peer.n1.address": "10.0.0.1", "peer.n1.node-id": "0", "peer.n1.port": "7000",
				"peer.n2.address": "10.0.0.2", "peer.n2.node-id": "1", "peer.n2.port": "7000",
			},
		},
	}

	results, err := rec.Apply(t.Context(), dr)
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}

	if len(results) != 1 || !results[0].GetOk() {
		t.Fatalf("Apply: expected Ok=true; got results=%+v", results)
	}

	calls := fx.CommandLines()

	// The non-winner still seeds vol-1 (case-A skip-init-sync) so the
	// bitmap is clean and it SyncTargets cleanly from the winner — but
	// the local slot MUST NOT carry the UpToDate flag, otherwise two
	// replicas would both claim authority.
	var vol1LocalSlot string

	for _, line := range calls {
		if strings.Contains(line, "pvc-late-lose_00001 ") && strings.Contains(line, "set-gi --node-id 2 ") {
			vol1LocalSlot = line
		}
	}

	if vol1LocalSlot == "" {
		t.Fatalf("non-winner late-add vol-1 must still get a case-A skip-init-sync seed on its local slot; cmds=%v", calls)
	}

	gi := strings.Fields(vol1LocalSlot)
	tuple := gi[len(gi)-1]
	parts := strings.Split(tuple, ":")

	// Case-A seed is `<day0>:0:0:0:0:1` — current + empty bitmap +
	// consistent=0 (idx4) + was-up-to-date=1 (idx5). Authority — the
	// thing the Bug 384 split-brain guard protects against — requires
	// MDF_CONSISTENT: a !consistent device attaches Inconsistent no
	// matter what idx5 says (disk_state_from_md checks consistent
	// FIRST). idx5 alone only routes the attach through the kernel's
	// "was UpToDate, new region assumed zeroed" clean-bitmap path.
	if len(parts) >= 5 && parts[4] == "1" {
		t.Errorf("Bug 384 split-brain guard: non-winner late-add vol-1 MUST NOT carry Consistent(idx4=1) — that is the authority flag; got %q", tuple)
	}

	if len(parts) < 6 || parts[5] != "1" {
		t.Errorf("non-winner case-A seed must carry was-up-to-date(idx5=1) for the clean-bitmap attach (r-full P1 FILE_THIN regression); got %q", tuple)
	}
}

// TestApplyAutoPrimaryForceErrorWraps pins the auto-primary force
// error-wrap branch of applyDRBD: when the mkfs-promote step
// `drbdadm primary --force` fails on first activation, applyOne
// must surface the error tagged with "auto-primary" in the
// per-resource reply.
//
// `primary --force` now runs ONLY to satisfy mkfs (the RD requests a
// filesystem via `FileSystem/Type`), so the RD here carries that prop
// to exercise the promote path; reaching UpToDate itself no longer
// promotes. Without the wrap keyword an operator can't distinguish a
// stuck mkfs-promote (kernel module missing, /dev/drbdN busy) from the
// downstream `drbdadm secondary` failure mode.
func TestApplyAutoPrimaryForceErrorWraps(t *testing.T) {
	dir := t.TempDir()
	fx := storage.NewFakeExec()

	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-seed-fail_00000",
		storage.FakeResponse{Stdout: []byte("")})
	fx.Expect("drbdadm primary --force pvc-seed-fail",
		storage.FakeResponse{Err: errPrimaryForceFailed})

	thin := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "tp"}, fx)
	rec := satellite.NewReconciler(satellite.ReconcilerConfig{
		Providers: map[string]storage.Provider{"thin1": thin},
		Adm:       drbd.NewAdm(fx),
		StateDir:  dir,
		NodeName:  "n1",
	})

	results, err := rec.Apply(t.Context(), []*intent.DesiredResource{
		{
			Name:     "pvc-seed-fail",
			NodeName: "n1",
			Props:    map[string]string{"FileSystem/Type": "ext4"},
			Volumes: []*intent.DesiredVolume{
				{VolumeNumber: 0, SizeKib: 1024 * 1024, StoragePool: "thin1"},
			},
			SkipInitialSync: skipInitTrue(),
			DrbdOptions: map[string]string{
				"port": "7000", "node-id": "0", "address": "10.0.0.1", "minor": "1000",
				"auto-primary": "true",
			},
		},
	})
	if err != nil {
		t.Fatalf("Apply: got transport error %v, want Ok=false body-level", err)
	}

	if results[0].GetOk() {
		t.Errorf("Ok: got true, want false on auto-primary failure")
	}

	if !strings.Contains(results[0].GetMessage(), "auto-primary") {
		t.Errorf("message: got %q, want substring \"auto-primary\"", results[0].GetMessage())
	}
}

var errPrimaryForceFailed = errors.New("drbdadm: device busy")

// TestApplyFirstActivationSeedsGiBeforeAdjust pins the Phase 8.1
// initial-sync skip pipeline: when the controller has filled in
// SeedFromGI on a freshly-created replica, the satellite must
// (a) run create-md to lay down a fresh metadata block, then
// (b) run drbdmeta set-gi to stamp it with the peer's GI, then
// (c) run drbdadm adjust to bring the resource up — all in that
// order. A regression that swaps (b)/(c) or skips (b) would let
// DRBD bring the resource up with zero GI, mismatch the peer's
// current_uuid on first connect, and trigger the full initial
// sync we built this whole pipeline to skip.
func TestApplyFirstActivationSeedsGiBeforeAdjust(t *testing.T) {
	dir := t.TempDir()
	fx := storage.NewFakeExec()
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-seed_00000",
		storage.FakeResponse{Stdout: []byte("")})
	// VolumeStatus reports the LV's path after CreateVolume so the
	// reconciler picks up the device for drbdmeta seeding.
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings --separator | -o lv_path,lv_size --units k --nosuffix vg/pvc-seed_00000",
		storage.FakeResponse{Stdout: []byte("/dev/vg/pvc-seed_00000|1048576\n")})

	thin := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "tp"}, fx)
	rec := satellite.NewReconciler(satellite.ReconcilerConfig{
		Providers: map[string]storage.Provider{"thin1": thin},
		Adm:       drbd.NewAdm(fx),
		StateDir:  dir,
		NodeName:  "n1",
	})

	_, err := rec.Apply(t.Context(), []*intent.DesiredResource{
		{
			Name:     "pvc-seed",
			NodeName: "n1",
			Peers:    []intent.DesiredPeer{{Name: "n2"}},
			Volumes: []*intent.DesiredVolume{
				{
					VolumeNumber: 0,
					SizeKib:      1024 * 1024,
					StoragePool:  "thin1",
					SeedFromGI:   "78A0DDDABCDEF000",
				},
			},
			SkipInitialSync: skipInitTrue(),
			DrbdOptions: map[string]string{
				"port": "7000", "node-id": "0", "address": "10.0.0.1", "minor": "1000",
				"peer.n2.port": "7000", "peer.n2.node-id": "1", "peer.n2.address": "10.0.0.2",
			},
		},
	})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}

	calls := fx.CommandLines()

	createMD := indexOfPrefix(calls, fmt.Sprintf("drbdadm create-md --force --max-peers=%d pvc-seed", drbd.LegacyPeerSlots))
	setGI := indexOfSetGI(calls, "pvc-seed")
	adjust := indexOfPrefix(calls, "drbdadm adjust pvc-seed")

	if createMD < 0 {
		t.Fatalf("missing drbdadm create-md in calls: %v", calls)
	}

	if setGI < 0 {
		t.Fatalf("missing drbdmeta set-gi in calls: %v", calls)
	}

	if adjust < 0 {
		t.Fatalf("missing drbdadm adjust in calls: %v", calls)
	}

	if createMD >= setGI || setGI >= adjust {
		t.Errorf("ordering: create-md@%d → set-gi@%d → adjust@%d (want strictly ascending); calls=%v",
			createMD, setGI, adjust, calls)
	}

	// Pin the exact GI tuple shape so the seed gets the peer's
	// current_uuid in BOTH current_uuid and bitmap_uuid slots,
	// stamped via `set-gi --node-id <peer>` (DRBD 9.2+ per-peer
	// slot layout).
	wantSetGI := "drbdmeta --force - v09 /dev/vg/pvc-seed_00000 internal set-gi --node-id 1 78A0DDDABCDEF000:78A0DDDABCDEF000:0:0"
	if !slices.Contains(calls, wantSetGI) {
		t.Errorf("missing exact set-gi command %q in calls: %v", wantSetGI, calls)
	}
}

// TestApplyFirstActivationDiskReplaceInternalMetadata (scenario 5.W09)
// pins the satellite-side ordering for the upstream drbd-troubleshooting
// "Replacing a failed disk when using internal metadata" recipe.
//
// The recipe, applied at the operator-shell level on a satellite, is:
//
//	drbdadm detach --force <rd>         # local disk drops to Diskless
//	# swap underlying LV/zvol/file out of band
//	drbdmeta --force <rd>/<vol> v09 <dev> internal create-md <peers>
//	drbdadm attach <rd>                  # kernel re-reads fresh metadata
//
// (Cross-listed with wave1 6.18 + 6.19; the e2e walks the operator-shell
// path end-to-end in tests/e2e/disk-replace-internal-metadata.sh.)
//
// This test pins the *satellite-managed equivalent*: when the controller
// re-creates the Resource CRD (e.g. via `linstor r d <node> <rd>` + `rd
// ap <rd>`, the LINSTOR-managed shape of the same recipe), the
// satellite's first activation on the new replica MUST issue create-md
// BEFORE adjust — the v09 metadata format and the internal-metadata
// shape both come from the satellite's own `drbdadm create-md
// --force --max-peers=<N>` call, not from peer or controller state.
//
// Pin shape:
//   - on the fresh replica (no .res, no .md-created marker on disk yet)
//   - apply runs and emits exec calls in this order:
//     1. provider create / probe (LV / zvol / file)
//     2. `drbdadm create-md --force --max-peers=31 <rd>`
//     (stamps a fresh DRBD-9 v09 metadata block; the `v09` format
//     is implicit in `drbdadm create-md` for any DRBD-9 build)
//     3. `drbdadm adjust <rd>`
//     (the satellite's analog of `drbdadm attach` — adjust
//     attaches the lower disk + connects peers in one go for
//     first activation)
//
// What this catches: a regression that flips the order (e.g. running
// adjust before create-md, which would fail with "No valid meta data
// found"), drops create-md (e.g. mis-treating a re-created Resource
// as firstActivation=false), or stamps metadata via a different verb
// (e.g. `drbdmeta create-md` directly — which works at the operator
// shell but is NOT the satellite's contract; the satellite always
// goes through `drbdadm create-md` so the wrapper handles --max-peers
// + activity-log sizing consistently).
//
// Cross-listed pin: scenario 5.W09 also asserts a *separate* property
// — that when the OPERATOR runs `drbdmeta create-md + drbdadm attach`
// outside LINSTOR, the reconciler must NOT overwrite `.res` mid-recipe.
// That second property is covered by
// `TestApplyAdoptsExistingMetadataAfterDiskReplace` below, which pins
// the `HasMD` adopt-on-existing branch the recipe relies on.
func TestApplyFirstActivationDiskReplaceInternalMetadata(t *testing.T) {
	dir := t.TempDir()
	fx := storage.NewFakeExec()
	// LV absent on first activation — the post-disk-replace shape from
	// the LINSTOR-managed recovery: the controller just dropped the
	// stale Resource CRD and re-created it, so the provider does a
	// fresh lvcreate (LVM-thin) before the DRBD bring-up.
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-w09-replace_00000",
		storage.FakeResponse{Stdout: []byte("")})

	thin := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "tp"}, fx)
	rec := satellite.NewReconciler(satellite.ReconcilerConfig{
		Providers: map[string]storage.Provider{"thin1": thin},
		Adm:       drbd.NewAdm(fx),
		StateDir:  dir,
		NodeName:  "n1",
	})

	_, err := rec.Apply(t.Context(), []*intent.DesiredResource{
		{
			Name:     "pvc-w09-replace",
			NodeName: "n1",
			Volumes: []*intent.DesiredVolume{
				{VolumeNumber: 0, SizeKib: 1024 * 1024, StoragePool: "thin1"},
			},
			Peers:           []intent.DesiredPeer{{Name: "n2"}},
			SkipInitialSync: skipInitTrue(),
			DrbdOptions: map[string]string{
				"port":            "7900",
				"node-id":         "0",
				"address":         "10.0.0.1",
				"minor":           "1900",
				"peer.n2.address": "10.0.0.2",
				"peer.n2.node-id": "1",
				"peer.n2.port":    "7900",
			},
		},
	})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}

	calls := fx.CommandLines()

	// The exact create-md invocation the satellite issues — pins the
	// v09 metadata format (implicit in `drbdadm create-md`) and the
	// internal-metadata shape (no `meta-disk <ext-dev>` in .res, which
	// means `drbdadm create-md` lays down internal metadata in the
	// trailing bytes of the lower disk). --max-peers is the
	// 5.W09-critical knob: a fresh replica MUST be sized for the
	// cluster's eventual peer count, not drbd-utils' default of 7,
	// or future replicas would fail to attach with
	// "peer-id out of range".
	wantCreateMD := fmt.Sprintf("drbdadm create-md --force --max-peers=%d pvc-w09-replace", drbd.LegacyPeerSlots)
	wantAdjust := "drbdadm adjust pvc-w09-replace"

	createMD := indexOfPrefix(calls, wantCreateMD)
	adjust := indexOfPrefix(calls, wantAdjust)
	lvcreate := indexOfPrefix(calls, "lvcreate")

	if lvcreate < 0 {
		t.Fatalf("missing lvcreate (LV must be carved before DRBD bring-up): %v", calls)
	}

	if createMD < 0 {
		t.Fatalf("missing %q in calls: %v", wantCreateMD, calls)
	}

	if adjust < 0 {
		t.Fatalf("missing %q in calls: %v", wantAdjust, calls)
	}

	// Hard ordering: lvcreate (lower-disk carve) → create-md (stamp
	// metadata) → adjust (kernel attach + peer connect). Any other
	// order is a regression of the upstream recipe — and adjust before
	// create-md would fail in production with "No valid meta data
	// found" on the freshly-allocated lower disk.
	if lvcreate >= createMD || createMD >= adjust {
		t.Errorf("ordering: lvcreate@%d → create-md@%d → adjust@%d (want strictly ascending); calls=%v",
			lvcreate, createMD, adjust, calls)
	}

	// .md-created marker must exist on disk after the first activation
	// — without it, a satellite restart would re-run create-md on the
	// next reconcile and wipe the freshly-stamped metadata block.
	if _, statErr := os.Stat(filepath.Join(dir, "pvc-w09-replace.md-created")); statErr != nil {
		t.Errorf(".md-created marker missing after first activation: %v", statErr)
	}
}

// TestApplyAdoptsExistingMetadataAfterDiskReplace (scenario 5.W09,
// "raw `drbdmeta create-md + attach` outside LINSTOR" assertion)
// pins the safety guard the reconciler uses when an operator has
// already laid down a fresh DRBD-9 metadata block by hand (e.g. via
// the upstream-doc verbatim `drbdmeta --force <rd>/<vol> v09 <dev>
// internal create-md <peers>` command), but the satellite-side
// `.md-created` marker is missing — because the operator bypassed
// blockstor entirely and the controller-side desired state never
// changed, so no reconciler-driven create-md ever wrote the marker.
//
// The safety property: when `drbdadm dump-md <rd>` reports parseable
// metadata already on the lower disk (`HasMD=true`), the satellite
// MUST NOT re-run `drbdadm create-md` on this resource. `create-md
// --force` would wipe the operator's freshly-stamped GI + bitmap
// state and orphan the local data from the cluster — the exact
// failure mode the recipe is supposed to recover FROM.
//
// Instead, the satellite must:
//   - adopt the existing metadata (skip create-md)
//   - write the `.md-created` marker so subsequent reconciles see
//     `firstActivation=false` and stay on the steady-state branch
//   - continue to `drbdadm adjust` (the satellite-side analog of
//     `drbdadm attach`, which is the last step of the upstream
//     recipe) so the kernel picks up the new metadata block
//
// This is the property the e2e `disk-replace-internal-metadata.sh`
// indirectly exercises end-to-end ("reconciler picks up state within
// 10s without overwriting `.res`"); this unit test pins the exact
// satellite-side decision branch so a regression at the satellite
// layer surfaces in unit tests, not only in slow e2e runs.
func TestApplyAdoptsExistingMetadataAfterDiskReplace(t *testing.T) {
	dir := t.TempDir()
	fx := storage.NewFakeExec()

	// LV present — the LINSTOR-managed teardown didn't run (operator
	// bypassed blockstor), so the lower disk + its metadata block are
	// already in place by the time the next reconcile fires.
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-w09-adopt_00000",
		storage.FakeResponse{Stdout: []byte("pvc-w09-adopt_00000\n")})
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings --separator | -o lv_path,lv_size --units k --nosuffix vg/pvc-w09-adopt_00000",
		storage.FakeResponse{Stdout: []byte("/dev/vg/pvc-w09-adopt_00000|1048576\n")})

	// drbdadm dump-md returns a parseable metadata block — the
	// operator's `drbdmeta create-md` just stamped a fresh one. The
	// real drbdadm dump-md prints a multi-line `version`/`la-size`/
	// `bm-uuid`/... dump; the satellite's HasMD only needs `err == nil
	// && len(out) > 0`, so a minimal canned response suffices.
	// Bug B.4: probe is per-volume (`<rd>/<volNumber>`).
	fx.Expect("drbdadm dump-md pvc-w09-adopt/0",
		storage.FakeResponse{Stdout: []byte("version \"v09\";\nla-size-sect 2048;\n")})

	thin := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "tp"}, fx)
	rec := satellite.NewReconciler(satellite.ReconcilerConfig{
		Providers: map[string]storage.Provider{"thin1": thin},
		Adm:       drbd.NewAdm(fx),
		StateDir:  dir,
		NodeName:  "n1",
	})

	_, err := rec.Apply(t.Context(), []*intent.DesiredResource{
		{
			Name:     "pvc-w09-adopt",
			NodeName: "n1",
			Volumes: []*intent.DesiredVolume{
				{VolumeNumber: 0, SizeKib: 1024 * 1024, StoragePool: "thin1"},
			},
			Peers:           []intent.DesiredPeer{{Name: "n2"}},
			SkipInitialSync: skipInitTrue(),
			DrbdOptions: map[string]string{
				"port":            "7901",
				"node-id":         "0",
				"address":         "10.0.0.1",
				"minor":           "1901",
				"peer.n2.address": "10.0.0.2",
				"peer.n2.node-id": "1",
				"peer.n2.port":    "7901",
			},
		},
	})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}

	calls := fx.CommandLines()

	// The forbidden verb: `drbdadm create-md` on a resource whose
	// metadata is already present would wipe the operator-stamped
	// GI + bitmap and orphan the local data from the cluster. This
	// is the W09 invariant that makes the upstream recipe safe.
	for _, line := range calls {
		if strings.HasPrefix(line, "drbdadm create-md") {
			t.Errorf("reconciler re-ran create-md despite HasMD=true (would wipe operator-stamped metadata): %s", line)
		}
	}

	// dump-md (HasMD probe) MUST have fired — without it the safety
	// guard is bypassed and the create-md call above would have run.
	// Bug B.4: per-volume target.
	if indexOfPrefix(calls, "drbdadm dump-md pvc-w09-adopt/0") < 0 {
		t.Errorf("HasMD probe (drbdadm dump-md) missing from call sequence: %v", calls)
	}

	// adjust MUST still fire — adopting metadata is only safe if we
	// also hand the kernel control of the now-attached state. Without
	// adjust, the resource stays Diskless on n1 forever despite the
	// metadata being healthy.
	if !slices.Contains(calls, "drbdadm adjust pvc-w09-adopt") {
		t.Errorf("expected drbdadm adjust after adopting existing metadata; got %v", calls)
	}

	// .md-created marker MUST be written — it gates `firstActivation`
	// across satellite restarts. Without the marker, the next reconcile
	// would re-enter the firstActivation=true branch, hit the dump-md
	// probe again (still ok), but more importantly betray the adopt
	// path's "this is a one-shot fixup" intent.
	if _, statErr := os.Stat(filepath.Join(dir, "pvc-w09-adopt.md-created")); statErr != nil {
		t.Errorf(".md-created marker not written after adopting existing metadata: %v", statErr)
	}
}

// TestApplyFirstActivationNoSkipOnLVMThick (Bug 77 negative case)
// pins that on a fresh RD with no peer to seed from AND a backing
// provider that does NOT guarantee zeroes on read (thick LVM hands
// back whatever bytes were on the PV's extents previously), the
// satellite MUST NOT issue a synthetic day0 set-gi. DRBD then
// falls through to the full initial-sync on first connect, which
// is the only safe behaviour: skipping initial-sync on thick LVM
// would let pre-existing garbage on one replica's extents differ
// from the other's and never resync.
//
// SeedFromGI is empty (no UpToDate peer in Status.Peers). The
// existing-peer path is covered by TestApplyFirstActivationSeedsGiBeforeAdjust
// and is unchanged.
func TestApplyFirstActivationNoSkipOnLVMThick(t *testing.T) {
	dir := t.TempDir()
	fx := storage.NewFakeExec()
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-noseed_00000",
		storage.FakeResponse{Stdout: []byte("")})

	thick := lvm.NewThick(lvm.ThickConfig{VolumeGroup: "vg"}, fx)
	rec := satellite.NewReconciler(satellite.ReconcilerConfig{
		Providers: map[string]storage.Provider{"thick1": thick},
		Adm:       drbd.NewAdm(fx),
		StateDir:  dir,
		NodeName:  "n1",
	})

	_, err := rec.Apply(t.Context(), []*intent.DesiredResource{
		{
			Name:     "pvc-noseed",
			NodeName: "n1",
			Volumes: []*intent.DesiredVolume{
				{VolumeNumber: 0, SizeKib: 1024 * 1024, StoragePool: "thick1"},
			},
			SkipInitialSync: skipInitTrue(),
			DrbdOptions: map[string]string{
				"port": "7000", "node-id": "0", "address": "10.0.0.1", "minor": "1000",
			},
		},
	})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}

	for _, line := range fx.CommandLines() {
		if strings.HasPrefix(line, "drbdmeta") {
			t.Errorf("drbdmeta ran on thick LVM without SeedFromGI: %s", line)
		}
	}
}

// TestApplyFreshReplicaWithDataPeerSkipsSeed (Bug 342 / seed-GI gate)
// pins the data-integrity rule: a FRESH diskful replica on a thin/ZFS
// provider — where the Bug 77 day0 skip-sync would normally fire —
// MUST NOT seed any GI when a data-bearing peer already exists
// (DesiredResource.PeerHasData=true, the relocate / physical `r d`
// then `r c` recreate case). With no seed the replica comes up
// Inconsistent and SyncTargets from the peer (full resync, data-safe),
// instead of skip-syncing against a peer whose evolved Current UUID is
// unrelated to the synthetic day0 → `uuid_compare()=unrelated-data` →
// StandAlone. This is RACE-FREE: it holds even though SeedFromGI is
// empty (controller stamp never landed), because the gate reads the
// dispatcher-observed PeerHasData, not the controller stamp.
func TestApplyFreshReplicaWithDataPeerSkipsSeed(t *testing.T) {
	dir := t.TempDir()
	fx := storage.NewFakeExec()
	fx.Expect("zfs list -H -o name tank/pvc-relocate_00000",
		storage.FakeResponse{Stdout: []byte("")})
	fx.Expect("zfs list -H -p -o name,volsize,used tank/pvc-relocate_00000",
		storage.FakeResponse{Stdout: []byte("tank/pvc-relocate_00000\t1073741824\t512\n")})

	rec := satellite.NewReconciler(satellite.ReconcilerConfig{
		Providers: map[string]storage.Provider{
			"zfs-thin1": zfs.NewProvider(zfs.Config{Pool: "tank", Thin: true}, fx),
		},
		Adm:      drbd.NewAdm(fx),
		StateDir: dir,
		NodeName: "n1",
	})

	_, err := rec.Apply(t.Context(), []*intent.DesiredResource{
		{
			Name:        "pvc-relocate",
			NodeName:    "n1",
			PeerHasData: true, // dispatcher saw an UpToDate diskful peer
			Peers:       []intent.DesiredPeer{{Name: "n2"}},
			Volumes: []*intent.DesiredVolume{
				{VolumeNumber: 0, SizeKib: 1024 * 1024, StoragePool: "zfs-thin1"},
			},
			SkipInitialSync: skipInitTrue(),
			DrbdOptions: map[string]string{
				"port": "7000", "node-id": "0", "address": "10.0.0.1", "minor": "1000",
				"peer.n2.port": "7000", "peer.n2.node-id": "1", "peer.n2.address": "10.0.0.2",
			},
		},
	})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}

	for _, line := range fx.CommandLines() {
		if strings.Contains(line, "set-gi") {
			t.Errorf("seeded a GI on a fresh replica with a data-bearing peer (PeerHasData) — must SyncTarget instead: %s", line)
		}
	}
}

// TestApplyFirstActivationSkipsInitialSyncOnThinOrZFS (Bug 77 fix)
// pins the upstream-LINSTOR `DrbdLayerUtils.skipInitSync` behaviour:
// when a fresh RD activates on a backing provider that is guaranteed
// to hand back zero-initialised storage (thin LVM, thin or thick
// ZFS, sparse file), the satellite stamps a deterministic per-RD,
// per-volume "day 0" GI on each replica's metadata block before
// `drbdadm adjust`. The day0 is the same on every node (derived
// from the RD name + volume number), so DRBD-9's GI handshake on
// first connect matches and skips the full initial-sync.
//
// Two cases via subtests: ProviderKind="ZFS_THIN" (sparse zvol)
// and ProviderKind="LVM_THIN" (dm-thin volume). Both have the
// "read-as-zero on unprovisioned blocks" property the upstream
// short-circuit relies on.
//
// The fix MUST work without SeedFromGI being stamped by the
// controller — that's the difference from the existing-peer path
// already pinned by TestApplyFirstActivationSeedsGiBeforeAdjust.
func TestApplyFirstActivationSkipsInitialSyncOnThinOrZFS(t *testing.T) {
	cases := []struct {
		name        string
		newProvider func(storage.Exec) storage.Provider
		poolName    string
		// listProbe is the per-provider "does the volume exist?" exec
		// line. The satellite issues it via Provider.CreateVolume's
		// idempotency check.
		listProbe string
		// statProbe is the VolumeStatus exec line the satellite issues
		// after CreateVolume to learn the on-disk device path.
		statProbe string
		// statReply is the stdout the FakeExec hands back for statProbe.
		// Carries the device path the satellite then passes to drbdmeta.
		statReply string
		// wantDevice is the device path that must show up inside the
		// drbdmeta set-gi command line.
		wantDevice string
	}{
		{
			name: "ZFS_THIN",
			newProvider: func(ex storage.Exec) storage.Provider {
				return zfs.NewProvider(zfs.Config{Pool: "tank", Thin: true}, ex)
			},
			poolName:   "zfs-thin1",
			listProbe:  "zfs list -H -o name tank/pvc-zskip_00000",
			statProbe:  "zfs list -H -p -o name,volsize,used tank/pvc-zskip_00000",
			statReply:  "tank/pvc-zskip_00000\t1073741824\t512\n",
			wantDevice: "/dev/zvol/tank/pvc-zskip_00000",
		},
		{
			name: "LVM_THIN",
			newProvider: func(ex storage.Exec) storage.Provider {
				return lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "tp"}, ex)
			},
			poolName:   "lvm-thin1",
			listProbe:  "lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-zskip_00000",
			statProbe:  "lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings --separator | -o lv_path,lv_size --units k --nosuffix vg/pvc-zskip_00000",
			statReply:  "/dev/vg/pvc-zskip_00000|1048576\n",
			wantDevice: "/dev/vg/pvc-zskip_00000",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			fx := storage.NewFakeExec()
			fx.Expect(tc.listProbe, storage.FakeResponse{Stdout: []byte("")})
			fx.Expect(tc.statProbe, storage.FakeResponse{Stdout: []byte(tc.statReply)})

			rec := satellite.NewReconciler(satellite.ReconcilerConfig{
				Providers: map[string]storage.Provider{tc.poolName: tc.newProvider(fx)},
				Adm:       drbd.NewAdm(fx),
				StateDir:  dir,
				NodeName:  "n1",
			})

			_, err := rec.Apply(t.Context(), []*intent.DesiredResource{
				{
					Name:            "pvc-zskip",
					NodeName:        "n1",
					SkipInitialSync: skipInitTrue(),
					Peers:           []intent.DesiredPeer{{Name: "n2"}},
					Volumes: []*intent.DesiredVolume{
						{VolumeNumber: 0, SizeKib: 1024 * 1024, StoragePool: tc.poolName},
					},
					DrbdOptions: map[string]string{
						"port": "7000", "node-id": "0", "address": "10.0.0.1", "minor": "1000",
						"peer.n2.port": "7000", "peer.n2.node-id": "1", "peer.n2.address": "10.0.0.2",
					},
				},
			})
			if err != nil {
				t.Fatalf("Apply: %v", err)
			}

			calls := fx.CommandLines()

			createMD := indexOfPrefix(calls, fmt.Sprintf("drbdadm create-md --force --max-peers=%d pvc-zskip", drbd.LegacyPeerSlots))
			setGI := indexOfSetGI(calls, "pvc-zskip")
			adjust := indexOfPrefix(calls, "drbdadm adjust pvc-zskip")

			if createMD < 0 {
				t.Fatalf("missing drbdadm create-md in calls: %v", calls)
			}

			if setGI < 0 {
				t.Fatalf("missing drbdmeta set-gi (day0 skip-init-sync) in calls: %v", calls)
			}

			if adjust < 0 {
				t.Fatalf("missing drbdadm adjust in calls: %v", calls)
			}

			if createMD >= setGI || setGI >= adjust {
				t.Errorf("ordering: create-md@%d → set-gi@%d → adjust@%d (want strictly ascending); calls=%v",
					createMD, setGI, adjust, calls)
			}

			// Pin the exact day0 GI shape: current_uuid = day0,
			// bitmap_uuid EMPTY (positional "0" = bitmap-uuid 0x0),
			// history zeroed, stamped via `set-gi --node-id <peer>`
			// (DRBD 9.2+ per-peer slot layout). The empty bitmap-base
			// matches upstream LINSTOR's working-skip metadata (every
			// per-peer bitmap-uuid 0x0). The satellite derives day0
			// deterministically from RD name + volume number — keep
			// the expected value in sync with
			// pkg/satellite/providerkind.go's day0GiFor().
			day0 := satellite.Day0GiForTest("pvc-zskip", 0)
			wantSetGI := fmt.Sprintf("drbdmeta --force - v09 %s internal set-gi --node-id 1 %s:0:0:0:0:1",
				tc.wantDevice, day0)
			if !slices.Contains(calls, wantSetGI) {
				t.Errorf("missing exact day0 set-gi command %q in calls: %v", wantSetGI, calls)
			}
		})
	}
}

// TestApplyFirstActivationSeedsEveryPeerSlotConsistently pins the
// race-free per-peer GI-seed invariant: on a multi-peer fresh RD,
// the satellite's first-activation pass MUST stamp a `drbdmeta
// set-gi --node-id <P>` call for EVERY peer's bitmap slot using
// the deterministic peer-id map the controller already wrote onto
// each peer's Status.DRBDNodeID and the dispatcher propagated into
// DrbdOptions["peer.<name>.node-id"]. Reading from the same
// authoritative source the .res renderer consumes guarantees both
// satellites of a fresh RD converge on the same per-peer slot
// stamps — so DRBD's first-connect GI handshake on every peer-pair
// matches and the full initial-sync is skipped on every side.
//
// Before the fix, seedInitialGI called the legacy single-call
// SetGI with no `--node-id`, which on DRBD 9.2+ failed with "The
// set-gi command requires the --node-id option" and was silently
// downgraded to a no-op — leaving every peer bitmap slot
// unseeded, so the GI handshake mismatched and the full initial-
// sync ran on first connect (defeating the day0-skip
// optimisation). The 3-replica case below exercises that exact
// regression: we assert two distinct `set-gi --node-id <P>`
// invocations land — one per peer — both carrying the identical
// day0 tuple. A regression that emits only one (or none) re-
// introduces the broken behaviour the fix exists to prevent.
func TestApplyFirstActivationSeedsEveryPeerSlotConsistently(t *testing.T) {
	dir := t.TempDir()
	fx := storage.NewFakeExec()
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-race_00000",
		storage.FakeResponse{Stdout: []byte("")})
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings --separator | -o lv_path,lv_size --units k --nosuffix vg/pvc-race_00000",
		storage.FakeResponse{Stdout: []byte("/dev/vg/pvc-race_00000|1048576\n")})

	thin := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "tp"}, fx)
	rec := satellite.NewReconciler(satellite.ReconcilerConfig{
		Providers: map[string]storage.Provider{"thin1": thin},
		Adm:       drbd.NewAdm(fx),
		StateDir:  dir,
		NodeName:  "n1",
	})

	// 3-replica fresh RD; the controller has allocated node-ids
	// 0/1/2 deterministically (smallest-free per RD). The
	// satellite on n1 (id=0) must stamp both peer slots — n2's
	// (id=1) AND n3's (id=2) — with the SAME day0 tuple.
	_, err := rec.Apply(t.Context(), []*intent.DesiredResource{
		{
			Name:            "pvc-race",
			NodeName:        "n1",
			SkipInitialSync: skipInitTrue(),
			Peers:           []intent.DesiredPeer{{Name: "n2"}, {Name: "n3"}},
			Volumes: []*intent.DesiredVolume{
				{VolumeNumber: 0, SizeKib: 1024 * 1024, StoragePool: "thin1"},
			},
			DrbdOptions: map[string]string{
				"port": "7000", "node-id": "0", "address": "10.0.0.1", "minor": "1000",
				"peer.n2.port": "7000", "peer.n2.node-id": "1", "peer.n2.address": "10.0.0.2",
				"peer.n3.port": "7000", "peer.n3.node-id": "2", "peer.n3.address": "10.0.0.3",
			},
		},
	})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}

	calls := fx.CommandLines()
	day0 := satellite.Day0GiForTest("pvc-race", 0)

	// Both peer slots must be stamped, with the identical tuple,
	// via `set-gi --node-id <peer-id>`. The peer order in the
	// emitted call sequence MUST follow GetPeers() iteration
	// (n2 → n3) so both satellites visit slots in the same order
	// (eliminates an FS-write ordering source of divergence).
	wantN2 := fmt.Sprintf("drbdmeta --force - v09 /dev/vg/pvc-race_00000 internal set-gi --node-id 1 %s:0:0:0:0:1", day0)
	wantN3 := fmt.Sprintf("drbdmeta --force - v09 /dev/vg/pvc-race_00000 internal set-gi --node-id 2 %s:0:0:0:0:1", day0)

	if !slices.Contains(calls, wantN2) {
		t.Errorf("missing per-peer set-gi for n2 (node-id 1): want %q in calls: %v", wantN2, calls)
	}

	if !slices.Contains(calls, wantN3) {
		t.Errorf("missing per-peer set-gi for n3 (node-id 2): want %q in calls: %v", wantN3, calls)
	}

	// Regression guard: any `drbdmeta ... set-gi ...` call WITHOUT
	// `--node-id` re-introduces the silent fallback the fix exists
	// to prevent.
	for _, c := range calls {
		if !strings.HasPrefix(c, "drbdmeta") {
			continue
		}

		if !strings.Contains(c, "set-gi") {
			continue
		}

		if !strings.Contains(c, "--node-id ") {
			t.Errorf("drbdmeta set-gi call without --node-id (DRBD 9.2+ regression): %q", c)
		}
	}

	// Ordering: both per-peer set-gi calls land between create-md
	// and adjust (drbdmeta must not run on a non-existent or
	// already-attached metadata block).
	createMD := indexOfPrefix(calls, fmt.Sprintf("drbdadm create-md --force --max-peers=%d pvc-race", drbd.LegacyPeerSlots))
	adjust := indexOfPrefix(calls, "drbdadm adjust pvc-race")

	for _, want := range []string{wantN2, wantN3} {
		idx := slices.Index(calls, want)
		if idx < 0 {
			continue // already reported above
		}

		if createMD >= idx || idx >= adjust {
			t.Errorf("ordering: create-md@%d → set-gi@%d → adjust@%d (want strictly ascending) for %q",
				createMD, idx, adjust, want)
		}
	}
}

// TestApplyFirstActivationSeedsEveryMetadataSlotBlanket pins the
// blanket-all-slots GI seed (Bug 342 family / DRBD #40 Mode B root
// cause). seedPerPeerGI must stamp the day0 tuple into EVERY v09
// metadata node-id slot 0..drbd.NodeIDMax — local, every visible
// peer, AND every slot no currently-visible peer occupies — so no
// slot is ever left with a stale per-peer bitmap-UUID that DRBD's
// GI handshake would read as "owe a resync" → the 0-byte SyncTarget
// stall.
//
// The pre-fix shape looped only over dr.GetPeerNames() and
// `continue`d on any peer whose node-id wasn't allocated yet. This
// test exercises exactly that skipped case: peer n3 is in the peer
// list but has NO `peer.n3.node-id` in DrbdOptions (controller
// allocator hasn't stamped it / it's a late-allocated id, Bug 87).
// The old code skipped n3's slot AND every unoccupied slot; the
// blanket loop stamps all of 0..NodeIDMax regardless.
func TestApplyFirstActivationSeedsEveryMetadataSlotBlanket(t *testing.T) {
	dir := t.TempDir()
	fx := storage.NewFakeExec()
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-blanket_00000",
		storage.FakeResponse{Stdout: []byte("")})
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings --separator | -o lv_path,lv_size --units k --nosuffix vg/pvc-blanket_00000",
		storage.FakeResponse{Stdout: []byte("/dev/vg/pvc-blanket_00000|1048576\n")})

	thin := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "tp"}, fx)
	rec := satellite.NewReconciler(satellite.ReconcilerConfig{
		Providers: map[string]storage.Provider{"thin1": thin},
		Adm:       drbd.NewAdm(fx),
		StateDir:  dir,
		NodeName:  "n1",
	})

	// n1 (local id 0); peer n2 has an allocated id (1); peer n3 is
	// VISIBLE in the peer list but has NO node-id allocated yet
	// (no peer.n3.node-id key). The pre-fix loop would `continue`
	// on n3 and never touch its slot — the bug this test guards.
	_, err := rec.Apply(t.Context(), []*intent.DesiredResource{
		{
			Name:            "pvc-blanket",
			NodeName:        "n1",
			SkipInitialSync: skipInitTrue(),
			Peers:           []intent.DesiredPeer{{Name: "n2"}, {Name: "n3"}},
			Volumes: []*intent.DesiredVolume{
				{VolumeNumber: 0, SizeKib: 1024 * 1024, StoragePool: "thin1"},
			},
			DrbdOptions: map[string]string{
				"port": "7000", "node-id": "0", "address": "10.0.0.1", "minor": "1000",
				"peer.n2.port": "7000", "peer.n2.node-id": "1", "peer.n2.address": "10.0.0.2",
				// peer.n3.node-id intentionally ABSENT (late alloc).
				"peer.n3.port": "7000", "peer.n3.address": "10.0.0.3",
			},
		},
	})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}

	calls := fx.CommandLines()
	day0 := satellite.Day0GiForTest("pvc-blanket", 0)

	// Every slot 0..NodeIDMax must have been stamped with the
	// identical day0 tuple (current=day0, bitmap-base EMPTY → "0") —
	// including slot 2 (n3, whose node-id was NOT allocated) and slots
	// 16..31 that no peer occupies.
	for nodeID := 0; nodeID <= drbd.NodeIDMax; nodeID++ {
		want := fmt.Sprintf("drbdmeta --force - v09 /dev/vg/pvc-blanket_00000 internal set-gi --node-id %d %s:0:0:0:0:1",
			nodeID, day0)
		if !slices.Contains(calls, want) {
			t.Errorf("missing blanket set-gi for node-id %d: want %q in calls", nodeID, want)
		}
	}

	// Exactly NodeIDMax+1 set-gi calls for this volume — no more, no
	// fewer (no out-of-range node-id 32+, no skipped slot).
	var setGiCount int
	for _, c := range calls {
		if strings.HasPrefix(c, "drbdmeta") && strings.Contains(c, "set-gi") && strings.Contains(c, "pvc-blanket_00000 ") {
			setGiCount++
		}
	}

	if want := drbd.NodeIDMax + 1; setGiCount != want {
		t.Errorf("set-gi call count = %d, want %d (one per slot 0..NodeIDMax, no out-of-range)", setGiCount, want)
	}

	// No set-gi may target a node-id beyond NodeIDMax (drbdmeta hard-
	// errors `node-id out of range (0...31)` for >=32).
	for _, c := range calls {
		if !strings.HasPrefix(c, "drbdmeta") || !strings.Contains(c, "set-gi") {
			continue
		}

		for nodeID := drbd.NodeIDMax + 1; nodeID <= 40; nodeID++ {
			if strings.Contains(c, fmt.Sprintf("--node-id %d ", nodeID)) {
				t.Errorf("out-of-range set-gi node-id %d (max is %d): %q", nodeID, drbd.NodeIDMax, c)
			}
		}
	}

	// Every blanket set-gi must land between create-md and adjust.
	createMD := indexOfPrefix(calls, fmt.Sprintf("drbdadm create-md --force --max-peers=%d pvc-blanket", drbd.LegacyPeerSlots))
	adjust := indexOfPrefix(calls, "drbdadm adjust pvc-blanket")
	if createMD < 0 || adjust < 0 {
		t.Fatalf("missing create-md@%d / adjust@%d in calls: %v", createMD, adjust, calls)
	}

	for nodeID := 0; nodeID <= drbd.NodeIDMax; nodeID++ {
		want := fmt.Sprintf("drbdmeta --force - v09 /dev/vg/pvc-blanket_00000 internal set-gi --node-id %d %s:0:0:0:0:1",
			nodeID, day0)

		idx := slices.Index(calls, want)
		if idx < 0 {
			continue // already reported above
		}

		if createMD >= idx || idx >= adjust {
			t.Errorf("ordering: create-md@%d \u2192 set-gi@%d (node-id %d) \u2192 adjust@%d (want strictly ascending)",
				createMD, idx, nodeID, adjust)
		}
	}
}

// TestApplyFirstActivationSeedsLocalSlotBug284 pins the Bug 284 fix:
// the first-activation pass MUST stamp the LOCAL node-id's bitmap
// slot with day0 even when GetPeers() is empty at apply time
// (sequential-create race: `linstor r create N1 RD` lands its
// satellite reconcile BEFORE `linstor r create N2 RD` creates the
// second Resource, so N1 sees no diskful peers in its DesiredResource
// at the moment seedInitialGI runs).
//
// Pre-fix shape: seedPerPeerGI looped only over GetPeers(), so with
// zero peers it stamped nothing. `drbdadm create-md` then left the
// local current_uuid at a random value. When N2 later joined,
// dispatcher re-rendered .res, satellite re-applied — but
// firstActivation was already false (`.md-created` marker present),
// so seedInitialGI never re-ran. The handshake then saw N1's random
// current_uuid vs N2's day0 → `uuid_compare()=unrelated-data` →
// `Unrelated data, aborting!` → permanent StandAlone.
//
// Fix: seedPerPeerGI additionally stamps `--node-id <local>` with
// the same day0 tuple BEFORE the peer loop. This test exercises
// the zero-peer first-activation and asserts the local-slot
// drbdmeta set-gi call lands.
func TestApplyFirstActivationSeedsLocalSlotBug284(t *testing.T) {
	dir := t.TempDir()
	fx := storage.NewFakeExec()
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-b284_00000",
		storage.FakeResponse{Stdout: []byte("")})
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings --separator | -o lv_path,lv_size --units k --nosuffix vg/pvc-b284_00000",
		storage.FakeResponse{Stdout: []byte("/dev/vg/pvc-b284_00000|1048576\n")})

	thin := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "tp"}, fx)
	rec := satellite.NewReconciler(satellite.ReconcilerConfig{
		Providers: map[string]storage.Provider{"thin1": thin},
		Adm:       drbd.NewAdm(fx),
		StateDir:  dir,
		NodeName:  "n1",
	})

	// Sequential-create race shape: n1's first reconcile fires
	// while it's the SOLE Resource for this RD (no n2 Resource
	// yet). Peers list is empty; the satellite has no peer to
	// iterate but MUST still stamp its own current_uuid slot
	// with day0 so the later-joining peer's handshake matches.
	_, err := rec.Apply(t.Context(), []*intent.DesiredResource{
		{
			Name:            "pvc-b284",
			NodeName:        "n1",
			SkipInitialSync: skipInitTrue(),
			Peers:           nil, // <-- sequential-create race: no peers yet
			Volumes: []*intent.DesiredVolume{
				{VolumeNumber: 0, SizeKib: 1024 * 1024, StoragePool: "thin1"},
			},
			DrbdOptions: map[string]string{
				"port":    "7000",
				"node-id": "0",
				"address": "10.0.0.1",
				"minor":   "1000",
			},
		},
	})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}

	calls := fx.CommandLines()
	day0 := satellite.Day0GiForTest("pvc-b284", 0)

	// The fix MUST emit `set-gi --node-id 0` (the local node-id)
	// with the day0 tuple: current=day0, bitmap-base EMPTY ("0").
	// Without this call the local current_uuid stays at the random
	// value drbdadm create-md generated → permanent unrelated-data on
	// every future handshake against a later-joining peer.
	wantLocal := fmt.Sprintf("drbdmeta --force - v09 /dev/vg/pvc-b284_00000 internal set-gi --node-id 0 %s:0:0:0:0:1",
		day0)
	if !slices.Contains(calls, wantLocal) {
		t.Errorf("missing local-slot set-gi (Bug 284 fix): want %q in calls: %v", wantLocal, calls)
	}

	// Ordering: the local set-gi MUST land between create-md
	// (which writes the fresh metadata block) and adjust (which
	// reads the metadata into kernel state).
	createMD := indexOfPrefix(calls, fmt.Sprintf("drbdadm create-md --force --max-peers=%d pvc-b284", drbd.LegacyPeerSlots))
	adjust := indexOfPrefix(calls, "drbdadm adjust pvc-b284")
	setGI := slices.Index(calls, wantLocal)

	if createMD < 0 || adjust < 0 || setGI < 0 {
		t.Fatalf("missing one of create-md@%d / set-gi@%d / adjust@%d in calls: %v",
			createMD, setGI, adjust, calls)
	}

	if createMD >= setGI || setGI >= adjust {
		t.Errorf("ordering: create-md@%d → set-gi@%d → adjust@%d (want strictly ascending)",
			createMD, setGI, adjust)
	}
}

// TestApplyDefersAdjustDuringSyncTarget (scenario 5.16, Bug 8 unit
// pin) encodes the satellite-side invariant the e2e test
// `tests/e2e/recovery-synctarget-defer.sh` exercises end-to-end:
//
//	`drbdadm adjust` re-renders the kernel's connection config from
//	the .res file. DRBD-9 treats `adjust` against a peer that is
//	currently SyncSource / SyncTarget as a connection-config touch
//	and disconnects, dropping the in-flight bitmap progress and
//	restarting the resync from 0%. On multi-hundred-GiB volumes
//	this loops forever as new prop / spec changes keep landing.
//
// The fix: on a steady-state Apply (not first activation), the
// reconciler MUST consult kernel state for the resource and skip
// the `drbdadm adjust` call when any peer is mid-resync
// (`replication:SyncTarget` or `replication:SyncSource`). The
// .res file rewrite is still safe — DRBD doesn't re-read it
// without an `adjust`. The deferred adjust runs on the next
// reconcile pass once the peer reaches `replication:Established`.
//
// FIRST ACTIVATION IS EXEMPT: a fresh `drbdadm adjust` is what
// actually brings the resource up — there's no in-flight resync
// to clobber, the kernel slot doesn't even exist yet. This test
// gates on the *steady-state* Apply (second pass with .res +
// md-marker persisting); the first-pass adjust is verified by
// the existing TestApplyInvokesDrbdadmAdjust.
//
// PROBE: the natural mechanism is `drbdsetup status <rd>` —
// drbd-utils already lists replication:<state> per peer there.
// The reconciler shells out, parses the replication tokens, and
// gates the adjust on the absence of {SyncSource, SyncTarget,
// PausedSyncS, PausedSyncT, VerifyS, VerifyT}.
//
// Currently t.Skip()'d: the reconciler does NOT yet probe
// kernel state on Apply (see applyDRBD in pkg/satellite/reconciler.go
// — the `r.cfg.Adm.Adjust(ctx, dr.GetName())` call is
// unconditional). Once the probe + gate land, drop the t.Skip
// and the test pins the invariant for regression catches.
func TestApplyDefersAdjustDuringSyncTarget(t *testing.T) {
	t.Skip("Bug 8 fix not yet implemented in pkg/satellite/reconciler.go applyDRBD — " +
		"the reconciler calls drbdadm adjust unconditionally. Once kernel-state probing " +
		"+ defer gate lands (per scenario 5.16 e2e test), drop the Skip and this test " +
		"pins the SyncTarget defer invariant.")

	dir := t.TempDir()
	fx := storage.NewFakeExec()

	// First-pass storage probe: LV absent, lvcreate will run.
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-synctgt_00000",
		storage.FakeResponse{Stdout: []byte("")})

	thin := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "tp"}, fx)
	rec := satellite.NewReconciler(satellite.ReconcilerConfig{
		Providers: map[string]storage.Provider{"thin1": thin},
		Adm:       drbd.NewAdm(fx),
		StateDir:  dir,
		NodeName:  "n1",
	})

	dr := []*intent.DesiredResource{
		{
			Name:     "pvc-synctgt",
			NodeName: "n1",
			Volumes: []*intent.DesiredVolume{
				{VolumeNumber: 0, SizeKib: 2 * 1024 * 1024, StoragePool: "thin1"},
			},
			Peers:           []intent.DesiredPeer{{Name: "n2"}},
			SkipInitialSync: skipInitTrue(),
			DrbdOptions: map[string]string{
				"port":            "7000",
				"node-id":         "0",
				"address":         "10.0.0.1",
				"minor":           "1000",
				"peer.n2.address": "10.0.0.2",
				"peer.n2.node-id": "1",
				"peer.n2.port":    "7000",
			},
		},
	}

	// First Apply: brings the resource up, adjust MUST fire. This
	// pass also writes the .res + md-marker the second pass keys off
	// of for firstActivation=false.
	_, err := rec.Apply(t.Context(), dr)
	if err != nil {
		t.Fatalf("Apply (first activation): %v", err)
	}

	if !slices.Contains(fx.CommandLines(), "drbdadm adjust pvc-synctgt") {
		t.Fatalf("first-activation Apply must adjust to bring the resource up; got %v",
			fx.CommandLines())
	}

	// Second Apply: steady-state. .res + md-marker persist →
	// firstActivation=false. Stage `drbdsetup status` to show n2 in
	// SyncTarget — the kernel probe the post-fix reconciler will
	// consult. The exact wire format mirrors what drbdsetup emits
	// on a live mid-sync resource.
	fx.Reset()
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-synctgt_00000",
		storage.FakeResponse{Stdout: []byte("pvc-synctgt_00000\n")})
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings --separator | -o lv_path,lv_size --units k --nosuffix vg/pvc-synctgt_00000",
		storage.FakeResponse{Stdout: []byte("/dev/vg/pvc-synctgt_00000|2097152\n")})
	fx.Expect("drbdsetup status pvc-synctgt",
		storage.FakeResponse{Stdout: []byte(`pvc-synctgt role:Primary
  volume:0 disk:UpToDate
  n2 role:Secondary
    volume:0 replication:SyncTarget peer-disk:Inconsistent done:42.50
`)})

	_, err = rec.Apply(t.Context(), dr)
	if err != nil {
		t.Fatalf("Apply (steady-state mid-sync): %v", err)
	}

	if slices.Contains(fx.CommandLines(), "drbdadm adjust pvc-synctgt") {
		t.Errorf("steady-state Apply during SyncTarget MUST defer adjust (Bug 8): got %v",
			fx.CommandLines())
	}
}

// TestApplyDefersAdjustDuringPausedSyncS (scenario 5.25) extends the
// 5.16 SyncTarget defer to the PausedSyncS variant. DRBD-9 emits
// `replication:PausedSyncS` when the SyncSource side has paused the
// resync — typically because of `resync-suspended:dependency`: the
// kernel detected another peer holds the only UpToDate copy of a
// region the SyncTarget needs, and dropped the resync until that
// dependency clears (the operator runs `drbdadm disconnect <r>:<peer>`
// + `drbdadm connect <r>:<peer>` against the Primary to force a
// fresh handshake, exactly as in the drbd-recovery skill).
//
// The reconciler MUST treat PausedSyncS the same as SyncTarget /
// SyncSource: a `drbdadm adjust` mid-pause would re-render
// connection config, the kernel would drop the (still-armed)
// resync state, and the operator's manual recovery recipe would
// race against the reconciler's adjust on every reconcile pass.
//
// PausedSyncT mirror is asserted in a subtest below — same
// invariant, peer-side perspective. VerifyS / VerifyT have the
// same kernel-level "connection-config-touch tears down state"
// failure mode and are exercised inline so a future regression
// that special-cases PausedSync* but drops Verify* surfaces.
//
// Currently t.Skip()'d: same reason as TestApplyDefersAdjustDuringSyncTarget
// — kernel-state probe + defer gate are not yet wired into applyDRBD.
func TestApplyDefersAdjustDuringPausedSyncS(t *testing.T) {
	cases := []struct {
		name        string
		replication string
		peerDisk    string
	}{
		{
			name:        "PausedSyncS (resync-suspended:dependency)",
			replication: "PausedSyncS",
			peerDisk:    "Inconsistent",
		},
		{
			name:        "PausedSyncT (peer-side paused, same invariant)",
			replication: "PausedSyncT",
			peerDisk:    "Inconsistent",
		},
		{
			name:        "VerifyS (online verify in progress)",
			replication: "VerifyS",
			peerDisk:    "UpToDate",
		},
		{
			name:        "VerifyT (peer-side verify)",
			replication: "VerifyT",
			peerDisk:    "UpToDate",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Skip("Bug 8 fix not yet implemented — reconciler calls drbdadm adjust " +
				"unconditionally; PausedSyncS/PausedSyncT/VerifyS/VerifyT defer " +
				"invariant will activate once the kernel-state probe + gate land.")

			dir := t.TempDir()
			fx := storage.NewFakeExec()
			fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-paused_00000",
				storage.FakeResponse{Stdout: []byte("")})

			thin := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "tp"}, fx)
			rec := satellite.NewReconciler(satellite.ReconcilerConfig{
				Providers: map[string]storage.Provider{"thin1": thin},
				Adm:       drbd.NewAdm(fx),
				StateDir:  dir,
				NodeName:  "n1",
			})

			dr := []*intent.DesiredResource{
				{
					Name:     "pvc-paused",
					NodeName: "n1",
					Volumes: []*intent.DesiredVolume{
						{VolumeNumber: 0, SizeKib: 2 * 1024 * 1024, StoragePool: "thin1"},
					},
					Peers:           []intent.DesiredPeer{{Name: "n2"}},
					SkipInitialSync: skipInitTrue(),
					DrbdOptions: map[string]string{
						"port":            "7000",
						"node-id":         "0",
						"address":         "10.0.0.1",
						"minor":           "1000",
						"peer.n2.address": "10.0.0.2",
						"peer.n2.node-id": "1",
						"peer.n2.port":    "7000",
					},
				},
			}

			// First activation: adjust must fire (no in-flight resync
			// to clobber, kernel slot doesn't exist yet).
			_, err := rec.Apply(t.Context(), dr)
			if err != nil {
				t.Fatalf("Apply (first activation): %v", err)
			}

			if !slices.Contains(fx.CommandLines(), "drbdadm adjust pvc-paused") {
				t.Fatalf("first-activation Apply must adjust; got %v", fx.CommandLines())
			}

			// Steady-state with kernel mid-pause: stage drbdsetup status
			// to report the paused/verify replication state. The
			// reconciler's gate must pick this up and skip adjust.
			//
			// IMPORTANT: the .res + md-marker linger from the first
			// pass, so firstActivation=false on the second pass. The
			// defer only applies on the firstActivation=false branch
			// — see the test rationale on TestApplyDefersAdjustDuringSyncTarget.
			fx.Reset()
			fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-paused_00000",
				storage.FakeResponse{Stdout: []byte("pvc-paused_00000\n")})
			fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings --separator | -o lv_path,lv_size --units k --nosuffix vg/pvc-paused_00000",
				storage.FakeResponse{Stdout: []byte("/dev/vg/pvc-paused_00000|2097152\n")})
			fx.Expect("drbdsetup status pvc-paused",
				storage.FakeResponse{Stdout: []byte(fmt.Sprintf(`pvc-paused role:Primary
  volume:0 disk:UpToDate
  n2 role:Secondary
    volume:0 replication:%s peer-disk:%s done:33.00
`, tc.replication, tc.peerDisk))})

			_, err = rec.Apply(t.Context(), dr)
			if err != nil {
				t.Fatalf("Apply (steady-state %s): %v", tc.replication, err)
			}

			if slices.Contains(fx.CommandLines(), "drbdadm adjust pvc-paused") {
				t.Errorf("steady-state Apply during %s MUST defer adjust "+
					"(operator runs disconnect+connect to recover; reconciler must NOT race that): got %v",
					tc.replication, fx.CommandLines())
			}

			// Positive control: .res file MUST still be rewritten —
			// it's the durable record of desired state, the kernel
			// just doesn't re-read it without an `adjust`. Skipping
			// the .res write would lose any prop/peer change the
			// controller pushed while the resync was paused.
			resPath := filepath.Join(dir, "pvc-paused.res")
			if _, statErr := os.Stat(resPath); statErr != nil {
				t.Errorf("steady-state Apply during %s must still rewrite .res "+
					"(adjust is deferred, .res-write is not): %v",
					tc.replication, statErr)
			}
		})
	}
}

// indexOfPrefix returns the index of the first call line that
// begins with the given prefix, or -1.
func indexOfPrefix(lines []string, prefix string) int {
	for i, line := range lines {
		if strings.HasPrefix(line, prefix) {
			return i
		}
	}

	return -1
}

// TestReconcilerDoesNotPropagateDiscardMyData (scenario 5.31) pins the
// safety property that drives operator-misuse defence:
//
//	Setup: 2-replica RD pvc-discard. This satellite (n1) holds the
//	ONLY UpToDate copy; peer n2 is Inconsistent / already-discarded
//	(e.g. the operator just ran `drbdadm connect --discard-my-data`
//	on n2 against the rules, or n2 came back from a failed resync).
//
//	Expectation: when the satellite drives a reconcile pass over a
//	steady DesiredResource (no growth, no flag change, no peer
//	churn) it MUST NOT auto-replicate the discard back onto its
//	own UpToDate replica. Concretely:
//	  - no `drbdadm connect --discard-my-data` on n1
//	  - no `drbdadm disconnect` on the surviving UpToDate peer
//	  - no `drbdadm down` / `drbdadm up` on the surviving replica
//	The reconciler treats the on-the-wire state of the peer as
//	observed-state (not desired-state) and converges by writing
//	the .res file + `drbdadm adjust`; DRBD then negotiates with
//	the peer using the normal handshake, which will refuse a
//	discard-my-data offered against a current-uuid the local node
//	doesn't recognise.
//
// The test drives two Apply passes: first activation (writes .res +
// runs create-md + adjust) and a steady-state second pass with the
// LV already present. The assertions span BOTH passes — proving
// the property holds across the bring-up boundary, since the
// scenario can fire either way in production (operator misuse can
// happen the moment a brand-new replica joins, or long after the
// resource has been live).
func TestReconcilerDoesNotPropagateDiscardMyData(t *testing.T) {
	dir := t.TempDir()
	fx := storage.NewFakeExec()
	// First-pass storage probe: LV absent, lvcreate will run.
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-discard_00000",
		storage.FakeResponse{Stdout: []byte("")})

	thin := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "tp"}, fx)
	rec := satellite.NewReconciler(satellite.ReconcilerConfig{
		Providers: map[string]storage.Provider{"thin1": thin},
		Adm:       drbd.NewAdm(fx),
		StateDir:  dir,
		NodeName:  "n1",
	})

	// 2-replica RD: this satellite (n1) is the UpToDate copy, n2 is
	// the peer the operator just ran `drbdadm connect
	// --discard-my-data` against. The DesiredResource shape the
	// satellite sees from the controller is identical to a healthy
	// 2-replica RD — peer disk-state lives in the observer, NOT in
	// the apply payload, so the reconciler cannot use it to make a
	// "discard" decision. That's exactly the property under test.
	dr := []*intent.DesiredResource{
		{
			Name:     "pvc-discard",
			NodeName: "n1",
			Volumes: []*intent.DesiredVolume{
				{VolumeNumber: 0, SizeKib: 1024 * 1024, StoragePool: "thin1"},
			},
			Peers:           []intent.DesiredPeer{{Name: "n2"}},
			SkipInitialSync: skipInitTrue(),
			DrbdOptions: map[string]string{
				"port":            "7000",
				"node-id":         "0",
				"address":         "10.0.0.1",
				"minor":           "1000",
				"peer.n2.address": "10.0.0.2",
				"peer.n2.node-id": "1",
				"peer.n2.port":    "7000",
			},
		},
	}

	_, err := rec.Apply(t.Context(), dr)
	if err != nil {
		t.Fatalf("Apply (first activation): %v", err)
	}

	first := fx.CommandLines()

	// Steady-state second pass: LV already present, .res + md-marker
	// linger from the first pass → firstActivation=false. This is
	// the path that fires repeatedly while the operator-misuse
	// state persists on n2. Reconciler must remain inert toward
	// connect/disconnect/down/up regardless of how many times it
	// re-runs.
	fx.Reset()
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-discard_00000",
		storage.FakeResponse{Stdout: []byte("pvc-discard_00000\n")})
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings --separator | -o lv_path,lv_size --units k --nosuffix vg/pvc-discard_00000",
		storage.FakeResponse{Stdout: []byte("/dev/vg/pvc-discard_00000|1048576\n")})
	// Steady-state kernel probe (Bug 47 / scenario 5.32): the
	// reconciler now consults `drbdsetup status <rd>` before
	// choosing between `drbdadm adjust` (kernel slot present) and
	// `drbdadm up` (kernel slot absent). Stage the UpToDate kernel
	// view this test asserts — without it the FakeExec returns
	// empty stdout, the probe reads as "not loaded", and the
	// reconciler emits `drbdadm up` instead of the `adjust` the
	// test pins.
	fx.Expect("drbdsetup status pvc-discard", storage.FakeResponse{
		Stdout: []byte("pvc-discard role:Secondary\n  volume:0 disk:UpToDate\n"),
	})

	_, err = rec.Apply(t.Context(), dr)
	if err != nil {
		t.Fatalf("Apply (steady-state): %v", err)
	}

	second := fx.CommandLines()

	// Forbidden commands. Every one of these, if issued by the
	// reconciler on the surviving UpToDate replica, would either
	// propagate the operator's discard (`connect
	// --discard-my-data`), pre-quiesce the connection so DRBD's
	// handshake never gets to refuse the discard (`disconnect`),
	// or drop the kernel state entirely so the next `up` re-reads
	// metadata and re-handshakes from scratch (`down`/`up`) —
	// undoing the protection DRBD's own handshake gives us.
	forbidden := []string{
		"drbdadm connect --discard-my-data",
		"connect --discard-my-data",
		"drbdadm disconnect pvc-discard",
		"drbdadm down pvc-discard",
		"drbdadm up pvc-discard",
	}

	for _, phase := range []struct {
		label string
		lines []string
	}{
		{"first-activation", first},
		{"steady-state", second},
	} {
		for _, bad := range forbidden {
			for _, line := range phase.lines {
				if strings.Contains(line, bad) {
					t.Errorf("%s phase: reconciler issued forbidden %q on surviving UpToDate replica: %s\nall calls: %v",
						phase.label, bad, line, phase.lines)
				}
			}
		}
	}

	// Positive control: the reconciler MUST still run `drbdadm
	// adjust` — that's its sole convergence verb for live state.
	// Without it the test would degenerate to "reconciler did
	// nothing", which would pass the forbidden-command checks
	// trivially.
	if !slices.Contains(first, "drbdadm adjust pvc-discard") {
		t.Errorf("first-activation phase: expected drbdadm adjust to fire; got %v", first)
	}

	if !slices.Contains(second, "drbdadm adjust pvc-discard") {
		t.Errorf("steady-state phase: expected drbdadm adjust to fire; got %v", second)
	}
}

// TestReconcilerRespectsOperatorDisconnect (scenario 5.29) pins the
// safety property that an operator-initiated `drbdadm disconnect`
// from the satellite shell must survive ≥30s of reconciler activity
// without auto-reconnect. The 30s window is the documented manual
// recovery budget — long enough for the operator to inspect peer
// state, run `drbdcheck`, decide whether to `drbdadm connect` or
// `drbdadm primary --force`, etc. — without the reconciler racing
// them by re-establishing the connection.
//
// Design choice: Option B (rely on structural reconciler behaviour),
// NOT Option A (per-resource `Aux/operator-managed=true` gate).
//
// Why B: at the time of writing, the satellite-side `drbd.Adm`
// wrapper exposes Up / Down / Adjust / CreateMD / Primary /
// PrimaryForce / Secondary / Detach / Resize / SetGI / DelPeer —
// notably NO `Connect` verb. The reconciler's sole live-state
// convergence call is `drbdadm adjust`, which re-reads the .res
// file and reconfigures peers, but in DRBD 9 does NOT force a
// connection on a peer the operator has manually disconnected
// (a disconnected peer stays StandAlone / Disconnecting until
// `drbdadm connect` is run). So "operator disconnect survives
// reconciliation" is enforced by absence-of-verb, not by a prop
// gate.
//
// That makes this test a regression pin: if someone later adds an
// `(*Adm).Connect` and wires it into the apply path (e.g. trying
// to be helpful and auto-reconnect StandAlone peers based on
// observer state), this test will fail and force the author to
// either gate the new code on `Aux/operator-managed=false` or
// justify the change against scenario 5.29.
//
// The test drives 5 reconcile passes (the count chosen to model
// roughly one pass per ~6s of the 30s window — reconcile is event-
// driven not interval-driven, but 5 passes covers the worst-case
// burst from peer-state flapping + heartbeat retries inside the
// window) over a steady DesiredResource and asserts the FakeExec
// transcript contains ZERO `drbdadm connect` lines for the whole
// run.
//
// Open issue tracked separately: if/when the scenarios doc settles
// on requiring an explicit `Aux/operator-managed=true` prop (the
// 5.29 doc still calls it an "open design question"), this test
// should grow a sibling that drives the prop-gated branch.
func TestReconcilerRespectsOperatorDisconnect(t *testing.T) {
	dir := t.TempDir()
	fx := storage.NewFakeExec()
	// First-pass storage probe: LV absent, lvcreate will run.
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-opdisc_00000",
		storage.FakeResponse{Stdout: []byte("")})

	thin := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "tp"}, fx)
	rec := satellite.NewReconciler(satellite.ReconcilerConfig{
		Providers: map[string]storage.Provider{"thin1": thin},
		Adm:       drbd.NewAdm(fx),
		StateDir:  dir,
		NodeName:  "n1",
	})

	// 2-replica RD. The observer (out-of-band, not modelled here)
	// reports peer n2 as Disconnecting/StandAlone after the
	// operator ran `drbdadm disconnect pvc-opdisc` on the
	// satellite shell. The DesiredResource shape the controller
	// hands the satellite is unchanged — peer connection-state is
	// observer-only, NOT part of the apply payload. That's the
	// point: the reconciler has no signal that would tempt it to
	// "fix" a manually-disconnected peer, and no verb in its
	// toolbox to do so even if it tried.
	dr := []*intent.DesiredResource{
		{
			Name:     "pvc-opdisc",
			NodeName: "n1",
			Volumes: []*intent.DesiredVolume{
				{VolumeNumber: 0, SizeKib: 1024 * 1024, StoragePool: "thin1"},
			},
			Peers:           []intent.DesiredPeer{{Name: "n2"}},
			SkipInitialSync: skipInitTrue(),
			DrbdOptions: map[string]string{
				"port":            "7100",
				"node-id":         "0",
				"address":         "10.0.0.1",
				"minor":           "1100",
				"peer.n2.address": "10.0.0.2",
				"peer.n2.node-id": "1",
				"peer.n2.port":    "7100",
			},
		},
	}

	// Pass 1: first activation — writes .res, runs create-md +
	// adjust. From pass 2 onward we're in steady state with the
	// LV present, the .res file linger, and create-md already
	// marked done.
	_, err := rec.Apply(t.Context(), dr)
	if err != nil {
		t.Fatalf("Apply pass 1 (first activation): %v", err)
	}

	allLines := []string{}
	allLines = append(allLines, fx.CommandLines()...)

	// Passes 2–5: steady-state reconciles. This is the loop a
	// satellite runs while the operator is still inside their
	// 30s window — DesiredResource hasn't changed, observer
	// keeps reporting peer StandAlone, reconciler keeps firing.
	for pass := 2; pass <= 5; pass++ {
		fx.Reset()
		fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-opdisc_00000",
			storage.FakeResponse{Stdout: []byte("pvc-opdisc_00000\n")})
		fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings --separator | -o lv_path,lv_size --units k --nosuffix vg/pvc-opdisc_00000",
			storage.FakeResponse{Stdout: []byte("/dev/vg/pvc-opdisc_00000|1048576\n")})

		if _, err := rec.Apply(t.Context(), dr); err != nil {
			t.Fatalf("Apply pass %d (steady-state): %v", pass, err)
		}

		allLines = append(allLines, fx.CommandLines()...)
	}

	// Core assertion: ZERO `drbdadm connect` calls anywhere in
	// the 5-pass window. `disconnect` is also forbidden — the
	// reconciler should never preemptively quiesce a connection
	// either, that's purely the operator's call here.
	forbidden := []string{
		"drbdadm connect",
		"drbdadm disconnect",
	}

	for _, bad := range forbidden {
		for _, line := range allLines {
			if strings.Contains(line, bad) {
				t.Errorf("reconciler issued forbidden %q during operator-disconnect window: %s\nall calls: %v",
					bad, line, allLines)
			}
		}
	}

	// Positive control: `drbdadm adjust` must still fire at
	// least once across the 5 passes — without it the test
	// degenerates to "reconciler did nothing", which would pass
	// the forbidden-verb check trivially. Adjust is the verb
	// that proves the reconciler IS running, just not touching
	// the connection state.
	sawAdjust := false

	for _, line := range allLines {
		if strings.Contains(line, "drbdadm adjust pvc-opdisc") {
			sawAdjust = true

			break
		}
	}

	if !sawAdjust {
		t.Errorf("expected at least one drbdadm adjust across 5 passes; got %v", allLines)
	}
}

// TestOperatorDisconnectSurvives30sWindow (scenario 5.W14, cross-listed
// with wave1 5.29) pins the wave2 P1 regression budget on the operator-
// disconnect window. Where the sibling TestReconcilerRespectsOperator
// Disconnect drives 5 passes as a quick-burst guard, this test stretches
// to a 10-pass steady-state loop — long enough to cover the documented
// ≥30s manual-recovery budget at one-pass-per-~3s plus a comfortable
// margin for reconcile back-pressure / observer-driven re-enqueues
// during the window.
//
// What's pinned beyond the 5.29 baseline:
//
//  1. A broader forbidden-verb set. 5.29 forbids `drbdadm connect` /
//     `drbdadm disconnect` outright. 5.W14 extends to the lower-level
//     `drbdsetup connect` / `drbdsetup disconnect` and the bring-up
//     short-circuit `drbdsetup new-peer ... --connect` that a future
//     "be helpful and re-handshake StandAlone peers" patch might reach
//     for. If any of those forms ever lands on the apply path without
//     a corresponding Aux/operator-managed=false gate, this test fails
//     and forces the author to justify the change against 5.W14's
//     scenario doc + the open design question on Aux/operator-managed.
//
//  2. Per-pass liveness positive control. 5.29 asserts adjust fires
//     "at least once" across the whole 5-pass window. 5.W14 asserts
//     `drbdadm adjust` fires on EVERY steady-state pass (2 through 10):
//     a future regression that silently skipped reconcile passes when
//     it observed a StandAlone peer would still pass 5.29's "at least
//     one" gate but fail this one. The reconciler's contract is "keep
//     converging the convergeable layers (.res render, adjust) even
//     when the peer is operator-quiesced" — adjust on a peer in
//     StandAlone is a no-op for the peer's connection state in DRBD 9
//     and is what makes that contract safe.
//
//  3. Doc-pin for the design choice. The 5.W14 scenarios doc still
//     calls Aux/operator-managed=true an "open design question". This
//     test implicitly pins Option B (rely on the absence of any
//     reconnect verb in `drbd.Adm`) by NOT stamping any operator-
//     managed prop on the DesiredResource. If the project later flips
//     to Option A (explicit prop gate), this test's DesiredResource
//     shape becomes the negative-control baseline (no prop → still no
//     reconnect because the gate defaults closed) and a sibling test
//     should drive the prop-set case.
//
// The test does NOT model wall-clock time directly — the reconciler is
// event-driven, not interval-driven, so wall-clock isn't a meaningful
// invariant to assert against in unit scope. The pass count is the
// chosen proxy: 10 passes models the worst-case burst the satellite
// could fire during a 30s window if every event-source (controller
// push, observer state change, heartbeat retry) flapped concurrently.
func TestOperatorDisconnectSurvives30sWindow(t *testing.T) {
	const (
		// passCount models the ≥30s recovery budget. At the worst-case
		// reconcile burst observed in production (~one pass per 3s
		// under observer flap), 10 passes covers the full window with
		// a 3s margin.
		passCount = 10
		// steadyStartPass is the first pass that's in steady-state
		// (LV present, .res lingering, create-md marker dropped).
		// Pass 1 is the first-activation bring-up.
		steadyStartPass = 2
	)

	dir := t.TempDir()
	fx := storage.NewFakeExec()
	// Pass 1: first activation — LV absent, lvcreate fires.
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-opdisc30s_00000",
		storage.FakeResponse{Stdout: []byte("")})

	thin := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "tp"}, fx)
	rec := satellite.NewReconciler(satellite.ReconcilerConfig{
		Providers: map[string]storage.Provider{"thin1": thin},
		Adm:       drbd.NewAdm(fx),
		StateDir:  dir,
		NodeName:  "n1",
	})

	// 2-replica RD. Observer (out-of-band, not modelled) reports peer
	// n2 StandAlone after operator's `drbdadm disconnect pvc-opdisc30s`
	// — but the DesiredResource the controller pushes to the satellite
	// is unchanged, because peer connection-state is observer-only and
	// not part of the apply payload. That's the property under test:
	// the reconciler has no signal that would tempt it to "fix" a
	// manually-disconnected peer.
	dr := []*intent.DesiredResource{
		{
			Name:     "pvc-opdisc30s",
			NodeName: "n1",
			Volumes: []*intent.DesiredVolume{
				{VolumeNumber: 0, SizeKib: 1024 * 1024, StoragePool: "thin1"},
			},
			Peers:           []intent.DesiredPeer{{Name: "n2"}},
			SkipInitialSync: skipInitTrue(),
			DrbdOptions: map[string]string{
				"port":            "7200",
				"node-id":         "0",
				"address":         "10.0.0.1",
				"minor":           "1200",
				"peer.n2.address": "10.0.0.2",
				"peer.n2.node-id": "1",
				"peer.n2.port":    "7200",
			},
		},
	}

	// Pass 1: first activation. create-md + adjust + bring-up land
	// here; the forbidden-verb scan still applies, but the per-pass
	// adjust-liveness check starts from steadyStartPass.
	_, err := rec.Apply(t.Context(), dr)
	if err != nil {
		t.Fatalf("Apply pass 1 (first activation): %v", err)
	}

	type passCommands struct {
		pass  int
		lines []string
	}

	transcript := []passCommands{{pass: 1, lines: append([]string{}, fx.CommandLines()...)}}

	// Passes 2..passCount: steady-state. .res file + md-marker linger
	// from pass 1, LV reports present. This is the loop the satellite
	// actually runs while the operator is inside their 30s window.
	//
	// Per-pass FakeExec staging:
	//
	//   - `lvs` (twice): the storage layer's existence + path/size
	//     probe. Reports the LV present at the requested size, so the
	//     storage path is a no-op and only the DRBD path runs.
	//   - `drbdsetup status <rd>`: the kernel-state probe gating
	//     `drbdadm up` vs `drbdadm adjust` (Bug 47 / scenario 5.32).
	//     Stage a non-empty role/disk line so IsLoaded reads "loaded"
	//     and the reconciler picks adjust. Without this, the probe
	//     fails → reconciler falls back to `drbdadm up`, and the
	//     per-pass adjust-liveness check below would fire spuriously
	//     even though the steady-state path is structurally correct.
	//     The status payload deliberately reports peer n2 in
	//     `connection:StandAlone` to mirror what the kernel would
	//     actually expose mid-operator-disconnect — a future
	//     reconciler that grew StandAlone-aware behaviour would
	//     trip the forbidden-verb scan above.
	for pass := steadyStartPass; pass <= passCount; pass++ {
		fx.Reset()
		fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-opdisc30s_00000",
			storage.FakeResponse{Stdout: []byte("pvc-opdisc30s_00000\n")})
		fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings --separator | -o lv_path,lv_size --units k --nosuffix vg/pvc-opdisc30s_00000",
			storage.FakeResponse{Stdout: []byte("/dev/vg/pvc-opdisc30s_00000|1048576\n")})
		fx.Expect("drbdsetup status pvc-opdisc30s",
			storage.FakeResponse{Stdout: []byte(
				"pvc-opdisc30s role:Secondary\n" +
					"  volume:0 disk:UpToDate\n" +
					"  n2 connection:StandAlone\n")})

		if _, err := rec.Apply(t.Context(), dr); err != nil {
			t.Fatalf("Apply pass %d (steady-state): %v", pass, err)
		}

		transcript = append(transcript, passCommands{pass: pass, lines: append([]string{}, fx.CommandLines()...)})
	}

	// Forbidden-verb scan: zero connect/disconnect commands of any
	// shape across the full 10-pass window. Each substring is a
	// distinct verb form a future regression might reach for — the
	// list is deliberately broader than 5.29's two-entry set.
	forbidden := []string{
		"drbdadm connect",
		"drbdadm disconnect",
		"drbdsetup connect",
		"drbdsetup disconnect",
		// Bring-up short-circuit: `drbdadm up` is allowed (it's how
		// the resource enters the kernel on pass 1), but the explicit
		// `drbdsetup new-peer ... --connect` shape some patches inline
		// to force a handshake is not.
		"new-peer --connect",
		// Equivalent shape with the flag in a different position.
		"--connect new-peer",
	}

	for _, entry := range transcript {
		for _, line := range entry.lines {
			for _, bad := range forbidden {
				if strings.Contains(line, bad) {
					t.Errorf("scenario 5.W14: pass %d issued forbidden %q during operator-disconnect window: %s",
						entry.pass, bad, line)
				}
			}
		}
	}

	// Per-pass liveness check: every steady-state pass MUST fire
	// `drbdadm adjust`. Adjust is the reconciler's sole convergence
	// verb and is a no-op for connection state on a StandAlone peer
	// in DRBD 9 — so it stays safe to fire while keeping the rest of
	// the reconcile loop honest. A regression that silently skipped
	// adjust on observed StandAlone peers would fail here even though
	// 5.29's coarser "at least one adjust across all passes" check
	// would still pass.
	for _, entry := range transcript {
		if entry.pass < steadyStartPass {
			continue
		}

		sawAdjust := false

		for _, line := range entry.lines {
			if strings.Contains(line, "drbdadm adjust pvc-opdisc30s") {
				sawAdjust = true

				break
			}
		}

		if !sawAdjust {
			t.Errorf("scenario 5.W14: pass %d (steady-state) did not fire `drbdadm adjust` — reconciler appears to have skipped this pass; got %v",
				entry.pass, entry.lines)
		}
	}

	// Final guard against the lazy-pass regression: at least one
	// `drbdadm adjust` must appear in the LAST pass specifically.
	// This catches the failure mode where a future change defers
	// adjust on the first few StandAlone observations and never
	// re-runs it — a pattern that could read as "fine, eventually
	// consistent" in code review but in fact silently drops the
	// reconciler's convergence contract for the rest of the window.
	lastPass := transcript[len(transcript)-1]
	if lastPass.pass != passCount {
		t.Fatalf("transcript bookkeeping error: last pass = %d, want %d", lastPass.pass, passCount)
	}

	sawAdjustLast := false

	for _, line := range lastPass.lines {
		if strings.Contains(line, "drbdadm adjust pvc-opdisc30s") {
			sawAdjustLast = true

			break
		}
	}

	if !sawAdjustLast {
		t.Errorf("scenario 5.W14: final pass (%d) did not fire `drbdadm adjust` — reconciler stopped converging mid-window; got %v",
			passCount, lastPass.lines)
	}
}

// TestApplyRendersExternalMetaDiskPath: scenario 6.18 spec — when the
// dispatcher stamps DesiredVolume.MetaPool, the .res file the
// reconciler writes carries the matching `meta-disk <path>;` line
// for the local diskful host. Path shape follows the existing
// LVM/ZFS `/dev/<pool>/<rd>_<vol5digits>_meta` convention so a
// follow-up provisioner can drop the LV in place without further
// renaming.
//
// This test ONLY asserts the .res render path is wired up; the
// matching satellite-side provisioning of the meta volume is
// covered by TestApplyProvisionsBothDataAndMeta below (currently
// t.Skip — see that test's comment).
func TestApplyRendersExternalMetaDiskPath(t *testing.T) {
	dir := t.TempDir()
	fx := storage.NewFakeExec()
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-meta-0_00000",
		storage.FakeResponse{Stdout: []byte("")})

	thin := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "tp"}, fx)
	rec := satellite.NewReconciler(satellite.ReconcilerConfig{
		Providers: map[string]storage.Provider{"thin1": thin},
		Adm:       drbd.NewAdm(fx),
		StateDir:  dir,
		NodeName:  "n1",
	})

	_, err := rec.Apply(t.Context(), []*intent.DesiredResource{
		{
			Name:     "pvc-meta-0",
			NodeName: "n1",
			Volumes: []*intent.DesiredVolume{
				{
					VolumeNumber: 0,
					SizeKib:      1024 * 1024,
					StoragePool:  "thin1",
					// External-metadata routing — the dispatcher
					// would stamp this from a Resource/RD prop
					// `StorPoolNameDrbdMeta=ssd-meta`.
					MetaPool: "ssd-meta",
				},
			},
			Peers:           []intent.DesiredPeer{{Name: "n2"}},
			SkipInitialSync: skipInitTrue(),
			DrbdOptions: map[string]string{
				"port":            "7000",
				"node-id":         "0",
				"address":         "10.0.0.1",
				"minor":           "1000",
				"peer.n2.address": "10.0.0.2",
				"peer.n2.node-id": "1",
				"peer.n2.port":    "7000",
			},
		},
	})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}

	body, err := os.ReadFile(filepath.Join(dir, "pvc-meta-0.res"))
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}

	got := string(body)

	// Local diskful host gets the external path verbatim. The path
	// shape (`/dev/<metaPool>/<rd>_<vol5digits>_meta`) is the same
	// /dev/<pool>/<lv> shape the LVM/ZFS providers use for the data
	// volume — keeps the satellite reconciler from having to thread
	// a second devices map.
	wantMeta := "meta-disk /dev/ssd-meta/pvc-meta-0_00000_meta;"
	if !strings.Contains(got, wantMeta) {
		t.Errorf("missing %q in:\n%s", wantMeta, got)
	}

	// Peer host keeps `internal` — drbd never reads peer-side
	// meta-disk and pinning a path here would couple every peer's
	// .res to this satellite's local layout.
	if !strings.Contains(got, "on n2 {") {
		t.Fatalf("missing peer block in:\n%s", got)
	}

	// Expect exactly one `meta-disk internal;` (the peer's) and
	// one external `meta-disk /dev/...;` (the local).
	internal := strings.Count(got, "meta-disk internal;")
	if internal != 1 {
		t.Errorf("want exactly 1 'meta-disk internal;' (peer only); got %d in:\n%s", internal, got)
	}
}

// TestApplyRoutesMetaToSeparatePoolScenario5W05 pins scenario 5.W05
// (wave2-05 external metadata pool, cross-listed with wave1 6.18): the
// `StorPoolNameDrbdMeta=<otherpool>` Resource-level prop must make the
// satellite emit the meta-disk on a pool DIFFERENT from the data pool.
// This is the load-bearing invariant of W05 — without it, the prop
// would still resolve to "internal" or to the same pool as data,
// negating the I/O-isolation purpose UG9 §"Using external DRBD
// metadata" calls out (small random meta-disk writes shouldn't share
// the data pool's spindle/SSD wear pattern).
//
// The dispatcher already resolves the prop into DesiredVolume.MetaPool
// (see TestExternalMetadataRouting in pkg/dispatcher); this test pins
// the satellite-side rendering: given a DesiredResource where
// StoragePool=<data> and MetaPool=<meta>, the .res file MUST carry
//
//   - `disk /dev/<data-pool>/<rd>_<vol5digits>;` and
//   - `meta-disk /dev/<meta-pool>/<rd>_<vol5digits>_meta;`
//
// against the local diskful host, with `<data-pool> != <meta-pool>`.
// Peer hosts keep `meta-disk internal;` (DRBD never reads peer-side
// metadata; pinning a path here would couple every peer .res to this
// satellite's local layout).
func TestApplyRoutesMetaToSeparatePoolScenario5W05(t *testing.T) {
	dir := t.TempDir()
	fx := storage.NewFakeExec()
	// Only the data pool is queried for existing LVs; the meta carve
	// is the open follow-up (see TestApplyProvisionsBothDataAndMeta).
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name data-vg/pvc-5w05-0_00000",
		storage.FakeResponse{Stdout: []byte("")})

	data := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "data-vg", ThinPool: "data-tp"}, fx)
	rec := satellite.NewReconciler(satellite.ReconcilerConfig{
		Providers: map[string]storage.Provider{"data-thin": data},
		Adm:       drbd.NewAdm(fx),
		StateDir:  dir,
		NodeName:  "n1",
	})

	const (
		dataPool = "data-thin"
		metaPool = "nvme-meta"
	)

	if dataPool == metaPool {
		t.Fatalf("test setup: data and meta pools must differ to exercise 5.W05")
	}

	_, err := rec.Apply(t.Context(), []*intent.DesiredResource{
		{
			Name:     "pvc-5w05-0",
			NodeName: "n1",
			Volumes: []*intent.DesiredVolume{
				{
					VolumeNumber: 0,
					SizeKib:      1024 * 1024,
					// The dispatcher would have routed these via the
					// `StorPoolName=data-thin` data-pool selection +
					// `StorPoolNameDrbdMeta=nvme-meta` Resource-level
					// prop (most-specific scope wins — see
					// dispatcher.resolveMetaPool, exercised by
					// TestExternalMetadataRouting `resource-overrides-rd`).
					StoragePool: dataPool,
					MetaPool:    metaPool,
				},
			},
			Peers:           []intent.DesiredPeer{{Name: "n2"}},
			SkipInitialSync: skipInitTrue(),
			DrbdOptions: map[string]string{
				"port":            "7000",
				"node-id":         "0",
				"address":         "10.0.0.1",
				"minor":           "1000",
				"peer.n2.address": "10.0.0.2",
				"peer.n2.node-id": "1",
				"peer.n2.port":    "7000",
			},
		},
	})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}

	body, err := os.ReadFile(filepath.Join(dir, "pvc-5w05-0.res"))
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}

	got := string(body)

	// Local diskful host: data path on the data pool, meta path on
	// the meta pool. Two different `/dev/<pool>/...` prefixes — the
	// W05 invariant.
	wantData := "disk /dev/data-thin/pvc-5w05-0_00000;"
	if !strings.Contains(got, wantData) {
		t.Errorf("missing data line %q in:\n%s", wantData, got)
	}

	wantMeta := "meta-disk /dev/nvme-meta/pvc-5w05-0_00000_meta;"
	if !strings.Contains(got, wantMeta) {
		t.Errorf("missing meta line %q in:\n%s", wantMeta, got)
	}

	// Anti-regression: the meta line MUST NOT collide with the data
	// pool path. A prior dispatcher bug (effectiveProps strip-through)
	// could quietly fall back to data-pool routing; this check pins
	// the separation.
	collision := "meta-disk /dev/data-thin/"
	if strings.Contains(got, collision) {
		t.Errorf("meta-disk landed on data pool (%q); W05 isolation broken:\n%s",
			collision, got)
	}

	// Peer host n2 keeps `meta-disk internal;` — DRBD never reads
	// peer-side meta-disk, and pinning a path here would couple every
	// peer .res to this satellite's local pool naming.
	if !strings.Contains(got, "on n2 {") {
		t.Fatalf("missing peer block in:\n%s", got)
	}

	internal := strings.Count(got, "meta-disk internal;")
	if internal != 1 {
		t.Errorf("want exactly 1 'meta-disk internal;' (peer only); got %d in:\n%s",
			internal, got)
	}

	// Exactly one external meta-disk line — the local diskful host's.
	// More would indicate the renderer mistakenly stamped the path on
	// peers; fewer would mean the dispatcher's MetaPool stamp got
	// dropped on the floor.
	external := strings.Count(got, "meta-disk /dev/nvme-meta/")
	if external != 1 {
		t.Errorf("want exactly 1 external 'meta-disk /dev/nvme-meta/' line; got %d in:\n%s",
			external, got)
	}
}

// TestApplyProvisionsBothDataAndMeta: scenario 6.18 satellite-side
// follow-up. When DesiredVolume.MetaPool is set the reconciler must
// carve TWO backing volumes — `<rd>_<vol5digits>` on the data pool
// and `<rd>_<vol5digits>_meta` on the meta pool — before drbdadm
// create-md runs against the assembled .res.
//
// Currently t.Skip'd: the data + meta carve requires either:
//
//  1. a new Provider method (CreateMetaVolume) so the satellite can
//     issue the sibling create with a `_meta` LV-name suffix without
//     bending storage.Volume's naming contract; or
//  2. a Volume.NameSuffix-style field that all providers honour.
//
// Both are non-trivial: each provider (LVM thin, LVM thick, ZFS,
// FILE_THIN) carries its own volumeLVName / volumeFSPath helper, so
// the meta-suffix has to thread through every backend. Tracked
// against the same 6.18 backlog entry as `MetaPool` itself.
func TestApplyProvisionsBothDataAndMeta(t *testing.T) {
	t.Skip("6.18 satellite-side wiring follow-up — see test godoc for the open Provider-API design point")
}

// TestReconcilerPassesSkipDiskFlag (scenario 5.11) pins the
// SkipDisk gate: when the observer (or an operator) stamps
// `DrbdOptions/SkipDisk=True` onto Resource.Spec.Props, the
// reconciler MUST invoke `drbdadm adjust --skip-disk <rsc>` rather
// than the bare `drbdadm adjust <rsc>`. Without the flag, drbdadm
// would re-attempt disk attachment on a Failed/Diskless replica
// and bail; with it, only network/peer state reconciles (UG9
// §4428-4460 + upstream's DrbdAdm.adjust skipDisk branch at
// satellite/.../DrbdAdm.java:124).
//
// Two shapes exercised to match the prop's lifecycle:
//
//  1. Prop on the wire-side `Props` map. Mirrors the observer's
//     SSA write onto Resource.Spec.Props verbatim — when the
//     dispatcher hasn't yet split DrbdOptions/... keys out of the
//     props bag, the reconciler must still see the gate.
//  2. Prop folded into DrbdOptions by the dispatcher. The
//     production path runs every `DrbdOptions/...` key through
//     `mergeEffectiveProps` which moves it from Props → DrbdOptions
//     before Apply sees the DesiredResource; the gate must survive
//     that hop.
//
// Negative-control case: no prop, plain `drbdadm adjust` lands —
// guards against the regression where someone always appends the
// flag regardless of state.
//
// Case-insensitive matches "True"/"true"/"TRUE" because upstream
// reads VAL_TRUE via `equalsIgnoreCase` (DrbdRscData:584) so an
// operator who sets the prop via `r sp` with lower-case `true`
// gets the same effect.
func TestReconcilerPassesSkipDiskFlag(t *testing.T) {
	cases := []struct {
		name        string
		props       map[string]string
		drbdOpts    map[string]string
		wantCommand string
	}{
		{
			name:        "no SkipDisk prop -> bare adjust",
			wantCommand: "drbdadm adjust pvc-skipdisk",
		},
		{
			name:        "SkipDisk in Props -> adjust --skip-disk",
			props:       map[string]string{"DrbdOptions/SkipDisk": "True"},
			wantCommand: "drbdadm adjust --skip-disk pvc-skipdisk",
		},
		{
			name:        "SkipDisk in DrbdOptions (dispatcher landing) -> adjust --skip-disk",
			drbdOpts:    map[string]string{"DrbdOptions/SkipDisk": "True"},
			wantCommand: "drbdadm adjust --skip-disk pvc-skipdisk",
		},
		{
			name:        "SkipDisk lowercase 'true' -> adjust --skip-disk (case-insensitive)",
			props:       map[string]string{"DrbdOptions/SkipDisk": "true"},
			wantCommand: "drbdadm adjust --skip-disk pvc-skipdisk",
		},
		{
			name:        "SkipDisk empty value -> bare adjust (operator unset path)",
			props:       map[string]string{"DrbdOptions/SkipDisk": ""},
			wantCommand: "drbdadm adjust pvc-skipdisk",
		},
		{
			name:        "SkipDisk 'False' -> bare adjust",
			props:       map[string]string{"DrbdOptions/SkipDisk": "False"},
			wantCommand: "drbdadm adjust pvc-skipdisk",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			fx := storage.NewFakeExec()
			fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-skipdisk_00000",
				storage.FakeResponse{Stdout: []byte("")})

			thin := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "tp"}, fx)
			rec := satellite.NewReconciler(satellite.ReconcilerConfig{
				Providers: map[string]storage.Provider{"thin1": thin},
				Adm:       drbd.NewAdm(fx),
				StateDir:  dir,
				NodeName:  "n1",
			})

			drbdOpts := map[string]string{
				"port":    "7000",
				"node-id": "0",
				"address": "10.0.0.1",
				"minor":   "1000",
			}

			for k, v := range tc.drbdOpts {
				drbdOpts[k] = v
			}

			_, err := rec.Apply(t.Context(), []*intent.DesiredResource{
				{
					Name:            "pvc-skipdisk",
					NodeName:        "n1",
					Props:           tc.props,
					SkipInitialSync: skipInitTrue(),
					Volumes: []*intent.DesiredVolume{
						{VolumeNumber: 0, SizeKib: 1024 * 1024, StoragePool: "thin1"},
					},
					DrbdOptions: drbdOpts,
				},
			})
			if err != nil {
				t.Fatalf("Apply: %v", err)
			}

			cmds := fx.CommandLines()

			if !slices.Contains(cmds, tc.wantCommand) {
				t.Errorf("expected command %q; got %v", tc.wantCommand, cmds)
			}

			// Cross-guard: when --skip-disk is expected, the bare
			// `drbdadm adjust pvc-skipdisk` MUST NOT also appear —
			// otherwise we'd be re-attempting disk attachment alongside
			// the skip-disk pass, which defeats the whole point of the
			// gate. (And the reverse: bare adjust must not coexist with
			// the flagged form.)
			forbidden := "drbdadm adjust pvc-skipdisk"
			if tc.wantCommand == "drbdadm adjust --skip-disk pvc-skipdisk" {
				for _, line := range cmds {
					if line == forbidden {
						t.Errorf("got both bare adjust and --skip-disk: %v", cmds)
					}
				}
			} else {
				skipDiskCmd := "drbdadm adjust --skip-disk pvc-skipdisk"
				for _, line := range cmds {
					if line == skipDiskCmd {
						t.Errorf("unexpected --skip-disk without prop set: %v", cmds)
					}
				}
			}
		})
	}
}

// TestReconcilerCoercesAdjustToSkipDiskOnKernelDiskless pins the
// Bug 280 (P1) race-close. The prop-only gate
// (TestReconcilerPassesSkipDiskFlag above) covers the steady-state
// case where the operator's `linstor r sp <n> <r> DrbdOptions/SkipDisk
// True` (or the observer's auto-stamp on a Failed-event) has
// already landed on Spec.Props before the next reconcile loads it.
// The race opens when a reconcile is ALREADY IN FLIGHT when the
// operator runs `drbdadm detach --force` against the satellite shell:
//
//   - Kernel transitions UpToDate → Diskless (sub-second).
//   - The observer fires the UpToDate→Diskless gate and writes
//     Spec.Props[DrbdOptions/SkipDisk]=True onto the apiserver.
//   - The in-flight reconcile loaded its DesiredResource from the
//     watch cache BEFORE that prop write hit, so its `dr.Props` view
//     has SkipDisk absent. Prop-only gate dispatches plain
//     `drbdadm adjust` → kernel re-attaches the lower disk → the
//     operator's poll never observes Diskless.
//
// Fix: runAdjust additionally probes kernel state via
// `Adm.HasDisklessVolume`. A Diskless local volume in the kernel
// (independent of the prop's cache visibility) coerces the
// dispatch onto `adjust --skip-disk`. The kernel is the authority
// on the disk's current state — the prop is just a hint that will
// catch up via the apiserver.
//
// This test wires the FakeExec so `drbdsetup status --verbose
// pvc-bug280` returns a Diskless local volume but the DesiredResource
// has NO SkipDisk prop (mirroring the in-flight reconcile's stale
// cache view). The reconciler MUST still dispatch `drbdadm adjust
// --skip-disk pvc-bug280`.
func TestReconcilerCoercesAdjustToSkipDiskOnKernelDiskless(t *testing.T) {
	dir := t.TempDir()
	fx := storage.NewFakeExec()
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-bug280_00000",
		storage.FakeResponse{Stdout: []byte("")})

	// Kernel reports the local volume as Diskless — the post-detach
	// shape that opens the race window.
	fx.Expect("drbdsetup status --verbose pvc-bug280", storage.FakeResponse{
		Stdout: []byte(`pvc-bug280 node-id:0 role:Primary
  volume:0 minor:1000 disk:Diskless backing_dev:none quorum:yes
      worker-2 node-id:1 connection:Connected role:Secondary
    volume:0 replication:Established peer-disk:UpToDate
`),
	})

	thin := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "tp"}, fx)
	rec := satellite.NewReconciler(satellite.ReconcilerConfig{
		Providers: map[string]storage.Provider{"thin1": thin},
		Adm:       drbd.NewAdm(fx),
		StateDir:  dir,
		NodeName:  "n1",
	})

	_, err := rec.Apply(t.Context(), []*intent.DesiredResource{
		{
			Name:     "pvc-bug280",
			NodeName: "n1",
			// Deliberately NO SkipDisk in Props or DrbdOptions —
			// this is the in-flight reconcile's stale view.
			Props: map[string]string{},
			Volumes: []*intent.DesiredVolume{
				{VolumeNumber: 0, SizeKib: 1024 * 1024, StoragePool: "thin1"},
			},
			SkipInitialSync: skipInitTrue(),
			DrbdOptions: map[string]string{
				"port":    "7000",
				"node-id": "0",
				"address": "10.0.0.1",
				"minor":   "1000",
			},
		},
	})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}

	cmds := fx.CommandLines()

	skipDiskCmd := "drbdadm adjust --skip-disk pvc-bug280"
	bareCmd := "drbdadm adjust pvc-bug280"

	hasSkip := slices.Contains(cmds, skipDiskCmd)
	hasBare := slices.Contains(cmds, bareCmd)

	if !hasSkip {
		t.Errorf("kernel-Diskless without prop: expected %q in commands; got %v", skipDiskCmd, cmds)
	}

	if hasBare {
		t.Errorf("kernel-Diskless without prop: bare %q must not run (would re-attach the operator-detached disk); got %v",
			bareCmd, cmds)
	}
}

// TestApplyDropsPeerWhenRemovedFromDesired pins Bug 67. Reproducer on
// dev-kvaps: a 3-replica RD where worker-2 was diskful and worker-3 a
// TieBreaker. After `linstor r d worker-2 test`, ensureTiebreaker
// correctly retired worker-3, but the surviving worker-1 replica kept
// rendering the old .res — including stale `on worker-2 {}` /
// `on worker-3 {}` blocks — so `linstor r l` showed
// `Conns=Connecting(worker-2, worker-3)` to ghosts indefinitely.
//
// Contract this test pins on the satellite side:
//   - A subsequent Apply call with a SHRUNK Peers slice MUST re-render
//     .res without the dropped peer's `on <peer> {}` block.
//   - The dropped peer's connection-level `connection { host A; host B; }`
//     entry MUST also disappear (otherwise drbdadm parses the file but
//     leaves the peer-slot reservation in place).
//   - `drbdadm adjust` MUST run on the second Apply pass so the kernel
//     calls drbdsetup del-peer and frees the slot — adjust on its own
//     diffs the loaded resource against the .res and emits del-peer
//     when a host block is gone.
//
// The fake-exec assertions cover both halves: the file content (no
// dropped-peer string) AND the command line (adjust invoked at least
// once after the second Apply, post-shrink).
//
// If this test FAILS, the .res file still contains the dropped peer
// or drbdadm adjust isn't being called on a Peers-only delta — which
// is exactly the Bug 67 symptom and the operator's `Connecting(...)`
// ghost on the live cluster.
func TestApplyDropsPeerWhenRemovedFromDesired(t *testing.T) {
	dir := t.TempDir()
	fx := storage.NewFakeExec()
	// LVM probe + size readback are issued on every Apply; allow both
	// passes by registering the absent-volume response (empty stdout)
	// and the size-table response — FakeExec returns them per call.
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-67_00000",
		storage.FakeResponse{Stdout: []byte("")})

	thin := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "tp"}, fx)
	rec := satellite.NewReconciler(satellite.ReconcilerConfig{
		Providers: map[string]storage.Provider{"thin1": thin},
		Adm:       drbd.NewAdm(fx),
		StateDir:  dir,
		NodeName:  "n1",
	})

	// Pass 1: full 3-peer topology (this node + n2 + n3). The .res
	// reflects all three `on <node> {}` blocks; this is the
	// pre-`linstor r d` state.
	_, err := rec.Apply(t.Context(), []*intent.DesiredResource{
		{
			Name:     "pvc-67",
			NodeName: "n1",
			Volumes: []*intent.DesiredVolume{
				{VolumeNumber: 0, SizeKib: 1024 * 1024, StoragePool: "thin1"},
			},
			Peers:           []intent.DesiredPeer{{Name: "n2"}, {Name: "n3"}},
			SkipInitialSync: skipInitTrue(),
			DrbdOptions: map[string]string{
				"port":            "7000",
				"node-id":         "0",
				"address":         "10.0.0.1",
				"minor":           "1000",
				"peer.n2.address": "10.0.0.2",
				"peer.n2.node-id": "1",
				"peer.n2.port":    "7000",
				"peer.n3.address": "10.0.0.3",
				"peer.n3.node-id": "2",
				"peer.n3.port":    "7000",
			},
		},
	})
	if err != nil {
		t.Fatalf("Apply pass 1: %v", err)
	}

	resPath := filepath.Join(dir, "pvc-67.res")

	pass1Body, err := os.ReadFile(resPath)
	if err != nil {
		t.Fatalf("ReadFile pass 1: %v", err)
	}

	// Sanity-check the pre-state: both peer blocks present.
	if !strings.Contains(string(pass1Body), "on n2 {") {
		t.Fatalf("pass 1 .res missing `on n2 {`; got:\n%s", pass1Body)
	}

	if !strings.Contains(string(pass1Body), "on n3 {") {
		t.Fatalf("pass 1 .res missing `on n3 {`; got:\n%s", pass1Body)
	}

	// Record the adjust call count from pass 1 so the pass 2 assertion
	// can prove a NEW adjust fired, not just the leftover from pass 1.
	pass1Cmds := append([]string{}, fx.CommandLines()...)

	// Pass 2: simulate `linstor r d n2 pvc-67` + tiebreaker retirement
	// — the dispatcher now pushes the same DesiredResource but with
	// Peers=[] (single-replica topology). Satellite MUST re-render
	// .res to drop both `on n2 {}` and `on n3 {}` blocks, and MUST
	// invoke `drbdadm adjust pvc-67` so the kernel runs del-peer for
	// the retired node-ids.
	_, err = rec.Apply(t.Context(), []*intent.DesiredResource{
		{
			Name:     "pvc-67",
			NodeName: "n1",
			Volumes: []*intent.DesiredVolume{
				{VolumeNumber: 0, SizeKib: 1024 * 1024, StoragePool: "thin1"},
			},
			Peers:           nil, // ← peer list collapsed to "this node only"
			SkipInitialSync: skipInitTrue(),
			DrbdOptions: map[string]string{
				"port":    "7000",
				"node-id": "0",
				"address": "10.0.0.1",
				"minor":   "1000",
			},
		},
	})
	if err != nil {
		t.Fatalf("Apply pass 2: %v", err)
	}

	pass2Body, err := os.ReadFile(resPath)
	if err != nil {
		t.Fatalf("ReadFile pass 2: %v", err)
	}

	got := string(pass2Body)

	// Hard asserts on .res content. The dropped peers must NOT appear
	// in any form — block header, connection wire, or stale address.
	for _, banned := range []string{
		"on n2 {",
		"on n3 {",
		"10.0.0.2",
		"10.0.0.3",
	} {
		if strings.Contains(got, banned) {
			t.Errorf("pass 2 .res still contains dropped-peer marker %q (Bug 67); got:\n%s", banned, got)
		}
	}

	// Either `drbdadm adjust pvc-67` (which internally calls
	// `drbdsetup del-peer` when a host block is gone) OR explicit
	// per-peer `drbdadm disconnect <peer>:pvc-67` + `drbdadm del-peer
	// <peer>:pvc-67` invocations are valid responses on the second
	// Apply pass. The satellite currently picks the targeted-del-peer
	// path (preferred — narrower scope than adjust); pin that any
	// teardown verb fires for every dropped peer.
	pass2Cmds := fx.CommandLines()

	for _, peer := range []string{"n2", "n3"} {
		want := []string{
			"drbdadm adjust pvc-67",
			"drbdadm del-peer " + peer + ":pvc-67",
			"drbdadm disconnect " + peer + ":pvc-67",
		}

		sawTeardown := false

		for i := len(pass1Cmds); i < len(pass2Cmds); i++ {
			if slices.Contains(want, pass2Cmds[i]) {
				sawTeardown = true

				break
			}
		}

		if !sawTeardown {
			t.Errorf("Bug 67: peer %q dropped from Desired but pass 2 emitted no teardown verb (adjust / disconnect / del-peer); cmds=%v",
				peer, pass2Cmds[len(pass1Cmds):])
		}
	}
}

// TestTemporarySecondaryFailureAutoRecovers (scenario 5.W15 / wave2-05,
// cross-listed with wave1 5.8 and 5.15) pins the auto-recovery
// invariant for a transient secondary-node failure:
//
//	Surviving Primary (this satellite, n1) records changes to the
//	dirty-bitmap while the Secondary peer (n2) is gone. When n2
//	powers back on its satellite re-renders the same .res, the
//	kernel re-handshakes from the bitmap, and DRBD walks the peer
//	through Outdated → Inconsistent → SyncTarget → UpToDate
//	without any operator action.
//
// The reconciler's job during this lifecycle is to STAY OUT OF THE
// WAY. Concretely, across the four observed peer states it MUST NOT:
//
//   - Issue `drbdadm disconnect` / `drbdadm connect` on n1 (would
//     pre-empt DRBD's own re-handshake and drop the bitmap-based
//     delta sync in favour of a full resync, or worse race the
//     handshake into split-brain).
//   - Issue `drbdadm down` / `drbdadm up` on n1 (re-reads metadata
//     and forces a fresh handshake from zero — defeats bitmap delta).
//   - Issue `drbdadm primary --force` on n1 (already Primary; would
//     bump current-uuid and trigger a full resync to the recovering
//     peer instead of bitmap delta).
//   - Re-run `drbdadm create-md` on n1 (wipes metadata — would
//     orphan the local replica from the cluster's GI history).
//   - Issue `drbdadm adjust` during the SyncTarget phase on n2
//     (Bug 8 / scenario 5.16: adjust mid-resync re-renders the
//     kernel's connection config, kernel drops in-flight bitmap
//     progress, resync restarts at 0% — the bitmap delta this whole
//     scenario relies on dies). The reconciler's kernel-state probe
//     must catch SyncTarget and defer adjust to the next pass.
//
// Cross-listed with the 5.W14 (`TestReconcilerRespectsOperatorDisconnect`)
// and 5.31 (`TestReconcilerDoesNotPropagateDiscardMyData`) patterns:
// same "reconciler must not fight DRBD's own recovery" property, just
// over a different failure shape (transient peer disappearance vs
// operator disconnect vs operator misuse).
//
// Lifecycle drive: four reconcile passes, one per documented peer
// state. .res + md-marker linger from pass 1, so passes 2–4 hit the
// firstActivation=false branch (which is where the kernel-state probe
// + adjust gate live).
//
// NOTE on the SyncTarget pass: the adjust-defer behaviour is itself
// tracked by TestApplyDefersAdjustDuringSyncTarget (currently
// t.Skip'd until Bug 8 is implemented). This test exercises the
// SyncTarget step ONLY to confirm the broader "no disruptive verbs"
// invariant — it does NOT pin the adjust-defer (that's 5.16's job).
// Once 5.16 lands, the SyncTarget pass here will exercise the gate
// end-to-end as a natural side effect.
func TestTemporarySecondaryFailureAutoRecovers(t *testing.T) {
	dir := t.TempDir()
	fx := storage.NewFakeExec()
	// Pass 1: first activation — LV absent, lvcreate fires. Establishes
	// the steady-state files (.res + md-marker) so subsequent passes
	// hit firstActivation=false.
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-tempsec_00000",
		storage.FakeResponse{Stdout: []byte("")})

	thin := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "tp"}, fx)
	rec := satellite.NewReconciler(satellite.ReconcilerConfig{
		Providers: map[string]storage.Provider{"thin1": thin},
		Adm:       drbd.NewAdm(fx),
		StateDir:  dir,
		NodeName:  "n1",
	})

	// 2-replica RD. The observer (out-of-band, not modelled here)
	// reports peer n2's disk transitioning through Outdated →
	// Inconsistent → SyncTarget → UpToDate. The DesiredResource shape
	// the controller pushes the satellite NEVER changes through this
	// lifecycle — that's the property under test: peer recovery is
	// observable-state, not desired-state, so a steady Apply payload
	// must produce a steady-and-inert reconciler.
	dr := []*intent.DesiredResource{
		{
			Name:     "pvc-tempsec",
			NodeName: "n1",
			Volumes: []*intent.DesiredVolume{
				{VolumeNumber: 0, SizeKib: 1024 * 1024, StoragePool: "thin1"},
			},
			Peers:           []intent.DesiredPeer{{Name: "n2"}},
			SkipInitialSync: skipInitTrue(),
			DrbdOptions: map[string]string{
				"port":            "7000",
				"node-id":         "0",
				"address":         "10.0.0.1",
				"minor":           "1000",
				"peer.n2.address": "10.0.0.2",
				"peer.n2.node-id": "1",
				"peer.n2.port":    "7000",
			},
		},
	}

	// Pass 1: first activation, bring-up. adjust MUST fire here —
	// that's how the resource enters the kernel in the first place,
	// and is the verb every other 5.W15-style test pins as the
	// positive control. create-md also fires on pass 1 (one-shot
	// metadata write) — this is fine and expected; the forbidden-verb
	// assertion below only spans the steady-state passes (2 through
	// 5) where the recovery lifecycle actually plays out.
	_, err := rec.Apply(t.Context(), dr)
	if err != nil {
		t.Fatalf("Apply pass 1 (first activation): %v", err)
	}

	pass1Cmds := append([]string{}, fx.CommandLines()...)

	if !slices.Contains(pass1Cmds, "drbdadm adjust pvc-tempsec") {
		t.Fatalf("first-activation Apply must adjust to bring the resource up; got %v",
			pass1Cmds)
	}

	// Steady-state passes: walk through the four peer states DRBD
	// emits during a temporary-secondary recovery. Each pass restages
	// the storage probes (LV present, size readback) and the kernel
	// status probe with the matching wire-format snippet. The
	// reconciler's firstActivation=false branch consults
	// `drbdsetup status <rd>` via IsLoaded — staging a real status
	// block keeps it on the adjust path (kernel slot present), which
	// is the path 5.W15 lives on. An empty / missing status response
	// would push the reconciler onto the `drbdadm up` fallback (Bug
	// 47 / scenario 5.32) and bypass this test's invariant.
	cases := []struct {
		name     string
		status   string
		expectN1 string // n1's local disk
	}{
		{
			name: "n2 powered off (Outdated, Connecting)",
			// n2 is gone. Surviving Primary records changes to the
			// dirty bitmap and stays Primary/UpToDate; the connection
			// flaps through Connecting (or StandAlone, depending on
			// DRBD timing — Connecting is the canonical "peer
			// disappeared but I'm waiting for it to come back" shape).
			status: `pvc-tempsec role:Primary
  volume:0 disk:UpToDate
  n2 connection:Connecting role:Unknown
    volume:0 peer-disk:Outdated
`,
			expectN1: "UpToDate",
		},
		{
			name: "n2 back, pre-handshake (Inconsistent)",
			// n2's satellite booted, kernel module loaded, .res
			// re-rendered, drbdadm up ran on n2. The peer slot
			// reappears on the wire but the GI handshake hasn't yet
			// converged — n2's disk reads Inconsistent until DRBD
			// computes the bitmap diff and starts the resync.
			status: `pvc-tempsec role:Primary
  volume:0 disk:UpToDate
  n2 connection:Connected role:Secondary
    volume:0 peer-disk:Inconsistent
`,
			expectN1: "UpToDate",
		},
		{
			name: "n2 catching up (SyncTarget, mid-resync)",
			// Bitmap delta in flight. n1 is SyncSource, n2 is
			// SyncTarget. This is the danger pass: a `drbdadm
			// adjust` here re-renders kernel connection config and
			// drops the in-flight bitmap progress (Bug 8 / scenario
			// 5.16). The kernel-state probe in runBringUpOrAdjust
			// must catch SyncTarget and defer.
			status: `pvc-tempsec role:Primary
  volume:0 disk:UpToDate
  n2 connection:Connected role:Secondary
    volume:0 replication:SyncSource peer-disk:Inconsistent done:42.50
`,
			expectN1: "UpToDate",
		},
		{
			name: "n2 caught up (UpToDate, Established)",
			// Resync complete. DRBD has flipped n2 to UpToDate and
			// the connection is Established. The reconciler can
			// resume normal adjust passes from here — but ALL the
			// disruptive verbs are still forbidden because nothing
			// in the DesiredResource has changed.
			status: `pvc-tempsec role:Primary
  volume:0 disk:UpToDate
  n2 connection:Connected role:Secondary
    volume:0 replication:Established peer-disk:UpToDate
`,
			expectN1: "UpToDate",
		},
	}

	// steadyCmds accumulates the FakeExec transcript across the four
	// steady-state passes. Kept separate from pass1Cmds so the
	// forbidden-verb checks below can exclude pass 1's expected
	// `drbdadm create-md` (one-shot metadata write — fine on first
	// activation, forbidden anywhere else).
	steadyCmds := make([]string, 0, len(fx.CommandLines())*len(cases))

	for i, tc := range cases {
		fx.Reset()
		// Steady-state storage probes: LV already present (carve done
		// in pass 1) + size readback. These match every other
		// firstActivation=false test in this file.
		fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-tempsec_00000",
			storage.FakeResponse{Stdout: []byte("pvc-tempsec_00000\n")})
		fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings --separator | -o lv_path,lv_size --units k --nosuffix vg/pvc-tempsec_00000",
			storage.FakeResponse{Stdout: []byte("/dev/vg/pvc-tempsec_00000|1048576\n")})
		// Kernel-state probe: stage the per-state drbdsetup status
		// block. IsLoaded reads it as "loaded" (exit zero + non-empty
		// stdout), keeping the reconciler on the adjust path.
		fx.Expect("drbdsetup status pvc-tempsec",
			storage.FakeResponse{Stdout: []byte(tc.status)})

		if _, err := rec.Apply(t.Context(), dr); err != nil {
			t.Fatalf("Apply pass %d (%s): %v", i+2, tc.name, err)
		}

		steadyCmds = append(steadyCmds, fx.CommandLines()...)
	}

	// Core assertion: across the FOUR steady-state passes (peer
	// Outdated → Inconsistent → SyncTarget → UpToDate), the
	// reconciler must have issued ZERO disruptive verbs on the local
	// replica. DRBD's own re-handshake + bitmap-based delta sync is
	// doing the recovery — the reconciler must not race it.
	//
	// Pass 1 (first activation) is excluded: `drbdadm create-md` is
	// the one-shot metadata write that brings the resource up the
	// very first time, and `drbdadm adjust` is the bring-up verb.
	// Neither is allowed on any subsequent pass.
	forbidden := []string{
		"drbdadm disconnect pvc-tempsec",
		"drbdadm connect pvc-tempsec",
		"drbdadm down pvc-tempsec",
		"drbdadm up pvc-tempsec",
		"drbdadm primary --force pvc-tempsec",
		"drbdadm create-md",
		"drbdadm invalidate",
		"drbdadm invalidate-remote",
		"drbdadm del-peer",
	}

	for _, bad := range forbidden {
		for _, line := range steadyCmds {
			if strings.Contains(line, bad) {
				t.Errorf("scenario 5.W15: reconciler issued forbidden %q during temp-secondary auto-recovery; "+
					"DRBD must drive the bitmap delta unaided.\nline: %s\nsteady-state calls: %v",
					bad, line, steadyCmds)
			}
		}
	}

	// Positive control 1: pass 1 (first activation) MUST have run
	// `drbdadm adjust pvc-tempsec`. Already asserted above; restate
	// here so a refactor that loses the pass-1 adjust surfaces in
	// the same test that pins the lifecycle.
	if !slices.Contains(pass1Cmds, "drbdadm adjust pvc-tempsec") {
		t.Errorf("expected drbdadm adjust on first activation; got %v", pass1Cmds)
	}

	// Positive control 2: the .res file MUST be present and stable —
	// the reconciler keeps rewriting it on every pass (cheap, durable
	// record of desired state), but its content must not flap.
	resPath := filepath.Join(dir, "pvc-tempsec.res")
	body, err := os.ReadFile(resPath)
	if err != nil {
		t.Fatalf("ReadFile .res: %v", err)
	}

	// Peer block must still be present in every pass — losing it
	// would teach DRBD the peer is gone-for-good and trigger
	// del-peer on the next adjust, defeating the bitmap delta.
	if !strings.Contains(string(body), "on n2 {") {
		t.Errorf("scenario 5.W15: .res must keep `on n2 {` across the recovery; got:\n%s", body)
	}
}

// TestApplyAutoMkfsXfsFiresOnceOnFirstActivation pins scenario 9.W14
// (P1, unit) — RG `FileSystem/Type=xfs` inherited via effective props
// onto a spawned RD with `auto-primary=true`: on the first reconcile
// the satellite must (a) promote the replica via `drbdadm primary
// --force`, (b) run `mkfs.xfs /dev/drbd<minor>` on every diskful
// volume so the consumer sees a usable filesystem, then (c) demote
// via `drbdadm secondary`. Idempotency is keyed off a per-RD marker
// file under StateDir (`<rd>.mkfs.done`): the SECOND Apply pass
// (firstActivation=false because both `.md-created` and `.mkfs.done`
// persist) must NOT re-run mkfs — repeating it would silently wipe a
// populated filesystem and is unrecoverable from the operator's side.
//
// Cross-listed with the wave1 4.x lifecycle: a toggle disk / migrate
// shouldn't ever cross the mkfs gate, hence the marker-file probe and
// the second-pass assertion that no `mkfs.*` line appears.
func TestApplyAutoMkfsXfsFiresOnceOnFirstActivation(t *testing.T) {
	dir := t.TempDir()
	fx := storage.NewFakeExec()
	expectBlankMkfsTarget(fx, "/dev/drbd1000")
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-mkfs_00000",
		storage.FakeResponse{Stdout: []byte("")})

	thin := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "tp"}, fx)
	rec := satellite.NewReconciler(satellite.ReconcilerConfig{
		Providers: map[string]storage.Provider{"thin1": thin},
		Adm:       drbd.NewAdm(fx),
		Exec:      fx,
		StateDir:  dir,
		NodeName:  "n1",
	})

	dr := []*intent.DesiredResource{
		{
			Name:     "pvc-mkfs",
			NodeName: "n1",
			Volumes: []*intent.DesiredVolume{
				{VolumeNumber: 0, SizeKib: 1024 * 1024, StoragePool: "thin1"},
			},
			Props: map[string]string{
				"FileSystem/Type": "xfs",
			},
			SkipInitialSync: skipInitTrue(),
			DrbdOptions: map[string]string{
				"port": "7000", "node-id": "0", "address": "10.0.0.1", "minor": "1000",
				"auto-primary": "true",
			},
		},
	}

	_, err := rec.Apply(t.Context(), dr)
	if err != nil {
		t.Fatalf("Apply (1st): %v", err)
	}

	first := fx.CommandLines()

	count := func(lines []string, needle string) int {
		n := 0
		for _, line := range lines {
			if strings.Contains(line, needle) {
				n++
			}
		}

		return n
	}

	if count(first, "mkfs.xfs /dev/drbd1000") != 1 {
		t.Errorf("first Apply must run mkfs.xfs on /dev/drbd1000 exactly once; got %v", first)
	}

	// mkfs must land BETWEEN primary --force and secondary so the
	// kernel actually accepts the write (Secondary is read-only).
	posPrim, posMkfs, posSec := -1, -1, -1

	for i, line := range first {
		switch {
		case posPrim < 0 && strings.Contains(line, "drbdadm primary --force pvc-mkfs"):
			posPrim = i
		case posMkfs < 0 && strings.Contains(line, "mkfs.xfs /dev/drbd1000"):
			posMkfs = i
		case posSec < 0 && strings.Contains(line, "drbdadm secondary pvc-mkfs"):
			posSec = i
		}
	}

	if posPrim < 0 || posMkfs <= posPrim || posSec <= posMkfs {
		t.Errorf("ordering: want primary --force < mkfs.xfs < secondary; got prim=%d mkfs=%d sec=%d in %v",
			posPrim, posMkfs, posSec, first)
	}

	markerPath := filepath.Join(dir, "pvc-mkfs.mkfs.done")
	if _, statErr := os.Stat(markerPath); statErr != nil {
		t.Errorf("mkfs.done marker: want present after first apply, got stat err %v", statErr)
	}

	// Second pass: marker persists → mkfs MUST NOT re-run. Wiping a
	// populated filesystem on every reconcile is a data-loss bug.
	fx.Reset()
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-mkfs_00000",
		storage.FakeResponse{Stdout: []byte("pvc-mkfs_00000\n")})
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings --separator | -o lv_path,lv_size --units k --nosuffix vg/pvc-mkfs_00000",
		storage.FakeResponse{Stdout: []byte("/dev/vg/pvc-mkfs_00000|1048576\n")})

	_, err = rec.Apply(t.Context(), dr)
	if err != nil {
		t.Fatalf("Apply (2nd): %v", err)
	}

	// Counted by command name: the resource is called pvc-mkfs, so its
	// .res path also contains "mkfs.".
	mkfsRuns := 0

	for _, line := range fx.CommandLines() {
		if strings.HasPrefix(line, "mkfs.") {
			mkfsRuns++
		}
	}

	if mkfsRuns != 0 {
		t.Errorf("idempotent reconcile must NOT re-run mkfs; got %d mkfs.* call(s) in %v",
			mkfsRuns, fx.CommandLines())
	}
}

// TestApplyAutoMkfsHonoursMkfsParams pins the optional `FileSystem/MkfsParams`
// path of scenario 9.W14: extra mkfs flags set on the RG (e.g.
// `-K -L data`) must be forwarded verbatim BEFORE the device path on
// the mkfs command line. Operators rely on this to disable lazy
// discard / set labels at create time; silently dropping the params
// would re-introduce defaults the operator explicitly overrode.
func TestApplyAutoMkfsHonoursMkfsParams(t *testing.T) {
	dir := t.TempDir()
	fx := storage.NewFakeExec()
	expectBlankMkfsTarget(fx, "/dev/drbd2000")
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-mkfsparams_00000",
		storage.FakeResponse{Stdout: []byte("")})

	thin := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "tp"}, fx)
	rec := satellite.NewReconciler(satellite.ReconcilerConfig{
		Providers: map[string]storage.Provider{"thin1": thin},
		Adm:       drbd.NewAdm(fx),
		Exec:      fx,
		StateDir:  dir,
		NodeName:  "n1",
	})

	_, err := rec.Apply(t.Context(), []*intent.DesiredResource{
		{
			Name:     "pvc-mkfsparams",
			NodeName: "n1",
			Volumes: []*intent.DesiredVolume{
				{VolumeNumber: 0, SizeKib: 1024 * 1024, StoragePool: "thin1"},
			},
			Props: map[string]string{
				"FileSystem/Type":       "xfs",
				"FileSystem/MkfsParams": "-K -L data",
			},
			SkipInitialSync: skipInitTrue(),
			DrbdOptions: map[string]string{
				"port": "7000", "node-id": "0", "address": "10.0.0.1", "minor": "2000",
				"auto-primary": "true",
			},
		},
	})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}

	want := "mkfs.xfs -K -L data /dev/drbd2000"

	found := false

	for _, line := range fx.CommandLines() {
		if strings.Contains(line, want) {
			found = true

			break
		}
	}

	if !found {
		t.Errorf("expected mkfs line %q; got %v", want, fx.CommandLines())
	}
}

// TestApplyAutoMkfsSkipsWithoutFileSystemType pins the "no
// FileSystem/Type prop → no mkfs" half of scenario 9.W14: a vanilla
// auto-primary seed without the RG-inherited FS prop must not touch
// mkfs at all. Otherwise we'd format every freshly-seeded replica
// with a default filesystem the consumer never asked for, breaking
// raw-block PVCs (the LINSTOR-CSI default).
func TestApplyAutoMkfsSkipsWithoutFileSystemType(t *testing.T) {
	dir := t.TempDir()
	fx := storage.NewFakeExec()
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-nomkfs_00000",
		storage.FakeResponse{Stdout: []byte("")})

	thin := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "tp"}, fx)
	rec := satellite.NewReconciler(satellite.ReconcilerConfig{
		Providers: map[string]storage.Provider{"thin1": thin},
		Adm:       drbd.NewAdm(fx),
		Exec:      fx,
		StateDir:  dir,
		NodeName:  "n1",
	})

	_, err := rec.Apply(t.Context(), []*intent.DesiredResource{
		{
			Name:     "pvc-nomkfs",
			NodeName: "n1",
			Volumes: []*intent.DesiredVolume{
				{VolumeNumber: 0, SizeKib: 1024 * 1024, StoragePool: "thin1"},
			},
			SkipInitialSync: skipInitTrue(),
			DrbdOptions: map[string]string{
				"port": "7000", "node-id": "0", "address": "10.0.0.1", "minor": "3000",
				"auto-primary": "true",
			},
		},
	})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}

	for _, line := range fx.CommandLines() {
		if strings.HasPrefix(line, "mkfs.") || strings.Contains(line, " mkfs.") {
			t.Errorf("no FileSystem/Type prop → no mkfs expected; saw %q in %v", line, fx.CommandLines())
		}
	}

	markerPath := filepath.Join(dir, "pvc-nomkfs.mkfs.done")
	if _, statErr := os.Stat(markerPath); statErr == nil {
		t.Errorf("mkfs.done marker: want absent when no FS configured, got present at %s", markerPath)
	}
}

// TestApplyAutoMkfsSkipsDisklessReplica pins scenario 9.W14's
// DISKLESS guard: a DISKLESS replica has no lower disk to format
// (DRBD reads/writes via the network from a peer), so the satellite
// must NOT issue `mkfs.<type>` on it even when the RG props carry
// FileSystem/Type. mkfs on a Diskless DRBD device would either
// deadlock waiting for the network round-trip or — worse — succeed
// and silently overwrite the Primary peer's data.
func TestApplyAutoMkfsSkipsDisklessReplica(t *testing.T) {
	dir := t.TempDir()
	fx := storage.NewFakeExec()

	rec := satellite.NewReconciler(satellite.ReconcilerConfig{
		Providers: map[string]storage.Provider{},
		Adm:       drbd.NewAdm(fx),
		Exec:      fx,
		StateDir:  dir,
		NodeName:  "n1",
	})

	_, err := rec.Apply(t.Context(), []*intent.DesiredResource{
		{
			Name:     "pvc-diskless",
			NodeName: "n1",
			Flags:    []string{"DISKLESS"},
			Volumes: []*intent.DesiredVolume{
				{VolumeNumber: 0, SizeKib: 1024 * 1024, StoragePool: "thin1"},
			},
			Props: map[string]string{
				"FileSystem/Type": "xfs",
			},
			DrbdOptions: map[string]string{
				"port": "7000", "node-id": "0", "address": "10.0.0.1", "minor": "4000",
				"auto-primary": "true",
			},
		},
	})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}

	for _, line := range fx.CommandLines() {
		if strings.HasPrefix(line, "mkfs.") || strings.Contains(line, " mkfs.") {
			t.Errorf("DISKLESS replica must skip mkfs; saw %q in %v", line, fx.CommandLines())
		}
	}
}

// TestApplyAutoMkfsSkipsWhenNotPrimary pins the "non-primary replica
// does not mkfs" guard of scenario 9.W14: the FS is written ONCE,
// on the primary replica only (DRBD then mirrors the bytes to peers
// via initial-sync). A peer that activates without `auto-primary=true`
// stays Secondary and must NOT issue mkfs — DRBD rejects writes from
// Secondary anyway, but a Secondary-side mkfs would still race the
// initial-sync stream and produce diverging history. Mirrors the
// scenario's "primary replica AFTER creation" phrasing.
func TestApplyAutoMkfsSkipsWhenNotPrimary(t *testing.T) {
	dir := t.TempDir()
	fx := storage.NewFakeExec()
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-peer_00000",
		storage.FakeResponse{Stdout: []byte("")})

	thin := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "tp"}, fx)
	rec := satellite.NewReconciler(satellite.ReconcilerConfig{
		Providers: map[string]storage.Provider{"thin1": thin},
		Adm:       drbd.NewAdm(fx),
		Exec:      fx,
		StateDir:  dir,
		NodeName:  "n2",
	})

	_, err := rec.Apply(t.Context(), []*intent.DesiredResource{
		{
			Name:     "pvc-peer",
			NodeName: "n2",
			Volumes: []*intent.DesiredVolume{
				{VolumeNumber: 0, SizeKib: 1024 * 1024, StoragePool: "thin1"},
			},
			Props: map[string]string{
				"FileSystem/Type": "xfs",
			},
			SkipInitialSync: skipInitTrue(),
			DrbdOptions: map[string]string{
				"port": "7000", "node-id": "1", "address": "10.0.0.2", "minor": "5000",
				// auto-primary NOT set → this replica must stay Secondary
				// and skip mkfs.
			},
		},
	})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}

	for _, line := range fx.CommandLines() {
		if strings.HasPrefix(line, "mkfs.") || strings.Contains(line, " mkfs.") {
			t.Errorf("non-primary replica must skip mkfs; saw %q in %v", line, fx.CommandLines())
		}
	}
}

// TestApplyAutoMkfsRetryAfterMissedFirstActivation pins Bug 311 (P1):
// when the first reconcile created the DRBD metadata (`.md-created`
// marker written) but never managed to write `.mkfs.done` (e.g.
// `drbdadm primary --force` raced the initial-sync handshake and
// returned a transient error), the SECOND reconcile must still
// perform the mkfs.
//
// The old auto-mkfs gate (`firstActivation && auto-primary`) made
// the retry impossible: firstActivation flipped to false the
// instant `.md-created` landed on disk, so the auto-promote
// branch was permanently skipped and mkfs never ran. piraeus'
// RWX (NFS-ganesha) PVC reproduced this every time — the data
// volume on `/dev/drbd/by-res/<pvc>/1` reached UpToDate without
// a filesystem and ganesha's `mount-recovery@<pvc>.service`
// failed with `fsck.ext2: Bad magic number in super-block`.
//
// Simulating the failure mode end-to-end requires injecting a
// failure into `drbdadm primary --force` on the first Apply pass
// — but FakeExec's response lookup is by exact command line, so
// we can flip the response between passes by `Reset`-ing and
// re-`Expect`-ing. The second pass leaves the response empty
// (success), and the test asserts mkfs fires.
func TestApplyAutoMkfsRetryAfterMissedFirstActivation(t *testing.T) {
	dir := t.TempDir()
	fx := storage.NewFakeExec()
	expectBlankMkfsTarget(fx, "/dev/drbd6000")
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-bug311_00000",
		storage.FakeResponse{Stdout: []byte("")})
	// Inject a transient failure into `drbdadm primary --force` on
	// the FIRST pass so runAutoPromote bails after create-md /
	// `.md-created` but before mkfs. Mirrors the production race
	// where primary --force returns "State change failed" because
	// the initial-sync handshake hasn't completed.
	fx.Expect("drbdadm primary --force pvc-bug311",
		storage.FakeResponse{Err: errDrbdadmPrimaryStateChange})

	thin := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "tp"}, fx)
	rec := satellite.NewReconciler(satellite.ReconcilerConfig{
		Providers: map[string]storage.Provider{"thin1": thin},
		Adm:       drbd.NewAdm(fx),
		Exec:      fx,
		StateDir:  dir,
		NodeName:  "n1",
	})

	dr := []*intent.DesiredResource{
		{
			Name:     "pvc-bug311",
			NodeName: "n1",
			Volumes: []*intent.DesiredVolume{
				{VolumeNumber: 0, SizeKib: 1024 * 1024, StoragePool: "thin1"},
			},
			Props: map[string]string{
				"FileSystem/Type": "ext4",
			},
			SkipInitialSync: skipInitTrue(),
			DrbdOptions: map[string]string{
				"port": "7000", "node-id": "0", "address": "10.0.0.1", "minor": "6000",
				"auto-primary": "true",
			},
		},
	}

	// First Apply: primary --force fails → runAutoPromote returns an
	// error → finishDRBDApply propagates it → Apply records the
	// per-resource error but should have already written
	// `.md-created` (runFirstActivation writes it before
	// runApplyDRBDVerb / runAutoPromote even runs).
	_, _ = rec.Apply(t.Context(), dr)

	mdMarker := filepath.Join(dir, "pvc-bug311.md-created")
	if _, statErr := os.Stat(mdMarker); statErr != nil {
		t.Fatalf("Bug 311 precondition: .md-created should exist after first failed pass; got stat err %v", statErr)
	}

	mkfsMarker := filepath.Join(dir, "pvc-bug311.mkfs.done")
	if _, statErr := os.Stat(mkfsMarker); statErr == nil {
		t.Fatalf("Bug 311 precondition: .mkfs.done should be absent after first failed pass; got present")
	}

	// Second pass: clear the canned primary --force failure so the
	// retry branch can actually finish. Assert mkfs runs on this
	// pass even though firstActivation=false now (`.md-created`
	// persisted from pass 1). `Reset` drops Calls/Stdins but keeps
	// Responses, so we have to overwrite the failing entry with a
	// success canned answer (empty stdout, nil err).
	fx.Reset()
	fx.Expect("drbdadm primary --force pvc-bug311", storage.FakeResponse{})
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-bug311_00000",
		storage.FakeResponse{Stdout: []byte("pvc-bug311_00000\n")})
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings --separator | -o lv_path,lv_size --units k --nosuffix vg/pvc-bug311_00000",
		storage.FakeResponse{Stdout: []byte("/dev/vg/pvc-bug311_00000|1048576\n")})

	_, err := rec.Apply(t.Context(), dr)
	if err != nil {
		t.Fatalf("Apply (2nd, retry): %v", err)
	}

	cmds := fx.CommandLines()

	foundMkfs := false

	for _, line := range cmds {
		if strings.Contains(line, "mkfs.ext4") && strings.Contains(line, "/dev/drbd6000") {
			foundMkfs = true

			break
		}
	}

	if !foundMkfs {
		t.Errorf("Bug 311: second pass MUST re-run mkfs.ext4 on /dev/drbd6000; got %v", cmds)
	}

	// Ordering still must be primary --force < mkfs < secondary on
	// the retry pass — same contract as the happy-path test.
	posPrim, posMkfs, posSec := -1, -1, -1
	for i, line := range cmds {
		switch {
		case posPrim < 0 && strings.Contains(line, "drbdadm primary --force pvc-bug311"):
			posPrim = i
		case posMkfs < 0 && strings.Contains(line, "mkfs.ext4 /dev/drbd6000"):
			posMkfs = i
		case posSec < 0 && strings.Contains(line, "drbdadm secondary pvc-bug311"):
			posSec = i
		}
	}

	if posPrim < 0 || posMkfs <= posPrim || posSec <= posMkfs {
		t.Errorf("Bug 311 ordering: want primary --force < mkfs < secondary; got prim=%d mkfs=%d sec=%d in %v",
			posPrim, posMkfs, posSec, cmds)
	}

	if _, statErr := os.Stat(mkfsMarker); statErr != nil {
		t.Errorf("Bug 311: .mkfs.done marker should be present after successful retry; got stat err %v", statErr)
	}
}

// TestApplyAutoMkfsBlkidProbeSkipsPopulatedVolume pins the per-volume
// idempotency layer of the Bug 311 fix: a volume that already carries
// a filesystem (TYPE= line in `blkid -p -o export <dev>` output) MUST
// NOT be re-mkfs'd, even when the `.mkfs.done` marker is absent.
// Mirrors upstream LINSTOR's MkfsUtils.makeFileSystemOnMarked which
// short-circuits on a non-empty `hasFileSystem` result, and prevents
// the retry path from wiping a populated filesystem on a marker-loss
// scenario (operator removed /etc/drbd.d, host rebuild, etc.).
func TestApplyAutoMkfsBlkidProbeSkipsPopulatedVolume(t *testing.T) {
	dir := t.TempDir()
	fx := storage.NewFakeExec()
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-blkid_00000",
		storage.FakeResponse{Stdout: []byte("")})
	// Pretend the device already has an ext4 filesystem — blkid -p -o
	// export returns the upstream-canonical TYPE= line.
	fx.Expect("blkid -p -o export /dev/drbd6100",
		storage.FakeResponse{Stdout: []byte("DEVNAME=/dev/drbd6100\nTYPE=ext4\nUSAGE=filesystem\n")})

	thin := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "tp"}, fx)
	rec := satellite.NewReconciler(satellite.ReconcilerConfig{
		Providers: map[string]storage.Provider{"thin1": thin},
		Adm:       drbd.NewAdm(fx),
		Exec:      fx,
		StateDir:  dir,
		NodeName:  "n1",
	})

	_, err := rec.Apply(t.Context(), []*intent.DesiredResource{
		{
			Name:     "pvc-blkid",
			NodeName: "n1",
			Volumes: []*intent.DesiredVolume{
				{VolumeNumber: 0, SizeKib: 1024 * 1024, StoragePool: "thin1"},
			},
			Props: map[string]string{
				"FileSystem/Type": "ext4",
			},
			SkipInitialSync: skipInitTrue(),
			DrbdOptions: map[string]string{
				"port": "7000", "node-id": "0", "address": "10.0.0.1", "minor": "6100",
				"auto-primary": "true",
			},
		},
	})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}

	cmds := fx.CommandLines()

	for _, line := range cmds {
		if strings.HasPrefix(line, "mkfs.") || strings.Contains(line, " mkfs.") {
			t.Errorf("blkid probe must skip mkfs on a populated volume; saw %q in %v", line, cmds)
		}
	}

	// Marker still must be written: the volume was either freshly
	// mkfs'd (in another test) or adopted (this test) — either way
	// the resource has reached the "fs present" state and subsequent
	// reconciles should fast-path past the runAutoMkfs body.
	mkfsMarker := filepath.Join(dir, "pvc-blkid.mkfs.done")
	if _, statErr := os.Stat(mkfsMarker); statErr != nil {
		t.Errorf(".mkfs.done marker should be written after blkid adopts an existing fs; got stat err %v", statErr)
	}
}

// TestApplyAutoMkfsMultiVolumeMkfsBoth pins NFS-ganesha-shaped RDs
// (RWX PVC, 2 VolumeDefinitions, RD-level `FileSystem/Type=ext4`):
// the satellite must run mkfs on every diskful volume the dispatcher
// passed in — both /dev/drbd<minor> (vol 0, ganesha control) and
// /dev/drbd<minor+1> (vol 1, data partition). Matches upstream
// LINSTOR's MkfsUtils.makeFileSystemOnMarked which iterates every
// VlmProviderObject. Bug 311 root cause: this iteration never ran
// at all because the gate was tied to firstActivation.
func TestApplyAutoMkfsMultiVolumeMkfsBoth(t *testing.T) {
	dir := t.TempDir()
	fx := storage.NewFakeExec()
	expectBlankMkfsTarget(fx, "/dev/drbd7000", "/dev/drbd7001")
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-ganesha_00000",
		storage.FakeResponse{Stdout: []byte("")})
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-ganesha_00001",
		storage.FakeResponse{Stdout: []byte("")})

	thin := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "tp"}, fx)
	rec := satellite.NewReconciler(satellite.ReconcilerConfig{
		Providers: map[string]storage.Provider{"thin1": thin},
		Adm:       drbd.NewAdm(fx),
		Exec:      fx,
		StateDir:  dir,
		NodeName:  "n1",
	})

	_, err := rec.Apply(t.Context(), []*intent.DesiredResource{
		{
			Name:     "pvc-ganesha",
			NodeName: "n1",
			Volumes: []*intent.DesiredVolume{
				{VolumeNumber: 0, SizeKib: 131072, StoragePool: "thin1"},
				{VolumeNumber: 1, SizeKib: 307200, StoragePool: "thin1"},
			},
			Props: map[string]string{
				"FileSystem/Type": "ext4",
			},
			SkipInitialSync: skipInitTrue(),
			DrbdOptions: map[string]string{
				"port": "7000", "node-id": "0", "address": "10.0.0.1", "minor": "7000",
				"auto-primary": "true",
			},
		},
	})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}

	cmds := fx.CommandLines()

	want := []string{
		"mkfs.ext4 /dev/drbd7000",
		"mkfs.ext4 /dev/drbd7001",
	}

	for _, expected := range want {
		found := false

		for _, line := range cmds {
			if strings.Contains(line, expected) {
				found = true

				break
			}
		}

		if !found {
			t.Errorf("multi-volume RWX RD: expected %q; got %v", expected, cmds)
		}
	}
}

// TestApplyResFileUsesKernelHostnameNotLINSTORName pins scenario 4.W02
// (wave2-04-lifecycle.md): when the LINSTOR node name decouples from
// the host's kernel hostname (UG9 §"Naming LINSTOR nodes" — operators
// may register a satellite under any identifier while the OS-level
// `uname -n` stays at the cloud-init / DNS default), the rendered
// `.res` file MUST use the KERNEL hostname in the `on <host> { ... }`
// block, NOT the LINSTOR name.
//
// Contract:
//
//   - `cfg.NodeName` on the satellite is the kernel hostname, sourced
//     from $NODE_NAME (DaemonSet downward API: `spec.nodeName` ==
//     kubelet hostname == kernel `uname -n`). Stays constant for the
//     life of the pod.
//   - `DesiredResource.NodeName` is the LINSTOR identifier the
//     controller filtered Resource CRDs against; arbitrary, set by
//     the operator via `linstor node create <name>`.
//   - When the two differ, `buildResFile` MUST emit
//     `on <kernel-hostname> {` (matches what drbd-9 / drbdadm see on
//     this host) — `drbdadm adjust` resolves the local `on { }` block
//     by matching against the kernel hostname, NOT the controller's
//     symbolic name.
//
// The REST half of the same scenario (handler accepting the
// mismatch, Props["NodeUname"] preserved verbatim) lives in
// pkg/rest/nodes_test.go::TestNodeCreateArbitraryNameVsKernelHostname.
func TestApplyResFileUsesKernelHostnameNotLINSTORName(t *testing.T) {
	const (
		// LINSTOR-side identifier the operator typed into
		// `linstor node create <name>` — symbolic, controller-only.
		linstorName = "worker-fra-az1"
		// Kernel `uname -n` value — what drbdadm sees on the host.
		// Notably different shape from linstorName so a regression
		// that conflated the two surfaces an obvious mismatch.
		kernelHostname = "ip-10-0-0-7.eu-central-1.compute.internal"
		peerLinstor    = "worker-fra-az2"
	)

	dir := t.TempDir()
	fx := storage.NewFakeExec()
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-1_00000",
		storage.FakeResponse{Stdout: []byte("")})

	thin := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "tp"}, fx)
	rec := satellite.NewReconciler(satellite.ReconcilerConfig{
		Providers: map[string]storage.Provider{"thin1": thin},
		Adm:       drbd.NewAdm(fx),
		StateDir:  dir,
		// cfg.NodeName == kernel hostname (downward-API contract).
		// LINSTOR name lives ONLY in the DesiredResource below.
		NodeName: kernelHostname,
	})

	_, err := rec.Apply(t.Context(), []*intent.DesiredResource{
		{
			Name: "pvc-1",
			// LINSTOR-side identifier — what the controller selected
			// this satellite by. Intentionally != kernelHostname.
			NodeName: linstorName,
			Volumes: []*intent.DesiredVolume{
				{VolumeNumber: 0, SizeKib: 1024 * 1024, StoragePool: "thin1"},
			},
			Peers:           []intent.DesiredPeer{{Name: peerLinstor}},
			SkipInitialSync: skipInitTrue(),
			DrbdOptions: map[string]string{
				"port":    "7000",
				"node-id": "0",
				"address": "10.0.0.7",
				"minor":   "1000",
				// Peer wire payload also uses LINSTOR-side names —
				// they're symbolic on the peer's host too. The peer's
				// `on { }` block is rendered on the PEER satellite
				// with its own kernel hostname; here we only assert
				// the LOCAL `on { }` line.
				"peer." + peerLinstor + ".address": "10.0.0.8",
				"peer." + peerLinstor + ".node-id": "1",
				"peer." + peerLinstor + ".port":    "7000",
			},
		},
	})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}

	resPath := filepath.Join(dir, "pvc-1.res")

	body, err := os.ReadFile(resPath)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}

	got := string(body)

	// Positive: kernel hostname appears as the local `on { }` host.
	wantOn := "on " + kernelHostname + " {"
	if !strings.Contains(got, wantOn) {
		t.Errorf("missing local %q in:\n%s", wantOn, got)
	}

	// Negative: LINSTOR name MUST NOT leak into a local `on { }`
	// header. (Matching `on <name> {` exactly rather than the bare
	// name avoids false positives — `linstorName` could conceivably
	// appear in a comment header or a connection-block path.)
	badOn := "on " + linstorName + " {"
	if strings.Contains(got, badOn) {
		t.Errorf("LINSTOR name leaked into local `on { }` header (%q); .res must use kernel hostname:\n%s",
			badOn, got)
	}
}

// TestApplyFallsBackToUpOnAdjust158 pins the Bug 287 / scenario 5.32
// race recovery: after an operator's `drbdadm down` from the satellite
// shell, the kernel slot is gone but the satellite's IsLoaded probe
// can briefly read "loaded" because DRBD-9 surfaces a half-torn state
// for a sub-second window right after `drbdadm down` returns. The
// reconciler dispatches `drbdadm adjust`, which then fails with
// `(158) Unknown resource` because the slot finished tearing down
// between probe and exec. The fix: catch the 158 error and fall
// back to `drbdadm up <rsc>` (which always issues new-resource +
// new-minor) so the resource gets re-bootstrapped in the same
// reconcile pass — the e2e scenario polls for <=30s and would FAIL
// without this fallback.
//
// Test shape:
//   - First Apply seeds the .res + md-marker so the second pass goes
//     through `runBringUpOrAdjust` (firstActivation=false).
//   - Second Apply stages `drbdsetup status` returning a populated
//     status block (IsLoaded reads "loaded") — mirroring the
//     half-torn kernel state — and stages `drbdadm adjust` to fail
//     with the verbatim 158 stderr drbdadm-9 emits.
//   - Assert: the reconciler issued `drbdadm up <rsc>` after the
//     failed adjust, AND the Apply result reports Ok=true (the
//     fallback recovered the failure).
func TestApplyFallsBackToUpOnAdjust158(t *testing.T) {
	dir := t.TempDir()
	fx := storage.NewFakeExec()

	// First pass: standard first-activation. LV absent, lvcreate +
	// create-md + adjust all succeed; the .res + md-marker land on
	// disk so the second pass takes the steady-state branch.
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-down158_00000",
		storage.FakeResponse{Stdout: []byte("")})

	thin := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "tp"}, fx)
	rec := satellite.NewReconciler(satellite.ReconcilerConfig{
		Providers: map[string]storage.Provider{"thin1": thin},
		Adm:       drbd.NewAdm(fx),
		StateDir:  dir,
		NodeName:  "n1",
	})

	dr := []*intent.DesiredResource{
		{
			Name:     "pvc-down158",
			NodeName: "n1",
			Volumes: []*intent.DesiredVolume{
				{VolumeNumber: 0, SizeKib: 1024 * 1024, StoragePool: "thin1"},
			},
			SkipInitialSync: skipInitTrue(),
			DrbdOptions: map[string]string{
				"port": "7000", "node-id": "0", "address": "10.0.0.1", "minor": "1000",
			},
		},
	}

	results, err := rec.Apply(t.Context(), dr)
	if err != nil {
		t.Fatalf("Apply (1st, first activation): %v", err)
	}

	if len(results) != 1 || !results[0].GetOk() {
		t.Fatalf("expected Ok=true on first activation; got results=%+v", results)
	}

	// Second pass: steady-state, simulate the post-operator-down
	// race. `drbdsetup status` returns a populated block (IsLoaded
	// reads "loaded" → dispatch into runAdjust), but `drbdadm
	// adjust` fails with the verbatim 158 stderr the kernel emits
	// when new-minor lands on a torn-down slot.
	fx.Reset()
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-down158_00000",
		storage.FakeResponse{Stdout: []byte("pvc-down158_00000\n")})
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings --separator | -o lv_path,lv_size --units k --nosuffix vg/pvc-down158_00000",
		storage.FakeResponse{Stdout: []byte("/dev/vg/pvc-down158_00000|1048576\n")})
	fx.Expect("drbdsetup status pvc-down158", storage.FakeResponse{
		Stdout: []byte("pvc-down158 role:Secondary\n  volume:0 disk:UpToDate\n"),
	})
	fx.Expect("drbdadm adjust pvc-down158", storage.FakeResponse{Err: errDrbdadmAdjust158})
	// `drbdadm up` is the recovery verb — must succeed for the
	// reconcile to converge.
	fx.Expect("drbdadm up pvc-down158", storage.FakeResponse{})

	results, err = rec.Apply(t.Context(), dr)
	if err != nil {
		t.Fatalf("Apply (2nd, post-operator-down race): %v", err)
	}

	cmds := fx.CommandLines()

	sawAdjust := false
	sawUp := false

	for _, line := range cmds {
		if strings.Contains(line, "drbdadm adjust pvc-down158") {
			sawAdjust = true
		}

		if strings.Contains(line, "drbdadm up pvc-down158") {
			sawUp = true
		}
	}

	if !sawAdjust {
		t.Errorf("expected reconciler to first try `drbdadm adjust pvc-down158`; got %v", cmds)
	}

	if !sawUp {
		t.Errorf("expected reconciler to fall back to `drbdadm up pvc-down158` after adjust 158; got %v", cmds)
	}

	if len(results) != 1 || !results[0].GetOk() {
		t.Errorf("expected Ok=true after up-fallback recovery; got results=%+v", results)
	}
}

// TestApplyRecoversBitmapBothDisksWithoutDown drives the refusal
// through Apply on a Primary whose filesystem is mounted: adjust fails
// with "Can not drop the bitmap when both sides have a disk" for
// node-id 2, a peer that is not connected. The reconciler forgets that
// peer's slot and adjusts again; it must not run `drbdadm down`, which
// would demote the Primary (refused while the device is held open, and
// carried out on an idle one).
func TestApplyRecoversBitmapBothDisksWithoutDown(t *testing.T) {
	dir := t.TempDir()
	fx := storage.NewFakeExec()

	lvName := "lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-tb-relocate_00000"

	fx.Expect(lvName, storage.FakeResponse{Stdout: []byte("")})

	thin := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "tp"}, fx)
	rec := satellite.NewReconciler(satellite.ReconcilerConfig{
		Providers: map[string]storage.Provider{"thin1": thin},
		Adm:       drbd.NewAdm(fx),
		StateDir:  dir,
		NodeName:  "n1",
	})

	dr := []*intent.DesiredResource{
		{
			Name:     "pvc-tb-relocate",
			NodeName: "n1",
			Volumes: []*intent.DesiredVolume{
				{VolumeNumber: 0, SizeKib: 1024 * 1024, StoragePool: "thin1"},
			},
			SkipInitialSync: skipInitTrue(),
			DrbdOptions: map[string]string{
				"port": "7000", "node-id": "0", "address": "10.0.0.1", "minor": "1000",
			},
		},
	}

	results, err := rec.Apply(t.Context(), dr)
	if err != nil || len(results) != 1 || !results[0].GetOk() {
		t.Fatalf("Apply (first activation): err=%v results=%+v", err, results)
	}

	fx.Reset()
	fx.Expect(lvName, storage.FakeResponse{Stdout: []byte("pvc-tb-relocate_00000\n")})
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings --separator | -o lv_path,lv_size --units k --nosuffix vg/pvc-tb-relocate_00000",
		storage.FakeResponse{Stdout: []byte("/dev/vg/pvc-tb-relocate_00000|1048576\n")})
	fx.Expect("drbdsetup status pvc-tb-relocate", storage.FakeResponse{
		Stdout: []byte("pvc-tb-relocate role:Primary\n  volume:0 disk:UpToDate open:yes\n"),
	})
	fx.Expect("drbdsetup status -j pvc-tb-relocate", storage.FakeResponse{Stdout: bitmapBothDisksStatus("Connecting")})
	fx.ExpectSequence("drbdadm adjust pvc-tb-relocate",
		storage.FakeResponse{Err: errDrbdadmAdjust162BitmapBothDisks},
		storage.FakeResponse{})
	fx.Expect("drbdadm down pvc-tb-relocate", storage.FakeResponse{Err: errDrbdadmPrimaryStateChange})

	results, err = rec.Apply(t.Context(), dr)
	if err != nil {
		t.Fatalf("Apply (refusal): %v", err)
	}

	cmds := fx.CommandLines()

	for _, line := range cmds {
		if strings.Contains(line, "down pvc-tb-relocate") {
			t.Errorf("the recovery must not take a Primary down; saw %q in %v", line, cmds)
		}
	}

	mustContainLine(t, cmds, "drbdsetup del-peer pvc-tb-relocate 2")
	mustContainLine(t, cmds, "drbdsetup forget-peer pvc-tb-relocate 2")

	if len(results) != 1 || !results[0].GetOk() {
		t.Errorf("expected Ok=true after forgetting the slot; got results=%+v", results)
	}
}

// staleDisklessPeerStatus is `drbdsetup status -j pvc-tb-relocate`
// after an earlier pass hit the refusal and its recovery did not
// finish: node-id 2 (n3), which the .res names diskless, sits
// StandAlone with its peer device registered and the peer disk read as
// peerDisk from the stale metadata slot.
func staleDisklessPeerStatus(peerDisk string) []byte {
	return []byte(`[{"name":"pvc-tb-relocate","connections":[
  {"peer-node-id":1,"name":"n2","connection-state":"Connected","peer_devices":[{"volume":0,"peer-disk-state":"UpToDate"}]},
  {"peer-node-id":2,"name":"n3","connection-state":"StandAlone","peer_devices":[{"volume":0,"peer-disk-state":"` + peerDisk + `"}]}
]}]`)
}

// applyOverStandAlonePeer runs Apply on n1, whose kernel shows n3 as
// statusJSON describes, and returns the commands it issued. n3 is
// diskless in the intent. The first plain adjust is refused for
// node-id 2 and the next succeeds; an adjust --skip-net succeeds.
func applyOverStandAlonePeer(t *testing.T, statusJSON []byte) []string {
	t.Helper()

	dir := t.TempDir()
	fx := storage.NewFakeExec()

	lvName := "lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-tb-relocate_00000"

	fx.Expect(lvName, storage.FakeResponse{Stdout: []byte("")})

	thin := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "tp"}, fx)
	rec := satellite.NewReconciler(satellite.ReconcilerConfig{
		Providers: map[string]storage.Provider{"thin1": thin},
		Adm:       drbd.NewAdm(fx),
		StateDir:  dir,
		NodeName:  "n1",
	})

	dr := []*intent.DesiredResource{
		{
			Name:     "pvc-tb-relocate",
			NodeName: "n1",
			Volumes: []*intent.DesiredVolume{
				{VolumeNumber: 0, SizeKib: 1024 * 1024, StoragePool: "thin1"},
			},
			SkipInitialSync: skipInitTrue(),
			DrbdOptions: map[string]string{
				"port": "7000", "node-id": "0", "address": "10.0.0.1", "minor": "1000",
				"peer.n3.diskless": "true",
			},
		},
	}

	results, err := rec.Apply(t.Context(), dr)
	if err != nil || len(results) != 1 || !results[0].GetOk() {
		t.Fatalf("Apply (first activation): err=%v results=%+v", err, results)
	}

	fx.Reset()
	fx.Expect(lvName, storage.FakeResponse{Stdout: []byte("pvc-tb-relocate_00000\n")})
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings --separator | -o lv_path,lv_size --units k --nosuffix vg/pvc-tb-relocate_00000",
		storage.FakeResponse{Stdout: []byte("/dev/vg/pvc-tb-relocate_00000|1048576\n")})
	fx.Expect("drbdsetup status pvc-tb-relocate", storage.FakeResponse{
		Stdout: []byte("pvc-tb-relocate role:Primary\n  volume:0 disk:UpToDate open:yes\n"),
	})
	fx.Expect("drbdsetup status -j pvc-tb-relocate", storage.FakeResponse{Stdout: statusJSON})
	fx.ExpectSequence("drbdadm adjust pvc-tb-relocate",
		storage.FakeResponse{Err: errDrbdadmAdjust162BitmapBothDisks},
		storage.FakeResponse{})
	fx.Expect("drbdadm adjust --skip-net pvc-tb-relocate", storage.FakeResponse{})

	_, err = rec.Apply(t.Context(), dr)
	if err != nil {
		t.Fatalf("Apply (StandAlone peer): %v", err)
	}

	return fx.CommandLines()
}

// TestApplyDoesNotLatchSkipNetOnAStaleDisklessPeer: a pass that hit the
// bitmap refusal and did not finish its recovery (a failed del-peer or
// adjust, a satellite restart) leaves the diskless peer StandAlone with
// its peer device registered, the way an operator's disconnect does.
// The next pass must still run a full adjust, so the refusal and the
// recovery fire again, instead of adjusting with --skip-net and leaving
// the peer cut off for good.
func TestApplyDoesNotLatchSkipNetOnAStaleDisklessPeer(t *testing.T) {
	cmds := applyOverStandAlonePeer(t, staleDisklessPeerStatus("Outdated"))

	for _, line := range cmds {
		if strings.Contains(line, "--skip-net") {
			t.Errorf("adjusted with --skip-net over the stale slot: %q in %v", line, cmds)
		}
	}

	mustContainLine(t, cmds, "drbdsetup del-peer pvc-tb-relocate 2")
	mustContainLine(t, cmds, "drbdsetup forget-peer pvc-tb-relocate 2")
}

// TestApplyKeepsSkipNetForADisconnectedDisklessPeer: an operator who
// disconnected a diskless peer leaves it StandAlone with its peer disk
// DUnknown. That disconnect is still honoured with --skip-net and the
// peer is neither dropped nor forgotten.
func TestApplyKeepsSkipNetForADisconnectedDisklessPeer(t *testing.T) {
	cmds := applyOverStandAlonePeer(t, staleDisklessPeerStatus("DUnknown"))

	mustContainLine(t, cmds, "drbdadm adjust --skip-net pvc-tb-relocate")

	for _, line := range cmds {
		if strings.Contains(line, "del-peer") || strings.Contains(line, "forget-peer") {
			t.Errorf("an operator's disconnect was undone: %q in %v", line, cmds)
		}
	}
}

// mustContainLine fails t unless want is one of the command lines.
func mustContainLine(t *testing.T, cmds []string, want string) {
	t.Helper()

	if !slices.Contains(cmds, want) {
		t.Errorf("missing %q in %v", want, cmds)
	}
}

// bitmapBothDisksStatus is `drbdsetup status -j pvc-tb-relocate` on
// the diskful replica that hit the refusal: node-id 1 is a working
// peer, node-id 3 a diskful one that is away for now, and node-id 2 the
// returning diskless one whose new-peer ran before peer-device-options
// failed, so it is StandAlone with its peer device registered.
func bitmapBothDisksStatus(stateOfTwo string) []byte {
	return []byte(`[{"name":"pvc-tb-relocate","connections":[
  {"peer-node-id":1,"name":"n2","connection-state":"Connected","peer_devices":[{"volume":0}]},
  {"peer-node-id":3,"name":"n4","connection-state":"Connecting","peer_devices":[{"volume":0}]},
  {"peer-node-id":2,"name":"n3","connection-state":"` + stateOfTwo + `","peer_devices":[{"volume":0}]}
]}]`)
}

// newBitmapBothDisksReconciler wires a Reconciler to fx for the
// recovery tests.
func newBitmapBothDisksReconciler(t *testing.T, fx *storage.FakeExec) *satellite.Reconciler {
	t.Helper()

	return satellite.NewReconciler(satellite.ReconcilerConfig{
		Adm:      drbd.NewAdm(fx),
		StateDir: t.TempDir(),
		NodeName: "n1",
	})
}

// TestRecoverFromBitmapBothDisksForgetsTheStaleSlot pins the recovery
// from the tiebreaker-relocate wedge: the kernel refused to drop the
// bitmap of node-id 2 because the metadata slot still describes the
// diskful replica that had that node-id before. The recovery drops and
// forgets that one connection, as LINSTOR's satellite does for a
// deleted peer, and adjusts again. It never runs `drbdadm down`: the
// local replica may be a Primary with a mounted filesystem, or hold the
// only UpToDate copy, and the working peer on node-id 1 is left alone.
func TestRecoverFromBitmapBothDisksForgetsTheStaleSlot(t *testing.T) {
	fx := storage.NewFakeExec()

	// Before the drop the slot is there; after it, gone.
	fx.ExpectSequence("drbdsetup status -j pvc-tb-relocate",
		storage.FakeResponse{Stdout: bitmapBothDisksStatus("StandAlone")},
		storage.FakeResponse{Stdout: []byte(`[{"name":"pvc-tb-relocate","connections":[
  {"peer-node-id":1,"name":"n2","connection-state":"Connected","peer_devices":[{"volume":0}]},
  {"peer-node-id":3,"name":"n4","connection-state":"Connecting","peer_devices":[{"volume":0}]}]}]`)})

	rec := newBitmapBothDisksReconciler(t, fx)
	dr := &intent.DesiredResource{Name: "pvc-tb-relocate", NodeName: "n1"}

	err := rec.RecoverFromBitmapBothDisksForTest(t.Context(), dr, false, errDrbdadmAdjust162BitmapBothDisks)
	if err != nil {
		t.Fatalf("recovery returned error: %v", err)
	}

	cmds := fx.CommandLines()

	delIdx, forgetIdx, adjustIdx := -1, -1, -1

	for i, line := range cmds {
		switch {
		case strings.Contains(line, "drbdadm down"), strings.Contains(line, "drbdadm up"),
			strings.Contains(line, "drbdsetup down"), strings.Contains(line, "detach"),
			strings.Contains(line, "secondary"):
			t.Errorf("recovery must not take the resource down, detach or demote it; saw %q", line)
		case (strings.Contains(line, "del-peer") || strings.Contains(line, "forget-peer")) && !strings.HasSuffix(line, " 2"):
			t.Errorf("recovery must drop and forget only node-id 2; saw %q", line)
		case line == "drbdsetup del-peer pvc-tb-relocate 2":
			delIdx = i
		case line == "drbdsetup forget-peer pvc-tb-relocate 2":
			forgetIdx = i
		case strings.HasPrefix(line, "drbdadm") && strings.Contains(line, "adjust pvc-tb-relocate"):
			adjustIdx = i
		}
	}

	if delIdx == -1 || forgetIdx == -1 || adjustIdx == -1 {
		t.Fatalf("expected del-peer + forget-peer of node-id 2, then adjust; got %v", cmds)
	}

	if delIdx >= forgetIdx || forgetIdx >= adjustIdx {
		t.Errorf("recovery out of order: del-peer=%d forget-peer=%d adjust=%d; got %v",
			delIdx, forgetIdx, adjustIdx, cmds)
	}

	if strings.Contains(cmds[adjustIdx], "--skip-net") {
		t.Errorf("the adjust after the drop must re-add the peer, got %q", cmds[adjustIdx])
	}
}

// TestRecoverFromBitmapBothDisksLeavesAConnectedPeer: when the peer the
// refusal names is Connected, its disk state is the live one (it has
// not detached yet), not the slot's. Nothing is dropped, the resource
// is not touched, and the adjust error goes back to the retry loop.
func TestRecoverFromBitmapBothDisksLeavesAConnectedPeer(t *testing.T) {
	fx := storage.NewFakeExec()
	fx.Expect("drbdsetup status -j pvc-tb-relocate", storage.FakeResponse{Stdout: bitmapBothDisksStatus("Connected")})

	rec := newBitmapBothDisksReconciler(t, fx)
	dr := &intent.DesiredResource{Name: "pvc-tb-relocate", NodeName: "n1"}

	err := rec.RecoverFromBitmapBothDisksForTest(t.Context(), dr, false, errDrbdadmAdjust162BitmapBothDisks)
	if err == nil || !strings.Contains(err.Error(), "Can not drop the bitmap") {
		t.Fatalf("expected the adjust error back, got %v", err)
	}

	for _, line := range fx.CommandLines() {
		if line != "drbdsetup status -j pvc-tb-relocate" {
			t.Errorf("recovery must only read the kernel for a Connected peer; saw %q", line)
		}
	}
}

// TestRecoverFromBitmapBothDisksBubblesDelPeerErr: a del-peer that
// fails while the connection is still there stops the recovery before
// the second adjust, which would hit the same refusal.
func TestRecoverFromBitmapBothDisksBubblesDelPeerErr(t *testing.T) {
	fx := storage.NewFakeExec()
	fx.Expect("drbdsetup status -j pvc-tb-relocate", storage.FakeResponse{Stdout: bitmapBothDisksStatus("StandAlone")})
	fx.Expect("drbdsetup del-peer pvc-tb-relocate 2", storage.FakeResponse{Err: errDelPeerFailed})
	fx.Expect("drbdsetup forget-peer pvc-tb-relocate 2", storage.FakeResponse{Err: errForgetPeerConnected})

	rec := newBitmapBothDisksReconciler(t, fx)
	dr := &intent.DesiredResource{Name: "pvc-tb-relocate", NodeName: "n1"}

	err := rec.RecoverFromBitmapBothDisksForTest(t.Context(), dr, false, errDrbdadmAdjust162BitmapBothDisks)
	if err == nil {
		t.Fatal("expected the recovery to fail when the connection cannot be dropped")
	}

	for _, line := range fx.CommandLines() {
		if strings.Contains(line, "adjust") || strings.Contains(line, "down") {
			t.Errorf("recovery must stop after a failed drop; saw %q", line)
		}
	}
}

// Failures of the drop in TestRecoverFromBitmapBothDisksBubblesDelPeerErr.
var (
	errDelPeerFailed       = errors.New("del-peer failed")
	errForgetPeerConnected = errors.New("pvc-tb-relocate: Failure: (125) Device has a net-config (use disconnect first)")
)

// TestIsBitmapDropBothDisksErr pins the predicate that drives the
// reactive recovery in runAdjust. The (162) code alone is not
// enough — drbdsetup emits the same code for unrelated config
// errors — so the predicate must also match the kernel-info
// trailer "Can not drop the bitmap" verbatim. Locale-translated
// kernel diagnostics around it must not break the match.
func TestIsBitmapDropBothDisksErr(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want bool
	}{
		{
			name: "verbatim live signature",
			err:  errDrbdadmAdjust162BitmapBothDisks,
			want: true,
		},
		{
			name: "162 without the bitmap trailer (different kernel reject)",
			err:  errDrbdadmAdjust162OtherReason,
			want: false,
		},
		{
			name: "bitmap trailer without (162) code",
			err:  errDrbdadmBitmapTrailerOnlyNoCode,
			want: false,
		},
		{
			name: "nil error",
			err:  nil,
			want: false,
		},
		{
			name: "(158) unknown resource (Bug 287 path) must NOT match",
			err:  errDrbdadmAdjust158,
			want: false,
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := drbd.IsBitmapDropBothDisksErr(c.err)
			if got != c.want {
				t.Errorf("IsBitmapDropBothDisksErr(%v) = %v, want %v", c.err, got, c.want)
			}
		})
	}
}

// fakeFilesystemStamper records every StampFilesystemFormatted call
// so multi-volume mkfs tests can assert the Condition lands exactly
// when every diskful volume of the RD has reached a filesystem
// (freshly mkfs'd or adopted via blkid). Concurrency-safe to match
// fakeMetadataStamper's contract.
type fakeFilesystemStamper struct {
	mu    sync.Mutex
	calls []string
	// observeCalls records every StampFilesystemObserved call.
	// Kept distinct from `calls` so tests can pin which path
	// (formatted vs observed) the satellite took.
	observeCalls []string
	stamps       func(string) bool // optional: return true to fail the call
}

func (f *fakeFilesystemStamper) StampFilesystemFormatted(_ context.Context, rdName, nodeName string) error {
	resourceName := rdName + "." + nodeName

	f.mu.Lock()
	defer f.mu.Unlock()

	f.calls = append(f.calls, resourceName)

	if f.stamps != nil && f.stamps(resourceName) {
		return os.ErrPermission
	}

	return nil
}

func (f *fakeFilesystemStamper) StampFilesystemObserved(_ context.Context, rdName, nodeName string) error {
	resourceName := rdName + "." + nodeName

	f.mu.Lock()
	defer f.mu.Unlock()

	f.observeCalls = append(f.observeCalls, resourceName)

	if f.stamps != nil && f.stamps(resourceName) {
		return os.ErrPermission
	}

	return nil
}

// ObserveCalls returns a copy of the observe-stamp history (concurrency-safe).
func (f *fakeFilesystemStamper) ObserveCalls() []string {
	f.mu.Lock()
	defer f.mu.Unlock()

	out := make([]string, len(f.observeCalls))
	copy(out, f.observeCalls)

	return out
}

func (f *fakeFilesystemStamper) Calls() []string {
	f.mu.Lock()
	defer f.mu.Unlock()

	out := make([]string, len(f.calls))
	copy(out, f.calls)

	return out
}

// TestApplyAutoMkfsMultiVolumeFormatsAllVolumes pins Bug 311 for the
// NFS-Ganesha RWX scenario: a 2-volume RD with RD-level
// `FileSystem/Type=ext4` MUST mkfs BOTH /dev/drbd<m> (vol-0) and
// /dev/drbd<m+1> (vol-1). Companion of TestApplyAutoMkfsMultiVolumeMkfsBoth;
// this variant additionally asserts the `.mkfs.done` marker lands
// once all volumes finish, mirroring the "stamp only after all
// volumes processed" contract.
func TestApplyAutoMkfsMultiVolumeFormatsAllVolumes(t *testing.T) {
	dir := t.TempDir()
	fx := storage.NewFakeExec()
	expectBlankMkfsTarget(fx, "/dev/drbd8000", "/dev/drbd8001")
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-bug311m_00000",
		storage.FakeResponse{Stdout: []byte("")})
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-bug311m_00001",
		storage.FakeResponse{Stdout: []byte("")})

	thin := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "tp"}, fx)
	rec := satellite.NewReconciler(satellite.ReconcilerConfig{
		Providers: map[string]storage.Provider{"thin1": thin},
		Adm:       drbd.NewAdm(fx),
		Exec:      fx,
		StateDir:  dir,
		NodeName:  "n1",
	})

	_, err := rec.Apply(t.Context(), []*intent.DesiredResource{
		{
			Name:     "pvc-bug311m",
			NodeName: "n1",
			Volumes: []*intent.DesiredVolume{
				{VolumeNumber: 0, SizeKib: 131072, StoragePool: "thin1"},
				{VolumeNumber: 1, SizeKib: 307200, StoragePool: "thin1"},
			},
			Props: map[string]string{
				"FileSystem/Type": "ext4",
			},
			SkipInitialSync: skipInitTrue(),
			DrbdOptions: map[string]string{
				"port": "7000", "node-id": "0", "address": "10.0.0.1", "minor": "8000",
				"auto-primary": "true",
			},
		},
	})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}

	cmds := fx.CommandLines()

	want := []string{
		"mkfs.ext4 /dev/drbd8000",
		"mkfs.ext4 /dev/drbd8001",
	}

	for _, expected := range want {
		found := false

		for _, line := range cmds {
			if strings.Contains(line, expected) {
				found = true

				break
			}
		}

		if !found {
			t.Errorf("multi-volume RD: expected %q on command line; got %v", expected, cmds)
		}
	}

	// `.mkfs.done` marker lands ONLY after every volume finishes —
	// proves the runAutoMkfs loop completed without an early-exit on
	// vol-0.
	markerPath := filepath.Join(dir, "pvc-bug311m.mkfs.done")
	if _, statErr := os.Stat(markerPath); statErr != nil {
		t.Errorf(".mkfs.done marker: want present after both volumes formatted; got stat err %v", statErr)
	}
}

// TestApplyAutoMkfsMultiVolumeSkipsPreFormattedVolume pins the
// per-volume blkid safety net for multi-volume RDs: vol-0 already
// carries an ext4 filesystem (blkid -p -o export reports TYPE=ext4),
// vol-1 is blank. runAutoMkfs MUST skip mkfs on vol-0 (adopting the
// existing fs) and run mkfs on vol-1 only — mirrors upstream
// LINSTOR's MkfsUtils.makeFileSystemOnMarked which short-circuits on
// a non-empty hasFileSystem per VlmProviderObject.
//
// Without this contract a marker-loss scenario (operator removed
// .mkfs.done, host rebuild) would wipe a populated vol-0 on the
// retry pass — the very data-loss Bug 311's blkid layer prevents.
func TestApplyAutoMkfsMultiVolumeSkipsPreFormattedVolume(t *testing.T) {
	dir := t.TempDir()
	fx := storage.NewFakeExec()
	expectBlankMkfsTarget(fx, "/dev/drbd8501")
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-bug311s_00000",
		storage.FakeResponse{Stdout: []byte("")})
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-bug311s_00001",
		storage.FakeResponse{Stdout: []byte("")})
	// vol-0 already has an ext4 filesystem. blkid -p -o export returns
	// the canonical TYPE= line; runAutoMkfs's probeMkfsTarget reads
	// any non-drbd TYPE= as "populated".
	fx.Expect("blkid -p -o export /dev/drbd8500",
		storage.FakeResponse{Stdout: []byte("DEVNAME=/dev/drbd8500\nTYPE=ext4\nUSAGE=filesystem\n")})
	// vol-1 is blank: expectBlankMkfsTarget above cans blkid's exit 2,
	// so probeMkfsTarget reads it as empty and mkfs runs.

	thin := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "tp"}, fx)
	rec := satellite.NewReconciler(satellite.ReconcilerConfig{
		Providers: map[string]storage.Provider{"thin1": thin},
		Adm:       drbd.NewAdm(fx),
		Exec:      fx,
		StateDir:  dir,
		NodeName:  "n1",
	})

	_, err := rec.Apply(t.Context(), []*intent.DesiredResource{
		{
			Name:     "pvc-bug311s",
			NodeName: "n1",
			Volumes: []*intent.DesiredVolume{
				{VolumeNumber: 0, SizeKib: 131072, StoragePool: "thin1"},
				{VolumeNumber: 1, SizeKib: 307200, StoragePool: "thin1"},
			},
			Props: map[string]string{
				"FileSystem/Type": "ext4",
			},
			SkipInitialSync: skipInitTrue(),
			DrbdOptions: map[string]string{
				"port": "7000", "node-id": "0", "address": "10.0.0.1", "minor": "8500",
				"auto-primary": "true",
			},
		},
	})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}

	cmds := fx.CommandLines()

	// vol-0 (pre-formatted) MUST NOT see mkfs — that would wipe data.
	for _, line := range cmds {
		if strings.Contains(line, "mkfs.ext4 /dev/drbd8500") {
			t.Errorf("pre-formatted vol-0 MUST NOT be re-mkfs'd; saw %q in %v", line, cmds)
		}
	}

	// vol-1 (blank) MUST see mkfs — otherwise NFS-Ganesha can't
	// mount the data partition.
	sawVol1 := false

	for _, line := range cmds {
		if strings.Contains(line, "mkfs.ext4 /dev/drbd8501") {
			sawVol1 = true

			break
		}
	}

	if !sawVol1 {
		t.Errorf("blank vol-1 MUST be mkfs'd; got %v", cmds)
	}

	// Marker lands because every volume passed the "has filesystem"
	// gate (vol-0 by adoption, vol-1 by fresh mkfs).
	markerPath := filepath.Join(dir, "pvc-bug311s.mkfs.done")
	if _, statErr := os.Stat(markerPath); statErr != nil {
		t.Errorf(".mkfs.done marker: want present after mixed-state pass; got stat err %v", statErr)
	}
}

// TestApplyAutoMkfsMultiVolumeStampsConditionOnlyAfterAll pins the
// "stamp only after ALL volumes processed" contract from Bug 311's
// fix path. When vol-1's mkfs FAILS on the first pass, the
// `FilesystemFormatted=True` Condition MUST NOT be stamped — the
// marker file MUST also remain absent — so the next reconcile
// retries. After the retry succeeds (vol-0 adopted via blkid,
// vol-1 freshly mkfs'd), the stamp fires exactly once.
//
// Without this contract Bug 311 would resurface in a new shape:
// a stamped Condition would short-circuit `needsAutoMkfsRetry` and
// permanently skip vol-1, even though it never carried a filesystem.
func TestApplyAutoMkfsMultiVolumeStampsConditionOnlyAfterAll(t *testing.T) {
	dir := t.TempDir()
	fx := storage.NewFakeExec()
	expectBlankMkfsTarget(fx, "/dev/drbd9000", "/dev/drbd9001")
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-bug311c_00000",
		storage.FakeResponse{Stdout: []byte("")})
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-bug311c_00001",
		storage.FakeResponse{Stdout: []byte("")})
	// vol-1's mkfs trips a transient kernel error on the first pass.
	// vol-0 succeeds (no canned err) and is then formatted.
	fx.Expect("mkfs.ext4 /dev/drbd9001",
		storage.FakeResponse{Err: errMkfsExt4Failed})

	thin := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "tp"}, fx)
	stamper := &fakeFilesystemStamper{}
	rec := satellite.NewReconciler(satellite.ReconcilerConfig{
		Providers:                  map[string]storage.Provider{"thin1": thin},
		Adm:                        drbd.NewAdm(fx),
		Exec:                       fx,
		StateDir:                   dir,
		NodeName:                   "n1",
		FilesystemFormattedStamper: stamper,
	})

	dr := []*intent.DesiredResource{
		{
			Name:     "pvc-bug311c",
			NodeName: "n1",
			Volumes: []*intent.DesiredVolume{
				{VolumeNumber: 0, SizeKib: 131072, StoragePool: "thin1"},
				{VolumeNumber: 1, SizeKib: 307200, StoragePool: "thin1"},
			},
			Props: map[string]string{
				"FileSystem/Type": "ext4",
			},
			SkipInitialSync: skipInitTrue(),
			DrbdOptions: map[string]string{
				"port": "7000", "node-id": "0", "address": "10.0.0.1", "minor": "9000",
				"auto-primary": "true",
			},
		},
	}

	// First pass: vol-0 mkfs OK, vol-1 mkfs FAILS. runAutoMkfs
	// returns the wrapped error → marker NOT written → stamper NOT
	// called. Apply records the per-resource failure but does not
	// short-circuit the next reconcile.
	_, _ = rec.Apply(t.Context(), dr)

	mkfsMarker := filepath.Join(dir, "pvc-bug311c.mkfs.done")
	if _, statErr := os.Stat(mkfsMarker); statErr == nil {
		t.Fatalf(".mkfs.done marker MUST be absent when vol-1 mkfs failed; got present")
	}

	if got := stamper.Calls(); len(got) != 0 {
		t.Fatalf("FilesystemFormatted Condition MUST NOT be stamped while a volume mkfs is unfinished; got calls=%v", got)
	}

	// vol-0 was mkfs'd on the first pass — so on retry the blkid
	// probe MUST adopt it (otherwise we'd wipe data). Inject the
	// canonical TYPE= response for /dev/drbd9000 to mirror what a
	// real blkid call would see after a successful mkfs.
	//
	// vol-1's canned mkfs error stays the same key; overwrite it with
	// an empty success response so the retry can actually finish.
	fx.Reset()
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-bug311c_00000",
		storage.FakeResponse{Stdout: []byte("pvc-bug311c_00000\n")})
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings --separator | -o lv_path,lv_size --units k --nosuffix vg/pvc-bug311c_00000",
		storage.FakeResponse{Stdout: []byte("/dev/vg/pvc-bug311c_00000|131072\n")})
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-bug311c_00001",
		storage.FakeResponse{Stdout: []byte("pvc-bug311c_00001\n")})
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings --separator | -o lv_path,lv_size --units k --nosuffix vg/pvc-bug311c_00001",
		storage.FakeResponse{Stdout: []byte("/dev/vg/pvc-bug311c_00001|307200\n")})
	fx.Expect("blkid -p -o export /dev/drbd9000",
		storage.FakeResponse{Stdout: []byte("DEVNAME=/dev/drbd9000\nTYPE=ext4\nUSAGE=filesystem\n")})
	fx.Expect("mkfs.ext4 /dev/drbd9001", storage.FakeResponse{})

	_, err := rec.Apply(t.Context(), dr)
	if err != nil {
		t.Fatalf("Apply (retry): %v", err)
	}

	// vol-0 must be adopted (no second mkfs); vol-1 must be mkfs'd
	// exactly once on the retry.
	cmds := fx.CommandLines()

	for _, line := range cmds {
		if strings.Contains(line, "mkfs.ext4 /dev/drbd9000") {
			t.Errorf("vol-0 was already formatted on pass 1; retry MUST adopt via blkid, not re-mkfs; saw %q", line)
		}
	}

	sawVol1Retry := false

	for _, line := range cmds {
		if strings.Contains(line, "mkfs.ext4 /dev/drbd9001") {
			sawVol1Retry = true

			break
		}
	}

	if !sawVol1Retry {
		t.Errorf("vol-1 MUST be mkfs'd on retry; got %v", cmds)
	}

	// Marker now lands (every volume reached a filesystem) and the
	// stamper fires exactly once with the RD name.
	if _, statErr := os.Stat(mkfsMarker); statErr != nil {
		t.Errorf(".mkfs.done marker: want present after retry; got stat err %v", statErr)
	}

	gotCalls := stamper.Calls()
	// Bug 344 (regression of #501): the stamper SSA-patches a `Resource`
	// CRD whose Name is `<rd>.<node>`. Mirror the
	// MetadataCreatedStamper caller-side fix so the apiserver finds
	// the per-replica object rather than 404-ing on the bare RD name.
	if len(gotCalls) != 1 || gotCalls[0] != "pvc-bug311c.n1" {
		t.Errorf("FilesystemFormatted Condition: want exactly one stamp for pvc-bug311c.n1 after retry; got %v", gotCalls)
	}
}

// fakeSkipDiskClearer records every ClearSkipDisk call so Bug 278
// tests can assert the satellite invokes the SSA release when the
// kernel re-emerges healthy after a defensive SkipDisk stamp.
// Concurrency-safe to mirror the other fake-stamper contracts.
type fakeSkipDiskClearer struct {
	mu    sync.Mutex
	calls []string
}

func (f *fakeSkipDiskClearer) ClearSkipDisk(_ context.Context, resourceName string) error {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.calls = append(f.calls, resourceName)

	return nil
}

func (f *fakeSkipDiskClearer) Calls() []string {
	f.mu.Lock()
	defer f.mu.Unlock()

	out := make([]string, len(f.calls))
	copy(out, f.calls)

	return out
}

// TestBug278AutoClearSkipDiskOnHealthyReattach pins the satellite-side
// auto-clear path: after a kernel restart (Talos OS upgrade), the
// satellite reattaches with the pre-upgrade SkipDisk stamp still on
// Spec.Props. Without auto-clear the kernel-healthy slot keeps
// dispatching `drbdadm adjust --skip-disk` forever — the lower disk
// never re-attaches, the volume stays Diskless.
//
// Setup mirrors the production race shape:
//   - Resource.Spec.Props["DrbdOptions/SkipDisk"]="True" (the
//     pre-upgrade defensive stamp, observer-owned).
//   - Kernel reports the local volume as disk:UpToDate with a real
//     backing_dev path — the post-Talos-upgrade healthy reattach
//     shape.
//
// Contract (after Bug 278 fix):
//   - The reconciler MUST invoke SkipDiskClearer.ClearSkipDisk exactly
//     once for the resource name.
//   - The current pass still dispatches `drbdadm adjust --skip-disk`
//     because the prop is still True in the in-flight DesiredResource
//     view; the clear releases the observer's SSA claim so the NEXT
//     dispatcher cycle re-resolves Spec.Props without SkipDisk.
//
// Why this isn't auto-recovery-beyond-upstream: SkipDisk on a healthy
// slot is an artifact OF our defensive stamping (the observer's
// writeSkipDiskProp under observerSkipDiskFieldOwner). Removing our
// own stamp is symmetric with stamping it — not new behavior.
// Operator-set SkipDisk (via `linstor r prop set ... SkipDisk=True`)
// remains intact: the operator's apply uses the controller's
// FieldOwner, so SSA's per-key merge keeps the operator's claim alive
// when the clearer releases only its own owner's claim.
func TestBug278AutoClearSkipDiskOnHealthyReattach(t *testing.T) {
	dir := t.TempDir()
	fx := storage.NewFakeExec()
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-bug278_00000",
		storage.FakeResponse{Stdout: []byte("")})

	// Kernel reports the local volume as UpToDate with a real
	// backing_dev — the healthy post-Talos-upgrade reattach shape.
	// HasDisklessVolume returns false on this shape, which is the
	// gate the Bug 278 auto-clear path keys off.
	fx.Expect("drbdsetup status --verbose pvc-bug278", storage.FakeResponse{
		Stdout: []byte(`pvc-bug278 node-id:0 role:Secondary
  volume:0 minor:1000 disk:UpToDate backing_dev:/dev/vg/pvc-bug278_00000 quorum:yes
      worker-2 node-id:1 connection:Connected role:Secondary
    volume:0 replication:Established peer-disk:UpToDate
`),
	})

	clearer := &fakeSkipDiskClearer{}

	thin := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "tp"}, fx)
	rec := satellite.NewReconciler(satellite.ReconcilerConfig{
		Providers: map[string]storage.Provider{"thin1": thin},
		Adm:       drbd.NewAdm(fx),
		StateDir:  dir,
		NodeName:  "n1",
	})
	rec.SetSkipDiskClearer(clearer)

	_, err := rec.Apply(t.Context(), []*intent.DesiredResource{
		{
			Name:     "pvc-bug278",
			NodeName: "n1",
			// SkipDisk is the pre-Talos-upgrade defensive stamp the
			// observer wrote on the Failed→Diskless transition before
			// the kernel was restarted. After the kernel came back
			// healthy the prop is still pinned on Spec.Props because
			// the observer never owns the clear path — Bug 278 is the
			// satellite-side reconciler adding the symmetric un-stamp
			// path.
			Props: map[string]string{"DrbdOptions/SkipDisk": "True"},
			Volumes: []*intent.DesiredVolume{
				{VolumeNumber: 0, SizeKib: 1024 * 1024, StoragePool: "thin1"},
			},
			SkipInitialSync: skipInitTrue(),
			DrbdOptions: map[string]string{
				"port":    "7000",
				"node-id": "0",
				"address": "10.0.0.1",
				"minor":   "1000",
			},
		},
	})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}

	// Primary invariant: ClearSkipDisk fired exactly once for the
	// resource. Without the auto-clear, calls is empty and the
	// Talos-upgrade reattach loops on `adjust --skip-disk` forever.
	calls := clearer.Calls()
	if len(calls) != 1 || calls[0] != "pvc-bug278" {
		t.Fatalf("expected exactly one ClearSkipDisk(\"pvc-bug278\"); got %v", calls)
	}

	// Sibling invariant: the current pass still dispatches
	// `--skip-disk` because Spec.Props in the in-flight
	// DesiredResource still has SkipDisk=True. The clear releases
	// the observer's SSA claim so the NEXT dispatcher cycle
	// re-resolves Spec.Props without the key and the next reconcile
	// flips back to bare adjust. Coercing bare adjust here would
	// race the still-active SkipDisk prop in the FSM and surface as
	// a transient PhaseRunning/PhaseSkipDisk flip.
	cmds := fx.CommandLines()
	skipDiskCmd := "drbdadm adjust --skip-disk pvc-bug278"

	if !slices.Contains(cmds, skipDiskCmd) {
		t.Errorf("expected %q on the current pass (prop still pinned in DesiredResource view); got %v",
			skipDiskCmd, cmds)
	}
}

// TestBug278NoClearWhenKernelStillDiskless guards against an
// over-eager auto-clear that would fire whenever SkipDisk is present
// regardless of kernel state. The gate is "prop pinned AND kernel
// healthy"; if the kernel is still Diskless (the genuine
// post-Failed-detach steady state), the clear MUST NOT fire — the
// stamp is doing its job (suppressing re-attach on the dead disk)
// and clearing it would re-attempt the attach the observer just
// detached for.
func TestBug278NoClearWhenKernelStillDiskless(t *testing.T) {
	dir := t.TempDir()
	fx := storage.NewFakeExec()
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-bug278-noclear_00000",
		storage.FakeResponse{Stdout: []byte("")})

	// Kernel reports the local volume as Diskless — the genuine
	// post-Failed-detach state. HasDisklessVolume returns true, so
	// the Bug 278 gate stays closed and the clearer is NOT invoked.
	fx.Expect("drbdsetup status --verbose pvc-bug278-noclear", storage.FakeResponse{
		Stdout: []byte(`pvc-bug278-noclear node-id:0 role:Secondary
  volume:0 minor:1000 disk:Diskless backing_dev:none quorum:yes
      worker-2 node-id:1 connection:Connected role:Secondary
    volume:0 replication:Established peer-disk:UpToDate
`),
	})

	clearer := &fakeSkipDiskClearer{}

	thin := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "tp"}, fx)
	rec := satellite.NewReconciler(satellite.ReconcilerConfig{
		Providers: map[string]storage.Provider{"thin1": thin},
		Adm:       drbd.NewAdm(fx),
		StateDir:  dir,
		NodeName:  "n1",
	})
	rec.SetSkipDiskClearer(clearer)

	_, err := rec.Apply(t.Context(), []*intent.DesiredResource{
		{
			Name:     "pvc-bug278-noclear",
			NodeName: "n1",
			Props:    map[string]string{"DrbdOptions/SkipDisk": "True"},
			Volumes: []*intent.DesiredVolume{
				{VolumeNumber: 0, SizeKib: 1024 * 1024, StoragePool: "thin1"},
			},
			SkipInitialSync: skipInitTrue(),
			DrbdOptions: map[string]string{
				"port":    "7000",
				"node-id": "0",
				"address": "10.0.0.1",
				"minor":   "1000",
			},
		},
	})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}

	// The clearer MUST NOT fire — kernel still Diskless means the
	// stamp is doing its job. A regression here would re-attempt
	// the attach the observer just detached for.
	if calls := clearer.Calls(); len(calls) != 0 {
		t.Errorf("expected NO ClearSkipDisk calls when kernel is still Diskless; got %v", calls)
	}
}

// TestApplyAutoMkfsStorageOnlyFormatsRawDevice pins the linstor-csi
// "local" SC contract: a Resource whose LayerStack=["STORAGE"]
// carries a `FileSystem/Type` prop (set by linstor-csi's
// reconcileResourceDefinition on the RD, see pkg/client/linstor.go
// lines 1602-1607 in linstor-csi v1.10.1) must get mkfs run on the
// raw LV path before the kubelet's `fsck` reaches it. linstor-csi
// v1.10.1's NodePublishVolume does `fsck` + plain `mount(2)` (no
// FormatAndMount fallback — see pkg/client/linstor.go lines
// 2287-2293), so satellite-side mkfs is the only place the filesystem
// can land on a CSI-provisioned local PVC.
//
// Before Bug 311 follow-up: the auto-mkfs path was wired only inside
// runAutoPromote → runAutoMkfs → and runAutoPromote ran exclusively
// from applyDRBD. Storage-only resources bypassed applyDRBD entirely
// (TestApplySkipsDRBDWhenLayerStackOmits proves the bypass), so
// FileSystem/Type was silently ignored and the kubelet's fsck failed
// with exit 8 (Bad magic number).
func TestApplyAutoMkfsStorageOnlyFormatsRawDevice(t *testing.T) {
	dir := t.TempDir()
	fx := storage.NewFakeExec()
	expectBlankMkfsTarget(fx, "/dev/vg/pvc-local_00000")

	// lvExists probe (lvcreate idempotency check).
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-local_00000",
		storage.FakeResponse{Stdout: []byte("")})
	// VolumeStatus query → must surface a non-empty DevicePath so the
	// new storage-only mkfs path has something to format. Reports the
	// LV path applyStorage records into the devices map.
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings --separator | -o lv_path,lv_size --units k --nosuffix vg/pvc-local_00000",
		storage.FakeResponse{Stdout: []byte("/dev/vg/pvc-local_00000|1048576\n")})

	thin := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "tp"}, fx)
	rec := satellite.NewReconciler(satellite.ReconcilerConfig{
		Providers: map[string]storage.Provider{"data": thin},
		Adm:       drbd.NewAdm(fx),
		Exec:      fx,
		StateDir:  dir,
		NodeName:  "n1",
	})

	dr := []*intent.DesiredResource{
		{
			Name:     "pvc-local",
			NodeName: "n1",
			Volumes: []*intent.DesiredVolume{
				{VolumeNumber: 0, SizeKib: 1024 * 1024, StoragePool: "data"},
			},
			Props: map[string]string{
				"FileSystem/Type": "ext4",
			},
			LayerStack:  []string{"STORAGE"},
			DrbdOptions: map[string]string{},
			// Created empty by blockstor: only such a replica is formatted.
			SkipInitialSync: skipInitTrue(),
		},
	}

	_, err := rec.Apply(t.Context(), dr)
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}

	lines := fx.CommandLines()

	count := func(needle string) int {
		n := 0

		for _, line := range lines {
			if strings.Contains(line, needle) {
				n++
			}
		}

		return n
	}

	if count("mkfs.ext4 /dev/vg/pvc-local_00000") != 1 {
		t.Errorf("expected mkfs.ext4 against the raw LV path exactly once; got %v", lines)
	}

	for _, line := range lines {
		if strings.HasPrefix(line, "drbdadm ") || strings.HasPrefix(line, "drbdsetup ") {
			t.Errorf("storage-only stack must NOT touch DRBD; saw %q in %v", line, lines)
		}
	}

	markerPath := filepath.Join(dir, "pvc-local.mkfs.done")
	if _, statErr := os.Stat(markerPath); statErr != nil {
		t.Errorf("mkfs.done marker: want present after storage-only apply, got stat err %v", statErr)
	}

	// Second apply: marker present → mkfs MUST NOT re-run (data-loss
	// guard parity with the DRBD path).
	fx.Reset()
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-local_00000",
		storage.FakeResponse{Stdout: []byte("pvc-local_00000\n")})
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings --separator | -o lv_path,lv_size --units k --nosuffix vg/pvc-local_00000",
		storage.FakeResponse{Stdout: []byte("/dev/vg/pvc-local_00000|1048576\n")})

	_, err = rec.Apply(t.Context(), dr)
	if err != nil {
		t.Fatalf("Apply (2nd): %v", err)
	}

	for _, line := range fx.CommandLines() {
		if strings.HasPrefix(line, "mkfs.") {
			t.Errorf("idempotent reconcile must NOT re-run mkfs; saw %q", line)
		}
	}
}

// TestApplyAutoMkfsStorageOnlySkipsWithoutFileSystemType pins the
// pure block-mode contract: a storage-only Resource without
// `FileSystem/Type` (raw-block PVC, the linstor-csi default for
// `volumeMode: Block`) must not get mkfs run on its lower disk —
// the consumer Pod opens the device directly and any filesystem
// header would corrupt its on-disk layout.
func TestApplyAutoMkfsStorageOnlySkipsWithoutFileSystemType(t *testing.T) {
	dir := t.TempDir()
	fx := storage.NewFakeExec()
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-block_00000",
		storage.FakeResponse{Stdout: []byte("")})
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings --separator | -o lv_path,lv_size --units k --nosuffix vg/pvc-block_00000",
		storage.FakeResponse{Stdout: []byte("/dev/vg/pvc-block_00000|1048576\n")})

	thin := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "tp"}, fx)
	rec := satellite.NewReconciler(satellite.ReconcilerConfig{
		Providers: map[string]storage.Provider{"data": thin},
		Adm:       drbd.NewAdm(fx),
		Exec:      fx,
		StateDir:  dir,
		NodeName:  "n1",
	})

	_, err := rec.Apply(t.Context(), []*intent.DesiredResource{
		{
			Name:     "pvc-block",
			NodeName: "n1",
			Volumes: []*intent.DesiredVolume{
				{VolumeNumber: 0, SizeKib: 1024 * 1024, StoragePool: "data"},
			},
			LayerStack:  []string{"STORAGE"},
			DrbdOptions: map[string]string{},
		},
	})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}

	for _, line := range fx.CommandLines() {
		if strings.HasPrefix(line, "mkfs.") {
			t.Errorf("no FileSystem/Type on a block-mode storage-only RD → no mkfs expected; saw %q", line)
		}
	}

	markerPath := filepath.Join(dir, "pvc-block.mkfs.done")
	if _, statErr := os.Stat(markerPath); statErr == nil {
		t.Errorf("mkfs.done marker: want absent for block-mode storage-only, got present at %s", markerPath)
	}
}

// TestApplyAutoMkfsStorageOnlySkipsDisklessReplica pins the diskless
// guard for the storage-only path. A diskless replica with
// LayerStack=["STORAGE"] is a degenerate config — applyStorageIfDiskful
// returns an empty devices map without provisioning anything, and
// the new runStorageOnlyMkfs early-return for diskless ensures we
// don't attempt to mkfs a nonexistent device path. Mirrors the
// DRBD-path TestApplyAutoMkfsSkipsDisklessReplica contract.
func TestApplyAutoMkfsStorageOnlySkipsDisklessReplica(t *testing.T) {
	dir := t.TempDir()
	fx := storage.NewFakeExec()

	rec := satellite.NewReconciler(satellite.ReconcilerConfig{
		Providers: map[string]storage.Provider{},
		Adm:       drbd.NewAdm(fx),
		Exec:      fx,
		StateDir:  dir,
		NodeName:  "n1",
	})

	_, err := rec.Apply(t.Context(), []*intent.DesiredResource{
		{
			Name:     "pvc-diskless-local",
			NodeName: "n1",
			Flags:    []string{"DISKLESS"},
			Volumes: []*intent.DesiredVolume{
				{VolumeNumber: 0, SizeKib: 1024 * 1024, StoragePool: "data"},
			},
			Props: map[string]string{
				"FileSystem/Type": "ext4",
			},
			LayerStack:  []string{"STORAGE"},
			DrbdOptions: map[string]string{},
		},
	})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}

	for _, line := range fx.CommandLines() {
		if strings.HasPrefix(line, "mkfs.") {
			t.Errorf("DISKLESS storage-only replica must skip mkfs; saw %q", line)
		}
	}
}

// indexOfSetGI finds the first drbdmeta set-gi on a backing device of rd's
// first volume. drbdmeta is given `-` for the device, so the volume shows
// only in the backing device path.
func indexOfSetGI(calls []string, rd string) int {
	for i, c := range calls {
		if strings.HasPrefix(c, "drbdmeta --force - v09 ") && strings.Contains(c, rd+"_00000") &&
			strings.Contains(c, " internal set-gi ") {
			return i
		}
	}

	return -1
}

// TestApplyDisklessDevicePathFollowsResourceMinor: a diskless replica
// still has a DRBD device the consumer opens, which is the whole point of
// attaching it. linstor-csi reads that path off the volume right after
// make-available creates the replica and refuses to publish without it.
// A volume with no minor of its own takes the resource's plus its number.
func TestApplyDisklessDevicePathFollowsResourceMinor(t *testing.T) {
	dir := t.TempDir()
	fx := storage.NewFakeExec()

	rec := satellite.NewReconciler(satellite.ReconcilerConfig{
		Providers: map[string]storage.Provider{},
		Adm:       drbd.NewAdm(fx),
		StateDir:  dir,
		NodeName:  "n1",
	})

	results, err := rec.Apply(t.Context(), []*intent.DesiredResource{
		{
			Name:     "pvc-1",
			NodeName: "n1",
			Flags:    []string{"DISKLESS"},
			Volumes: []*intent.DesiredVolume{
				{VolumeNumber: 0, SizeKib: 1024 * 1024},
				{VolumeNumber: 1, SizeKib: 1024 * 1024},
			},
			DrbdOptions: map[string]string{
				"port":    "7000",
				"node-id": "0",
				"address": "10.0.0.1",
				"minor":   "1000",
			},
		},
	})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}

	if len(results) != 1 || !results[0].GetOk() {
		t.Fatalf("Apply results = %+v, want one ok result", results)
	}

	got := map[int32]string{}
	for _, v := range results[0].GetVolumes() {
		got[v.GetVolumeNumber()] = v.GetDevicePath()
	}

	want := map[int32]string{0: "/dev/drbd1000", 1: "/dev/drbd1001"}
	if !maps.Equal(got, want) {
		t.Errorf("diskless volume device paths = %v, want %v", got, want)
	}
}

// poolWaitFixture is a reconciler with one thin pool, for the tests of
// a diskful replica whose volumes name no pool.
func poolWaitFixture(t *testing.T, dwell time.Duration) (*satellite.Reconciler, *storage.FakeExec) {
	t.Helper()

	fx := storage.NewFakeExec()
	thin := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "tp"}, fx)

	return satellite.NewReconciler(satellite.ReconcilerConfig{
		Providers:           map[string]storage.Provider{"thin1": thin},
		Adm:                 drbd.NewAdm(fx),
		StateDir:            t.TempDir(),
		NodeName:            "n1",
		UnresolvedPoolDwell: dwell,
	}), fx
}

func poolWaitReplica(pools ...string) *intent.DesiredResource {
	dr := &intent.DesiredResource{
		Name:            "pvc-pool-wait",
		NodeName:        "n1",
		SkipInitialSync: skipInitTrue(),
		DrbdOptions: map[string]string{
			"port": "7000", "node-id": "0", "address": "10.0.0.1", "minor": "1000",
		},
	}

	for i, pool := range pools {
		dr.Volumes = append(dr.Volumes, &intent.DesiredVolume{
			VolumeNumber: int32(i), SizeKib: 1024 * 1024, StoragePool: pool,
		})
	}

	return dr
}

func applyOneResult(t *testing.T, rec *satellite.Reconciler, dr *intent.DesiredResource) *intent.ResourceApplyResult {
	t.Helper()

	results, err := rec.Apply(t.Context(), []*intent.DesiredResource{dr})
	if err != nil {
		t.Fatalf("Apply outer error: %v", err)
	}

	if len(results) != 1 {
		t.Fatalf("results: got %d, want 1", len(results))
	}

	return results[0]
}

// A diskful replica created or promoted without a pool keeps none:
// nothing on the controller side fills one in later. Its wait for the
// pool is bounded, and past it the apply fails and says how to name
// the pool, so the operator gets the ApplyFailed Warning and the
// back-off instead of a wait that never ends.
func TestApplyWithoutAPoolFailsOnceTheWaitIsOver(t *testing.T) {
	const dwell = 20 * time.Millisecond

	rec, fx := poolWaitFixture(t, dwell)

	first := applyOneResult(t, rec, poolWaitReplica(""))
	if first.GetOk() || !first.GetWaitingForController() {
		t.Fatalf("first pass Ok=%v WaitingForController=%v (%q); want a wait",
			first.GetOk(), first.GetWaitingForController(), first.GetMessage())
	}

	time.Sleep(2 * dwell)

	late := applyOneResult(t, rec, poolWaitReplica(""))
	if late.GetOk() || late.GetWaitingForController() {
		t.Fatalf("pass past the wait Ok=%v WaitingForController=%v (%q); want a failed apply",
			late.GetOk(), late.GetWaitingForController(), late.GetMessage())
	}

	if !strings.Contains(late.GetMessage(), "--storage-pool") {
		t.Errorf("failure %q does not say how to name the pool", late.GetMessage())
	}

	if lines := fx.CommandLines(); len(lines) != 0 {
		t.Errorf("a replica without a pool ran %v; want nothing run", lines)
	}
}

// The wait is per spell without a pool: once a pass sees the pool, a
// later pass without one waits afresh rather than failing on the time
// the earlier wait had run up.
func TestAPoolThatArrivedEndsTheWait(t *testing.T) {
	const dwell = 50 * time.Millisecond

	rec, _ := poolWaitFixture(t, dwell)

	applyOneResult(t, rec, poolWaitReplica(""))
	time.Sleep(2 * dwell)
	applyOneResult(t, rec, poolWaitReplica("thin1"))

	again := applyOneResult(t, rec, poolWaitReplica(""))
	if again.GetOk() || !again.GetWaitingForController() {
		t.Fatalf("pass after the pool was seen Ok=%v WaitingForController=%v (%q); want a fresh wait",
			again.GetOk(), again.GetWaitingForController(), again.GetMessage())
	}
}

// A replica one of whose volumes has its pool and another not yet
// touches no storage while it waits: materialising volume 0 alone
// would leave a half-built replica behind a wait that may end in a
// failure.
func TestAReplicaWithAVolumeWithoutAPoolTouchesNoStorage(t *testing.T) {
	rec, fx := poolWaitFixture(t, 0)

	result := applyOneResult(t, rec, poolWaitReplica("thin1", ""))
	if result.GetOk() || !result.GetWaitingForController() {
		t.Fatalf("result Ok=%v WaitingForController=%v (%q); want a wait",
			result.GetOk(), result.GetWaitingForController(), result.GetMessage())
	}

	if lines := fx.CommandLines(); len(lines) != 0 {
		t.Errorf("a replica with a volume without a pool ran %v; want nothing run", lines)
	}
}
