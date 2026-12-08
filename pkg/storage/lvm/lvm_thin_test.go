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

package lvm_test

import (
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/cozystack/blockstor/pkg/storage"
	"github.com/cozystack/blockstor/pkg/storage/lvm"
)

// TestThinKind: the provider declares the upstream LINSTOR provider kind
// name verbatim so it round-trips through the StoragePool CRD.
func TestThinKind(t *testing.T) {
	p := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "thinpool"}, storage.NewFakeExec())
	if got := p.Kind(); got != "LVM_THIN" {
		t.Errorf("Kind: got %q, want LVM_THIN", got)
	}
}

// TestThinCreateVolumeIssuesLvcreate pins the create command shape.
// Anyone refactoring lvcreate args will see this test fail and need to
// update it deliberately.
func TestThinCreateVolumeIssuesLvcreate(t *testing.T) {
	fx := storage.NewFakeExec()
	// Idempotency check: pretend the volume does not exist yet.
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-1_00000",
		storage.FakeResponse{Stdout: []byte("")})

	p := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "thinpool"}, fx)

	err := p.CreateVolume(t.Context(), storage.Volume{
		ResourceName: "pvc-1",
		VolumeNumber: 0,
		SizeKib:      1024 * 1024, // 1 GiB
	})
	if err != nil {
		t.Fatalf("CreateVolume: %v", err)
	}

	want := "lvcreate --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --thin --virtualsize 1048576k --name pvc-1_00000 vg/thinpool"
	if !slices.Contains(fx.CommandLines(), want) {
		t.Errorf("expected %q in calls; got %v", want, fx.CommandLines())
	}
}

// TestThinCreateVolumeGrossSizeRounding pins the size the provider asks
// LVM for: the size in KiB, which LVM rounds up to a whole extent of the
// volume group, the unit LINSTOR rounds an LVM volume up to. Rounded to
// whole MiB first, a lower disk sized for DRBD metadata came out larger
// than LINSTOR makes it wherever the extent is under a MiB.
//
// The floor keeps a zero request from reaching lvcreate as a 0-extent
// volume the LVM CLI would reject.
func TestThinCreateVolumeGrossSizeRounding(t *testing.T) {
	cases := []struct {
		name    string
		sizeKib int64
		wantArg string
	}{
		{"1GiB-aligned", 1024 * 1024, "1048576k"},
		{"100MiB-aligned", 100 * 1024, "102400k"},
		{"metadata-sized-lower-disk", 1048836, "1048836k"},
		{"odd-subMiB", 1500, "1500k"},
		{"zero-hits-floor", 0, "1k"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fx := storage.NewFakeExec()
			fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-1_00000",
				storage.FakeResponse{Stdout: []byte("")})

			p := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "thinpool"}, fx)

			err := p.CreateVolume(t.Context(), storage.Volume{
				ResourceName: "pvc-1",
				VolumeNumber: 0,
				SizeKib:      tc.sizeKib,
			})
			if err != nil {
				t.Fatalf("CreateVolume: %v", err)
			}

			want := "lvcreate --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --thin --virtualsize " +
				tc.wantArg + " --name pvc-1_00000 vg/thinpool"
			if !slices.Contains(fx.CommandLines(), want) {
				t.Errorf("size_kib=%d expected lvcreate %q; got %v",
					tc.sizeKib, want, fx.CommandLines())
			}
		})
	}
}

// TestThinCreateVolumeIdempotent: if the LV already exists, no lvcreate
// is issued. Reconcile loops re-call CreateVolume; this is what makes
// them safe.
func TestThinCreateVolumeIdempotent(t *testing.T) {
	fx := storage.NewFakeExec()
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-1_00000",
		storage.FakeResponse{Stdout: []byte("pvc-1_00000\n")})

	p := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "thinpool"}, fx)

	err := p.CreateVolume(t.Context(), storage.Volume{
		ResourceName: "pvc-1",
		VolumeNumber: 0,
		SizeKib:      1024 * 1024,
	})
	if err != nil {
		t.Fatalf("CreateVolume: %v", err)
	}

	for _, line := range fx.CommandLines() {
		if line == "lvcreate" || (len(line) > 9 && line[:9] == "lvcreate --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } ") {
			t.Errorf("idempotent CreateVolume issued lvcreate: %s", line)
		}
	}
}

// TestThinDeleteVolume: lvremove gets called with -f.
func TestThinDeleteVolume(t *testing.T) {
	fx := storage.NewFakeExec()
	// Pretend the LV exists so Delete actually fires.
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-1_00000",
		storage.FakeResponse{Stdout: []byte("pvc-1_00000\n")})

	p := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "thinpool"}, fx)

	err := p.DeleteVolume(t.Context(), storage.Volume{
		ResourceName: "pvc-1",
		VolumeNumber: 0,
	})
	if err != nil {
		t.Fatalf("DeleteVolume: %v", err)
	}

	want := "lvremove --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --force vg/pvc-1_00000"
	if !slices.Contains(fx.CommandLines(), want) {
		t.Errorf("expected %q in calls; got %v", want, fx.CommandLines())
	}
}

// TestThinDeleteVolumeIdempotent: missing LV → swallow, no lvremove.
func TestThinDeleteVolumeIdempotent(t *testing.T) {
	fx := storage.NewFakeExec()
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-1_00000",
		storage.FakeResponse{Stdout: []byte("")})

	p := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "thinpool"}, fx)

	err := p.DeleteVolume(t.Context(), storage.Volume{
		ResourceName: "pvc-1",
		VolumeNumber: 0,
	})
	if err != nil {
		t.Fatalf("DeleteVolume on missing: got %v, want nil", err)
	}

	for _, line := range fx.CommandLines() {
		if len(line) > 9 && line[:9] == "lvremove --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } " {
			t.Errorf("idempotent DeleteVolume issued lvremove: %s", line)
		}
	}
}

// TestThinVolumeStatusParsesLvs: the provider parses lvs output and
// returns DevicePath + sizes.
func TestThinVolumeStatusParsesLvs(t *testing.T) {
	fx := storage.NewFakeExec()
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings --separator | -o lv_path,lv_size --units k --nosuffix vg/pvc-1_00000",
		storage.FakeResponse{Stdout: []byte("/dev/vg/pvc-1_00000|1048576.00\n")})

	p := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "thinpool"}, fx)

	got, err := p.VolumeStatus(t.Context(), storage.Volume{
		ResourceName: "pvc-1",
		VolumeNumber: 0,
	})
	if err != nil {
		t.Fatalf("VolumeStatus: %v", err)
	}

	if got.DevicePath != "/dev/vg/pvc-1_00000" {
		t.Errorf("DevicePath: got %q", got.DevicePath)
	}

	if got.AllocatedKib != 1048576 {
		t.Errorf("AllocatedKib: got %d, want 1048576", got.AllocatedKib)
	}

	if got.State != "PROVISIONED" {
		t.Errorf("State: got %q, want PROVISIONED", got.State)
	}
}

// TestThinVolumeStatusMissing: empty lvs output → NOT_PROVISIONED.
func TestThinVolumeStatusMissing(t *testing.T) {
	fx := storage.NewFakeExec()
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings --separator | -o lv_path,lv_size --units k --nosuffix vg/pvc-1_00000",
		storage.FakeResponse{Stdout: []byte("")})

	p := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "thinpool"}, fx)

	got, err := p.VolumeStatus(t.Context(), storage.Volume{
		ResourceName: "pvc-1",
		VolumeNumber: 0,
	})
	if err != nil {
		t.Fatalf("VolumeStatus: %v", err)
	}

	if got.State != "NOT_PROVISIONED" {
		t.Errorf("State: got %q, want NOT_PROVISIONED", got.State)
	}

	if got.DevicePath != "" {
		t.Errorf("DevicePath: got %q, want empty", got.DevicePath)
	}
}

// TestThinPoolStatusParsesVgsLvs: PoolStatus reports free + total + can-snap.
func TestThinPoolStatusParsesVgsLvs(t *testing.T) {
	fx := storage.NewFakeExec()
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings --separator | -o lv_size,data_percent,lv_attr --units k --nosuffix vg/thinpool",
		storage.FakeResponse{Stdout: []byte("104857600.00|25.00|twi-aotz--\n")})

	p := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "thinpool"}, fx)

	got, err := p.PoolStatus(t.Context())
	if err != nil {
		t.Fatalf("PoolStatus: %v", err)
	}

	if got.TotalCapacityKib != 104857600 {
		t.Errorf("TotalCapacityKib: got %d", got.TotalCapacityKib)
	}

	wantFree := int64(104857600 - (104857600 * 25 / 100))
	if got.FreeCapacityKib != wantFree {
		t.Errorf("FreeCapacityKib: got %d, want %d", got.FreeCapacityKib, wantFree)
	}

	if !got.SupportsSnapshots {
		t.Errorf("SupportsSnapshots: got false, want true")
	}
}

// TestThinPoolStatusNearFull pins the free_capacity computation on a
// thin pool driven to ~99% used — the exact regime the
// observability-capacity-correlation e2e exercises. The thinpool DATA
// area free is lv_size * (100 - data_percent) / 100, NOT the virtual
// free of any thin volume. lvs emits the lv_size with a fractional
// ".00" tail under `--units k`; with `--nosuffix` it's a bare float
// that strconv.ParseFloat reads correctly.
//
// Regression guard: the e2e's Level-3 reference once stripped the '.'
// from "13631488.00", inflating lv_size 100x (→ 1.27 TiB) and so
// reporting ~10 GiB "free" on a 95%-full 13 GiB pool while this code
// (correctly) reported ~100 MiB. This test pins the correct ~100 MiB
// so any drift in the product computation fails here too.
func TestThinPoolStatusNearFull(t *testing.T) {
	fx := storage.NewFakeExec()
	// 13 GiB thinpool data LV (13631488 KiB) at 99.25% allocated —
	// the shape `lvs --units k --nosuffix` actually emits.
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings --separator | -o lv_size,data_percent,lv_attr --units k --nosuffix vg/thinpool",
		storage.FakeResponse{Stdout: []byte("13631488.00|99.25|twi-aotz--\n")})

	p := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "thinpool"}, fx)

	got, err := p.PoolStatus(t.Context())
	if err != nil {
		t.Fatalf("PoolStatus: %v", err)
	}

	if got.TotalCapacityKib != 13631488 {
		t.Errorf("TotalCapacityKib: got %d, want 13631488", got.TotalCapacityKib)
	}

	// PoolStatus computes free = total - int64(total*pct/100):
	//   used = int64(13631488 * 99.25 / 100) = int64(13529251.36) = 13529251
	//   free = 13631488 - 13529251 = 102237 KiB (~99.8 MiB).
	wantFree := int64(102237)
	if got.FreeCapacityKib != wantFree {
		t.Errorf("FreeCapacityKib: got %d KiB (%d MiB), want %d KiB (~100 MiB)",
			got.FreeCapacityKib, got.FreeCapacityKib/1024, wantFree)
	}

	// Sanity: a near-full pool must report well under 1 GiB free, never
	// the multi-GiB number the broken lvs-parse decimal-strip produced.
	if got.FreeCapacityKib > 1024*1024 {
		t.Errorf("FreeCapacityKib %d KiB > 1 GiB on a 99%%-full pool — capacity probe inflated",
			got.FreeCapacityKib)
	}
}

// TestThinCreateSnapshot uses lvcreate -s.
func TestThinCreateSnapshot(t *testing.T) {
	fx := storage.NewFakeExec()
	p := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "thinpool"}, fx)

	err := p.CreateSnapshot(t.Context(), storage.Snapshot{
		ResourceName: "pvc-1",
		SnapshotName: "snap-1",
	})
	if err != nil {
		t.Fatalf("CreateSnapshot: %v", err)
	}

	// LV layout: snapshot taken of the resource's volume 0.
	want := "lvcreate --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --snapshot --name pvc-1_snap-1_00000 vg/pvc-1_00000"
	if !slices.Contains(fx.CommandLines(), want) {
		t.Errorf("expected %q in calls; got %v", want, fx.CommandLines())
	}
}

// TestThinRestoreVolumeFromSnapshotIssuesThinSnapshotLvcreate is the
// BUG-043 regression pin. The clone / snapshot-restore seed path on
// LVM-thin must drive a plain thin-snapshot `lvcreate --snapshot
// --setactivationskip n --activate y --name <tgt> <vg>/<src-snap>` —
// the original code emitted a `--kernel` token, which is NOT a valid
// lvcreate option (`lvcreate: unrecognized option '--kernel'`, exit 3)
// on LVM >= 2.03. With that flag the destination backing LV was never
// created, so DRBD never came up and clone/restore onto LVM-thin pools
// never converged to UpToDate. The negative assertion (no `--kernel`)
// is load-bearing; the positive assertion pins the activation
// semantics so the cloned LV is actually usable (skip-activation
// cleared, activated).
func TestThinRestoreVolumeFromSnapshotIssuesThinSnapshotLvcreate(t *testing.T) {
	fx := storage.NewFakeExec()
	// Target LV not yet present → restore proceeds past the
	// idempotency short-circuit.
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-2_00000",
		storage.FakeResponse{Stdout: []byte("")})
	// Source snapshot LV exists → clone source is found.
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-1_snap-1_00000",
		storage.FakeResponse{Stdout: []byte("  pvc-1_snap-1_00000")})

	p := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "thinpool"}, fx)

	err := p.RestoreVolumeFromSnapshot(t.Context(),
		storage.Volume{ResourceName: "pvc-2", VolumeNumber: 0},
		storage.Snapshot{ResourceName: "pvc-1", SnapshotName: "snap-1"})
	if err != nil {
		t.Fatalf("RestoreVolumeFromSnapshot: %v", err)
	}

	want := "lvcreate --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --snapshot --setactivationskip n --activate y --name pvc-2_00000 vg/pvc-1_snap-1_00000"
	if !slices.Contains(fx.CommandLines(), want) {
		t.Errorf("expected %q in calls; got %v", want, fx.CommandLines())
	}

	// BUG-043: no lvcreate invocation may carry the invalid `--kernel`
	// flag — it makes LVM >= 2.03 reject the command with exit 3.
	for _, line := range fx.CommandLines() {
		if strings.HasPrefix(line, "lvcreate ") && strings.Contains(line, "--kernel") {
			t.Errorf("BUG-043: thin restore lvcreate must NOT pass the invalid "+
				"--kernel flag; got %q", line)
		}
	}
}

// TestThinExecError surfaces the wrapped exec error verbatim.
func TestThinExecError(t *testing.T) {
	fx := storage.NewFakeExec()
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-1_00000",
		storage.FakeResponse{Stdout: []byte("")}) // not exists
	fx.Expect("lvcreate --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --thin --virtualsize 1048576k --name pvc-1_00000 vg/thinpool",
		storage.FakeResponse{Err: errLVCreateFailed})

	p := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "thinpool"}, fx)

	err := p.CreateVolume(t.Context(), storage.Volume{
		ResourceName: "pvc-1",
		VolumeNumber: 0,
		SizeKib:      1024 * 1024,
	})
	if !errors.Is(err, errLVCreateFailed) {
		t.Errorf("CreateVolume err: got %v, want wraps errLVCreateFailed", err)
	}
}

var errLVCreateFailed = errors.New("lvcreate: insufficient free space")

// TestThinResizeVolumeIssuesLvextend pins the lvextend command shape.
// CSI ControllerExpandVolume → REST PUT → reconciler ResizeVolume,
// so the wire-visible behaviour is "lvextend --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --size <newKiB>k
// vg/lv". Refactors that change the args will fail loudly here.
func TestThinResizeVolumeIssuesLvextend(t *testing.T) {
	fx := storage.NewFakeExec()
	p := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "thinpool"}, fx)

	err := p.ResizeVolume(t.Context(), storage.Volume{
		ResourceName: "pvc-1",
		VolumeNumber: 0,
		SizeKib:      2048 * 1024, // 2 GiB
	})
	if err != nil {
		t.Fatalf("ResizeVolume: %v", err)
	}

	// Bug 305: the udev-less activation section shares the SINGLE
	// `--config` that also carries the device filter — a repeated
	// `--config` is rejected by the LVM CLI.
	want := "lvextend --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } activation { udev_sync=0 udev_rules=0 } --size 2097152k vg/pvc-1_00000"
	if !slices.Contains(fx.CommandLines(), want) {
		t.Errorf("expected %q; got %v", want, fx.CommandLines())
	}
}

// TestThinDeleteSnapshot pins the snapshot teardown command shape.
// `lvremove --force <vg>/<rd>_<snap>_00000` matches what upstream
// LINSTOR's LVM_THIN snapshot delete drives.
func TestThinDeleteSnapshot(t *testing.T) {
	fx := storage.NewFakeExec()
	// Pretend the snapshot LV exists so DeleteSnapshot actually
	// proceeds past the missing-LV idempotency short-circuit.
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-1_snap-1_00000",
		storage.FakeResponse{Stdout: []byte("pvc-1_snap-1_00000\n")})

	p := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "tp"}, fx)

	err := p.DeleteSnapshot(t.Context(), storage.Snapshot{
		ResourceName: "pvc-1",
		SnapshotName: "snap-1",
	})
	if err != nil {
		t.Fatalf("DeleteSnapshot: %v", err)
	}

	want := "lvremove --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --force vg/pvc-1_snap-1_00000"
	if !slices.Contains(fx.CommandLines(), want) {
		t.Errorf("expected %q; got %v", want, fx.CommandLines())
	}
}

// TestThinPoolStatusEmptyOutput: empty `lvs` output → "thin pool not
// found" error rather than panic. Matches the satellite's expected
// fail-loud path on a misconfigured pool name.
//
// Issue 74 follow-up: the error message MUST contain "not found"
// because the satellite's writeCapacity loop relies on it as the
// "pool absent" signal that flips Status.PoolMissing=true.
func TestThinPoolStatusEmptyOutput(t *testing.T) {
	fx := storage.NewFakeExec()
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings --separator | -o lv_size,data_percent,lv_attr --units k --nosuffix vg/missing",
		storage.FakeResponse{Stdout: []byte("")})

	p := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "missing"}, fx)

	_, err := p.PoolStatus(t.Context())
	if err == nil {
		t.Fatalf("expected error on empty lvs output")
	}

	if !strings.Contains(err.Error(), "not found") {
		t.Errorf("error message should mention %q to mark the pool absent; got %q",
			"not found", err.Error())
	}
}

// TestThinPoolStatusBadColumns: malformed `lvs` output → parse
// error, not a slice-out-of-bounds panic.
func TestThinPoolStatusBadColumns(t *testing.T) {
	fx := storage.NewFakeExec()
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings --separator | -o lv_size,data_percent,lv_attr --units k --nosuffix vg/tp",
		storage.FakeResponse{Stdout: []byte("only-one-col\n")})

	p := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "tp"}, fx)

	_, err := p.PoolStatus(t.Context())
	if err == nil {
		t.Errorf("expected error on malformed lvs output")
	}
}

// TestThinPoolStatusBadDataPercent: well-shaped output but the
// data_percent column is non-numeric (lvs does this for inactive
// thin pools). Surfaces a wrapped ParseFloat error rather than a
// panic on float coercion.
func TestThinPoolStatusBadDataPercent(t *testing.T) {
	fx := storage.NewFakeExec()
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings --separator | -o lv_size,data_percent,lv_attr --units k --nosuffix vg/tp",
		storage.FakeResponse{Stdout: []byte("104857600.00|inactive|twi-aotz--\n")})

	p := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "tp"}, fx)

	_, err := p.PoolStatus(t.Context())
	if err == nil {
		t.Errorf("expected ParseFloat error on non-numeric data_percent")
	}
}

// TestThinPoolStatusGarbageFromLvs pins the parse-error wrap on the
// thin pool's capacity calculation: when lvs emits a non-numeric
// fragment (LVM-side bug, locale issue, garbled pipe), the
// PoolStatus call must surface it as a wrapped error rather than
// crash or return zero. Reaches the parseFloatToInt64 error branch
// (which previously sat at 75%).
func TestThinPoolStatusGarbageFromLvs(t *testing.T) {
	fx := storage.NewFakeExec()
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings --separator | -o lv_size,data_percent,lv_attr --units k --nosuffix vg/thinpool",
		storage.FakeResponse{Stdout: []byte("not-a-number|25.00|twi-aotz--\n")})

	p := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "thinpool"}, fx)

	_, err := p.PoolStatus(t.Context())
	if err == nil {
		t.Fatalf("PoolStatus on garbage lvs output: got nil, want parse error")
	}
}

// TestThinCreateSnapshotErrorWraps: lvcreate -s failure must
// surface with the "lvcreate --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } -s" wrap keyword for operator grep.
func TestThinCreateSnapshotErrorWraps(t *testing.T) {
	fx := storage.NewFakeExec()
	fx.Expect("lvcreate --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --snapshot --name pvc-1_snap-1_00000 vg/pvc-1_00000",
		storage.FakeResponse{Err: errLVMCmdFailed})

	p := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "thinpool"}, fx)

	err := p.CreateSnapshot(t.Context(), storage.Snapshot{
		ResourceName: "pvc-1",
		SnapshotName: "snap-1",
	})
	if err == nil {
		t.Fatalf("CreateSnapshot: got nil, want error")
	}

	if !strings.Contains(err.Error(), "lvcreate -s") {
		t.Errorf("wrap: %q must contain \"lvcreate -s\"", err.Error())
	}
}

// TestThinDeleteSnapshotErrorWraps: lvremove on a snapshot LV must
// surface with the "lvremove --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } -f" wrap keyword.
func TestThinDeleteSnapshotErrorWraps(t *testing.T) {
	fx := storage.NewFakeExec()
	// Snapshot LV exists so DeleteSnapshot proceeds past the
	// missing-LV idempotency short-circuit and actually fires lvremove.
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --noheadings -o lv_name vg/pvc-1_snap-1_00000",
		storage.FakeResponse{Stdout: []byte("pvc-1_snap-1_00000\n")})
	fx.Expect("lvremove --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] use_devicesfile=0 } --force vg/pvc-1_snap-1_00000",
		storage.FakeResponse{Err: errLVMCmdFailed})

	p := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "thinpool"}, fx)

	err := p.DeleteSnapshot(t.Context(), storage.Snapshot{
		ResourceName: "pvc-1",
		SnapshotName: "snap-1",
	})
	if err == nil {
		t.Fatalf("DeleteSnapshot: got nil, want error")
	}

	if !strings.Contains(err.Error(), "lvremove -f") {
		t.Errorf("wrap: %q must contain \"lvremove -f\"", err.Error())
	}
}
