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
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/cozystack/blockstor/pkg/clonetransform"
	"github.com/cozystack/blockstor/pkg/drbd"
	"github.com/cozystack/blockstor/pkg/satellite"
	"github.com/cozystack/blockstor/pkg/storage"
)

// scratchProvider is a storage.Provider that restores every snapshot into
// /dev/scratch and records what it restored and deleted.
type scratchProvider struct {
	mu       sync.Mutex
	restored []string
	deleted  []string
	missing  bool
}

func (*scratchProvider) Kind() string { return "ZFS_THIN" }

func (*scratchProvider) PoolStatus(context.Context) (storage.PoolStatus, error) {
	return storage.PoolStatus{}, nil
}

func (*scratchProvider) CreateVolume(context.Context, storage.Volume) error { return nil }
func (*scratchProvider) ResizeVolume(context.Context, storage.Volume) error { return nil }

func (p *scratchProvider) DeleteVolume(_ context.Context, vol storage.Volume) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.deleted = append(p.deleted, vol.ResourceName)

	return nil
}

func (*scratchProvider) VolumeStatus(context.Context, storage.Volume) (storage.VolumeStatus, error) {
	return storage.VolumeStatus{DevicePath: "/dev/scratch", State: "PROVISIONED"}, nil
}

func (*scratchProvider) CreateSnapshot(context.Context, storage.Snapshot) error { return nil }
func (*scratchProvider) DeleteSnapshot(context.Context, storage.Snapshot) error { return nil }

func (p *scratchProvider) RestoreVolumeFromSnapshot(_ context.Context, target storage.Volume, snap storage.Snapshot) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.missing {
		return storage.ErrNotFound
	}

	p.restored = append(p.restored, snap.ResourceName+":"+snap.SnapshotName+"->"+target.ResourceName)

	return nil
}

const (
	transformDst = "/dev/drbd1000"
	sizeKib      = 1 << 20
)

func transformRig(t *testing.T, spec clonetransform.Spec) (*storage.FakeExec, *scratchProvider, *satellite.CloneTransformJob, *satellite.Reconciler) {
	t.Helper()

	fx := storage.NewFakeExec()
	fx.Expect("blockdev --getsize64 /dev/scratch", storage.FakeResponse{Stdout: []byte(strconv.Itoa(sizeKib*1024 + 4<<20))})
	fx.Expect("blkid --probe --output export "+transformDst, storage.FakeResponse{Err: storage.FakeExitError{Code: 2}})

	for _, name := range []string{"bsxf-job1-0-src", "bsxf-job1-0-dst"} {
		fx.Expect("env DM_DISABLE_UDEV=1 cryptsetup status "+name, storage.FakeResponse{Err: storage.FakeExitError{Code: 4}})
	}

	provider := &scratchProvider{}

	rec := satellite.NewReconciler(satellite.ReconcilerConfig{
		Providers: map[string]storage.Provider{"data": provider},
		Adm:       drbd.NewAdm(fx),
		Exec:      fx,
		StateDir:  t.TempDir(),
		NodeName:  "n1",
	})

	spec.Job, spec.Node, spec.Snapshot = "job1", "n1", "pvc-src:clone-snap"

	job := &satellite.CloneTransformJob{
		Spec: spec, Target: "pvc-dst",
		Volume: []satellite.CloneTransformVolume{{
			Number: 0, Pool: "data", SourceSizeKib: sizeKib, TargetSizeKib: sizeKib, TargetDevice: transformDst,
		}},
		Keys: clonetransform.Keys{Source: []byte("source key"), Target: []byte("target key")},
	}

	if !spec.SourceLUKS {
		job.Keys.Source = nil
	}

	if !spec.TargetLUKS {
		job.Keys.Target = nil
	}

	return fx, provider, job, rec
}

func stdinOf(fx *storage.FakeExec, prefix string) (string, bool) {
	for i, line := range fx.CommandLines() {
		if strings.HasPrefix(line, prefix) {
			return fx.Stdins[i], true
		}
	}

	return "", false
}

// LUKS to LUKS: the snapshot is restored beside the target, its header
// opened read-only with the source key, a fresh header written on the
// target's DRBD device with the target key, the payload copied mapper to
// mapper as Primary, and everything released.
func TestRunCloneTransformLUKSToLUKS(t *testing.T) {
	t.Parallel()

	fx, provider, job, rec := transformRig(t, clonetransform.Spec{SourceLUKS: true, TargetLUKS: true, PBKDFMemoryKiB: 262144})

	err := rec.RunCloneTransform(t.Context(), job)
	if err != nil {
		t.Fatalf("RunCloneTransform: %v", err)
	}

	lines := fx.CommandLines()
	order := []string{
		"drbdadm primary pvc-dst",
		"env DM_DISABLE_UDEV=1 cryptsetup open --type luks2 --key-file - --readonly /dev/scratch bsxf-job1-0-src",
		"env DM_DISABLE_UDEV=1 cryptsetup luksFormat",
		"env DM_DISABLE_UDEV=1 cryptsetup open --type luks2 --key-file - " + transformDst + " bsxf-job1-0-dst",
		"dd if=/dev/mapper/bsxf-job1-0-src of=/dev/mapper/bsxf-job1-0-dst bs=4M count=" +
			strconv.Itoa(sizeKib*1024-clonetransform.HeaderBytes),
		"drbdadm secondary pvc-dst",
	}

	last := -1

	for _, want := range order {
		idx := slices.IndexFunc(lines, func(l string) bool { return strings.HasPrefix(l, want) })
		if idx <= last {
			t.Fatalf("%q missing or out of order in %q", want, lines)
		}

		last = idx
	}

	if got, _ := stdinOf(fx, order[1]); got != "source key" {
		t.Errorf("source open stdin %q", got)
	}

	if got, _ := stdinOf(fx, order[2]); got != "target key" {
		t.Errorf("format stdin %q", got)
	}

	for _, line := range lines {
		if strings.Contains(line, "source key") || strings.Contains(line, "target key") {
			t.Errorf("a key on argv: %q", line)
		}
	}

	if len(provider.restored) != 1 || provider.restored[0] != "pvc-src:clone-snap->bsxf-job1" ||
		len(provider.deleted) != 1 || provider.deleted[0] != "bsxf-job1" {
		t.Errorf("restored %v, deleted %v", provider.restored, provider.deleted)
	}
}

// Plain to LUKS copies the raw scratch device into the new header's
// mapper; LUKS to plain copies the source mapper onto the raw DRBD device.
func TestRunCloneTransformOneSidePlain(t *testing.T) {
	t.Parallel()

	fx, _, job, rec := transformRig(t, clonetransform.Spec{TargetLUKS: true})
	job.Volume[0].TargetSizeKib += clonetransform.ReserveBytes / 1024

	if err := rec.RunCloneTransform(t.Context(), job); err != nil {
		t.Fatalf("plain to LUKS: %v", err)
	}

	if !slices.ContainsFunc(fx.CommandLines(), func(l string) bool {
		return strings.HasPrefix(l, "dd if=/dev/scratch of=/dev/mapper/bsxf-job1-0-dst bs=4M count="+strconv.Itoa(sizeKib*1024)+" ")
	}) {
		t.Errorf("plain to LUKS ran %q", fx.CommandLines())
	}

	fx, _, job, rec = transformRig(t, clonetransform.Spec{SourceLUKS: true})

	if err := rec.RunCloneTransform(t.Context(), job); err != nil {
		t.Fatalf("LUKS to plain: %v", err)
	}

	if !slices.ContainsFunc(fx.CommandLines(), func(l string) bool {
		return strings.HasPrefix(l, "dd if=/dev/mapper/bsxf-job1-0-src of="+transformDst+" ")
	}) || slices.ContainsFunc(fx.CommandLines(), func(l string) bool { return strings.Contains(l, "luksFormat") }) {
		t.Errorf("LUKS to plain ran %q", fx.CommandLines())
	}
}

// A target too small for the payload is refused before anything is copied,
// and the scratch volume and the role are released.
func TestRunCloneTransformRefusesATargetTooSmall(t *testing.T) {
	t.Parallel()

	fx, provider, job, rec := transformRig(t, clonetransform.Spec{TargetLUKS: true})

	err := rec.RunCloneTransform(t.Context(), job)
	if err == nil || !strings.Contains(err.Error(), "the target takes") {
		t.Fatalf("too small: %v", err)
	}

	if slices.ContainsFunc(fx.CommandLines(), func(l string) bool { return strings.HasPrefix(l, "dd ") }) {
		t.Error("copied into a target too small")
	}

	if len(provider.deleted) != 1 || !slices.Contains(fx.CommandLines(), "drbdadm secondary pvc-dst") {
		t.Errorf("not released: deleted %v, ran %q", provider.deleted, fx.CommandLines())
	}
}

// A snapshot not on this node yet is storage.ErrNotFound, for the caller to
// wait on.
func TestRunCloneTransformWaitsForTheSnapshot(t *testing.T) {
	t.Parallel()

	_, provider, job, rec := transformRig(t, clonetransform.Spec{TargetLUKS: true})
	provider.missing = true

	err := rec.RunCloneTransform(t.Context(), job)
	if !strings.Contains(err.Error(), storage.ErrNotFound.Error()) {
		t.Fatalf("missing snapshot: %v", err)
	}
}

// The node takes one copy at a time unless told otherwise.
func TestCloneTransformSlots(t *testing.T) {
	t.Parallel()

	rec := satellite.NewReconciler(satellite.ReconcilerConfig{StateDir: t.TempDir(), NodeName: "n1"})

	release, ok := rec.TryCloneTransformSlot()
	if !ok {
		t.Fatal("no first slot")
	}

	if _, ok := rec.TryCloneTransformSlot(); ok {
		t.Fatal("a second copy got a slot")
	}

	release()

	if _, ok := rec.TryCloneTransformSlot(); !ok {
		t.Fatal("the slot did not come back")
	}
}
