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
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/cockroachdb/errors"

	"github.com/cozystack/blockstor/pkg/drbd"
	intent "github.com/cozystack/blockstor/pkg/satellite/intent"
	"github.com/cozystack/blockstor/pkg/storage"
	"github.com/cozystack/blockstor/pkg/storage/lvm"
)

type fixedFetcher struct{}

func (fixedFetcher) Fetch(context.Context, string, string, int32) (io.ReadCloser, string, error) {
	return io.NopCloser(strings.NewReader("data")), "n2", nil
}

// deviceVG is a fakeVG where the device check of the copy target runs for real,
// against device in place of the LV.
type deviceVG struct {
	fakeVG

	device string
	dd     int
}

func (d *deviceVG) RunWithStdin(ctx context.Context, _ io.Reader, name string, args ...string) ([]byte, error) {
	return d.Run(ctx, name, args...)
}

func (d *deviceVG) Run(ctx context.Context, name string, args ...string) ([]byte, error) {
	switch name {
	case "sh":
		script := strings.ReplaceAll(args[1], "seq 50", "seq 1")

		return exec.CommandContext(ctx, "sh", "-c", script, "sh", d.device).CombinedOutput() //nolint:wrapcheck // test double
	case "dd":
		d.dd++
	case "lvremove":
		delete(d.lvs, strings.TrimPrefix(args[len(args)-1], "vg/"))

		return nil, nil
	}

	return d.fakeVG.Run(ctx, name, args...)
}

// dd creates a regular file when the LV has no device node, for one because it
// was never activated, and overwrites one that is there. Neither is a clone.
func TestRestoreCopiesOnlyIntoABlockDevice(t *testing.T) {
	t.Parallel()

	const (
		target = "pvc-clone_00000"
		source = "pvc-src_snap-1_00000"
	)

	block := ""

	for _, candidate := range []string{"/dev/disk0", "/dev/vda", "/dev/sda", "/dev/loop0"} {
		if st, err := os.Stat(candidate); err == nil && st.Mode()&os.ModeDevice != 0 && st.Mode()&os.ModeCharDevice == 0 {
			block = candidate
		}
	}

	for _, thin := range []bool{true, false} {
		for _, file := range []bool{true, false} {
			name := map[bool]string{true: "thin receive", false: "thick"}[thin] + map[bool]string{true: ", regular file", false: ", nothing"}[file]
			t.Run(name, func(t *testing.T) {
				t.Parallel()

				vg := &deviceVG{fakeVG: fakeVG{lvs: map[string][]string{}}, device: filepath.Join(t.TempDir(), "lv")}

				if file {
					err := os.WriteFile(vg.device, []byte("old"), 0o600)
					if err != nil {
						t.Fatal(err)
					}
				}

				var prov storage.Provider = lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "thin"}, vg)
				if !thin {
					prov = lvm.NewThick(lvm.ThickConfig{VolumeGroup: "vg"}, vg)
					vg.lvs[source] = nil
				}

				fx := storage.NewFakeExec()
				fx.Expect("drbdsetup status pvc-clone --json", storage.FakeResponse{Stdout: []byte(`[{"node-id":0,"connections":[]}]`)})

				rec := NewReconciler(ReconcilerConfig{
					Providers: map[string]storage.Provider{"pool": prov}, Adm: drbd.NewAdm(fx),
					StateDir: t.TempDir(), NodeName: "n1", CrossNodeFetcher: fixedFetcher{},
				})
				vol := &intent.DesiredVolume{SizeKib: 1024 * 1024, StoragePool: "pool", SourceSnapshot: "pvc-src:snap-1"}

				err := rec.materializeVolume(t.Context(), prov, "pvc-clone", vol, vol.GetSizeKib())
				if err == nil || errors.Is(err, storage.ErrNotFound) || vg.dd != 0 {
					t.Fatalf("materializeVolume = %v after %d copies, want an error and no copy", err, vg.dd)
				}

				if rec.isRestoredFromSnapshot("pvc-clone", 0) {
					t.Error("a copy that was not made counts as a clone")
				}

				tags, there := vg.lvs[target]
				if there == thin || (!thin && !slices.Contains(tags, lvm.RestoreIncompleteTag)) {
					t.Errorf("LV there=%v tags=%v, want it gone on thin and marked unfinished on thick", there, tags)
				}

				if block == "" {
					t.Skip("no block device to finish the copy on")
				}

				vg.device = block

				err = rec.materializeVolume(t.Context(), prov, "pvc-clone", vol, vol.GetSizeKib())
				if err != nil || vg.dd != 1 || !rec.isRestoredFromSnapshot("pvc-clone", 0) {
					t.Errorf("with the device back: err=%v copies=%d clone=%v", err, vg.dd, rec.isRestoredFromSnapshot("pvc-clone", 0))
				}
			})
		}
	}
}

// A process that dies between creating the LV and activating it leaves nothing
// to copy into. The next pass has to activate it.
func TestUnfinishedRestoreActivatesItsVolume(t *testing.T) {
	t.Parallel()

	const target = "pvc-clone_00000"

	snap := storage.Snapshot{ResourceName: "pvc-src", SnapshotName: "snap-1"}

	for _, thin := range []bool{true, false} {
		t.Run(map[bool]string{true: "thin receive", false: "thick"}[thin], func(t *testing.T) {
			t.Parallel()

			vg := &fakeVG{lvs: map[string][]string{
				target:                 {lvm.RestoreIncompleteTag, lvm.RestoredFromTag(snap)},
				"pvc-src_snap-1_00000": nil,
			}}

			active := false
			vg.failOnce = func(name string, args []string) error {
				active = active || slices.Contains(args, "--activate")

				if name == "dd" && !active {
					return errLVNotFound
				}

				return nil
			}

			var err error
			if thin {
				err = lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "thin"}, vg).
					RecvSnapshot(t.Context(), storage.Volume{ResourceName: "pvc-clone"}, snap, strings.NewReader("data"))
			} else {
				err = lvm.NewThick(lvm.ThickConfig{VolumeGroup: "vg"}, vg).
					RestoreVolumeFromSnapshot(t.Context(), storage.Volume{ResourceName: "pvc-clone"}, snap)
			}

			if err != nil || slices.Contains(vg.lvs[target], lvm.RestoreIncompleteTag) {
				t.Errorf("err = %v, tags = %v; want the copy finished", err, vg.lvs[target])
			}
		})
	}
}
