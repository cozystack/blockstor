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
	"slices"
	"strings"
	"testing"

	"github.com/cockroachdb/errors"

	"github.com/cozystack/blockstor/pkg/drbd"
	intent "github.com/cozystack/blockstor/pkg/satellite/intent"
	"github.com/cozystack/blockstor/pkg/storage"
	"github.com/cozystack/blockstor/pkg/storage/lvm"
)

var (
	errLVMLocked      = errors.New("lvs: exit status 5: Can't get lock for vg")
	errLvcreateFailed = errors.New("lvcreate: exit status 5: Failed to activate new LV")
)

// fakeVG is the LVM of one node. It keeps its LVs and their tags between
// commands, so a test can take a restore through failures and restarts the way
// LVM would see them.
type fakeVG struct {
	lvs map[string][]string
	// failOnce makes the first command it matches fail. If the command makes an
	// LV, the LV is there all the same.
	failOnce func(name string, args []string) error
}

func (f *fakeVG) RunWithStdin(ctx context.Context, _ io.Reader, name string, args ...string) ([]byte, error) {
	return f.Run(ctx, name, args...)
}

func (f *fakeVG) Run(_ context.Context, name string, args ...string) ([]byte, error) {
	var fail error

	if f.failOnce != nil {
		fail = f.failOnce(name, args)
		if fail != nil {
			f.failOnce = nil
		}
	}

	lv := strings.TrimPrefix(args[len(args)-1], "vg/")

	switch name {
	case "lvcreate":
		created := args[slices.Index(args, "--name")+1]
		f.lvs[created] = nil

		for i, arg := range args {
			if arg == "--addtag" {
				f.lvs[created] = append(f.lvs[created], args[i+1])
			}
		}
	case "lvchange":
		tag := args[slices.Index(args, "--deltag")+1]
		f.lvs[lv] = slices.DeleteFunc(f.lvs[lv], func(have string) bool { return have == tag })
	case "lvs":
		tags, ok := f.lvs[lv]

		switch {
		case fail != nil:
		case !ok:
			return nil, errLVNotFound
		case slices.Contains(args, "lv_tags"):
			return []byte(strings.Join(tags, ",") + "\n"), nil
		case slices.Contains(args, "lv_name"):
			return []byte(lv + "\n"), nil
		default:
			return []byte("/dev/vg/" + lv + "|1048576.00\n"), nil
		}
	}

	return nil, fail
}

// A restore that is interrupted leaves every replica that has the snapshot with
// a copy of it that counts. If one interruption hits all of them and the copies
// do not count, nobody is left to sync from and the volume is lost.
func TestInterruptedRestoreOnLVMStillCountsAsAClone(t *testing.T) {
	t.Parallel()

	const (
		target = "pvc-clone_00000"
		source = "pvc-src_snap-1_00000"
	)

	lookup := func(column, lv string) func(string, []string) error {
		return func(name string, args []string) error {
			if name == "lvs" && slices.Contains(args, column) && args[len(args)-1] == "vg/"+lv {
				return errLVMLocked
			}

			return nil
		}
	}

	for name, tc := range map[string]struct {
		fail func(string, []string) error
		// dies puts a process before the one under test that makes the copy and
		// dies before it writes anything to StateDir.
		dies bool
	}{
		"lookup of the volume fails":               {fail: lookup("lv_path,lv_size", target)},
		"second lookup of the volume fails":        {fail: lookup("lv_name", target)},
		"lookup of the snapshot fails":             {fail: lookup("lv_name", source)},
		"lookup of the tags fails after a restart": {fail: lookup("lv_tags", target), dies: true},
		"process dies after the copy":              {dies: true},
		"lvcreate fails but the volume is there": {fail: func(name string, _ []string) error {
			if name == "lvcreate" {
				return errLvcreateFailed
			}

			return nil
		}},
	} {
		for _, thin := range []bool{true, false} {
			for _, replicas := range []int{1, 3} {
				t.Run(name+map[bool]string{true: ", thin", false: ", thick"}[thin]+map[int]string{1: ", one replica", 3: ", three"}[replicas], func(t *testing.T) {
					t.Parallel()

					for i := range replicas {
						vg := &fakeVG{lvs: map[string][]string{source: nil}}

						var prov storage.Provider = lvm.NewThick(lvm.ThickConfig{VolumeGroup: "vg"}, vg)
						if thin {
							prov = lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "thin"}, vg)
						}

						fx := storage.NewFakeExec()
						fx.Expect("drbdsetup status pvc-clone --json",
							storage.FakeResponse{Stdout: []byte(`[{"node-id":0,"connections":[]}]`)})

						process := func(stateDir string) *Reconciler {
							return NewReconciler(ReconcilerConfig{
								Providers: map[string]storage.Provider{"pool": prov},
								Adm:       drbd.NewAdm(fx),
								StateDir:  stateDir,
								NodeName:  "n1",
							})
						}
						vol := &intent.DesiredVolume{SizeKib: 1024 * 1024, StoragePool: "pool", SourceSnapshot: "pvc-src:snap-1"}

						if tc.dies {
							err := process(t.TempDir()).materializeVolume(t.Context(), prov, "pvc-clone", vol, vol.GetSizeKib())
							if err != nil {
								t.Fatalf("materializeVolume: %v", err)
							}
						}

						vg.failOnce = tc.fail
						rec := process(t.TempDir())

						if tc.fail != nil {
							err := rec.materializeVolume(t.Context(), prov, "pvc-clone", vol, vol.GetSizeKib())
							if err == nil || errors.Is(err, storage.ErrNotFound) {
								t.Fatalf("materializeVolume = %v, want the failure", err)
							}
						}

						err := rec.materializeVolume(t.Context(), prov, "pvc-clone", vol, vol.GetSizeKib())
						if err != nil {
							t.Fatalf("materializeVolume: %v", err)
						}

						skip := true

						_, seeded := rec.resolveVolumeSeed(t.Context(), "pvc-clone", vol, false, i == 0, &skip)
						if !seeded || !rec.isRestoredFromSnapshot("pvc-clone", 0) {
							t.Errorf("replica %d does not count as a copy; LVs: %v", i, vg.lvs)
						}

						if slices.Contains(vg.lvs[target], lvm.RestoreIncompleteTag) {
							t.Errorf("replica %d: the copy is not finished; LVs: %v", i, vg.lvs)
						}
					}
				})
			}
		}
	}
}

// A clone proof outlives the volume when the disk is replaced or the LV is
// removed by hand. The empty volume created in its place must not inherit it.
func TestBlankVolumeDropsTheProofOfTheOneBeforeIt(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		present, fail, want bool
	}{
		"volume is gone":        {},
		"volume is there":       {present: true, want: true},
		"nobody knows for sure": {present: true, fail: true, want: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			vg := &fakeVG{lvs: map[string][]string{}}
			if tc.present {
				vg.lvs["pvc-clone_00000"] = nil
			}

			if tc.fail {
				vg.failOnce = func(string, []string) error { return errLVMLocked }
			}

			prov := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "thin"}, vg)
			cfg := ReconcilerConfig{Providers: map[string]storage.Provider{"pool": prov}, StateDir: t.TempDir(), NodeName: "n1"}

			err := NewReconciler(cfg).recordRestoreClonedHere("pvc-clone", 0, true)
			if err != nil {
				t.Fatalf("recordRestoreClonedHere: %v", err)
			}

			rec := NewReconciler(cfg)
			vol := &intent.DesiredVolume{SizeKib: 1024, StoragePool: "pool"}

			err = rec.materializeVolume(t.Context(), prov, "pvc-clone", vol, vol.GetSizeKib())
			if (err != nil) != tc.fail {
				t.Fatalf("materializeVolume = %v, want an error: %v", err, tc.fail)
			}

			for _, r := range []*Reconciler{rec, NewReconciler(cfg)} {
				if got := r.isRestoredFromSnapshot("pvc-clone", 0); got != tc.want {
					t.Errorf("counts as a clone = %v, want %v", got, tc.want)
				}
			}
		})
	}
}

// The proof in StateDir is enough for a clone that was finished before a
// restart. A replica that is fine must not fail on a lookup of its old snapshot.
func TestFinishedCloneIsNotLookedUpAfterARestart(t *testing.T) {
	t.Parallel()

	vg := &fakeVG{lvs: map[string][]string{"pvc-src_snap-1_00000": nil}}
	prov := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "thin"}, vg)
	cfg := ReconcilerConfig{Providers: map[string]storage.Provider{"pool": prov}, StateDir: t.TempDir(), NodeName: "n1"}
	vol := &intent.DesiredVolume{SizeKib: 1024, StoragePool: "pool", SourceSnapshot: "pvc-src:snap-1"}

	rec := NewReconciler(cfg)

	onDisk, err := rec.restoreTargetOnDisk(t.Context(), prov, storage.Volume{ResourceName: "pvc-clone"}, storage.Snapshot{ResourceName: "pvc-src", SnapshotName: "snap-1"})
	if err != nil || onDisk {
		t.Fatalf("before the restore: on disk = %v, %v", onDisk, err)
	}

	err = rec.materializeVolume(t.Context(), prov, "pvc-clone", vol, vol.GetSizeKib())
	if err != nil {
		t.Fatalf("materializeVolume: %v", err)
	}

	vg.failOnce = func(name string, args []string) error {
		if name == "lvs" && slices.Contains(args, "lv_tags") {
			return errLVMLocked
		}

		return nil
	}

	onDisk, err = NewReconciler(cfg).restoreTargetOnDisk(t.Context(), prov, storage.Volume{ResourceName: "pvc-clone"}, storage.Snapshot{ResourceName: "pvc-src", SnapshotName: "snap-1"})
	if err != nil || !onDisk {
		t.Errorf("after a restart: on disk = %v, %v", onDisk, err)
	}
}
