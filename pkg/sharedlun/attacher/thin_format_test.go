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

package attacher_test

import (
	"slices"
	"strings"
	"testing"

	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/qsd/supervisor"
	"github.com/cozystack/blockstor/pkg/sharedlun/take"
	"github.com/cozystack/blockstor/pkg/sharedlun/thin"
	"github.com/cozystack/blockstor/pkg/store"
)

// consumer is the device a qcow2 volume's consumer mounts: the export of
// the image, not the LV that holds it.
var consumer = thin.DevicePath(rdName, 0) //nolint:gochecknoglobals // the device of every test

// thinFSEnv is newThinEnv with FileSystem/Type ext4 on the volume
// definition and a shell for blkid and mkfs.
func thinFSEnv(t *testing.T, cur crdv1alpha1.SharedVolumeAttach, probe func() ([]byte, error),
) (*env, *fakeThin, *shell) {
	t.Helper()

	e, fake := newThinEnv(t, cur)

	return e, fake, withFileSystem(t, e, probe)
}

func markFormatted(t *testing.T, e *env, node string) {
	t.Helper()

	res := e.replica(t, node)
	apimeta.SetStatusCondition(&res.Status.Conditions, metav1.Condition{
		Type: crdv1alpha1.ConditionFilesystemFormatted, Status: metav1.ConditionTrue, Reason: "MkfsSucceeded",
	})

	err := e.cli.Status().Update(t.Context(), res)
	if err != nil {
		t.Fatal(err)
	}
}

func restored(t *testing.T, e *env) {
	t.Helper()

	var rd crdv1alpha1.ResourceDefinition

	err := e.cli.Get(t.Context(), client.ObjectKey{Name: rdName}, &rd)
	if err != nil {
		t.Fatal(err)
	}

	rd.Spec.Props = map[string]string{store.RestoreFromSnapshotProp: "pvc-src:snap-1"}

	err = e.cli.Update(t.Context(), &rd)
	if err != nil {
		t.Fatal(err)
	}
}

// restoredOverLayer labels the volume as a restore or a clone creates it
// over a frozen layer (take.Restore), with the definition's restore
// marker already taken off: the label alone says what the volume holds.
func restoredOverLayer(t *testing.T, e *env) {
	t.Helper()

	var vol crdv1alpha1.SharedVolume

	err := e.cli.Get(t.Context(), client.ObjectKey{Name: volKey}, &vol)
	if err != nil {
		t.Fatal(err)
	}

	vol.Labels = map[string]string{take.LabelRestoredFrom: "layer-1"}

	err = e.cli.Update(t.Context(), &vol)
	if err != nil {
		t.Fatal(err)
	}
}

// The first activation of a qcow2 filesystem volume formats the
// consumer's device, which the image daemon serves, never the LV, which
// holds the image; the device is reported only after it, and the replica
// is marked formatted. A later pass and a later attach never format
// again.
func TestSyncThinFormatsTheConsumerDevice(t *testing.T) {
	t.Parallel()

	e, fake, sh := thinFSEnv(t, crdv1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{self}, WriterNode: self}, empty)

	var reportedAtMkfs, servedAtMkfs bool

	sh.onRun = func(cmd string) {
		if strings.HasPrefix(cmd, "mkfs.") {
			reportedAtMkfs = len(e.replica(t, self).Status.Volumes) > 0
			servedAtMkfs = slices.Contains(fake.events, "attach") && fake.dev.Exists && !fake.standby
		}
	}

	_, err := e.sync(t)
	if err != nil {
		t.Fatal(err)
	}

	if got := sh.mkfs(); !slices.Equal(got, []string{"mkfs.ext4 -E nodiscard " + consumer}) {
		t.Fatalf("mkfs %v, want the consumer's device %s", got, consumer)
	}

	if !slices.Contains(sh.ran, "blkid -p -o export "+consumer) || slices.ContainsFunc(sh.ran, func(cmd string) bool {
		return strings.Contains(cmd, device)
	}) {
		t.Fatalf("probed %v, want the consumer's device and never the LV", sh.ran)
	}

	if reportedAtMkfs || !servedAtMkfs {
		t.Fatalf("mkfs ran with the device reported %v, served %v", reportedAtMkfs, servedAtMkfs)
	}

	res := e.replica(t, self)
	if !formattedCondition(res) || sharedOf(res).State != crdv1alpha1.ResourceSharedStateActive {
		t.Fatalf("conditions %+v report %+v", res.Status.Conditions, sharedOf(res))
	}

	_, err = e.sync(t)
	if err != nil || len(sh.mkfs()) != 1 {
		t.Fatalf("second pass: %v %v", sh.mkfs(), err)
	}

	// A detach and a new attach at a later epoch: the replica's mark
	// stands, nothing is formatted.
	e.setReport(t, self, crdv1alpha1.ResourceSharedStatus{
		ObservedEpoch: 3, State: crdv1alpha1.ResourceSharedStateInactive, ReleasedEpoch: 3,
	})
	fake.dev = thin.Device{}
	setAttach(t, e, crdv1alpha1.SharedVolumeAttach{Epoch: 5, Nodes: []string{self}, WriterNode: self})

	_, err = e.sync(t)
	if err != nil || len(sh.mkfs()) != 1 {
		t.Fatalf("later attach: %v %v", sh.mkfs(), err)
	}

	if got := sharedOf(e.replica(t, self)); got.State != crdv1alpha1.ResourceSharedStateActive || got.ObservedEpoch != 5 {
		t.Fatalf("later attach report %+v", got)
	}
}

// A qcow2 volume without FileSystem/Type is a block volume: nothing is
// probed or formatted.
func TestSyncThinNeverFormatsABlockVolume(t *testing.T) {
	t.Parallel()

	e, _ := newThinEnv(t, crdv1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{self}, WriterNode: self})
	sh := &shell{blkid: empty}
	e.att.Exec = sh

	_, err := e.sync(t)
	if err != nil {
		t.Fatal(err)
	}

	if len(sh.ran) != 0 {
		t.Fatalf("ran %v on a block volume", sh.ran)
	}

	if got := sharedOf(e.replica(t, self)); got.State != crdv1alpha1.ResourceSharedStateActive {
		t.Fatalf("report %+v", got)
	}
}

// Only the sole writer of a volume created empty formats, and only a
// device that is served, closed and read as empty. A second node, a
// definition formatted on another node, a restored definition, a device
// that carries a filesystem, one the probe cannot read, one that is
// open, one no image daemon serves, and one whose daemon's graph the pod
// has not confirmed are never formatted. A volume a restore or a clone
// created over a frozen layer is never formatted, also once its
// definition's restore marker is gone.
func TestSyncThinNeverFormatsTwice(t *testing.T) {
	t.Parallel()

	alone := crdv1alpha1.SharedVolumeAttach{Epoch: 4, Nodes: []string{self}, WriterNode: self}

	for name, tc := range map[string]struct {
		attach crdv1alpha1.SharedVolumeAttach
		probe  func() ([]byte, error)
		setup  func(t *testing.T, e *env, fake *fakeThin)
		fails  bool
	}{
		"second node of a migration": {
			attach: crdv1alpha1.SharedVolumeAttach{Epoch: 4, Nodes: []string{other, self}, WriterNode: self},
			probe:  empty,
		},
		"formatted on another node": {
			attach: alone, probe: empty,
			setup: func(t *testing.T, e *env, _ *fakeThin) {
				t.Helper()
				markFormatted(t, e, other)
			},
		},
		"restored from a snapshot": {
			attach: alone, probe: empty,
			setup: func(t *testing.T, e *env, _ *fakeThin) {
				t.Helper()
				restored(t, e)
			},
		},
		"restored or cloned over a layer, marker taken off": {
			attach: alone, probe: empty,
			setup: func(t *testing.T, e *env, _ *fakeThin) {
				t.Helper()
				restoredOverLayer(t, e)
			},
		},
		"graph not confirmed": {
			attach: alone, probe: empty,
			setup: func(_ *testing.T, _ *env, fake *fakeThin) {
				fake.graph = &supervisor.Graph{Top: device}
			},
		},
		"device carries a filesystem": {attach: alone, probe: formatted},
		"device cannot be probed":     {attach: alone, probe: unreadable, fails: true},
		"device open": {
			attach: alone, probe: empty,
			setup: func(_ *testing.T, _ *env, fake *fakeThin) { fake.dev.Open = true },
		},
		"device not served": {
			attach: alone, probe: empty,
			setup: func(_ *testing.T, _ *env, fake *fakeThin) { fake.unserved = true },
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			e, fake, sh := thinFSEnv(t, tc.attach, tc.probe)
			if tc.setup != nil {
				tc.setup(t, e, fake)
			}

			_, err := e.sync(t)
			if (err != nil) != tc.fails {
				t.Fatalf("err %v, want failure %v", err, tc.fails)
			}

			if got := sh.mkfs(); len(got) != 0 {
				t.Fatalf("formatted: %v", got)
			}

			if tc.fails && len(e.replica(t, self).Status.Volumes) != 0 {
				t.Fatal("reported a device that may lack its filesystem")
			}
		})
	}
}

// A raw volume restored or cloned from a snapshot holds the snapshot's
// bytes and is never formatted either.
func TestSyncNeverFormatsARestoredVolume(t *testing.T) {
	t.Parallel()

	e, sh := fsEnv(t, crdv1alpha1.SharedVolumeAttach{Epoch: 1, Nodes: []string{self}}, empty)
	restored(t, e)

	_, err := e.sync(t)
	if err != nil {
		t.Fatal(err)
	}

	if got := sh.mkfs(); len(got) != 0 {
		t.Fatalf("formatted a restored volume: %v", got)
	}
}
