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

package member

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/naming"
	"github.com/cozystack/blockstor/pkg/sharedlun/coordinator"
	"github.com/cozystack/blockstor/pkg/sharedlun/reservation"
	"github.com/cozystack/blockstor/pkg/sharedlun/thin"
)

// teardownWorld is space san-a being removed (D61): deleted, its teardown
// started, node-a and node-b its members, the reservation held under
// node-a's key and node-b registered at epoch 2.
type teardownWorld struct {
	cli    client.Client
	target *reservation.FakeTarget
	runner *Runner
	dir    string
}

func newTeardownWorld(t *testing.T, mutate func(*crdv1alpha1.SharedSpace, *reservation.FakeTarget)) *teardownWorld {
	t.Helper()

	target := reservation.NewFakeTarget()
	now := metav1.NewTime(time.Now())

	spc := space(func(s *crdv1alpha1.SharedSpace) {
		s.Finalizers = []string{crdv1alpha1.SharedSpaceFinalizer}
		s.DeletionTimestamp = &now
		s.Status.VGUUID, s.Status.PVUUIDs = "vg-uuid", []string{"pv-uuid"}
		s.Spec.Members = []crdv1alpha1.SharedSpaceMember{{Node: "node-a", KeyEpoch: 1}, {Node: node, KeyEpoch: 2}}
		s.Status.Reservations.State = crdv1alpha1.SharedSpaceReservationsEnabled
		s.Status.Teardown.Since = &now

		if mutate != nil {
			mutate(s, target)
		}
	})

	cli := newClient(t, spc)
	backup := t.TempDir()
	dir := filepath.Join(backup, "san-a")

	err := os.MkdirAll(dir, 0o700)
	if err == nil {
		err = os.WriteFile(filepath.Join(dir, "vg-7.vg"), []byte("san_a {\n}\n"), 0o600)
	}

	if err != nil {
		t.Fatal(err)
	}

	return &teardownWorld{cli: cli, target: target, dir: dir, runner: &Runner{
		Member: Member{
			Node: node, Client: cli, LVM: lun(), Devices: devices{"pv-uuid": {"/dev/sdb"}}, Log: logr.Discard(),
		},
		Processes: busy(false), Timings: coordinator.DefaultTimings(), BackupDir: backup,
		Reservations: target.Opener(node),
	}}
}

// registerAll registers node-a and node-b at their epochs and has node-a
// take the reservation.
func registerAll(t *testing.T, target *reservation.FakeTarget) {
	t.Helper()

	for nodeName, epoch := range map[string]int64{"node-a": 1, node: 2} {
		dev, err := target.Opener(nodeName).Open("/dev/sdb")
		if err == nil {
			err = dev.Register(0, reservation.Key(nodeName, epoch))
		}

		if err != nil {
			t.Fatal(err)
		}
	}

	dev, err := target.Opener("node-a").Open("/dev/sdb")
	if err == nil {
		err = dev.Reserve(reservation.Key("node-a", 1))
	}

	if err != nil {
		t.Fatal(err)
	}
}

func (w *teardownWorld) report(t *testing.T) crdv1alpha1.SharedSpaceTeardownNode {
	t.Helper()

	var spc crdv1alpha1.SharedSpace

	err := w.cli.Get(t.Context(), client.ObjectKey{Name: "san-a"}, &spc)
	if err != nil {
		t.Fatal(err)
	}

	for _, n := range spc.Status.Teardown.Nodes {
		if n.Node == node {
			return n
		}
	}

	return crdv1alpha1.SharedSpaceTeardownNode{}
}

func (w *teardownWorld) recordsGone(t *testing.T) bool {
	t.Helper()

	_, err := os.Stat(w.dir)

	return os.IsNotExist(err)
}

// D61: a member of a space being removed releases the reservation from
// the nexus that holds its key, unregisters that key on every live path
// of its map, removes its metadata copies, and reports done; the other
// member's key, which it does not own, stays for that member.
func TestTeardownUnregistersEveryPath(t *testing.T) {
	t.Parallel()

	w := newTeardownWorld(t, func(_ *crdv1alpha1.SharedSpace, target *reservation.FakeTarget) {
		target.Multipath = map[string][]string{node: {"sdc", "sdd"}}
	})
	registerAll(t, w.target)

	if !w.target.Reserved() {
		t.Fatal("setup: the reservation must be held")
	}

	w.runner.teardown(t.Context(), "san-a")

	for _, path := range []string{"sdc", "sdd"} {
		if key, ok := w.target.RegisteredPath(node, path); ok {
			t.Fatalf("path %s still holds %s", path, reservation.FormatKey(key))
		}
	}

	if w.target.Reserved() {
		t.Fatal("the reservation must be released before the node unregisters")
	}

	if _, ok := w.target.Registered("node-a"); !ok {
		t.Fatal("another member's key is that member's to remove")
	}

	if got := w.report(t); !got.Done || got.LeftBehind != "" || got.Reason != "" || !w.recordsGone(t) {
		t.Fatalf("want done with nothing left and the records gone, got %+v, records gone %v", got, w.recordsGone(t))
	}
}

// D61: keys of this node's prefix on a nexus it holds are preempted from
// it; a key on a nexus it no longer uses, which no command of this node
// can reach once it is unregistered, is reported left behind.
func TestTeardownPreemptsOwnOlderKeysAndReportsTheRest(t *testing.T) {
	t.Parallel()

	w := newTeardownWorld(t, nil)
	registerAll(t, w.target)
	w.target.RegisterAs("old-port", reservation.Key(node, 1))

	w.runner.teardown(t.Context(), "san-a")

	for _, k := range w.target.Keys() {
		if reservation.KeyHash(k) == reservation.NodeHash(node) {
			t.Fatalf("key %s of the node is left", reservation.FormatKey(k))
		}
	}

	if got := w.report(t); !got.Done || got.LeftBehind != "" {
		t.Fatalf("want done with nothing left, got %+v", got)
	}

	// A node whose current nexus holds no key: its key on the old nexus
	// stays, and so does the reservation it cannot release.
	w = newTeardownWorld(t, nil)
	registerAll(t, w.target)
	w.target.Relogin(node)

	w.runner.teardown(t.Context(), "san-a")

	got := w.report(t)
	if !got.Done || !strings.Contains(got.LeftBehind, reservation.FormatKey(reservation.Key(node, 2))) ||
		!strings.Contains(got.LeftBehind, "reservation is held") {
		t.Fatalf("want the key and the reservation reported left behind, got %+v", got)
	}
}

// D44, D61: a fenced member sends no reservation command; it removes its
// records and reports done.
func TestTeardownOfAFencedMemberSendsNothing(t *testing.T) {
	t.Parallel()

	w := newTeardownWorld(t, func(s *crdv1alpha1.SharedSpace, _ *reservation.FakeTarget) {
		s.Spec.Members[1].Fenced, s.Spec.Members[1].Evidence = true, "test"
	})

	w.runner.teardown(t.Context(), "san-a")

	if n := w.target.Sent(node); n != 0 {
		t.Fatalf("a fenced member sent %d reservation commands", n)
	}

	if got := w.report(t); !got.Done || !w.recordsGone(t) {
		t.Fatalf("want done and the records gone, got %+v", got)
	}
}

// D61: nothing is torn down before the controller started the teardown,
// and a device that cannot be resolved is a reason, tried again, not a
// done report.
func TestTeardownWaitsForTheControllerAndRetries(t *testing.T) {
	t.Parallel()

	w := newTeardownWorld(t, func(s *crdv1alpha1.SharedSpace, _ *reservation.FakeTarget) {
		s.Status.Teardown.Since = nil
	})
	registerAll(t, w.target)

	removing, err := w.runner.removing(t.Context())
	if err != nil || len(removing) != 0 {
		t.Fatalf("a space whose teardown has not started is not torn down: %v %v", removing, err)
	}

	w.runner.teardown(t.Context(), "san-a")

	if _, ok := w.target.Registered(node); !ok || w.recordsGone(t) {
		t.Fatal("the node acted before the controller started the teardown")
	}

	w = newTeardownWorld(t, nil)
	registerAll(t, w.target)
	w.runner.Devices = devices{}

	w.runner.teardown(t.Context(), "san-a")

	if got := w.report(t); got.Done || got.Reason == "" || w.recordsGone(t) {
		t.Fatalf("want not done with a reason and the records kept, got %+v", got)
	}

	w.runner.Devices = devices{"pv-uuid": {"/dev/sdb"}}

	removing, err = w.runner.removing(t.Context())
	if err != nil || !removing["san-a"] {
		t.Fatalf("a node not done is asked again: %v %v", removing, err)
	}

	w.runner.teardown(t.Context(), "san-a")

	if got := w.report(t); !got.Done || got.Reason != "" {
		t.Fatalf("want done on the next pass, got %+v", got)
	}

	if removing, _ = w.runner.removing(t.Context()); len(removing) != 0 {
		t.Fatalf("a node done is not asked again: %v", removing)
	}
}

// errStillOpen is the qsd pod that cannot clear a volume of the space.
var errStillOpen = errors.New("the consumer's device is still open")

// fakeThinState is the node's qsd pod for the removal: it records what
// it was asked to clear and answers err.
type fakeThinState struct {
	vgs  []string
	live map[string]bool
	err  error
}

func (f *fakeThinState) ClearSpace(_ context.Context, vgName string, live map[string]bool) error {
	f.vgs = append(f.vgs, vgName)
	f.live = live

	return f.err
}

// D61 with qcow2 volumes: the node's part clears what its qsd pod keeps
// of the space's volume group (permits, recorded daemons, their growth
// loops), keeping the daemon names of volumes that exist; while the pod
// cannot clear it, the node is not done and tries again.
func TestTeardownClearsTheQsdPodsStateOfTheSpace(t *testing.T) {
	t.Parallel()

	w := newTeardownWorld(t, nil)
	registerAll(t, w.target)

	other := &crdv1alpha1.SharedVolume{
		ObjectMeta: metav1.ObjectMeta{Name: "pvc-9-0"},
		Spec: crdv1alpha1.SharedVolumeSpec{
			SharedSpaceID: "san-b", ResourceDefinition: "pvc-9", VolumeNumber: 0,
			Format: crdv1alpha1.SharedVolumeFormatQcow2,
		},
	}
	if err := w.cli.Create(t.Context(), other); err != nil {
		t.Fatal(err)
	}

	pod := &fakeThinState{err: errStillOpen}
	w.runner.ThinState = pod

	w.runner.teardown(t.Context(), "san-a")

	if got := w.report(t); got.Done || !strings.Contains(got.Reason, "still open") || w.recordsGone(t) {
		t.Fatalf("want not done while the pod keeps a volume of the space, got %+v", got)
	}

	pod.err = nil

	w.runner.teardown(t.Context(), "san-a")

	if got := w.report(t); !got.Done || got.Reason != "" {
		t.Fatalf("want done once the pod is clear, got %+v", got)
	}

	if len(pod.vgs) != 2 || pod.vgs[0] != "san_a" || !pod.live[naming.Key(thin.VDUSEName("pvc-9", 0))] {
		t.Fatalf("cleared %v keeping %v; want the space's volume group, keeping the volumes that exist", pod.vgs, pod.live)
	}
}

// D61 with `sp lost` (docs/storage-pool-lost.md 4.2): a member of a lost
// space sends nothing to its LUN when it is removed, neither a
// reservation command nor a stop of a qcow2 daemon; it removes its
// metadata copies and reports done, its keys staying on the LUN.
func TestTeardownOfALostSpaceSendsNothingToTheLUN(t *testing.T) {
	t.Parallel()

	w := newTeardownWorld(t, func(s *crdv1alpha1.SharedSpace, _ *reservation.FakeTarget) {
		s.Spec.Lost = &crdv1alpha1.StorageLost{At: metav1.Now(), Pool: "node-a/san"}
	})
	registerAll(t, w.target)

	pod := &fakeThinState{}
	w.runner.ThinState = pod
	sent := len(w.target.Log)

	w.runner.teardown(t.Context(), "san-a")

	if got := w.target.Log[sent:]; len(got) != 0 {
		t.Fatalf("commands went to a lost space's LUN: %v", got)
	}

	if len(pod.vgs) != 0 {
		t.Fatalf("the qsd pod was asked to stop the volumes of a lost space: %v", pod.vgs)
	}

	if _, ok := w.target.Registered(node); !ok || !w.target.Reserved() {
		t.Fatal("the keys and the reservation of a lost space stay")
	}

	if got := w.report(t); !got.Done || got.Reason != "" || !w.recordsGone(t) {
		t.Fatalf("want done with the records gone, got %+v, records gone %v", got, w.recordsGone(t))
	}
}

// D61: the janitor removes the metadata copies of a space that is gone,
// as left on a node that was offline during the removal, and keeps those
// of a space that exists.
func TestJanitorRemovesTheCopiesOfAGoneSpace(t *testing.T) {
	t.Parallel()

	w := newTeardownWorld(t, nil)
	gone := writeDir(t, filepath.Join(w.runner.BackupDir, "san-gone"), "vg-3.vg", "pending")

	w.runner.janitor(t.Context(), map[string]bool{})

	if _, err := os.Stat(gone); !os.IsNotExist(err) {
		t.Fatal("the copies of a gone space must go")
	}

	if w.recordsGone(t) {
		t.Fatal("the copies of an existing space must stay")
	}
}

// D61, stand run 3: the janitor removes only what it can tell is
// blockstor's record of a space that is gone. An operator's renamed
// backup of a copy directory (lio-a.old-20261204), a directory that holds
// files blockstor does not write, a marked directory renamed by hand and
// an empty one are left alone; a stale space directory, with the marker
// or written before it, goes. The directory of a space this node serves
// gets the marker.
func TestJanitorLeavesDirectoriesThatAreNotBlockstors(t *testing.T) {
	t.Parallel()

	w := newTeardownWorld(t, nil)
	root := w.runner.BackupDir

	keepDirs := []string{
		writeDir(t, filepath.Join(root, "lio-a.old-20261204"), "vg-12.vg", "vg-13.vg"),
		writeDir(t, filepath.Join(root, "lio-b-notes"), "vg-1.vg", "README"),
		writeDir(t, filepath.Join(root, "empty")),
		writeDir(t, filepath.Join(root, "lio-x-copy"), "vg-1.vg"),
	}

	err := coordinator.MarkRecordDir(keepDirs[3], "lio-x")
	if err != nil {
		t.Fatal(err)
	}

	legacy := writeDir(t, filepath.Join(root, "lio-c"), "vg-4.vg", "pending")
	marked := writeDir(t, filepath.Join(root, "lio-d.v2"), "vg-9.vg")

	err = coordinator.MarkRecordDir(marked, "lio-d.v2")
	if err != nil {
		t.Fatal(err)
	}

	w.runner.janitor(t.Context(), map[string]bool{"san-a": true})

	for _, dir := range keepDirs {
		if _, err = os.Stat(dir); err != nil {
			t.Errorf("%s is not blockstor's and must stay: %v", filepath.Base(dir), err)
		}
	}

	for _, dir := range []string{legacy, marked} {
		if _, err = os.Stat(dir); !os.IsNotExist(err) {
			t.Errorf("the copies of gone space %s must go", filepath.Base(dir))
		}
	}

	if id, ok := coordinator.RecordDirID(w.dir); !ok || id != "san-a" {
		t.Errorf("the directory of a live space must get the marker, got %q %v", id, ok)
	}
}

func writeDir(t *testing.T, dir string, files ...string) string {
	t.Helper()

	err := os.MkdirAll(dir, 0o700)
	if err != nil {
		t.Fatal(err)
	}

	for _, f := range files {
		err = os.WriteFile(filepath.Join(dir, f), []byte("x\n"), 0o600)
		if err != nil {
			t.Fatal(err)
		}
	}

	return dir
}
