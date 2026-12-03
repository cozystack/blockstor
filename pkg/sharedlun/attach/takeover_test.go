// SPDX-License-Identifier: Apache-2.0

package attach_test

import (
	"testing"

	"github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/sharedlun/attach"
)

const (
	locked   = v1alpha1.ResourceSharedHolderWriteLocked
	released = v1alpha1.ResourceSharedHolderWriteReleased
	unlocked = v1alpha1.ResourceSharedHolderUnlocked
	noLocks  = v1alpha1.ResourceSharedHolderNoLocks
	noHolder = v1alpha1.ResourceSharedHolderNone
)

// asking is member b at epoch 5 with requests waiting and holder.
func asking(holder v1alpha1.ResourceSharedHolder, waiting bool) attach.Report {
	rep := online("b", v1alpha1.ResourceSharedStateActive, 5, true)
	rep.Shared.Waiting = waiting
	rep.Shared.Holder = holder

	return rep
}

func twoNodes() *v1alpha1.SharedVolume {
	return volume(v1alpha1.SharedVolumeFormatQcow2,
		v1alpha1.SharedVolumeAttach{Epoch: 5, Nodes: []string{"a", "b"}, WriterNode: "a"})
}

// QN8: requests waiting on the target ask for the image only once its
// QEMU holds the write lock, unless the writer's locks say nothing.
func TestTakeoverAsked(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name         string
		other        attach.Report
		writerHolder v1alpha1.ResourceSharedHolder
		want         bool
	}{
		{"target after the switchover", asking(locked, true), locked, true},
		{"after the source released", asking(locked, true), released, true},
		{"a probe before the switchover", asking(unlocked, true), locked, false},
		{"a probe while the source released", asking(unlocked, true), released, false},
		{"a long migration's target", asking(noLocks, true), locked, false},
		{"the writer runs with locking=off", asking(unlocked, true), noLocks, true},
		{"nothing holds the writer's device", asking(unlocked, true), noHolder, true},
		{"the writer's pod does not read locks", asking(unlocked, true), "", true},
		{"an older satellite asks", asking("", true), locked, true},
		{"locked but nothing waits", asking(locked, false), locked, false},
	} {
		got := attach.TakeoverAsked(twoNodes(), "a", tc.writerHolder, reports(tc.other))
		if got != tc.want {
			t.Errorf("%s: %v, want %v", tc.name, got, tc.want)
		}
	}
}

// QN8: the source gives the image up at its inactivation, before the
// switchover; a writer alone never does.
func TestGivesUp(t *testing.T) {
	t.Parallel()

	idle := asking(unlocked, false)

	if !attach.GivesUp(twoNodes(), "a", released, reports(idle)) {
		t.Error("the source's inactivation does not give the image up")
	}

	if attach.GivesUp(twoNodes(), "a", locked, reports(idle)) {
		t.Error("a running guest gave the image up")
	}

	if !attach.GivesUp(twoNodes(), "a", locked, reports(asking(locked, true))) {
		t.Error("the target's write lock does not take the image")
	}

	alone := volume(v1alpha1.SharedVolumeFormatQcow2, v1alpha1.SharedVolumeAttach{Epoch: 5, Nodes: []string{"a"}, WriterNode: "a"})
	if attach.GivesUp(alone, "a", released, nil) {
		t.Error("a writer without a second member gave the image up")
	}
}

// QN8: a writer that gave the image up takes it back on its own write
// lock (a cancelled migration) and not on a holder that closed: the
// next opener takes it.
func TestRetakes(t *testing.T) {
	t.Parallel()

	idle := reports(asking(unlocked, false))

	for _, tc := range []struct {
		name    string
		holder  v1alpha1.ResourceSharedHolder
		waiting bool
		reports attach.Reports
		want    bool
	}{
		{"cancelled: the source locks again", locked, false, idle, true},
		{"still inactivated", released, false, idle, false},
		{"the source QEMU is gone", noHolder, false, idle, false},
		{"no holder seen, yet requests wait (no host PIDs)", noHolder, true, idle, true},
		{"a probe on the source", unlocked, true, idle, false},
		{"locking=off and the guest waits", noLocks, true, idle, true},
		{"locking=off and nothing waits", noLocks, false, idle, false},
		{"the pod does not read locks", "", false, idle, true},
		{"locked, but the target asks", locked, false, reports(asking(locked, true)), false},
		{"the other member is gone", noHolder, false, nil, true},
	} {
		vol := twoNodes()
		if tc.reports == nil {
			vol.Spec.Attach.Nodes = []string{"a"}
		}

		if got := attach.Retakes(vol, "a", tc.holder, tc.waiting, tc.reports); got != tc.want {
			t.Errorf("%s: %v, want %v", tc.name, got, tc.want)
		}
	}
}
