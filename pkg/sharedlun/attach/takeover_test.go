// SPDX-License-Identifier: Apache-2.0

package attach_test

import (
	"errors"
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
	unknown  = v1alpha1.ResourceSharedHolderUnknown
	pending  = v1alpha1.ResourceSharedHolderPending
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
		{"m3: never while the writer's QEMU has the lock", asking(locked, true), locked, false},
		{"after the source released", asking(locked, true), released, true},
		{"the source's QEMU is gone", asking(locked, true), noHolder, true},
		{"a probe before the switchover", asking(unlocked, true), locked, false},
		{"a probe while the source released", asking(unlocked, true), released, false},
		{"a long migration's target", asking(noLocks, true), locked, false},
		{"the writer runs with locking=off", asking(unlocked, true), noLocks, true},
		{"nothing holds the writer's device", asking(unlocked, true), noHolder, true},
		{"the writer's pod does not read locks", asking(unlocked, true), "", true},
		{"an older satellite asks a writer that released", asking("", true), released, true},
		{"nodes that cannot see the locks: the requests decide", asking("", true), "", true},
		{"a visible target asks a writer that cannot see them", asking(unlocked, true), "", true},
		{"an older satellite never takes a locked guest's image", asking("", true), locked, false},
		{"locked but nothing waits", asking(locked, false), released, false},
		{"M2: the asker's locks cannot be read", asking(unknown, true), released, false},
		{"M2: the writer's locks cannot be read", asking(unlocked, true), unknown, false},
		{"m4: the writer's locks not read yet", asking(unlocked, true), pending, false},
		{"m4: the asker's locks not read yet", asking(pending, true), noLocks, true},
		{"the writer's unknown state does not stop a locked target", asking(locked, true), unknown, true},
	} {
		got := attach.TakeoverAsked(twoNodes(), "a", tc.writerHolder, reports(tc.other))
		if got != tc.want {
			t.Errorf("%s: %v, want %v", tc.name, got, tc.want)
		}
	}
}

// inc1: once the writer reports the image closed at the epoch, requests
// waiting on the other member ask for it whatever the holders say; a
// closed report from an older epoch, an open image, or a writer whose
// QEMU has the write lock again does not make them ask.
func TestTakeoverAskedOfAWriterThatGaveUp(t *testing.T) {
	t.Parallel()

	closed := online("a", v1alpha1.ResourceSharedStateActive, 5, true)
	older := online("a", v1alpha1.ResourceSharedStateActive, 4, true)
	activating := online("a", v1alpha1.ResourceSharedStateActivating, 5, true)
	open := online("a", v1alpha1.ResourceSharedStateActive, 5, true)
	epoch := int64(5)
	open.Shared.ImageOpenEpoch = &epoch

	for _, tc := range []struct {
		name         string
		writer       attach.Report
		other        attach.Report
		writerHolder v1alpha1.ResourceSharedHolder
		want         bool
	}{
		{"a target before its lock", closed, asking(unlocked, true), released, true},
		{"a target after the source's pod restarted", closed, asking(noLocks, true), unlocked, true},
		{"the writer's locks cannot be read", closed, asking(unknown, true), unknown, true},
		{"nothing waits", closed, asking(unlocked, false), released, false},
		{"the writer's QEMU locked again", closed, asking(unlocked, true), locked, false},
		{"closed at an older epoch", older, asking(unlocked, true), released, false},
		{"the image is still open", open, asking(unlocked, true), released, false},
		{"the writer has not reported Active yet", activating, asking(unlocked, true), released, false},
	} {
		got := attach.TakeoverAsked(twoNodes(), "a", tc.writerHolder, reports(tc.writer, tc.other))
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

	if attach.GivesUp(twoNodes(), "a", locked, reports(asking(locked, true))) {
		t.Error("m3: a guest whose QEMU holds the write lock gave the image up")
	}

	if !attach.GivesUp(twoNodes(), "a", unknown, reports(asking(locked, true))) {
		t.Error("the target's write lock does not take the image from a writer not read")
	}

	if attach.GivesUp(twoNodes(), "a", unknown, reports(asking(unlocked, true))) {
		t.Error("M2: a probe took the image from a writer whose locks cannot be read")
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
		{"released, and the target asks", released, false, reports(asking(locked, true)), false},
		{"unknown, and our requests wait", unknown, true, idle, true},
		{"pending, and nothing waits", pending, false, idle, false},
		{"unknown, but the target asks", unknown, true, reports(asking(locked, true)), false},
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

// M2, m4: a state that is not read never stops the bound on a wait; a
// write lock on the waiting side and a switchover do.
func TestDrainsWait(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		holder, writer v1alpha1.ResourceSharedHolder
		want           bool
	}{
		{unlocked, locked, true},
		{unknown, locked, true},
		{pending, locked, true},
		{unlocked, unknown, true},
		{unlocked, pending, true},
		{locked, locked, false},
		{unlocked, released, false},
		{unknown, released, false},
		{unlocked, noLocks, false},
		{unlocked, noHolder, false},
		{"", locked, false},
	} {
		if got := attach.DrainsWait(tc.holder, tc.writer); got != tc.want {
			t.Errorf("holder %q, writer %q: %v, want %v", tc.holder, tc.writer, got, tc.want)
		}
	}
}

// The guard behind every takeover: a node whose report says the image
// is open, at any epoch, keeps every other node from opening it, here
// the intent of a writer that lost a race with a move.
func TestNobodyElseOnAnOlderEpoch(t *testing.T) {
	t.Parallel()

	vol := twoNodes()
	vol.Spec.Attach.Epoch, vol.Spec.Attach.WriterNode = 6, "b"
	open := int64(5)

	intent := online("a", v1alpha1.ResourceSharedStateActivating, 5, true)
	intent.Shared.ImageOpenEpoch = &open

	if err := attach.NobodyElse(vol, "b", reports(intent)); !errors.Is(err, attach.ErrHeldElsewhere) {
		t.Fatalf("an older epoch's intent: %v", err)
	}

	intent.Shared.ImageOpenEpoch = nil

	if err := attach.NobodyElse(vol, "b", reports(intent)); err != nil {
		t.Fatalf("without the image: %v", err)
	}
}
