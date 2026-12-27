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

package controllers

import (
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/event"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
)

// writerRig is a satellite on n1 while a snapshot takes its copies on n2
// and n3. The resource is on n1 as well, without a disk, unless absent.
func writerRig(t *testing.T, absent bool) *windowRig {
	t.Helper()

	rig := newWindowRig(t)

	snap := rig.snapshot()
	snap.Spec.Nodes = []string{"n2", "n3"}
	snap.Finalizers = nil

	err := rig.cli.Update(t.Context(), &snap)
	if err != nil {
		t.Fatal(err)
	}

	if !absent {
		rig.create(&blockstoriov1alpha1.Resource{
			ObjectMeta: metav1.ObjectMeta{Name: windowTestResource + ".n1"},
			Spec: blockstoriov1alpha1.ResourceSpec{
				ResourceDefinitionName: windowTestResource, NodeName: "n1", Flags: []string{"DISKLESS"},
			},
		})
	}

	return rig
}

// TestNodeWithoutACopySuspendsItsWriter: an application on a node without a
// replica writes to every replica. Suspending the replicas' nodes alone
// does not hold those writes back, and each copy ends up with others.
func TestNodeWithoutACopySuspendsItsWriter(t *testing.T) {
	t.Parallel()

	rig := writerRig(t, false)
	rig.reconcile()

	if !rig.node().SuspendIOAcked || !rig.kernel.isSuspended() {
		t.Fatal("the writer's node did not suspend I/O")
	}

	// The take is for the others.
	rig.controllerSets(true, true)
	rig.reconcile()
	rig.r.watchWindows(t.Context())

	if w := rig.r.windowsFor().get(windowTestSnapshot); w == nil || w.take != nil {
		t.Error("a node without a copy to take started one, or closed its window")
	}

	if !rig.kernel.isSuspended() {
		t.Error("I/O resumed while the copies are being taken")
	}

	rig.controllerSets(false, false)
	rig.reconcile()

	if rig.kernel.isSuspended() || rig.node().SuspendIOAcked {
		t.Error("I/O not resumed after the take")
	}

	snap := rig.snapshot()
	if len(snap.Finalizers) != 0 {
		t.Errorf("a node without a copy holds the snapshot: %v", snap.Finalizers)
	}
}

// TestNodeWithoutTheResourceStaysOut: nothing to suspend, nothing to say.
func TestNodeWithoutTheResourceStaysOut(t *testing.T) {
	t.Parallel()

	for name, rig := range map[string]*windowRig{
		"no resource here":      writerRig(t, true),
		"not in the kernel yet": writerRig(t, false),
		"take already started":  writerRig(t, false),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			switch name {
			case "not in the kernel yet":
				rig.kernel.set(func() { delete(rig.kernel.res, windowTestResource) })
			case "take already started":
				rig.controllerSets(true, true)
			}

			rig.reconcile()

			if n := rig.kernel.count("drbdadm suspend-io " + windowTestResource); n != 0 {
				t.Errorf("I/O suspended %d times", n)
			}

			if snap := rig.snapshot(); len(snap.Status.NodeStatus) != 0 {
				t.Errorf("status written: %+v", snap.Status.NodeStatus)
			}
		})
	}
}

// TestNodeWithoutACopySeesTheSuspend: the order to suspend, and the one to
// resume, reach a node the snapshot does not list.
func TestNodeWithoutACopySeesTheSuspend(t *testing.T) {
	t.Parallel()

	suspended := windowSnapshot(windowTestSnapshot, windowTestResource)
	suspended.Spec.Nodes = []string{"n2"}

	resumed := suspended.DeepCopy()
	resumed.Spec.SuspendIO = false

	p := snapshotNodePredicate("n1")

	if !p.Create(event.CreateEvent{Object: suspended}) {
		t.Error("the suspend is filtered out")
	}

	if !p.Update(event.UpdateEvent{ObjectOld: suspended, ObjectNew: resumed}) {
		t.Error("the resume is filtered out")
	}

	if p.Update(event.UpdateEvent{ObjectOld: resumed, ObjectNew: resumed}) {
		t.Error("a snapshot of other nodes that suspends nothing is let through")
	}
}

// TestTakeRefusedWhileAWriterIsNotSuspended: the node that writes is one
// the controller did not know of, or its satellite predates this and never
// suspends.
func TestTakeRefusedWhileAWriterIsNotSuspended(t *testing.T) {
	t.Parallel()

	const writer = `,{"name":"n3","connection-state":"Connected","peer-role":"Primary",` +
		`"peer_devices":[{"volume":0,"replication-state":"Established","peer-disk-state":"Diskless"}]}`

	for name, acked := range map[string]bool{"not suspended": false, "suspended": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			rig := notCurrentRig(t, peerInSync+writer)
			rig.reconcile()

			if !rig.node().SuspendIOAcked {
				t.Fatal("the suspend was not acknowledged")
			}

			if acked {
				snap := rig.snapshot()
				snap.Status.NodeStatus = append(snap.Status.NodeStatus,
					blockstoriov1alpha1.SnapshotPerNodeStatus{NodeName: "n3", SuspendIOAcked: true})

				err := rig.cli.Status().Update(t.Context(), &snap)
				if err != nil {
					t.Fatal(err)
				}
			}

			rig.controllerSets(true, true)
			rig.reconcile()

			if acked {
				eventually(t, "the take", func() bool { return rig.provider.takeCount() == 1 })

				return
			}

			eventually(t, "the refusal", func() bool {
				snap := rig.snapshot()

				return snapshotTakeEnded(&snap)
			})
			assertRefusedNotCurrent(t, rig)
		})
	}
}

// TestVolumeAttachedDuringTheSuspendIsSuspended: a pod is being attached to
// this node while the snapshot starts. Its device comes up without an event
// for this controller, and its writer has to be held too.
func TestVolumeAttachedDuringTheSuspendIsSuspended(t *testing.T) {
	t.Parallel()

	rig := writerRig(t, false)

	var saved *fakeKernelResource

	rig.kernel.set(func() {
		saved = rig.kernel.res[windowTestResource]
		delete(rig.kernel.res, windowTestResource)
	})

	if res := rig.reconcileName(windowTestSnapshot); res.RequeueAfter == 0 {
		t.Fatal("a resource that is not up yet is not looked at again")
	}

	rig.kernel.set(func() { rig.kernel.res[windowTestResource] = saved })
	rig.reconcile()

	if !rig.node().SuspendIOAcked || !rig.kernel.isSuspended() {
		t.Error("the node did not suspend once the resource was up")
	}
}

// TestNodeWithoutACopyKeepsOneWindow covers a window whose ack was lost, one
// that has ended, and a take that ended while the order still stands.
func TestNodeWithoutACopyKeepsOneWindow(t *testing.T) {
	t.Parallel()

	setStatus := func(t *testing.T, rig *windowRig, change func(*blockstoriov1alpha1.SnapshotStatus)) {
		t.Helper()

		snap := rig.snapshot()
		change(&snap.Status)

		err := rig.cli.Status().Update(t.Context(), &snap)
		if err != nil {
			t.Fatal(err)
		}
	}
	dropAck := func(st *blockstoriov1alpha1.SnapshotStatus) { st.NodeStatus = nil }

	t.Run("the ack is written again", func(t *testing.T) {
		t.Parallel()

		rig := writerRig(t, false)
		rig.reconcile()
		setStatus(t, rig, dropAck)
		rig.reconcile()

		if n := rig.kernel.count("drbdadm suspend-io " + windowTestResource); n != 1 || !rig.node().SuspendIOAcked {
			t.Errorf("suspended %d times, acked %t; want once, true", n, rig.node().SuspendIOAcked)
		}
	})

	t.Run("an ended window stays ended", func(t *testing.T) {
		t.Parallel()

		rig := writerRig(t, false)
		rig.reconcile()

		err := rig.r.closeWindow(t.Context(), windowTestSnapshot, false, "")
		if err != nil {
			t.Fatal(err)
		}

		setStatus(t, rig, dropAck)
		rig.reconcile()

		if rig.kernel.isSuspended() {
			t.Error("I/O suspended again after the window ended")
		}
	})

	t.Run("a take that ended resumes", func(t *testing.T) {
		t.Parallel()

		rig := writerRig(t, false)
		rig.reconcile()
		setStatus(t, rig, func(st *blockstoriov1alpha1.SnapshotStatus) {
			st.Flags = []string{blockstoriov1alpha1.SnapshotStatusFlagFailed}
		})
		rig.reconcile()

		if rig.kernel.isSuspended() {
			t.Error("I/O still suspended after the snapshot failed")
		}
	})
}
