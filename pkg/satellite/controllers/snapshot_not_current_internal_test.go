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
	"fmt"
	"testing"

	"k8s.io/apimachinery/pkg/api/meta"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
)

const (
	peerInSync = `{"name":"n2","connection-state":"Connected","peer_devices":[{"volume":0,"replication-state":"Established"}]}`
	peerCutOff = `{"name":"n2","connection-state":"Connecting","peer_devices":[{"volume":0,"replication-state":"Off"}]}`
)

// notCurrentRig is a satellite on n1 asked to snapshot a resource whose
// other replica is on n2, connected as given. Its disk is UpToDate all
// along, as a cut-off replica's is.
func notCurrentRig(t *testing.T, connection string) *windowRig {
	t.Helper()

	rig := newWindowRig(t)
	rig.kernel.set(func() { rig.kernel.res[windowTestResource].connections = connection })

	snap := rig.snapshot()
	snap.Spec.Nodes = []string{"n1", "n2"}

	err := rig.cli.Update(t.Context(), &snap)
	if err != nil {
		t.Fatal(err)
	}

	return rig
}

func assertRefusedNotCurrent(t *testing.T, rig *windowRig) {
	t.Helper()

	snap := rig.snapshot()

	cond := meta.FindStatusCondition(snap.Status.Conditions, blockstoriov1alpha1.SnapshotStatusConditionType)
	if cond == nil || !blockstoriov1alpha1.IsSnapshotAbortNotUpToDate(cond.Message) {
		t.Errorf("the refusal is not on record as a replica that is not UpToDate: %+v", cond)
	}

	if perNodeStatusReady(snap.Status.NodeStatus, "n1") {
		t.Error("a copy of a replica cut off from its peer was reported as taken")
	}

	if n := rig.provider.takeCount(); n != 0 {
		t.Errorf("snapshot taken %d times of a replica that may be behind", n)
	}
}

// TestCutOffReplicaIsRefusedBeforeTheSuspend: a replica that lost its peer
// keeps the UpToDate it had, in its published state and in the kernel, while
// the peer goes on taking writes. A snapshot of it holds old data.
func TestCutOffReplicaIsRefusedBeforeTheSuspend(t *testing.T) {
	t.Parallel()

	rig := notCurrentRig(t, peerCutOff)
	rig.reconcile()

	assertRefusedNotCurrent(t, rig)

	// Its connection comes back; the refusal stands.
	rig.kernel.set(func() { rig.kernel.res[windowTestResource].connections = peerInSync })
	rig.reconcile()

	if n := rig.kernel.count("drbdadm suspend-io " + windowTestResource); n != 0 {
		t.Errorf("I/O suspended %d times for a refused take", n)
	}
}

// TestUnreadableReplicaIsRefused: a state that cannot be read does not
// vouch for the replica.
func TestUnreadableReplicaIsRefused(t *testing.T) {
	t.Parallel()

	rig := notCurrentRig(t, peerInSync)
	rig.kernel.set(func() { rig.kernel.statusFails = true })
	rig.reconcile()

	assertRefusedNotCurrent(t, rig)
}

// TestOutsideReplicaAwayWithoutQuorumIsRefused: the snapshot is asked of n1
// alone while n2, which has a replica too, is cut off. With quorum off the
// kernel reports quorum all the same, and n2 may be the one taking writes.
func TestOutsideReplicaAwayWithoutQuorumIsRefused(t *testing.T) {
	t.Parallel()

	const show = `[{"resource":"pvc-1","options":{"quorum":"%s"},` +
		`"connections":[{"net":{"_name":"n2"},"volumes":[{"disk":{"bitmap":%t}}]}]}]`

	for name, tc := range map[string]struct {
		quorum  string
		disk    bool
		refused bool
	}{
		"quorum off":                {"off", true, true},
		"quorum off, diskless peer": {"off", false, false},
		"majority":                  {"majority", true, false},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			rig := notCurrentRig(t, peerCutOff)
			rig.kernel.set(func() { rig.kernel.res[windowTestResource].show = fmt.Sprintf(show, tc.quorum, tc.disk) })

			snap := rig.snapshot()
			snap.Spec.Nodes = []string{"n1"}

			err := rig.cli.Update(t.Context(), &snap)
			if err != nil {
				t.Fatal(err)
			}

			rig.reconcile()

			if tc.refused {
				assertRefusedNotCurrent(t, rig)
			} else if !rig.node().SuspendIOAcked {
				t.Error("a replica nothing can be ahead of was refused")
			}
		})
	}
}

// TestReplicaCutOffInsideTheWindowIsRefused: the connection drops after the
// suspend and before the take, or the resource leaves the kernel.
func TestReplicaCutOffInsideTheWindowIsRefused(t *testing.T) {
	t.Parallel()

	for name, change := range map[string]func(*fakeKernel, *fakeKernelResource){
		"cut off":          func(_ *fakeKernel, res *fakeKernelResource) { res.connections = peerCutOff },
		"no longer loaded": func(k *fakeKernel, _ *fakeKernelResource) { delete(k.res, windowTestResource) },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			rig := notCurrentRig(t, peerInSync)
			rig.reconcile()

			if !rig.node().SuspendIOAcked {
				t.Fatal("the suspend of a replica in sync was not acknowledged")
			}

			rig.kernel.set(func() { change(rig.kernel, rig.kernel.res[windowTestResource]) })
			rig.controllerSets(true, true)
			rig.reconcile()
			eventually(t, "the refusal", func() bool {
				snap := rig.snapshot()

				return snapshotTakeEnded(&snap)
			})
			assertRefusedNotCurrent(t, rig)

			// The node lets I/O go without waiting for the controller.
			rig.reconcile()

			if rig.kernel.isSuspended() {
				t.Error("I/O left suspended after a refused take")
			}
		})
	}
}
