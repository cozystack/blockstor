//go:build integration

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

package integration

import (
	"slices"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/sharedlun/attach"
	"github.com/cozystack/blockstor/tests/integration/harness"
)

const (
	takeoverRD     = "pvc-q"
	takeoverVolume = "pvc-q-00000"
)

// takeoverReport is one node's report about volume 0 of pvc-q.
type takeoverReport struct {
	epoch   int64
	opened  *int64
	waiting bool
	holder  blockstoriov1alpha1.ResourceSharedHolder
}

func (e *attachEnv) takeoverReport(t *testing.T, node string, rep takeoverReport) {
	t.Helper()

	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var res blockstoriov1alpha1.Resource

		err := e.cli.Get(t.Context(), client.ObjectKey{Name: takeoverRD + "." + node}, &res)
		if err != nil {
			return err
		}

		res.Status.Shared = []blockstoriov1alpha1.ResourceSharedStatus{{
			VolumeNumber: 0, ObservedEpoch: rep.epoch, State: blockstoriov1alpha1.ResourceSharedStateActive,
			ImageOpenEpoch: rep.opened, Waiting: rep.waiting, Holder: rep.holder,
		}}

		return e.cli.Status().Update(t.Context(), &res)
	})
	if err != nil {
		t.Fatalf("report on %s: %v", node, err)
	}
}

func (e *attachEnv) takeoverAttach(t *testing.T) blockstoriov1alpha1.SharedVolumeAttach {
	t.Helper()

	var vol blockstoriov1alpha1.SharedVolume

	err := e.cli.Get(t.Context(), client.ObjectKey{Name: takeoverVolume}, &vol)
	if err != nil {
		t.Fatalf("get shared volume: %v", err)
	}

	return vol.Spec.Attach
}

// startTakeover is the attach environment with pvc-q, a Ready qcow2
// volume attached to worker-1 (the writer) and worker-2 at epoch 2.
func startTakeover(t *testing.T) *attachEnv {
	t.Helper()

	e := startAttachEnv(t)
	w1, w2 := harness.NodeWorker1, harness.NodeWorker2
	ctx := t.Context()

	err := e.cli.Create(ctx, &blockstoriov1alpha1.ResourceDefinition{
		ObjectMeta: metav1.ObjectMeta{Name: takeoverRD},
		Spec: blockstoriov1alpha1.ResourceDefinitionSpec{
			LayerStack:        []string{"STORAGE"},
			VolumeDefinitions: []blockstoriov1alpha1.ResourceDefinitionVolume{{VolumeNumber: 0, SizeKib: 4096}},
		},
	})
	if err != nil {
		t.Fatalf("create definition: %v", err)
	}

	// The volume exists before the replicas, so that the controller
	// that creates volumes for replicas finds it; it is attached once
	// both replicas exist, or the gate would release the nodes as gone.
	vol := newSharedVolume("x", blockstoriov1alpha1.SharedVolumeFormatQcow2, blockstoriov1alpha1.SharedVolumeAttach{Epoch: 1})
	vol.Name, vol.Spec.ResourceDefinition = takeoverVolume, takeoverRD

	err = e.cli.Create(ctx, vol)
	if err != nil {
		t.Fatalf("create shared volume: %v", err)
	}

	vol.Status.Phase = blockstoriov1alpha1.SharedVolumePhaseReady

	err = e.cli.Status().Update(ctx, vol)
	if err != nil {
		t.Fatalf("mark ready: %v", err)
	}

	for _, node := range []string{w1, w2} {
		err = e.cli.Create(ctx, &blockstoriov1alpha1.Resource{
			ObjectMeta: metav1.ObjectMeta{Name: takeoverRD + "." + node},
			Spec: blockstoriov1alpha1.ResourceSpec{
				ResourceDefinitionName: takeoverRD, NodeName: node, StoragePool: "san",
				Props: map[string]string{"StorPoolName": "san"},
			},
		})
		if err != nil {
			t.Fatalf("create replica on %s: %v", node, err)
		}
	}

	err = retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var fresh blockstoriov1alpha1.SharedVolume

		err := e.cli.Get(ctx, client.ObjectKey{Name: takeoverVolume}, &fresh)
		if err != nil {
			return err
		}

		fresh.Spec.Attach = blockstoriov1alpha1.SharedVolumeAttach{Epoch: 2, Nodes: []string{w1, w2}, WriterNode: w1}

		return e.cli.Update(ctx, &fresh)
	})
	if err != nil {
		t.Fatalf("attach both nodes: %v", err)
	}

	return e
}

// docs/shared-lun-qcow2.md 9.2, step 3, against the API server: the
// controller moves the writer of a two-node qcow2 volume only once the
// other member reports waiting I/O and the writer reports, at the current
// epoch, that it gave the image up. A writer that still has the image
// open, or whose report is older, keeps it; the image goes back the same
// way. Every decision is read from stored state, so a restart of any
// party between two steps finds the same answer.
func TestSharedQcow2WriterMovesOnlyAfterTheGiveUp(t *testing.T) {
	e := startTakeover(t)
	w1, w2 := harness.NodeWorker1, harness.NodeWorker2
	at := func(epoch int64) *int64 { return &epoch }

	stays := func(what string, writer string, epoch int64) {
		t.Helper()

		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			if cur := e.takeoverAttach(t); cur.WriterNode != writer || cur.Epoch != epoch {
				t.Fatalf("%s: the writer moved: %+v", what, cur)
			}

			time.Sleep(100 * time.Millisecond)
		}
	}

	// worker-2 waits; worker-1 still has the image open.
	e.takeoverReport(t, w2, takeoverReport{epoch: 2, waiting: true})
	e.takeoverReport(t, w1, takeoverReport{epoch: 2, opened: at(2)})
	stays("the writer has the image open", w1, 2)

	// worker-1's give-up is an older epoch's.
	e.takeoverReport(t, w1, takeoverReport{epoch: 1})
	stays("the give-up is stale", w1, 2)

	// worker-1 gave the image up under the current epoch.
	e.takeoverReport(t, w1, takeoverReport{epoch: 2})
	attachEventually(t, attachWithin, "the writer moves to worker-2", func() bool {
		cur := e.takeoverAttach(t)

		return cur.WriterNode == w2 && cur.Epoch == 3 && len(cur.Nodes) == 2
	})

	// worker-2 opens the image; worker-1 now waits: no move until
	// worker-2 gives it up, then it goes back.
	e.takeoverReport(t, w2, takeoverReport{epoch: 3, opened: at(3)})
	e.takeoverReport(t, w1, takeoverReport{epoch: 3, waiting: true})
	stays("the new writer has the image open", w2, 3)

	e.takeoverReport(t, w2, takeoverReport{epoch: 3})
	attachEventually(t, attachWithin, "the writer moves back to worker-1", func() bool {
		cur := e.takeoverAttach(t)

		return cur.WriterNode == w1 && cur.Epoch == 4
	})

	// QN8, through the API server's validation of the holder state: a
	// request waits on worker-2 while worker-1's QEMU, which gave the
	// image up, has the write lock again (a cancelled migration); the
	// writer does not move. Once worker-1's QEMU released the lock and
	// worker-1 stands by with the image closed, the request asks for it
	// whatever the holders say, before worker-2's QEMU locks (inc1).
	e.takeoverReport(t, w1, takeoverReport{epoch: 4, holder: blockstoriov1alpha1.ResourceSharedHolderWriteLocked})
	e.takeoverReport(t, w2, takeoverReport{
		epoch: 4, waiting: true, holder: blockstoriov1alpha1.ResourceSharedHolderUnlocked,
	})
	stays("the writer's QEMU locked again", w1, 4)

	e.takeoverReport(t, w1, takeoverReport{epoch: 4, holder: blockstoriov1alpha1.ResourceSharedHolderWriteReleased})
	attachEventually(t, attachWithin, "the writer moves to the target that waits", func() bool {
		cur := e.takeoverAttach(t)

		return cur.WriterNode == w2 && cur.Epoch == 5
	})
}

func (e *attachEnv) contended(t *testing.T) *metav1.Condition {
	t.Helper()

	var vol blockstoriov1alpha1.SharedVolume

	err := e.cli.Get(t.Context(), client.ObjectKey{Name: takeoverVolume}, &vol)
	if err != nil {
		t.Fatalf("get shared volume: %v", err)
	}

	return meta.FindStatusCondition(vol.Status.Conditions, blockstoriov1alpha1.SharedVolumeConditionContended)
}

// docs/shared-lun-qcow2.md 9.5: a qcow2 volume whose image changes
// hands a few times within a minute is Contended; one move, a live
// migration, is not.
func TestSharedQcow2ImageMovesMakeAVolumeContended(t *testing.T) {
	e := startTakeover(t)
	nodes := [2]string{harness.NodeWorker1, harness.NodeWorker2}

	for move := range attach.ContentionMoves {
		epoch := int64(2 + move)
		writer, other := nodes[move%2], nodes[(move+1)%2]

		// The other member waits and the writer gives the image up.
		e.takeoverReport(t, other, takeoverReport{epoch: epoch, waiting: true})
		e.takeoverReport(t, writer, takeoverReport{epoch: epoch})
		attachEventually(t, attachWithin, "the image moves", func() bool {
			cur := e.takeoverAttach(t)

			return cur.WriterNode == other && cur.Epoch == epoch+1
		})

		if move == 0 {
			// Give the controller its pass on the first move, then
			// check that one move leaves the volume settled.
			time.Sleep(time.Second)

			if cond := e.contended(t); cond != nil && cond.Status != metav1.ConditionFalse {
				t.Fatalf("one move made the volume contended: %+v", cond)
			}
		}
	}

	attachEventually(t, attachWithin, "Contended turns True", func() bool {
		cond := e.contended(t)

		return cond != nil && cond.Status == metav1.ConditionTrue && cond.Reason == "ImageMoves"
	})
}

// settling writes the coordinator's report that node's keys are
// preempted and the fence waits for the target to drain (D57): Fenced
// and settling, the preempt not recorded yet.
func (e *attachEnv) settling(t *testing.T, node string) {
	t.Helper()

	epoch := e.member(t, node).KeyEpoch

	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var space blockstoriov1alpha1.SharedSpace

		err := e.cli.Get(t.Context(), client.ObjectKey{Name: "san-a"}, &space)
		if err != nil {
			return err
		}

		r := &space.Status.Reservations
		r.State = blockstoriov1alpha1.SharedSpaceReservationsEnabled
		r.Nodes = slices.DeleteFunc(r.Nodes, func(n blockstoriov1alpha1.SharedSpaceNodeReservation) bool { return n.Node == node })
		r.Nodes = append(r.Nodes, blockstoriov1alpha1.SharedSpaceNodeReservation{
			Node: node, State: blockstoriov1alpha1.SharedSpaceNodeFenced, KeyEpoch: epoch, Settling: true,
		})

		return e.cli.Status().Update(t.Context(), &space)
	})
	if err != nil {
		t.Fatalf("settling %s: %v", node, err)
	}
}

// D45, D57 for the qcow2 takeover: the writer of a qcow2 volume that is
// lost keeps the image while its fence settles. Its keys are preempted
// and the entry says Fenced, but until the coordinator records the
// preempt after the target drain, it does not enter attach.fenced, which
// is what the other member's acquire reads (NobodyElse), it stays in
// attach.nodes, and the writer does not move. Only the recorded preempt
// releases it.
func TestSharedQcow2TakeoverWaitsForTheRecordedPreempt(t *testing.T) {
	e := startTakeover(t)
	w1, w2 := harness.NodeWorker1, harness.NodeWorker2
	at := func(epoch int64) *int64 { return &epoch }

	e.takeoverReport(t, w1, takeoverReport{epoch: 2, opened: at(2)})
	e.takeoverReport(t, w2, takeoverReport{epoch: 2, waiting: true})

	e.enableReservations(t)
	e.stack.Satellite.SimulateNodeOffline(w1)
	waitForNodeConnectionStatus(t, e.stack, w1, blockstoriov1alpha1.NodeConnectionStatusOffline)

	cli := &harness.CLI{URL: e.stack.RestURL}
	harness.AssertNotRefused(t, "node lost "+w1, cli.JSON(t, "node", "lost", w1))

	attachEventually(t, attachWithin, "the controller decides to fence worker-1", func() bool {
		return e.member(t, w1).Fenced
	})

	e.settling(t, w1)

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		cur := e.takeoverAttach(t)
		if cur.WriterNode != w1 || !slices.Contains(cur.Nodes, w1) || slices.ContainsFunc(cur.Fenced, func(f blockstoriov1alpha1.SharedVolumeFence) bool {
			return f.Node == w1
		}) {
			t.Fatalf("worker-1 lost the image while its fence settles: %+v", cur)
		}

		if e.member(t, w1).Preempted {
			t.Fatal("the controller recorded the preempt from a settling entry")
		}

		time.Sleep(100 * time.Millisecond)
	}

	e.observe(t, w1, blockstoriov1alpha1.SharedSpaceNodeFenced, true)

	// The recorded preempt overrules worker-1: it leaves the volume
	// (through attach.fenced, which the controller drops again at once
	// because its node object is gone), and worker-2 is the writer.
	attachEventually(t, attachWithin, "worker-1 leaves the volume once the preempt is recorded", func() bool {
		cur := e.takeoverAttach(t)

		return !slices.Contains(cur.Nodes, w1) && cur.WriterNode == w2
	})
}
