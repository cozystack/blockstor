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
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/tests/integration/harness"
)

const (
	attachRD     = "pvc-sh"
	attachVolume = "pvc-sh-00000"
	attachWithin = 20 * time.Second
)

type attachEnv struct {
	stack *harness.Stack
	cli   client.Client
}

// startAttachEnv is the stack with a SHARED_LVM pool "san" of space san-a
// on worker-1 and worker-2 (both members of the space), the STORAGE-only
// definition pvc-sh with one 4 MiB volume and a replica on worker-1, and
// its SharedVolume marked Ready, as the coordinator would after creating
// the LV.
func startAttachEnv(t *testing.T) *attachEnv {
	t.Helper()

	stack := harness.StartStack(t)
	harness.SeedThreeNodeCluster(t, stack)

	env := &attachEnv{stack: stack, cli: stack.Env.Client}
	ctx := t.Context()

	for _, node := range []string{harness.NodeWorker1, harness.NodeWorker2} {
		err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
			var n blockstoriov1alpha1.Node

			err := env.cli.Get(ctx, client.ObjectKey{Name: node}, &n)
			if err != nil {
				return err
			}

			if n.Spec.Props == nil {
				n.Spec.Props = map[string]string{}
			}

			n.Spec.Props[apiv1.SharedSpaceNodeProp("san-a")] = "true"

			return env.cli.Update(ctx, &n)
		})
		if err != nil {
			t.Fatalf("join %s to the space: %v", node, err)
		}

		err = env.cli.Create(ctx, &blockstoriov1alpha1.StoragePool{
			ObjectMeta: metav1.ObjectMeta{Name: "san." + node, Labels: map[string]string{"blockstor.org/node-name": node}},
			Spec: blockstoriov1alpha1.StoragePoolSpec{
				NodeName: node, PoolName: "san", ProviderKind: "SHARED_LVM", SharedSpaceID: "san-a",
			},
		})
		if err != nil {
			t.Fatalf("create shared pool on %s: %v", node, err)
		}
	}

	err := env.cli.Create(ctx, &blockstoriov1alpha1.ResourceDefinition{
		ObjectMeta: metav1.ObjectMeta{Name: attachRD},
		Spec: blockstoriov1alpha1.ResourceDefinitionSpec{
			LayerStack:        []string{"STORAGE"},
			VolumeDefinitions: []blockstoriov1alpha1.ResourceDefinitionVolume{{VolumeNumber: 0, SizeKib: 4096}},
		},
	})
	if err != nil {
		t.Fatalf("create definition: %v", err)
	}

	err = env.cli.Create(ctx, &blockstoriov1alpha1.Resource{
		ObjectMeta: metav1.ObjectMeta{Name: attachRD + "." + harness.NodeWorker1},
		Spec: blockstoriov1alpha1.ResourceSpec{
			ResourceDefinitionName: attachRD, NodeName: harness.NodeWorker1, StoragePool: "san",
			Props: map[string]string{"StorPoolName": "san"},
		},
	})
	if err != nil {
		t.Fatalf("create replica: %v", err)
	}

	attachEventually(t, attachWithin, "the SharedVolume is created", func() bool {
		var vol blockstoriov1alpha1.SharedVolume

		if env.cli.Get(ctx, client.ObjectKey{Name: attachVolume}, &vol) != nil {
			return false
		}

		vol.Status.Phase = blockstoriov1alpha1.SharedVolumePhaseReady

		return env.cli.Status().Update(ctx, &vol) == nil
	})

	return env
}

func (e *attachEnv) attach(t *testing.T) blockstoriov1alpha1.SharedVolumeAttach {
	t.Helper()

	var vol blockstoriov1alpha1.SharedVolume

	err := e.cli.Get(t.Context(), client.ObjectKey{Name: attachVolume}, &vol)
	if err != nil {
		t.Fatalf("get shared volume: %v", err)
	}

	return vol.Spec.Attach
}

func (e *attachEnv) replica(t *testing.T, node string) blockstoriov1alpha1.Resource {
	t.Helper()

	var res blockstoriov1alpha1.Resource

	err := e.cli.Get(t.Context(), client.ObjectKey{Name: attachRD + "." + node}, &res)
	if err != nil {
		t.Fatalf("get replica on %s: %v", node, err)
	}

	return res
}

// report writes what node's satellite reports about volume 0 after acting
// at epoch: Active with a device, or released.
func (e *attachEnv) report(t *testing.T, node string, state blockstoriov1alpha1.ResourceSharedState, epoch int64) {
	t.Helper()

	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		res := e.replica(t, node)

		shared := blockstoriov1alpha1.ResourceSharedStatus{VolumeNumber: 0, ObservedEpoch: epoch, State: state}
		if state != blockstoriov1alpha1.ResourceSharedStateActive {
			shared.ReleasedEpoch = epoch
		}

		res.Status.Shared = []blockstoriov1alpha1.ResourceSharedStatus{shared}

		return e.cli.Status().Update(t.Context(), &res)
	})
	if err != nil {
		t.Fatalf("report %s on %s: %v", state, node, err)
	}
}

func (e *attachEnv) makeAvailable(t *testing.T, node string) (int, string) {
	t.Helper()

	return sharedRequest(t, http.MethodPost,
		e.stack.RestURL+"/v1/resource-definitions/"+attachRD+"/resources/"+node+"/make-available", "{}")
}

func inactive(res *blockstoriov1alpha1.Resource) bool {
	return slices.Contains(res.Spec.Flags, apiv1.ResourceFlagInactive)
}

// docs/shared-lun.md 8.1, 6.1 against the API server: make-available
// grants the first node; a second node is added beside it, the first one
// idle, and nobody is released (D20, D59); the first node's own
// unmake-available puts it in releasing, the controller drains releasing
// on its epoch-qualified confirmation, and the INACTIVE flag follows
// attach.nodes.
func TestSharedAttachSecondNodeThenRelease(t *testing.T) {
	e := startAttachEnv(t)
	w1, w2 := harness.NodeWorker1, harness.NodeWorker2

	type answer struct {
		code int
		body string
	}

	done := make(chan answer, 1)

	go func() {
		code, body := e.makeAvailable(t, w1)
		done <- answer{code, body}
	}()

	attachEventually(t, attachWithin, "worker-1 is granted", func() bool {
		return slices.Equal(e.attach(t).Nodes, []string{w1})
	})

	e.report(t, w1, blockstoriov1alpha1.ResourceSharedStateActive, 1)

	got := <-done
	if got.code != http.StatusOK {
		t.Fatalf("make-available on worker-1: %d %s", got.code, got.body)
	}

	attachEventually(t, attachWithin, "worker-1 loses INACTIVE", func() bool {
		res := e.replica(t, w1)

		return !inactive(&res)
	})

	code, body := e.makeAvailable(t, w2)
	if code != http.StatusOK || !strings.Contains(body, "no device yet") {
		t.Fatalf("make-available on worker-2: %d %s", code, body)
	}

	cur := e.attach(t)
	if !slices.Equal(cur.Nodes, []string{w1, w2}) || len(cur.Releasing) != 0 {
		t.Fatalf("attach after the second node: %+v", cur)
	}

	attachEventually(t, attachWithin, "both replicas lose INACTIVE", func() bool {
		r1, r2 := e.replica(t, w1), e.replica(t, w2)

		return !inactive(&r1) && !inactive(&r2) && r2.Spec.StoragePool == "san"
	})

	code, body = sharedRequest(t, http.MethodPost,
		e.stack.RestURL+"/v1/resource-definitions/"+attachRD+"/resources/"+w1+"/unmake-available", "{}")
	if code != http.StatusOK {
		t.Fatalf("unmake-available on worker-1: %d %s", code, body)
	}

	cur = e.attach(t)
	if !slices.Equal(cur.Nodes, []string{w2}) ||
		!slices.Equal(cur.Releasing, []blockstoriov1alpha1.SharedVolumeRelease{{Node: w1, SinceEpoch: 3}}) {
		t.Fatalf("attach after the release: %+v", cur)
	}

	attachEventually(t, attachWithin, "the INACTIVE flags follow attach.nodes", func() bool {
		r1, r2 := e.replica(t, w1), e.replica(t, w2)

		return inactive(&r1) && !inactive(&r2)
	})

	// A confirmation under an older epoch does not drain releasing.
	e.report(t, w1, blockstoriov1alpha1.ResourceSharedStateInactive, 2)
	time.Sleep(time.Second)

	if len(e.attach(t).Releasing) != 1 {
		t.Fatalf("a stale confirmation drained releasing: %+v", e.attach(t))
	}

	e.report(t, w1, blockstoriov1alpha1.ResourceSharedStateInactive, 3)

	attachEventually(t, attachWithin, "releasing drains", func() bool {
		return len(e.attach(t).Releasing) == 0
	})
}

// docs/shared-lun.md 9.2: on a space without reservations the
// out-of-service taint fences an offline node that holds a volume, so the
// volume may be attached elsewhere.
func TestSharedAttachTaintFencesWithoutReservations(t *testing.T) {
	e := startAttachEnv(t)
	w1, w2 := harness.NodeWorker1, harness.NodeWorker2
	ctx := t.Context()

	go e.makeAvailable(t, w1)

	attachEventually(t, attachWithin, "worker-1 is granted", func() bool {
		return slices.Equal(e.attach(t).Nodes, []string{w1})
	})

	e.report(t, w1, blockstoriov1alpha1.ResourceSharedStateActive, 1)
	e.stack.Satellite.SimulateNodeOffline(w1)
	waitForNodeConnectionStatus(t, e.stack, w1, blockstoriov1alpha1.NodeConnectionStatusOffline)

	code, body := e.makeAvailable(t, w2)
	if code != http.StatusConflict || !strings.Contains(body, "fence") {
		t.Fatalf("make-available before the fence: %d %s", code, body)
	}

	err := e.cli.Create(ctx, &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: w1},
		Spec: corev1.NodeSpec{Taints: []corev1.Taint{{
			Key: "node.kubernetes.io/out-of-service", Value: "nodeshutdown", Effect: corev1.TaintEffectNoExecute,
		}}},
	})
	if err != nil {
		t.Fatalf("taint worker-1: %v", err)
	}

	attachEventually(t, attachWithin, "worker-1 is fenced by the taint", func() bool {
		cur := e.attach(t)

		return len(cur.Nodes) == 0 && len(cur.Fenced) == 1 && cur.Fenced[0].Node == w1
	})

	code, body = e.makeAvailable(t, w2)
	if code != http.StatusOK {
		t.Fatalf("make-available after the fence: %d %s", code, body)
	}
}

// docs/shared-lun.md 9.2, D22, D45: on a space with reservations an
// attached node that goes offline blocks a new attach until it is fenced.
// The out-of-service taint alone does not fence it there; the fence is the
// coordinator's verified preempt, which the controller then writes into
// the volumes.
func TestSharedAttachWaitsForFence(t *testing.T) {
	e := startAttachEnv(t)
	w1, w2 := harness.NodeWorker1, harness.NodeWorker2
	ctx := t.Context()

	go e.makeAvailable(t, w1)

	attachEventually(t, attachWithin, "worker-1 is granted", func() bool {
		return slices.Equal(e.attach(t).Nodes, []string{w1})
	})

	e.report(t, w1, blockstoriov1alpha1.ResourceSharedStateActive, 1)
	e.stack.Satellite.SimulateNodeOffline(w1)
	waitForNodeConnectionStatus(t, e.stack, w1, blockstoriov1alpha1.NodeConnectionStatusOffline)

	e.enableReservations(t)

	code, body := e.makeAvailable(t, w2)
	if code != http.StatusConflict || !strings.Contains(body, "fence") {
		t.Fatalf("make-available before the fence: %d %s", code, body)
	}

	err := e.cli.Create(ctx, &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: w1},
		Spec: corev1.NodeSpec{Taints: []corev1.Taint{{
			Key: "node.kubernetes.io/out-of-service", Value: "nodeshutdown", Effect: corev1.TaintEffectNoExecute,
		}}},
	})
	if err != nil {
		t.Fatalf("taint worker-1: %v", err)
	}

	attachEventually(t, attachWithin, "the controller decides to fence worker-1", func() bool {
		return e.member(t, w1).Fenced
	})

	time.Sleep(time.Second)

	if cur := e.attach(t); !slices.Equal(cur.Nodes, []string{w1}) || len(cur.Fenced) != 0 {
		t.Fatalf("the decision alone overruled worker-1 on a space with reservations: %+v", cur)
	}

	// The coordinator recorded the fence; the preempt is not verified yet.
	e.observe(t, w1, blockstoriov1alpha1.SharedSpaceNodeFenced, false)
	time.Sleep(time.Second)

	if cur := e.attach(t); !slices.Equal(cur.Nodes, []string{w1}) {
		t.Fatalf("a fence not yet verified overruled worker-1: %+v", cur)
	}

	e.observe(t, w1, blockstoriov1alpha1.SharedSpaceNodeFenced, true)

	attachEventually(t, attachWithin, "worker-1 is fenced", func() bool {
		cur := e.attach(t)

		return len(cur.Nodes) == 0 && len(cur.Fenced) == 1 && cur.Fenced[0].Node == w1
	})

	code, body = e.makeAvailable(t, w2)
	if code != http.StatusOK {
		t.Fatalf("make-available after the fence: %d %s", code, body)
	}

	if cur := e.attach(t); !slices.Equal(cur.Nodes, []string{w2}) {
		t.Fatalf("attach after the fence: %+v", cur)
	}
}

// B3 of review r1, D45: `node lost` on a space with reservations releases
// nothing by itself. The replica it deletes does not count as released
// while the node may still write, and with no coordinator to preempt the
// node's key, the volume stays where it was.
func TestSharedAttachNodeLostWaitsForThePreempt(t *testing.T) {
	e := startAttachEnv(t)
	w1, w2 := harness.NodeWorker1, harness.NodeWorker2

	go e.makeAvailable(t, w1)

	attachEventually(t, attachWithin, "worker-1 is granted", func() bool {
		return slices.Equal(e.attach(t).Nodes, []string{w1})
	})

	e.report(t, w1, blockstoriov1alpha1.ResourceSharedStateActive, 1)

	// worker-2 has its row already, so the definition keeps a replica in
	// the shared pool after node lost removes worker-1's.
	err := e.cli.Create(t.Context(), &blockstoriov1alpha1.Resource{
		ObjectMeta: metav1.ObjectMeta{Name: attachRD + "." + w2},
		Spec: blockstoriov1alpha1.ResourceSpec{
			ResourceDefinitionName: attachRD, NodeName: w2, StoragePool: "san",
			Props: map[string]string{"StorPoolName": "san"},
		},
	})
	if err != nil {
		t.Fatalf("create the replica on worker-2: %v", err)
	}

	e.enableReservations(t)
	e.stack.Satellite.SimulateNodeOffline(w1)
	waitForNodeConnectionStatus(t, e.stack, w1, blockstoriov1alpha1.NodeConnectionStatusOffline)

	cli := &harness.CLI{URL: e.stack.RestURL}
	harness.AssertNotRefused(t, "node lost "+w1, cli.JSON(t, "node", "lost", w1))

	attachEventually(t, attachWithin, "the controller decides to fence worker-1", func() bool {
		return e.member(t, w1).Fenced
	})

	time.Sleep(2 * time.Second)
	code, body := e.makeAvailable(t, w2)
	if code == http.StatusOK {
		t.Fatalf("make-available after node lost, before any preempt: %d %s", code, body)
	}

	if cur := e.attach(t); slices.Contains(cur.Nodes, w2) {
		t.Fatalf("worker-2 was given the volume before the preempt: %+v", cur)
	}

	e.observe(t, w1, blockstoriov1alpha1.SharedSpaceNodeFenced, true)

	attachEventually(t, attachWithin, "worker-2 is granted after the preempt", func() bool {
		code, _ = e.makeAvailable(t, w2)

		return code == http.StatusOK
	})
}

// enableReservations creates space san-a as a coordinator would leave it
// once its reservation is held, with worker-1 and worker-2 registered at
// the epoch the controller gives them.
func (e *attachEnv) enableReservations(t *testing.T) {
	t.Helper()

	err := e.cli.Create(t.Context(), &blockstoriov1alpha1.SharedSpace{
		ObjectMeta: metav1.ObjectMeta{Name: "san-a"},
		Spec:       blockstoriov1alpha1.SharedSpaceSpec{VGName: "san_a"},
	})
	if err != nil {
		t.Fatalf("create the space: %v", err)
	}

	attachEventually(t, attachWithin, "the controller makes the members", func() bool {
		return e.member(t, harness.NodeWorker1).KeyEpoch == 1 && e.member(t, harness.NodeWorker2).KeyEpoch == 1
	})

	e.observe(t, harness.NodeWorker1, blockstoriov1alpha1.SharedSpaceNodeRegistered, false)
	e.observe(t, harness.NodeWorker2, blockstoriov1alpha1.SharedSpaceNodeRegistered, false)

	// A registered node is offered to linstor-csi again (D26, D50).
	attachEventually(t, attachWithin, "the registered nodes publish the space", func() bool {
		for _, node := range []string{harness.NodeWorker1, harness.NodeWorker2} {
			var n blockstoriov1alpha1.Node

			if e.cli.Get(t.Context(), client.ObjectKey{Name: node}, &n) != nil ||
				n.Spec.Props[apiv1.SharedSpaceNodeProp("san-a")] != "true" {
				return false
			}
		}

		return true
	})
}

// member is node's member entry of san-a.
func (e *attachEnv) member(t *testing.T, node string) blockstoriov1alpha1.SharedSpaceMember {
	t.Helper()

	var space blockstoriov1alpha1.SharedSpace

	if e.cli.Get(t.Context(), client.ObjectKey{Name: "san-a"}, &space) != nil {
		return blockstoriov1alpha1.SharedSpaceMember{}
	}

	for _, m := range space.Spec.Members {
		if m.Node == node {
			return m
		}
	}

	return blockstoriov1alpha1.SharedSpaceMember{}
}

// observe writes what a satellite or the coordinator observed of node's
// key at its member epoch, and marks the reservation held.
func (e *attachEnv) observe(t *testing.T, node string, state blockstoriov1alpha1.SharedSpaceNodeReservationState, preempted bool) {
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
			Node: node, State: state, KeyEpoch: epoch, Preempted: preempted,
		})

		return e.cli.Status().Update(t.Context(), &space)
	})
	if err != nil {
		t.Fatalf("observe %s %s: %v", node, state, err)
	}
}

func attachEventually(t *testing.T, within time.Duration, what string, cond func() bool) {
	t.Helper()

	deadline := time.Now().Add(within)

	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting: %s", what)
		}

		time.Sleep(100 * time.Millisecond)
	}
}
