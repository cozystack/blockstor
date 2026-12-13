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
	"context"
	"net/http"
	"strings"
	"testing"
	"time"

	eventsv1 "k8s.io/api/events/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/tests/integration/harness"
)

const lostFlowTimeout = 20 * time.Second

// docs/storage-pool-lost.md 4: `sp lost` on a local pool. The call is
// refused while the satellite still sees the backing; once it does not,
// the pool is marked lost with a Warning Event, the replica in it is
// deleted the ordinary way, and the controller removes the empty row.
func TestStoragePoolLostLocalFlow(t *testing.T) {
	stack := harness.StartStack(t)
	harness.SeedThreeNodeCluster(t, stack)

	ctx := context.Background()
	cli := stack.Env.Client
	url := stack.RestURL + "/v1/nodes/worker-1/storage-pools/lvm-thin/lost"

	createReplica(ctx, t, cli, "rd-lost", "worker-1", "lvm-thin")

	status, body := b434HTTP(t, http.MethodDelete, url, nil)
	if status == http.StatusOK || !strings.Contains(string(body), "the backing of worker-1/lvm-thin is there") {
		t.Fatalf("sp lost over a present backing: %d %s", status, body)
	}

	stack.Satellite.SimulatePoolMissing("worker-1", "lvm-thin")

	status, body = b434HTTP(t, http.MethodDelete, url, nil)
	if status != http.StatusOK {
		t.Fatalf("sp lost: %d %s", status, body)
	}

	var pool blockstoriov1alpha1.StoragePool
	harness.MustGet(t, cli, "lvm-thin.worker-1", &pool)

	if pool.Spec.Lost == nil {
		t.Fatalf("spec.lost not set: %+v", pool.Spec)
	}

	assertLostEvent(ctx, t, cli)

	// The row holds while a replica is in it.
	time.Sleep(time.Second)
	harness.MustGet(t, cli, "lvm-thin.worker-1", &pool)

	status, body = b434HTTP(t, http.MethodDelete, stack.RestURL+"/v1/resource-definitions/rd-lost/resources/worker-1", nil)
	if status != http.StatusOK {
		t.Fatalf("delete of the replica: %d %s", status, body)
	}

	waitGone(t, cli, "lvm-thin.worker-1", &blockstoriov1alpha1.StoragePool{})
}

// docs/storage-pool-lost.md 4.4: `sp lost` on a shared pool marks the
// space and every pool of it, once no online member sees the volume group.
func TestStoragePoolLostSharedFlow(t *testing.T) {
	stack := harness.StartStack(t)
	harness.SeedThreeNodeCluster(t, stack)

	ctx := context.Background()
	cli := stack.Env.Client

	space := &blockstoriov1alpha1.SharedSpace{
		ObjectMeta: metav1.ObjectMeta{Name: "san-lost"},
		Spec:       blockstoriov1alpha1.SharedSpaceSpec{VGName: "san_lost"},
	}
	if err := cli.Create(ctx, space); err != nil {
		t.Fatal(err)
	}

	for _, node := range []string{"worker-1", "worker-2"} {
		pool := &blockstoriov1alpha1.StoragePool{
			ObjectMeta: metav1.ObjectMeta{Name: "san." + node},
			Spec: blockstoriov1alpha1.StoragePoolSpec{
				NodeName: node, PoolName: "san", ProviderKind: "SHARED_LVM", SharedSpaceID: "san-lost",
			},
		}
		if err := cli.Create(ctx, pool); err != nil {
			t.Fatal(err)
		}
	}

	url := stack.RestURL + "/v1/nodes/worker-1/storage-pools/san/lost"

	// worker-2 still sees the volume group: the LUN is not lost.
	stack.Satellite.SimulatePoolMissing("worker-1", "san")

	harness.Eventually(t, lostFlowTimeout, func() bool {
		status, body := b434HTTP(t, http.MethodDelete, url, nil)

		return status != http.StatusOK && strings.Contains(string(body), "node worker-2 sees")
	}, "refusal naming the member that sees the volume group")

	stack.Satellite.SimulatePoolMissing("worker-2", "san")

	status, body := b434HTTP(t, http.MethodDelete, url, nil)
	if status != http.StatusOK {
		t.Fatalf("sp lost: %d %s", status, body)
	}

	harness.MustGet(t, cli, "san-lost", space)

	if space.Spec.Lost == nil {
		t.Fatalf("the space is not marked lost: %+v", space.Spec)
	}

	assertLostEvent(ctx, t, cli)

	for _, node := range []string{"worker-1", "worker-2"} {
		waitGone(t, cli, "san."+node, &blockstoriov1alpha1.StoragePool{})
	}
}

// docs/storage-pool-lost.md 3: the request is a field on the
// StoragePool, as kubectl writes it. The controller refuses it while the
// satellite sees the backing, recording nothing, and records the loss
// for a later request once it does not; the record names the request's
// requester and the condition LostRequest carries each answer.
func TestStoragePoolLostRequestOnTheCRD(t *testing.T) {
	stack := harness.StartStack(t)
	harness.SeedThreeNodeCluster(t, stack)

	ctx := context.Background()
	cli := stack.Env.Client
	at := metav1.NewTime(time.Now().Add(-time.Minute).Truncate(time.Second))

	answer := requestLost(ctx, t, cli, "lvm-thin.worker-1", "alice", at)
	if answer.Result != blockstoriov1alpha1.StorageLostRefused ||
		answer.Message != "storage pool lvm-thin on node worker-1 is not declared lost: the backing of worker-1/lvm-thin is there" {
		t.Fatalf("answer over a present backing: %+v", answer)
	}

	var pool blockstoriov1alpha1.StoragePool
	harness.MustGet(t, cli, "lvm-thin.worker-1", &pool)

	cond := meta.FindStatusCondition(pool.Status.Conditions, blockstoriov1alpha1.StoragePoolConditionLostRequest)
	if pool.Spec.Lost != nil || cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != "Refused" {
		t.Fatalf("a refused request: lost %+v, condition %+v", pool.Spec.Lost, cond)
	}

	stack.Satellite.SimulatePoolMissing("worker-1", "lvm-thin")

	answer = requestLost(ctx, t, cli, "lvm-thin.worker-1", "alice", metav1.NewTime(at.Add(time.Second)))
	if answer.Result != blockstoriov1alpha1.StorageLostDeclared {
		t.Fatalf("answer over a missing backing: %+v", answer)
	}

	// The empty pool goes; read it before it does.
	err := cli.Get(ctx, client.ObjectKey{Name: "lvm-thin.worker-1"}, &pool)
	if err != nil {
		t.Fatal(err)
	}

	cond = meta.FindStatusCondition(pool.Status.Conditions, blockstoriov1alpha1.StoragePoolConditionLostRequest)
	if pool.Spec.Lost == nil || pool.Spec.Lost.Requester != "alice" || cond == nil || cond.Status != metav1.ConditionTrue {
		t.Fatalf("a declared loss: lost %+v, condition %+v", pool.Spec.Lost, cond)
	}

	assertLostEvent(ctx, t, cli)
	waitGone(t, cli, "lvm-thin.worker-1", &blockstoriov1alpha1.StoragePool{})
}

// The API writes a time to the second. A request whose at carries a
// fraction, as kubectl may write it, is answered once, and its empty
// pool goes: read at full precision the request never matched its
// answer and was decided again and again, and the pool held forever.
func TestStoragePoolLostRequestWithAFractionalAt(t *testing.T) {
	stack := harness.StartStack(t)
	harness.SeedThreeNodeCluster(t, stack)

	ctx := context.Background()
	cli := stack.Env.Client

	stack.Satellite.SimulatePoolMissing("worker-1", "lvm-thin")

	at := time.Now().UTC().Truncate(time.Second).Format("2006-01-02T15:04:05") + ".5Z"
	patch := []byte(`{"spec":{"lostRequest":{"requester":"alice","at":"` + at + `"}}}`)
	pool := &blockstoriov1alpha1.StoragePool{ObjectMeta: metav1.ObjectMeta{Name: "lvm-thin.worker-1"}}

	if err := cli.Patch(ctx, pool, client.RawPatch(types.MergePatchType, patch)); err != nil {
		t.Fatal(err)
	}

	var decided *metav1.Time

	harness.Eventually(t, lostFlowTimeout, func() bool {
		err := cli.Get(ctx, client.ObjectKey{Name: pool.Name}, pool)
		if err != nil {
			t.Fatal(err)
		}

		if pool.Status.LostRequest != nil {
			decided = &pool.Status.LostRequest.DecidedAt
		}

		return decided != nil
	}, "the answer to the request")

	if pool.Status.LostRequest.Result != blockstoriov1alpha1.StorageLostDeclared {
		t.Fatalf("answer %+v", pool.Status.LostRequest)
	}

	first := decided.DeepCopy()

	// Decided once: the answer stays as it was until the row goes.
	harness.Eventually(t, lostFlowTimeout, func() bool {
		err := cli.Get(ctx, client.ObjectKey{Name: pool.Name}, pool)
		if apierrors.IsNotFound(err) {
			return true
		}

		if err != nil {
			t.Fatal(err)
		}

		if !pool.Status.LostRequest.DecidedAt.Equal(first) {
			t.Fatalf("decided again: %v, first %v", pool.Status.LostRequest.DecidedAt, first)
		}

		return false
	}, "the empty lost pool removed")
}

// requestLost writes a lost request on the pool and waits for its answer.
func requestLost(
	ctx context.Context, t *testing.T, cli client.Client, name, requester string, at metav1.Time,
) *blockstoriov1alpha1.StorageLostAnswer {
	t.Helper()

	var pool blockstoriov1alpha1.StoragePool
	harness.MustGet(t, cli, name, &pool)

	base := pool.DeepCopy()
	pool.Spec.LostRequest = &blockstoriov1alpha1.StorageLostRequest{Requester: requester, At: at}

	err := cli.Patch(ctx, &pool, client.MergeFrom(base))
	if err != nil {
		t.Fatal(err)
	}

	var answer *blockstoriov1alpha1.StorageLostAnswer

	harness.Eventually(t, lostFlowTimeout, func() bool {
		err := cli.Get(ctx, client.ObjectKey{Name: name}, &pool)
		if err != nil {
			t.Fatal(err)
		}

		answer = pool.Status.LostRequest

		return answer != nil && answer.At.Equal(&at)
	}, "the controller's answer to the request")

	return answer
}

func createReplica(ctx context.Context, t *testing.T, cli client.Client, rd, node, pool string) {
	t.Helper()

	err := cli.Create(ctx, &blockstoriov1alpha1.ResourceDefinition{ObjectMeta: metav1.ObjectMeta{Name: rd}})
	if err != nil {
		t.Fatal(err)
	}

	err = cli.Create(ctx, &blockstoriov1alpha1.Resource{
		ObjectMeta: metav1.ObjectMeta{Name: rd + "." + node},
		Spec: blockstoriov1alpha1.ResourceSpec{
			ResourceDefinitionName: rd, NodeName: node, StoragePool: pool,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
}

// assertLostEvent waits for the StorageLost Warning Event: recorded as
// every blockstor Event is, so it names its reporter and regards the
// StoragePool object by its UID.
func assertLostEvent(ctx context.Context, t *testing.T, cli client.Client) {
	t.Helper()

	var events eventsv1.EventList

	harness.Eventually(t, lostFlowTimeout, func() bool {
		err := cli.List(ctx, &events, client.InNamespace(metav1.NamespaceDefault))
		if err != nil {
			t.Fatal(err)
		}

		for i := range events.Items {
			ev := &events.Items[i]
			if ev.Reason == "StorageLost" && ev.Type == "Warning" && strings.Contains(ev.Note, "backing present=false") &&
				ev.ReportingController == "blockstor-controller" && ev.ReportingInstance != "" &&
				ev.Regarding.Kind == "StoragePool" && ev.Regarding.UID != "" {
				return true
			}
		}

		return false
	}, "a StorageLost Warning event with the probe answers, its reporter and the pool's UID")
}

func waitGone(t *testing.T, cli client.Client, name string, obj client.Object) {
	t.Helper()

	harness.Eventually(t, lostFlowTimeout, func() bool {
		err := cli.Get(context.Background(), client.ObjectKey{Name: name}, obj)

		return apierrors.IsNotFound(err)
	}, name+" removed")
}
