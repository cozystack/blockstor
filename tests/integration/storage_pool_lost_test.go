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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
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
				ev.ReportingController == "blockstor-apiserver" && ev.ReportingInstance != "" &&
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
