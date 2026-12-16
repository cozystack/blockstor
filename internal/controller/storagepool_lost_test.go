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

package controller_test

import (
	"context"
	"slices"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	controllerpkg "github.com/cozystack/blockstor/internal/controller"
	"github.com/cozystack/blockstor/pkg/poollost"
	"github.com/cozystack/blockstor/pkg/store/k8s"
)

func lostPool(lost bool) *blockstoriov1alpha1.StoragePool {
	pool := &blockstoriov1alpha1.StoragePool{
		ObjectMeta: metav1.ObjectMeta{Name: "lvm.n2"},
		Spec:       blockstoriov1alpha1.StoragePoolSpec{NodeName: "n2", PoolName: "lvm", ProviderKind: "LVM"},
	}

	if lost {
		pool.Spec.Lost = &blockstoriov1alpha1.StorageLost{At: metav1.Now(), Requester: "admin", Pool: "n2/lvm"}
	}

	return pool
}

func reconcilePool(ctx context.Context, t *testing.T, cli client.Client) ctrl.Result {
	t.Helper()

	rec := &controllerpkg.StoragePoolReconciler{Client: cli, Scheme: cli.Scheme(), Store: k8s.New(cli)}

	res, err := rec.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "lvm.n2"}})
	if err != nil {
		t.Fatal(err)
	}

	return res
}

func poolExists(ctx context.Context, t *testing.T, cli client.Client) bool {
	t.Helper()

	err := cli.Get(ctx, client.ObjectKey{Name: "lvm.n2"}, &blockstoriov1alpha1.StoragePool{})
	if apierrors.IsNotFound(err) {
		return false
	}

	if err != nil {
		t.Fatal(err)
	}

	return true
}

// docs/storage-pool-lost.md 4.3: a lost pool stays while a replica uses
// it, and goes once it is empty. A pool that is not lost never goes.
func TestALostPoolGoesOnceEmpty(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	for name, lost := range map[string]bool{"lost": true, "not lost": false} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			replica := &blockstoriov1alpha1.Resource{
				ObjectMeta: metav1.ObjectMeta{Name: "pvc1.n2"},
				Spec:       blockstoriov1alpha1.ResourceSpec{ResourceDefinitionName: "pvc1", NodeName: "n2", StoragePool: "lvm"},
			}
			cli := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(lostPool(lost), replica).
				WithStatusSubresource(&blockstoriov1alpha1.Resource{}, &blockstoriov1alpha1.StoragePool{}).Build()

			if res := reconcilePool(ctx, t, cli); !poolExists(ctx, t, cli) || lost && res.RequeueAfter == 0 {
				t.Fatalf("a pool with a replica went, or is not looked at again: %+v", res)
			}

			if err := cli.Delete(ctx, replica); err != nil {
				t.Fatal(err)
			}

			reconcilePool(ctx, t, cli)

			if poolExists(ctx, t, cli) == lost {
				t.Fatalf("empty pool, lost=%v: exists=%v", lost, !lost)
			}
		})
	}
}

// docs/storage-pool-lost.md 4.3: an empty lost pool stays while the
// request on it is not answered, and for a while after its answer, so
// that the door waiting for the answer reads it before the row goes.
func TestALostPoolStaysForTheAnswerToItsRequest(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	at := metav1.NewTime(time.Now().Add(-time.Hour))

	for name, tc := range map[string]struct {
		answer *blockstoriov1alpha1.StorageLostAnswer
		stays  bool
	}{
		"not answered": {nil, true},
		"just answered": {&blockstoriov1alpha1.StorageLostAnswer{
			Requester: "ops", At: at, Result: blockstoriov1alpha1.StorageLostDeclared, DecidedAt: metav1.Now(),
		}, true},
		"answered a while ago": {&blockstoriov1alpha1.StorageLostAnswer{
			Requester: "ops", At: at, Result: blockstoriov1alpha1.StorageLostDeclared, DecidedAt: at,
		}, false},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			pool := lostPool(true)
			pool.Spec.LostRequest = &blockstoriov1alpha1.StorageLostRequest{Requester: "ops", At: at}
			pool.Status.LostRequest = tc.answer

			cli := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(pool).
				WithStatusSubresource(&blockstoriov1alpha1.StoragePool{}).Build()

			res := reconcilePool(ctx, t, cli)
			if poolExists(ctx, t, cli) != tc.stays || tc.stays && res.RequeueAfter == 0 {
				t.Fatalf("stays=%v, want %v; result %+v", poolExists(ctx, t, cli), tc.stays, res)
			}
		})
	}
}

// The API writes a time to the second: the answer to a request whose at
// carried a fraction reads back without it, and still answers it. Else
// the request read as pending for good: decided again and again, and its
// empty pool held forever.
func TestARequestWithAFractionalAtIsAnswered(t *testing.T) {
	t.Parallel()

	at := time.Date(2026, 12, 13, 10, 0, 0, 500_000_000, time.UTC)
	pool := lostPool(true)
	pool.Spec.LostRequest = &blockstoriov1alpha1.StorageLostRequest{Requester: "ops", At: metav1.NewTime(at)}
	pool.Status.LostRequest = &blockstoriov1alpha1.StorageLostAnswer{
		Requester: "ops", At: metav1.NewTime(at.Truncate(time.Second)), Result: blockstoriov1alpha1.StorageLostDeclared,
	}

	if controllerpkg.LostRequestPendingForTest(pool) {
		t.Fatal("the answer to the request reads as pending")
	}
}

// The controller decides the request it read past its cache, not the
// one its cache still shows: a request the cache has not caught up with
// is the one answered.
func TestTheControllerDecidesTheRequestItReadPastTheCache(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	now := time.Now().Truncate(time.Second)

	withRequest := func(at time.Time) *blockstoriov1alpha1.StoragePool {
		pool := lostPool(false)
		pool.Spec.LostRequest = &blockstoriov1alpha1.StorageLostRequest{Requester: "ops", At: metav1.NewTime(at)}

		return pool
	}

	cache := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(withRequest(now.Add(-time.Second))).
		WithStatusSubresource(&blockstoriov1alpha1.StoragePool{}).Build()
	api := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(withRequest(now)).Build()

	rec := &controllerpkg.StoragePoolLostReconciler{
		Client: cache, APIReader: api,
		Decider: &poollost.Decider{Store: k8s.New(cache), ProbeWait: 100 * time.Millisecond},
	}

	if _, err := rec.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "lvm.n2"}}); err != nil {
		t.Fatal(err)
	}

	var pool blockstoriov1alpha1.StoragePool
	if err := cache.Get(ctx, client.ObjectKey{Name: "lvm.n2"}, &pool); err != nil {
		t.Fatal(err)
	}

	if got := pool.Status.LostRequest; got == nil || !got.At.Equal(&metav1.Time{Time: now}) {
		t.Fatalf("answered %+v, want the request at %v", got, now)
	}
}

// 4.1: `sp lost` leaves the replica to the normal two-phase delete. Once
// its Resource is gone, its node id stays taken while a peer still
// observes it, and is free only after every peer forgot it: a new
// replica of the definition never gets the id of the lost one while its
// kernel resource may still be up.
func TestAReplicaOfALostPoolKeepsItsNodeIDUntilPeersForgetIt(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	scheme := newScheme(t)
	cli := fake.NewClientBuilder().WithScheme(scheme).WithObjects(lostPool(true)).
		WithStatusSubresource(&blockstoriov1alpha1.Resource{}).Build()

	const rd = "pvc-lost"

	seedReplica(ctx, t, cli, rd, "n0", 0, map[string]int32{rd + ".n1": 1, rd + ".n2": 2})
	seedReplica(ctx, t, cli, rd, "n1", 1, map[string]int32{rd + ".n0": 0, rd + ".n2": 2})
	seedReplica(ctx, t, cli, rd, "n2", 2, map[string]int32{rd + ".n0": 0, rd + ".n1": 1})

	// The replica on the lost pool is deleted: its Resource goes after
	// its satellite downed it, before the peers forgot it.
	deleteRes(ctx, t, cli, rd, "n2")

	target := newTarget(ctx, t, cli, rd, "n3")
	rec := &controllerpkg.ResourceReconciler{Client: cli, Scheme: scheme}

	taken, err := rec.CollectTakenNodeIDsForTest(ctx, target)
	if err != nil {
		t.Fatal(err)
	}

	if !slices.Contains(taken, 2) {
		t.Fatalf("taken %v: the lost replica's id is free while its peers still observe it", taken)
	}

	for _, node := range []string{"n0", "n1"} {
		var res blockstoriov1alpha1.Resource
		if err := cli.Get(ctx, client.ObjectKey{Name: rd + "." + node}, &res); err != nil {
			t.Fatal(err)
		}

		res.Status.Connections = slices.DeleteFunc(res.Status.Connections, func(c blockstoriov1alpha1.ResourceConnectionStatus) bool {
			return c.PeerDRBDNodeID != nil && *c.PeerDRBDNodeID == 2
		})

		if err := cli.Status().Update(ctx, &res); err != nil {
			t.Fatal(err)
		}
	}

	taken, err = rec.CollectTakenNodeIDsForTest(ctx, target)
	if err != nil {
		t.Fatal(err)
	}

	if slices.Contains(taken, 2) {
		t.Fatalf("taken %v: the id stays taken after every peer forgot it", taken)
	}
}
