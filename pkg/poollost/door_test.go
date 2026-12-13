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

package poollost

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/store"
	"github.com/cozystack/blockstor/pkg/store/k8s"
)

// The age of a request counts from when the store took it, not from the
// writer's at: a writer whose clock is an hour behind is not refused as
// expired, and an at in the future does not keep a stale request alive.
func TestTheAgeOfARequestIgnoresTheWritersClock(t *testing.T) {
	t.Parallel()

	st := lostStore(t, true, goneProbe)
	d := &Decider{Store: st, ProbeWait: time.Second}

	writeRequest(t, st, "alice", time.Now().Add(-time.Hour))

	if err := d.Answer(t.Context(), "n1", "lvm"); err != nil {
		t.Fatal(err)
	}

	if got := poolOf(t, st).LostAnswer; got.Result != apiv1.StorageLostDeclared {
		t.Fatalf("a request written now with a clock behind: %+v", got)
	}

	st = lostStore(t, true, goneProbe)
	d = &Decider{Store: st, ProbeWait: time.Second, RequestTTL: 50 * time.Millisecond}

	writeRequest(t, st, "alice", time.Now().Add(time.Hour))
	time.Sleep(100 * time.Millisecond)

	if err := d.Answer(t.Context(), "n1", "lvm"); err != nil {
		t.Fatal(err)
	}

	if got := poolOf(t, st).LostAnswer; got.Result != apiv1.StorageLostRefused || !strings.Contains(got.Message, "expired") {
		t.Fatalf("a stale request with an at in the future: %+v", got)
	}
}

// A request on a pool lost already, or on a space lost already, is
// answered lost already whatever its age: an expired request must not
// leave a partly finished decision unfinished.
func TestALostPoolIsAnsweredBeforeTheAgeLimit(t *testing.T) {
	t.Parallel()

	st := lostStore(t, true, goneProbe)
	d := &Decider{Store: st, RequestTTL: time.Nanosecond}
	pool := poolOf(t, st)

	if err := markPoolLost(t.Context(), st, &pool, &apiv1.StorageLost{At: time.Now(), Requester: "ops", Pool: "n1/lvm"}); err != nil {
		t.Fatal(err)
	}

	writeRequest(t, st, "alice", time.Now())

	if err := d.Answer(t.Context(), "n1", "lvm"); err != nil {
		t.Fatal(err)
	}

	if got := poolOf(t, st).LostAnswer; got.Result != apiv1.StorageLostAlreadyLost {
		t.Fatalf("local pool: %+v", got)
	}

	// A space marked lost whose pools a decision did not finish marking.
	st = sharedStore(t)
	ctx := t.Context()

	space, err := st.SharedSpaces().Get(ctx, "san-a")
	if err != nil {
		t.Fatal(err)
	}

	space.Spec.Lost = &crdv1alpha1.StorageLost{At: metav1.Now(), Requester: "ops", Pool: "n1/san"}
	if err := st.SharedSpaces().MarkLost(ctx, "san-a", space.Spec.Lost); err != nil {
		t.Fatal(err)
	}

	if err := st.StoragePools().PatchStoragePoolSpec(ctx, "n2", "san", func(sp *apiv1.StoragePool) error {
		sp.LostRequest = &apiv1.StorageLostRequest{Requester: "alice", At: time.Now()}

		return nil
	}); err != nil {
		t.Fatal(err)
	}

	d = &Decider{Store: st, RequestTTL: time.Nanosecond}
	if err := d.Answer(ctx, "n2", "san"); err != nil {
		t.Fatal(err)
	}

	for _, node := range []string{"n1", "n2", "n3"} {
		sp, err := st.StoragePools().Get(ctx, node, "san")
		if err != nil || sp.Lost == nil {
			t.Fatalf("pool %s/san not marked: %+v %v", node, sp.Lost, err)
		}
	}

	if sp, _ := st.StoragePools().Get(ctx, "n2", "san"); sp.LostAnswer.Result != apiv1.StorageLostAlreadyLost {
		t.Fatalf("shared pool: %+v", sp.LostAnswer)
	}
}

// sharedStore is a space san-a of the ONLINE nodes n1 to n3, each with a
// pool san of it, whose satellites answer probes after a delay and see
// no volume group.
func sharedStore(t *testing.T) *store.InMemory {
	t.Helper()

	st := store.NewInMemory()
	ctx := t.Context()

	if err := st.SharedSpaces().Create(ctx, &crdv1alpha1.SharedSpace{
		ObjectMeta: metav1.ObjectMeta{Name: "san-a"},
		Spec:       crdv1alpha1.SharedSpaceSpec{VGName: "san_a"},
		Status:     crdv1alpha1.SharedSpaceStatus{VGUUID: "vg-uuid", PVUUIDs: []string{"pv"}},
	}); err != nil {
		t.Fatal(err)
	}

	for _, node := range []string{"n1", "n2", "n3"} {
		if err := st.Nodes().Create(ctx, &apiv1.Node{Name: node}); err != nil {
			t.Fatal(err)
		}

		if err := st.Nodes().SetConnectionStatus(ctx, node, apiv1.NodeTypeOnline); err != nil {
			t.Fatal(err)
		}

		if err := st.StoragePools().Create(ctx, &apiv1.StoragePool{
			NodeName: node, StoragePoolName: "san", ProviderKind: apiv1.StoragePoolKindSharedLVM, SharedSpaceID: "san-a",
		}); err != nil {
			t.Fatal(err)
		}
	}

	// A satellite takes a moment to answer, so decisions overlap.
	st.SetPoolProber(func(_ apiv1.StoragePool, token string) *apiv1.PoolProbe {
		time.Sleep(20 * time.Millisecond)

		return &apiv1.PoolProbe{Token: token, ObservedAt: time.Now()}
	})

	return st
}

// Two requests on two pools of one space are decided one after the
// other: each probe request carries one token per pool, and a decision
// running beside another would find its tokens overwritten and refuse
// for want of answers.
func TestDecisionsOnOneSpaceDoNotOverwriteEachOthersProbes(t *testing.T) {
	t.Parallel()

	st := sharedStore(t)
	ctx := t.Context()
	d := &Decider{Store: st, ProbeWait: 2 * time.Second}

	for _, node := range []string{"n1", "n2"} {
		if err := st.StoragePools().PatchStoragePoolSpec(ctx, node, "san", func(sp *apiv1.StoragePool) error {
			sp.LostRequest = &apiv1.StorageLostRequest{Requester: "alice-" + node, At: time.Now()}

			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}

	var wg sync.WaitGroup

	for _, node := range []string{"n1", "n2"} {
		wg.Go(func() {
			if err := d.Answer(ctx, node, "san"); err != nil {
				t.Error(err)
			}
		})
	}

	wg.Wait()

	for _, node := range []string{"n1", "n2"} {
		sp, err := st.StoragePools().Get(ctx, node, "san")
		if err != nil || sp.LostAnswer == nil || sp.LostAnswer.Result == apiv1.StorageLostRefused {
			t.Fatalf("%s/san answered %+v (%v)", node, sp.LostAnswer, err)
		}
	}
}

// A request the API pruned, as an API server with a StoragePool CRD that
// predates the field does, is an error that says so at once, not a wait
// for an answer that cannot come. The write's own answer tells, not a
// read that a cache may serve from before the write.
func TestRequestSaysTheCRDIsOutdated(t *testing.T) {
	t.Parallel()

	scheme := runtime.NewScheme()
	if err := crdv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}

	pool := &crdv1alpha1.StoragePool{
		ObjectMeta: metav1.ObjectMeta{Name: "lvm.n1"},
		Spec:       crdv1alpha1.StoragePoolSpec{NodeName: "n1", PoolName: "lvm", ProviderKind: "LVM"},
	}

	cli := fake.NewClientBuilder().WithScheme(scheme).WithObjects(pool).WithInterceptorFuncs(interceptor.Funcs{
		Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			sp, ok := obj.(*crdv1alpha1.StoragePool)
			if ok {
				sp.Spec.LostRequest = nil
			}

			return c.Patch(ctx, obj, patch, opts...)
		},
	}).Build()

	start := time.Now()

	_, _, err := Request(t.Context(), k8s.New(cli), "n1", "lvm", "alice", 5*time.Second)
	if !errors.Is(err, ErrOutdatedCRD) || time.Since(start) > time.Second {
		t.Fatalf("err %v after %v", err, time.Since(start))
	}
}

// The door names the pool as the store spells it, whatever the caller
// typed.
func TestRequestNamesThePoolAsTheStoreSpellsIt(t *testing.T) {
	t.Parallel()

	st := lostStore(t, true, goneProbe)

	_, pool, err := Request(t.Context(), st, "N1", "LVM", "alice", 100*time.Millisecond)
	if err != nil || pool.NodeName != "n1" || pool.StoragePoolName != "lvm" {
		t.Fatalf("pool %s/%s, %v", pool.NodeName, pool.StoragePoolName, err)
	}
}

// The door takes an answer only when it names its request or the later
// one on the pool now; an answer that names neither is not taken.
func TestTheDoorTakesOnlyAnAnswerToARequest(t *testing.T) {
	t.Parallel()

	now := time.Now().Truncate(time.Second)
	mine := &apiv1.StorageLostRequest{Requester: "alice", At: now}
	later := &apiv1.StorageLostRequest{Requester: "bob", At: now.Add(time.Second)}

	for name, tc := range map[string]struct {
		onPool *apiv1.StorageLostRequest
		answer *apiv1.StorageLostAnswer
		taken  bool
	}{
		"mine":                           {mine, &apiv1.StorageLostAnswer{Requester: "alice", At: now}, true},
		"mine, fraction dropped":         {mine, &apiv1.StorageLostAnswer{Requester: "alice", At: now.Add(500 * time.Millisecond)}, true},
		"the later one on the pool":      {later, &apiv1.StorageLostAnswer{Requester: "bob", At: later.At}, true},
		"later, of no request":           {mine, &apiv1.StorageLostAnswer{Requester: "mallory", At: now.Add(time.Hour)}, false},
		"later, not the one on the pool": {later, &apiv1.StorageLostAnswer{Requester: "mallory", At: later.At}, false},
	} {
		pool := &apiv1.StoragePool{LostRequest: tc.onPool, LostAnswer: tc.answer}
		if got := answersRequest(pool, mine); got != tc.taken {
			t.Errorf("%s: taken %v, want %v", name, got, tc.taken)
		}
	}
}

// A decision that fails on the cluster state is answered Failed, and the
// door returns it as an error at once, as the REST call answered a store
// error with 500 at once, rather than wait out its time for an answer.
func TestAFailedDecisionIsAnErrorAtOnce(t *testing.T) {
	t.Parallel()

	st := store.NewInMemory()
	ctx := t.Context()

	if err := st.Nodes().Create(ctx, &apiv1.Node{Name: "n1"}); err != nil {
		t.Fatal(err)
	}

	// The pool names a space that is not there: reading it fails.
	if err := st.StoragePools().Create(ctx, &apiv1.StoragePool{
		NodeName: "n1", StoragePoolName: "san", ProviderKind: apiv1.StoragePoolKindSharedLVM, SharedSpaceID: "gone",
	}); err != nil {
		t.Fatal(err)
	}

	d := &Decider{Store: st, ProbeWait: time.Second}

	go func() {
		for ctx.Err() == nil {
			pool, err := st.StoragePools().Get(ctx, "n1", "san")
			if err == nil && Pending(&pool) {
				_ = d.AnswerPool(ctx, &pool)
			}

			time.Sleep(10 * time.Millisecond)
		}
	}()

	start := time.Now()

	_, _, err := Request(ctx, st, "n1", "san", "alice", 10*time.Second)
	if !errors.Is(err, ErrDecisionFailed) || time.Since(start) > 2*time.Second {
		t.Fatalf("err %v after %v", err, time.Since(start))
	}

	if got := poolNamed(t, st, "n1", "san").LostAnswer; got == nil || got.Result != apiv1.StorageLostFailed {
		t.Fatalf("answer %+v", got)
	}
}

func poolNamed(t *testing.T, st store.Store, node, pool string) apiv1.StoragePool {
	t.Helper()

	sp, err := st.StoragePools().Get(t.Context(), node, pool)
	if err != nil {
		t.Fatal(err)
	}

	return sp
}
