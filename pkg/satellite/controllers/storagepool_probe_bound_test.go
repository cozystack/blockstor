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

package controllers_test

import (
	"fmt"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/satellite/controllers"
	"github.com/cozystack/blockstor/pkg/sharedlun/vg"
)

// docs/storage-pool-lost.md 4.4 with the bounded pool check: a probe
// whose vgs does not return, even past its context, as one in
// uninterruptible sleep on a LUN that stopped answering, answers unknown
// within its bound and frees the pool worker. While it hangs a new
// request is answered unknown at once and starts no second vgs; once it
// returned, the next request is probed afresh.
func TestAProbeThatHangsAnswersUnknownWithinItsBound(t *testing.T) {
	t.Parallel()

	const wait = 200 * time.Millisecond

	pool := probedPool(apiv1.StoragePoolKindSharedLVM, "tok-1", map[string]string{"StorDriver/LvmVg": "san_a"})
	pool.Spec.SharedSpaceID = "san-a"
	space := &blockstoriov1alpha1.SharedSpace{
		ObjectMeta: metav1.ObjectMeta{Name: "san-a"},
		Spec:       blockstoriov1alpha1.SharedSpaceSpec{VGName: "san_a"},
		Status:     blockstoriov1alpha1.SharedSpaceStatus{VGUUID: "vg-uuid", PVUUIDs: []string{"pv-uuid"}},
	}

	cli := fake.NewClientBuilder().WithScheme(newStoragePoolScheme(t)).
		WithStatusSubresource(&blockstoriov1alpha1.StoragePool{}).WithObjects(pool, space).Build()

	lvm := &hangingVGS{Fake: vg.NewFake(), release: make(chan struct{})}
	lvm.VGName, lvm.UUID = "san_a", "vg-uuid"

	reconciler := &controllers.StoragePoolReconciler{Client: cli, Config: controllers.Config{
		NodeName: "n1", Apply: newSatelliteReconcilerForTests(), Exec: vgsExec{}, ProbeHost: probeHost{},
		SharedLVM: lvm, SharedDevices: freshDevices{found: map[string][]string{"pv-uuid": {"/dev/sdb"}}},
		ProbeWait: wait,
	}}

	probe := func(token string) *blockstoriov1alpha1.PoolProbe {
		t.Helper()

		var cur blockstoriov1alpha1.StoragePool
		if err := cli.Get(t.Context(), client.ObjectKey{Name: "lvm.n1"}, &cur); err != nil {
			t.Fatal(err)
		}

		cur.Annotations[blockstoriov1alpha1.AnnotationProbeRequested] = token
		if err := cli.Update(t.Context(), &cur); err != nil {
			t.Fatal(err)
		}

		start := time.Now()

		_, err := reconciler.Reconcile(t.Context(), ctrl.Request{NamespacedName: types.NamespacedName{Name: "lvm.n1"}})
		if err != nil {
			t.Fatal(err)
		}

		if took := time.Since(start); took > wait+2*time.Second {
			t.Fatalf("the probe held the pool pass for %v with a bound of %v", took, wait)
		}

		if err := cli.Get(t.Context(), client.ObjectKey{Name: "lvm.n1"}, &cur); err != nil {
			t.Fatal(err)
		}

		if cur.Status.Probe == nil || cur.Status.Probe.Token != token {
			t.Fatalf("no answer to %s: %+v", token, cur.Status.Probe)
		}

		return cur.Status.Probe
	}

	if got := probe("tok-1"); got.BackingPresent || !strings.Contains(got.Unknown, "has not returned within") {
		t.Fatalf("a hanging probe: %+v", got)
	}

	if got := probe("tok-2"); got.BackingPresent || !strings.Contains(got.Unknown, "a probe of shared space san-a started at") {
		t.Fatalf("a request while the probe hangs: %+v", got)
	}

	if n := lvm.calls.Load(); n != 1 {
		t.Fatalf("%d vgs started while the first hangs", n)
	}

	close(lvm.release)

	deadline := time.Now().Add(5 * time.Second)

	for n := 3; ; n++ {
		got := probe(fmt.Sprintf("tok-%d", n))
		if got.BackingPresent && got.Unknown == "" {
			break
		}

		if time.Now().After(deadline) {
			t.Fatalf("not probed afresh once the vgs returned: %+v", got)
		}

		time.Sleep(10 * time.Millisecond)
	}
}

// Scenario S2 on the stand: `sp lost` asks every pool of the space for a
// probe, and the pools of one node share the pool worker. With the LUN
// hanging, the probe of the first pool waits its whole bound; the probe
// of a second pool of the same space must not start another one and
// wait the bound again behind it, which took the second answer past the
// handler's wait. It is answered at once, and says that a read of the
// storage hangs. Once the first returned, the next request probes
// afresh, on either pool.
func TestAHangingProbeOfASpaceAnswersItsOtherPoolsAtOnce(t *testing.T) {
	t.Parallel()

	const wait = 200 * time.Millisecond

	space := &blockstoriov1alpha1.SharedSpace{
		ObjectMeta: metav1.ObjectMeta{Name: "san-a"},
		Spec:       blockstoriov1alpha1.SharedSpaceSpec{VGName: "san_a"},
		Status:     blockstoriov1alpha1.SharedSpaceStatus{VGUUID: "vg-uuid", PVUUIDs: []string{"pv-uuid"}},
	}

	pools := map[string]*blockstoriov1alpha1.StoragePool{}

	for name, kind := range map[string]string{
		"lvm": apiv1.StoragePoolKindSharedLVM, "qcow": apiv1.StoragePoolKindSharedLVMQcow2,
	} {
		pool := probedPool(kind, "", map[string]string{"StorDriver/LvmVg": "san_a"})
		pool.Name, pool.Spec.PoolName, pool.Spec.SharedSpaceID = name+".n1", name, "san-a"
		pools[name] = pool
	}

	cli := fake.NewClientBuilder().WithScheme(newStoragePoolScheme(t)).
		WithStatusSubresource(&blockstoriov1alpha1.StoragePool{}).
		WithObjects(pools["lvm"], pools["qcow"], space).Build()

	lvm := &hangingVGS{Fake: vg.NewFake(), release: make(chan struct{})}
	lvm.VGName, lvm.UUID = "san_a", "vg-uuid"

	reconciler := &controllers.StoragePoolReconciler{Client: cli, Config: controllers.Config{
		NodeName: "n1", Apply: newSatelliteReconcilerForTests(), Exec: vgsExec{}, ProbeHost: probeHost{},
		SharedLVM: lvm, SharedDevices: freshDevices{found: map[string][]string{"pv-uuid": {"/dev/sdb"}}},
		ProbeWait: wait,
	}}

	probe := func(pool, token string) *blockstoriov1alpha1.PoolProbe {
		t.Helper()

		var cur blockstoriov1alpha1.StoragePool
		if err := cli.Get(t.Context(), client.ObjectKey{Name: pool + ".n1"}, &cur); err != nil {
			t.Fatal(err)
		}

		cur.Annotations[blockstoriov1alpha1.AnnotationProbeRequested] = token
		if err := cli.Update(t.Context(), &cur); err != nil {
			t.Fatal(err)
		}

		_, err := reconciler.Reconcile(t.Context(), ctrl.Request{NamespacedName: types.NamespacedName{Name: pool + ".n1"}})
		if err != nil {
			t.Fatal(err)
		}

		if err := cli.Get(t.Context(), client.ObjectKey{Name: pool + ".n1"}, &cur); err != nil {
			t.Fatal(err)
		}

		if cur.Status.Probe == nil || cur.Status.Probe.Token != token {
			t.Fatalf("no answer to %s on %s: %+v", token, pool, cur.Status.Probe)
		}

		return cur.Status.Probe
	}

	hangs := func(got *blockstoriov1alpha1.PoolProbe) bool {
		return !got.BackingPresent && strings.HasPrefix(got.Unknown, blockstoriov1alpha1.ProbeHangs)
	}

	if got := probe("lvm", "tok-1"); !hangs(got) {
		t.Fatalf("the first pool's probe: %+v", got)
	}

	if got := probe("qcow", "tok-1"); !hangs(got) || !strings.Contains(got.Unknown, "a probe of shared space san-a") {
		t.Fatalf("the second pool's probe: %+v", got)
	}

	if n := lvm.calls.Load(); n != 1 {
		t.Fatalf("%d vgs started on the space while the first hangs", n)
	}

	close(lvm.release)

	// The hanging vgs returns now; until its probe frees the space, a
	// request is still answered with the hang, never with a probe that
	// started before it.
	deadline := time.Now().Add(5 * time.Second)

	for n := 2; ; n++ {
		got := probe("qcow", fmt.Sprintf("tok-%d", n))
		if got.BackingPresent && got.Unknown == "" {
			break
		}

		if !hangs(got) || time.Now().After(deadline) {
			t.Fatalf("not probed afresh once the vgs returned: %+v", got)
		}

		time.Sleep(10 * time.Millisecond)
	}

	// Freed before its answer was taken: a request right after a probe
	// that returned is probed afresh, never told that one is in flight.
	for n := range 50 {
		pool := []string{"lvm", "qcow"}[n%2]
		if got := probe(pool, fmt.Sprintf("tok-next-%d", n)); !got.BackingPresent || got.Unknown != "" {
			t.Fatalf("request %d on %s right after a probe that returned: %+v", n, pool, got)
		}
	}
}
