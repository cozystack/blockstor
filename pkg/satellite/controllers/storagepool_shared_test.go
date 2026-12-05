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
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/qsd/server"
	"github.com/cozystack/blockstor/pkg/qsd/supervisor"
	"github.com/cozystack/blockstor/pkg/satellite/controllers"
	"github.com/cozystack/blockstor/pkg/sharedlun/member"
	"github.com/cozystack/blockstor/pkg/sharedlun/vg"
	"github.com/cozystack/blockstor/pkg/storage"
)

type lunDevices map[string]string

func (d lunDevices) Resolve(_ context.Context, uuids []string) ([]string, error) {
	out := make([]string, 0, len(uuids))

	for _, uuid := range uuids {
		dev, ok := d[uuid]
		if !ok {
			return nil, vg.ErrDeviceNotFound
		}

		out = append(out, dev)
	}

	return out, nil
}

func (d lunDevices) Scan(context.Context) (map[string][]string, error) {
	out := map[string][]string{}
	for uuid, dev := range d {
		out[uuid] = []string{dev}
	}

	return out, nil
}

// 4.3: a node's shared pool reports the VG's capacity only when the node
// sees a VG with the space's recorded UUID; otherwise it is Faulty
// (PoolMissing) with the reason in its VolumeGroup condition.
func TestSharedPoolChecksTheVolumeGroup(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		recorded string
		reason   string
	}{
		"same VG":    {"vg-uuid", "Matches"},
		"another VG": {"other", "VGMismatch"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			pool := &blockstoriov1alpha1.StoragePool{
				ObjectMeta: metav1.ObjectMeta{Name: "san.n1", Finalizers: []string{controllers.StoragePoolFinalizer}},
				Spec: blockstoriov1alpha1.StoragePoolSpec{
					NodeName: "n1", PoolName: "san", ProviderKind: apiv1.StoragePoolKindSharedLVM, SharedSpaceID: "san-a",
					Props: map[string]string{"StorDriver/LvmVg": "san_a"},
				},
				Status: blockstoriov1alpha1.StoragePoolStatus{SupportsSnapshots: true},
			}
			space := &blockstoriov1alpha1.SharedSpace{
				ObjectMeta: metav1.ObjectMeta{Name: "san-a"},
				Spec:       blockstoriov1alpha1.SharedSpaceSpec{VGName: "san_a"},
				Status:     blockstoriov1alpha1.SharedSpaceStatus{VGUUID: tc.recorded, PVUUIDs: []string{"pv-uuid"}},
			}

			cli := fake.NewClientBuilder().WithScheme(newStoragePoolScheme(t)).
				WithStatusSubresource(&blockstoriov1alpha1.StoragePool{}).WithObjects(pool, space).Build()

			lvm := vg.NewFake()
			lvm.VGName, lvm.UUID, lvm.SizeKib = "san_a", "vg-uuid", 1<<20

			reconciler := &controllers.StoragePoolReconciler{Client: cli, Config: controllers.Config{
				NodeName: "n1", Apply: newSatelliteReconcilerForTests(), Exec: storage.NewFakeExec(),
				SharedLVM: lvm, SharedDevices: lunDevices{"pv-uuid": "/dev/sdb"},
			}}

			_, err := reconciler.Reconcile(t.Context(), ctrl.Request{NamespacedName: types.NamespacedName{Name: "san.n1"}})
			if err != nil {
				t.Fatal(err)
			}

			var got blockstoriov1alpha1.StoragePool
			_ = cli.Get(t.Context(), client.ObjectKey{Name: "san.n1"}, &got)

			cond := meta.FindStatusCondition(got.Status.Conditions, controllers.StoragePoolConditionVolumeGroup)
			matches := tc.reason == "Matches"

			if cond == nil || cond.Reason != tc.reason || got.Status.PoolMissing == matches ||
				(got.Status.TotalCapacity == 1<<20) != matches {
				t.Fatalf("status %+v", got.Status)
			}

			if len(lvm.Writes()) != 0 {
				t.Fatalf("the pool check wrote %v", lvm.Writes())
			}

			// A raw pool takes no snapshots (D16), and a stale report is
			// corrected when nothing else changed.
			if got.Status.SupportsSnapshots {
				t.Fatal("a raw shared pool reports snapshots")
			}

			got.Status.SupportsSnapshots = true
			if err := cli.Status().Update(t.Context(), &got); err != nil {
				t.Fatal(err)
			}

			_, err = reconciler.Reconcile(t.Context(), ctrl.Request{NamespacedName: types.NamespacedName{Name: "san.n1"}})
			if err != nil {
				t.Fatal(err)
			}

			_ = cli.Get(t.Context(), client.ObjectKey{Name: "san.n1"}, &got)
			if got.Status.SupportsSnapshots {
				t.Fatal("a stale snapshot report stayed")
			}
		})
	}
}

type fakeVisibility struct {
	seen supervisor.Visibility
	err  error

	health    server.Health
	healthErr error
}

func (f fakeVisibility) Visibility(context.Context) (supervisor.Visibility, error) {
	return f.seen, f.err
}

func (f fakeVisibility) Health(context.Context) (server.Health, error) {
	return f.health, f.healthErr
}

var errNoPod = errors.New("dial unix: no such file")

// Implementation review r1, M2 and m7: a qcow2 pool says on its node
// whether the qsd pod sees QEMU's locks and counts flushes.
func TestQcow2PoolReportsTheQSDSignals(t *testing.T) {
	t.Parallel()

	visible := supervisor.LockHealth{Visible: true}
	counted := supervisor.FlushHealth{Counted: true}

	for name, tc := range map[string]struct {
		pod            fakeVisibility
		locks, flushes string
	}{
		"all seen":        {fakeVisibility{seen: supervisor.Visibility{Locks: visible, Flushes: counted}}, "Visible", "Counted"},
		"no hostPID":      {fakeVisibility{seen: supervisor.Visibility{Locks: supervisor.LockHealth{Reason: "not the host's"}, Flushes: counted}}, "NotVisible", "Counted"},
		"unreadable":      {fakeVisibility{seen: supervisor.Visibility{Locks: supervisor.LockHealth{Visible: true, Unknown: 2}, Flushes: counted}}, "Unreadable", "Counted"},
		"no debugfs":      {fakeVisibility{seen: supervisor.Visibility{Locks: visible, Flushes: supervisor.FlushHealth{Reason: "debugfs"}}}, "Visible", "NoDebugfs"},
		"pod unreachable": {fakeVisibility{err: errNoPod, healthErr: errNoPod}, "QSDUnreachable", "QSDUnreachable"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			pool := &blockstoriov1alpha1.StoragePool{
				ObjectMeta: metav1.ObjectMeta{Name: "thin.n1", Finalizers: []string{controllers.StoragePoolFinalizer}},
				Spec: blockstoriov1alpha1.StoragePoolSpec{
					NodeName: "n1", PoolName: "thin", ProviderKind: apiv1.StoragePoolKindSharedLVMQcow2, SharedSpaceID: "san-a",
					Props: map[string]string{"StorDriver/LvmVg": "san_a"},
				},
			}
			space := &blockstoriov1alpha1.SharedSpace{
				ObjectMeta: metav1.ObjectMeta{Name: "san-a"},
				Spec:       blockstoriov1alpha1.SharedSpaceSpec{VGName: "san_a"},
				Status:     blockstoriov1alpha1.SharedSpaceStatus{VGUUID: "vg-uuid", PVUUIDs: []string{"pv-uuid"}},
			}

			cli := fake.NewClientBuilder().WithScheme(newStoragePoolScheme(t)).
				WithStatusSubresource(&blockstoriov1alpha1.StoragePool{}).WithObjects(pool, space).Build()

			lvm := vg.NewFake()
			lvm.VGName, lvm.UUID, lvm.SizeKib = "san_a", "vg-uuid", 1<<20

			reconciler := &controllers.StoragePoolReconciler{Client: cli, Config: controllers.Config{
				NodeName: "n1", Apply: newSatelliteReconcilerForTests(), Exec: storage.NewFakeExec(),
				SharedLVM: lvm, SharedDevices: lunDevices{"pv-uuid": "/dev/sdb"}, QSDVisibility: tc.pod,
			}}

			_, err := reconciler.Reconcile(t.Context(), ctrl.Request{NamespacedName: types.NamespacedName{Name: "thin.n1"}})
			if err != nil {
				t.Fatal(err)
			}

			var got blockstoriov1alpha1.StoragePool
			_ = cli.Get(t.Context(), client.ObjectKey{Name: "thin.n1"}, &got)

			locks := meta.FindStatusCondition(got.Status.Conditions, controllers.StoragePoolConditionQEMULocks)
			flushes := meta.FindStatusCondition(got.Status.Conditions, controllers.StoragePoolConditionFlushCounting)

			if locks == nil || locks.Reason != tc.locks || flushes == nil || flushes.Reason != tc.flushes {
				t.Fatalf("conditions %+v", got.Status.Conditions)
			}

			if (locks.Status == metav1.ConditionTrue) != (tc.locks == "Visible") {
				t.Fatalf("locks %+v", locks)
			}

			// docs/shared-lun-snapshots.md 13.1: a qcow2 pool takes
			// snapshots as layers.
			if !got.Status.SupportsSnapshots {
				t.Fatal("a qcow2 pool reports no snapshots")
			}
		})
	}
}

var errUnhealthy = errors.New("qsd: GET /v1/health: 503")

// Holistic review r1: a qcow2 pool on a node whose qsd pod is missing,
// or reports missing kernel modules, is Faulty, so that the placer does
// not put a qcow2 volume there and `sp l` shows why.
func TestQcow2PoolIsFaultyWithoutAHealthyQSD(t *testing.T) {
	t.Parallel()

	healthy := fakeVisibility{seen: supervisor.Visibility{Locks: supervisor.LockHealth{Visible: true}}}
	modules := healthy
	modules.health = server.Health{Error: "kernel modules not loaded: vduse"}
	modules.healthErr = errUnhealthy
	gone := fakeVisibility{err: errNoPod, healthErr: errNoPod}

	for name, tc := range map[string]struct {
		pod    controllers.QSDVisibility
		reason string
	}{
		"healthy":        {healthy, "Healthy"},
		"no modules":     {modules, "Unhealthy"},
		"pod is missing": {gone, "QSDUnreachable"},
		"not configured": {nil, "NoQSD"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			pool := &blockstoriov1alpha1.StoragePool{
				ObjectMeta: metav1.ObjectMeta{Name: "thin.n1", Finalizers: []string{controllers.StoragePoolFinalizer}},
				Spec: blockstoriov1alpha1.StoragePoolSpec{
					NodeName: "n1", PoolName: "thin", ProviderKind: apiv1.StoragePoolKindSharedLVMQcow2, SharedSpaceID: "san-a",
					Props: map[string]string{"StorDriver/LvmVg": "san_a"},
				},
			}
			space := &blockstoriov1alpha1.SharedSpace{
				ObjectMeta: metav1.ObjectMeta{Name: "san-a"},
				Spec:       blockstoriov1alpha1.SharedSpaceSpec{VGName: "san_a"},
				Status:     blockstoriov1alpha1.SharedSpaceStatus{VGUUID: "vg-uuid", PVUUIDs: []string{"pv-uuid"}},
			}

			cli := fake.NewClientBuilder().WithScheme(newStoragePoolScheme(t)).
				WithStatusSubresource(&blockstoriov1alpha1.StoragePool{}).WithObjects(pool, space).Build()

			lvm := vg.NewFake()
			lvm.VGName, lvm.UUID, lvm.SizeKib = "san_a", "vg-uuid", 1<<20

			reconciler := &controllers.StoragePoolReconciler{Client: cli, Config: controllers.Config{
				NodeName: "n1", Apply: newSatelliteReconcilerForTests(), Exec: storage.NewFakeExec(),
				SharedLVM: lvm, SharedDevices: lunDevices{"pv-uuid": "/dev/sdb"}, QSDVisibility: tc.pod,
			}}

			_, err := reconciler.Reconcile(t.Context(), ctrl.Request{NamespacedName: types.NamespacedName{Name: "thin.n1"}})
			if err != nil {
				t.Fatal(err)
			}

			var got blockstoriov1alpha1.StoragePool
			_ = cli.Get(t.Context(), client.ObjectKey{Name: "thin.n1"}, &got)

			cond := meta.FindStatusCondition(got.Status.Conditions, controllers.StoragePoolConditionQSD)
			if cond == nil || cond.Reason != tc.reason {
				t.Fatalf("conditions %+v", got.Status.Conditions)
			}

			want := tc.reason != "Healthy"
			if got.Status.PoolMissing != want || (cond.Status == metav1.ConditionTrue) == want {
				t.Fatalf("PoolMissing %v, condition %+v; want faulty %v", got.Status.PoolMissing, cond, want)
			}

			if got.Status.TotalCapacity != 1<<20 {
				t.Fatalf("capacity %d", got.Status.TotalCapacity)
			}
		})
	}
}

// hangingVGS is an LVM whose vgs does not return until released, as one
// on a LUN that stopped answering or behind the LVM lock of a hung
// command of the space's pass.
type hangingVGS struct {
	*vg.Fake

	release chan struct{}
	calls   atomic.Int32
}

func (h *hangingVGS) ReadVG(ctx context.Context, vgName string, devs []string) (vg.Info, error) {
	h.calls.Add(1)
	<-h.release

	return h.Fake.ReadVG(ctx, vgName, devs) //nolint:wrapcheck // the fake's own error
}

// Scenario S on the stand: a check of a shared pool whose vgs hangs holds
// the pool pass for SharedCheckWait only, so the pool worker gets to its
// next work (the answer to a probe of the pool among it); the condition
// says Unknown with NoAnswer, the last capacity is kept, no second vgs is
// started while the first hangs, and the pool reports again once it
// returned.
func TestAHangingSharedPoolCheckHoldsThePoolPassForItsWaitOnly(t *testing.T) {
	t.Parallel()

	pool := &blockstoriov1alpha1.StoragePool{
		ObjectMeta: metav1.ObjectMeta{Name: "san.n1", Finalizers: []string{controllers.StoragePoolFinalizer}},
		Spec: blockstoriov1alpha1.StoragePoolSpec{
			NodeName: "n1", PoolName: "san", ProviderKind: apiv1.StoragePoolKindSharedLVM, SharedSpaceID: "san-a",
			Props: map[string]string{"StorDriver/LvmVg": "san_a"},
		},
		Status: blockstoriov1alpha1.StoragePoolStatus{TotalCapacity: 77, FreeCapacity: 7},
	}
	space := &blockstoriov1alpha1.SharedSpace{
		ObjectMeta: metav1.ObjectMeta{Name: "san-a"},
		Spec:       blockstoriov1alpha1.SharedSpaceSpec{VGName: "san_a"},
		Status:     blockstoriov1alpha1.SharedSpaceStatus{VGUUID: "vg-uuid", PVUUIDs: []string{"pv-uuid"}},
	}

	cli := fake.NewClientBuilder().WithScheme(newStoragePoolScheme(t)).
		WithStatusSubresource(&blockstoriov1alpha1.StoragePool{}).WithObjects(pool, space).Build()

	lvm := &hangingVGS{Fake: vg.NewFake(), release: make(chan struct{})}
	lvm.VGName, lvm.UUID, lvm.SizeKib = "san_a", "vg-uuid", 1<<20

	const wait = 200 * time.Millisecond

	reconciler := &controllers.StoragePoolReconciler{Client: cli, Config: controllers.Config{
		NodeName: "n1", Apply: newSatelliteReconcilerForTests(), Exec: storage.NewFakeExec(),
		SharedLVM: lvm, SharedDevices: lunDevices{"pv-uuid": "/dev/sdb"}, SharedCheckWait: wait,
	}}

	pass := func() blockstoriov1alpha1.StoragePool {
		t.Helper()

		start := time.Now()

		_, err := reconciler.Reconcile(t.Context(), ctrl.Request{NamespacedName: types.NamespacedName{Name: "san.n1"}})
		if err != nil {
			t.Fatal(err)
		}

		if took := time.Since(start); took > wait+2*time.Second {
			t.Fatalf("the pool pass took %v with a wait of %v", took, wait)
		}

		var got blockstoriov1alpha1.StoragePool
		_ = cli.Get(t.Context(), client.ObjectKey{Name: "san.n1"}, &got)

		return got
	}

	for range 2 {
		got := pass()

		cond := meta.FindStatusCondition(got.Status.Conditions, controllers.StoragePoolConditionVolumeGroup)
		if cond == nil || cond.Status != metav1.ConditionUnknown || cond.Reason != member.ReasonNoAnswer ||
			got.Status.TotalCapacity != 77 || got.Status.FreeCapacity != 7 || got.Status.PoolMissing {
			t.Fatalf("status %+v", got.Status)
		}
	}

	if n := lvm.calls.Load(); n != 1 {
		t.Fatalf("%d vgs started while the first hangs", n)
	}

	close(lvm.release)

	deadline := time.Now().Add(5 * time.Second)

	for {
		got := pass()

		cond := meta.FindStatusCondition(got.Status.Conditions, controllers.StoragePoolConditionVolumeGroup)
		if cond != nil && cond.Reason == "Matches" && got.Status.TotalCapacity == 1<<20 {
			break
		}

		if time.Now().After(deadline) {
			t.Fatalf("the pool did not report again: %+v", got.Status)
		}
	}

	// A check that returned is not answered again: the next pass checks
	// anew.
	lvm.SizeKib = 1 << 21

	if got := pass(); got.Status.TotalCapacity != 1<<21 {
		t.Fatalf("the next pass did not check again: %+v", got.Status)
	}
}
