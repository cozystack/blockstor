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
	"context"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/metrics"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/sharedlun/attacher"
	"github.com/cozystack/blockstor/pkg/sharedlun/member"
	"github.com/cozystack/blockstor/pkg/sharedlun/vg"
)

type sharedTestDevices struct{}

func (sharedTestDevices) Resolve(context.Context, []string) ([]string, error) {
	return []string{"/dev/sdb"}, nil
}

func (sharedTestDevices) Scan(context.Context) (map[string][]string, error) {
	return map[string][]string{}, nil
}

const sharedTestLV = "pvc-s_00000"

// sharedTestReconciler is node-a with a replica of pvc-s in the shared
// pool san, the volume attached to node-a.
func sharedTestReconciler(t *testing.T) (*ResourceReconciler, *vg.Fake) {
	t.Helper()

	scheme := runtime.NewScheme()
	if err := blockstoriov1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}

	cli := fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(&blockstoriov1alpha1.Resource{}, &blockstoriov1alpha1.SharedVolume{}).
		WithObjects(
			&blockstoriov1alpha1.StoragePool{
				ObjectMeta: metav1.ObjectMeta{Name: "san.node-a"},
				Spec: blockstoriov1alpha1.StoragePoolSpec{
					NodeName: "node-a", PoolName: "san", ProviderKind: "SHARED_LVM", SharedSpaceID: "san-a",
				},
			},
			&blockstoriov1alpha1.SharedSpace{
				ObjectMeta: metav1.ObjectMeta{Name: "san-a"},
				Spec:       blockstoriov1alpha1.SharedSpaceSpec{VGName: "san_a"},
			},
			&blockstoriov1alpha1.ResourceDefinition{
				ObjectMeta: metav1.ObjectMeta{Name: "pvc-s"},
				Spec: blockstoriov1alpha1.ResourceDefinitionSpec{
					LayerStack:        []string{"STORAGE"},
					VolumeDefinitions: []blockstoriov1alpha1.ResourceDefinitionVolume{{VolumeNumber: 0, SizeKib: 4096}},
				},
			},
			&blockstoriov1alpha1.SharedVolume{
				ObjectMeta: metav1.ObjectMeta{Name: "pvc-s-00000"},
				Spec: blockstoriov1alpha1.SharedVolumeSpec{
					SharedSpaceID: "san-a", ResourceDefinition: "pvc-s", Format: blockstoriov1alpha1.SharedVolumeFormatRaw,
					VirtualSizeKib: 4096, PhysicalSizeKib: 4096,
					Attach: blockstoriov1alpha1.SharedVolumeAttach{Epoch: 1, Nodes: []string{"node-a"}},
				},
				Status: blockstoriov1alpha1.SharedVolumeStatus{Phase: blockstoriov1alpha1.SharedVolumePhaseReady},
			},
			&blockstoriov1alpha1.Resource{
				ObjectMeta: metav1.ObjectMeta{Name: "pvc-s.node-a", Finalizers: []string{SatelliteResourceFinalizer}},
				Spec: blockstoriov1alpha1.ResourceSpec{
					ResourceDefinitionName: "pvc-s", NodeName: "node-a", StoragePool: "san",
				},
			},
		).Build()

	lvm := vg.NewFake()
	lvm.SetLV(&vg.LVInfo{Name: sharedTestLV, SizeKib: 4096})

	return &ResourceReconciler{
		Client: cli,
		Config: Config{NodeName: "node-a", SharedLVM: lvm, SharedDevices: sharedTestDevices{}},
	}, lvm
}

func reconcileShared(t *testing.T, r *ResourceReconciler) ctrl.Result {
	t.Helper()

	result, err := r.reconcileResource(t.Context(), ctrl.Request{NamespacedName: client.ObjectKey{Name: "pvc-s.node-a"}})
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}

	return result
}

// docs/shared-lun.md 6.1, 10.3: a replica of a shared pool is mapped by
// the attacher and never reaches the DRBD and local-storage apply chain,
// which would create an LV of its own; it is looked at again after the
// poll interval.
func TestSharedReplicaGoesToTheAttacher(t *testing.T) {
	t.Parallel()

	r, lvm := sharedTestReconciler(t)

	result := reconcileShared(t, r)
	if result.RequeueAfter != attacher.Poll {
		t.Fatalf("result %+v", result)
	}

	if lv, _ := lvm.LV(sharedTestLV); !lv.Active {
		t.Fatalf("not mapped: %v", lvm.Commands())
	}

	var res blockstoriov1alpha1.Resource

	_ = r.Get(t.Context(), client.ObjectKey{Name: "pvc-s.node-a"}, &res)

	if len(res.Status.Shared) != 1 || res.Status.Shared[0].State != blockstoriov1alpha1.ResourceSharedStateActive {
		t.Fatalf("status %+v", res.Status.Shared)
	}

	for _, call := range lvm.Writes() {
		t.Fatalf("the satellite wrote VG metadata: %s", call)
	}
}

// 8.1, D13, D36: a replica being deleted keeps its finalizer while its
// node is in attach.nodes or the device is open, and, once unmapped and
// reported, until the controller drained its release on that report.
// The LV stays (D12).
func TestSharedReplicaDeleteWaitsForTheRelease(t *testing.T) {
	t.Parallel()

	r, lvm := sharedTestReconciler(t)
	reconcileShared(t, r)

	lv, _ := lvm.LV(sharedTestLV)
	lv.Open = true
	lvm.SetLV(&lv)

	var res blockstoriov1alpha1.Resource

	_ = r.Get(t.Context(), client.ObjectKey{Name: "pvc-s.node-a"}, &res)
	if err := r.Delete(t.Context(), &res); err != nil {
		t.Fatal(err)
	}

	reconcileShared(t, r)

	if err := r.Get(t.Context(), client.ObjectKey{Name: "pvc-s.node-a"}, &res); err != nil {
		t.Fatalf("let go while still in attach.nodes: %v", err)
	}

	var vol blockstoriov1alpha1.SharedVolume

	_ = r.Get(t.Context(), client.ObjectKey{Name: "pvc-s-00000"}, &vol)
	vol.Spec.Attach = blockstoriov1alpha1.SharedVolumeAttach{
		Epoch: 2, Releasing: []blockstoriov1alpha1.SharedVolumeRelease{{Node: "node-a", SinceEpoch: 2}},
	}
	_ = r.Update(t.Context(), &vol)

	reconcileShared(t, r)

	if err := r.Get(t.Context(), client.ObjectKey{Name: "pvc-s.node-a"}, &res); err != nil {
		t.Fatalf("let go while the device is open: %v", err)
	}

	lv.Open = false
	lvm.SetLV(&lv)
	reconcileShared(t, r)

	if err := r.Get(t.Context(), client.ObjectKey{Name: "pvc-s.node-a"}, &res); err != nil {
		t.Fatalf("let go before the release drained: %v", err)
	}

	_ = r.Get(t.Context(), client.ObjectKey{Name: "pvc-s-00000"}, &vol)
	vol.Spec.Attach = blockstoriov1alpha1.SharedVolumeAttach{Epoch: 3}
	_ = r.Update(t.Context(), &vol)

	reconcileShared(t, r)

	if err := r.Get(t.Context(), client.ObjectKey{Name: "pvc-s.node-a"}, &res); !apierrors.IsNotFound(err) {
		t.Fatalf("the finalizer stayed after the release: %v", err)
	}

	if _, ok := lvm.LV(sharedTestLV); !ok {
		t.Fatal("the LV went with the replica")
	}
}

// A satellite without the qsd state directory leaves qcow2 unserved: a
// nil Thin, not a typed nil the attacher would call into.
func TestThinPathFollowsTheQSDStateDir(t *testing.T) {
	t.Parallel()

	if att := sharedAttacher(nil, &Config{}); att.Thin != nil {
		t.Fatalf("thin path without a qsd pod: %#v", att.Thin)
	}

	if qsdClient(&Config{}) != nil {
		t.Fatal("a qsd client without a state directory")
	}

	if att := sharedAttacher(nil, &Config{QSDStateDir: t.TempDir()}); att.Thin == nil {
		t.Fatal("no thin path with a qsd pod")
	}
}

// D23, review r1 MINOR 17: the reconciler's attacher and the sweep's
// share one guard, made once before the reconcilers copy the config.
func TestTheSweepAndTheSyncsShareTheGuard(t *testing.T) {
	t.Parallel()

	cfg := &Config{}
	wireSharedDefaults(cfg)

	copied := *cfg

	sweeper, syncer := sharedAttacher(nil, cfg), sharedAttacher(nil, &copied)
	if sweeper.Guards == nil || sweeper.Guards != syncer.Guards {
		t.Fatalf("guards %p and %p", sweeper.Guards, syncer.Guards)
	}
}

// skippingSweeper skips the pass of one space and sweeps the others.
type skippingSweeper struct{ skip string }

func (skippingSweeper) ReportLostLeftovers(context.Context) error { return nil }

func (s skippingSweeper) Sweep(_ context.Context, spaceID string) error {
	if spaceID == s.skip {
		return attacher.ErrSweepSkipped
	}

	return nil
}

// D23, review r3 B1: a skipped pass leaves its space unmarked, so the
// node does not register its key while an orphan of the space may
// still be mapped; a pass that ran marks it.
func TestASkippedSweepLeavesItsSpaceUnswept(t *testing.T) {
	t.Parallel()

	r, _ := sharedTestReconciler(t)
	swept := &member.Swept{}

	sweepShared(t.Context(), r.Client, skippingSweeper{skip: "san-a"}, "node-a", swept)

	if swept.Done("san-a") {
		t.Fatal("a skipped pass marked its space swept")
	}

	// Review r5: the passes in a row that did not sweep the space are
	// counted, and a pass that ran resets the count.
	sweepShared(t.Context(), r.Client, skippingSweeper{skip: "san-a"}, "node-a", swept)

	if got := unswept(t, "san-a"); got != 2 {
		t.Fatalf("unswept passes %v, want 2", got)
	}

	sweepShared(t.Context(), r.Client, skippingSweeper{}, "node-a", swept)

	if !swept.Done("san-a") {
		t.Fatal("a pass that ran left its space unmarked")
	}

	if got := unswept(t, "san-a"); got != 0 {
		t.Fatalf("unswept passes %v after a sweep", got)
	}
}

// unswept reads the unswept passes of space from the satellite's metrics.
func unswept(t *testing.T, space string) float64 {
	t.Helper()

	families, err := metrics.Registry.Gather()
	if err != nil {
		t.Fatal(err)
	}

	for _, family := range families {
		if family.GetName() != "blockstor_shared_sweep_unswept_passes" {
			continue
		}

		for _, metric := range family.GetMetric() {
			for _, label := range metric.GetLabel() {
				if label.GetName() == "space" && label.GetValue() == space {
					return metric.GetGauge().GetValue()
				}
			}
		}
	}

	return -1
}
