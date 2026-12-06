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

package integration_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/internal/controller"
	"github.com/cozystack/blockstor/pkg/sharedlun/coordinator"
	"github.com/cozystack/blockstor/pkg/sharedlun/vg"
	"github.com/cozystack/blockstor/pkg/store"
	storek8s "github.com/cozystack/blockstor/pkg/store/k8s"
	"github.com/cozystack/blockstor/tests/integration/harness"
)

type lunDevices struct{}

func (lunDevices) Resolve(context.Context, []string) ([]string, error) {
	return []string{"/dev/sdb"}, nil
}

// shortTimings keep the D10 proportions at a tenth of the time.
func shortTimings() coordinator.Timings {
	return coordinator.Timings{
		LeaseDuration: 3 * time.Second, RenewDeadline: 2 * time.Second, RetryPeriod: 200 * time.Millisecond,
		HolderDeadline: 2 * time.Second, CommandTimeout: 500 * time.Millisecond, Resync: 100 * time.Millisecond,
	}
}

type coordinatorEnv struct {
	cli    client.Client
	leases kubernetes.Interface
	lvm    *vg.Fake
}

func startCoordinatorEnv(t *testing.T) *coordinatorEnv {
	t.Helper()

	env := harness.Start(t)

	leases, err := kubernetes.NewForConfig(env.Cfg)
	if err != nil {
		t.Fatal(err)
	}

	lvm := vg.NewFake()
	lvm.VGName, lvm.UUID, lvm.SizeKib = "san_a", "vg-uuid", 1<<20

	space := &crdv1alpha1.SharedSpace{
		ObjectMeta: metav1.ObjectMeta{Name: "san-a"},
		Spec:       crdv1alpha1.SharedSpaceSpec{VGName: "san_a"},
	}

	err = env.Client.Create(t.Context(), space)
	if err != nil {
		t.Fatal(err)
	}

	space.Status = crdv1alpha1.SharedSpaceStatus{VGUUID: "vg-uuid", PVUUIDs: []string{"pv-uuid"}}

	err = env.Client.Status().Update(t.Context(), space)
	if err != nil {
		t.Fatal(err)
	}

	return &coordinatorEnv{cli: env.Client, leases: leases, lvm: lvm}
}

// candidate starts node as a candidate; the returned cancel ends it.
func (e *coordinatorEnv) candidate(t *testing.T, node string) context.CancelFunc {
	t.Helper()

	ctx, cancel := context.WithCancel(context.Background())
	elector := &coordinator.Elector{
		Config: coordinator.Config{
			Node: node, SpaceID: "san-a", Client: e.cli, LVM: e.lvm, Devices: lunDevices{},
			BackupDir: t.TempDir(), Timings: shortTimings(), Log: logr.Discard(),
		},
		Namespace: "default",
		Leases:    e.leases.CoordinationV1(),
	}

	go func() { _ = elector.Run(ctx) }()

	return cancel
}

func (e *coordinatorEnv) addVolume(t *testing.T, name string) {
	t.Helper()

	err := e.cli.Create(t.Context(), &crdv1alpha1.SharedVolume{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: crdv1alpha1.SharedVolumeSpec{
			SharedSpaceID: "san-a", ResourceDefinition: name, Format: crdv1alpha1.SharedVolumeFormatRaw,
			VirtualSizeKib: 4096, PhysicalSizeKib: 4096,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
}

func (e *coordinatorEnv) space(t *testing.T) crdv1alpha1.SharedSpace {
	t.Helper()

	var space crdv1alpha1.SharedSpace

	err := e.cli.Get(t.Context(), client.ObjectKey{Name: "san-a"}, &space)
	if err != nil {
		t.Fatal(err)
	}

	return space
}

func (e *coordinatorEnv) ready(t *testing.T, name string) bool {
	t.Helper()

	var vol crdv1alpha1.SharedVolume

	err := e.cli.Get(t.Context(), client.ObjectKey{Name: name}, &vol)

	return err == nil && vol.Status.Phase == crdv1alpha1.SharedVolumePhaseReady
}

func eventually(t *testing.T, within time.Duration, what string, cond func() bool) {
	t.Helper()

	deadline := time.Now().Add(within)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}

		time.Sleep(50 * time.Millisecond)
	}

	t.Fatalf("not within %s: %s", within, what)
}

// D30 and 5.2, the case a Lease alone gets wrong: node-a hangs inside a
// metadata command and loses the Lease. node-b acquires it and must not
// write while coordinator.node still names node-a; it writes once fence
// evidence cleared the field. When node-a's stuck command finally lands,
// the metadata check stops node-b's next write instead of letting two
// writers' metadata mix.
func TestCoordinatorTakeoverNeedsEvidence(t *testing.T) {
	e := startCoordinatorEnv(t)

	stopA := e.candidate(t, "node-a")
	defer stopA()

	e.addVolume(t, "pvc-1")
	eventually(t, 10*time.Second, "node-a creates pvc-1", func() bool {
		return e.ready(t, "pvc-1") && e.space(t).Status.Coordinator.Node == "node-a"
	})

	stuck := make(chan struct{})
	e.lvm.Block = stuck

	e.addVolume(t, "pvc-2")
	eventually(t, 5*time.Second, "node-a hangs in lvcreate", func() bool {
		return strings.Contains(strings.Join(e.lvm.Writes(), "\n"), "lvcreate pvc-2_00000_new")
	})

	stopA()

	stopB := e.candidate(t, "node-b")
	defer stopB()

	commands := len(e.lvm.Commands())

	eventually(t, 10*time.Second, "node-b acquires and waits for node-a", func() bool {
		cond := meta.FindStatusCondition(e.space(t).Status.Conditions, crdv1alpha1.SharedSpaceConditionCoordinatorReady)

		return cond != nil && cond.Reason == "WaitingForPrevious"
	})

	time.Sleep(2 * time.Second)

	if got := e.space(t).Status.Coordinator.Node; got != "node-a" || len(e.lvm.Commands()) != commands {
		t.Fatalf("without evidence: coordinator.node %q, commands %v", got, e.lvm.Commands()[commands:])
	}

	// Fence evidence: what `node lost` or the out-of-service taint write.
	err := store.ForgetSharedNode(t.Context(), storek8s.New(e.cli), "node-a")
	if err != nil {
		t.Fatal(err)
	}

	eventually(t, 10*time.Second, "node-b takes over and creates pvc-2", func() bool {
		return e.space(t).Status.Coordinator.Node == "node-b" && e.ready(t, "pvc-2")
	})

	// node-a's write lands late.
	close(stuck)

	e.addVolume(t, "pvc-3")
	eventually(t, 10*time.Second, "node-b stops on the changed metadata", func() bool {
		return meta.IsStatusConditionFalse(e.space(t).Status.Conditions, crdv1alpha1.SharedSpaceConditionMetadataConsistent)
	})

	if e.ready(t, "pvc-3") {
		t.Fatal("pvc-3 was created after a second writer changed the metadata")
	}
}

// D30 and D9: a clean step-down clears the field and hands the Lease back,
// so the next candidate writes within seconds, not after the Lease expires.
func TestCoordinatorVoluntaryRelease(t *testing.T) {
	e := startCoordinatorEnv(t)

	stopA := e.candidate(t, "node-a")
	defer stopA()

	eventually(t, 10*time.Second, "node-a coordinates", func() bool {
		return e.space(t).Status.Coordinator.Node == "node-a"
	})

	stopB := e.candidate(t, "node-b")
	defer stopB()

	start := time.Now()

	stopA()

	e.addVolume(t, "pvc-1")
	eventually(t, 10*time.Second, "node-b coordinates and creates pvc-1", func() bool {
		return e.space(t).Status.Coordinator.Node == "node-b" && e.ready(t, "pvc-1")
	})

	if took := time.Since(start); took >= shortTimings().LeaseDuration {
		t.Fatalf("handover took %s, no faster than the Lease expiring", took)
	}
}

// 5.3 and D12 against the API server: a SharedVolume is created as an LV,
// grows with its spec, and on delete its LV is removed before the object
// goes, the finalizer dropped by the controller on the coordinator's
// Removed condition. The CRD's CEL keeps the physical size from shrinking.
func TestSharedVolumeLifecycle(t *testing.T) {
	e := startCoordinatorEnv(t)

	stop := e.candidate(t, "node-a")
	defer stop()

	err := e.cli.Create(t.Context(), &crdv1alpha1.SharedVolume{
		ObjectMeta: metav1.ObjectMeta{Name: "pvc-1-00000", Finalizers: []string{crdv1alpha1.SharedVolumeFinalizer}},
		Spec: crdv1alpha1.SharedVolumeSpec{
			SharedSpaceID: "san-a", ResourceDefinition: "pvc-1", Format: crdv1alpha1.SharedVolumeFormatRaw,
			VirtualSizeKib: 4096, PhysicalSizeKib: 4096,
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	lvName := vg.LVName("pvc-1", 0)

	eventually(t, 10*time.Second, "the LV is created", func() bool {
		lv, ok := e.lvm.LV(lvName)

		return e.ready(t, "pvc-1-00000") && ok && lv.SizeKib >= 4096
	})

	var vol crdv1alpha1.SharedVolume

	err = e.cli.Get(t.Context(), client.ObjectKey{Name: "pvc-1-00000"}, &vol)
	if err != nil {
		t.Fatal(err)
	}

	vol.Spec.PhysicalSizeKib = 8192
	vol.Spec.VirtualSizeKib = 8192

	err = e.cli.Update(t.Context(), &vol)
	if err != nil {
		t.Fatal(err)
	}

	eventually(t, 10*time.Second, "the LV grows", func() bool {
		lv, ok := e.lvm.LV(lvName)

		return ok && lv.SizeKib >= 8192
	})

	_ = e.cli.Get(t.Context(), client.ObjectKey{Name: "pvc-1-00000"}, &vol)
	vol.Spec.PhysicalSizeKib = 4096

	if err = e.cli.Update(t.Context(), &vol); err == nil {
		t.Fatal("the physical size shrank")
	}

	err = e.cli.Delete(t.Context(), &vol)
	if err != nil {
		t.Fatal(err)
	}

	finalizer := &controller.SharedVolumeReconciler{Client: e.cli}

	eventually(t, 10*time.Second, "the LV is removed and the object goes", func() bool {
		_, err := finalizer.ReconcileSharedVolume(t.Context(), reconcile.Request{NamespacedName: client.ObjectKey{Name: "pvc-1-00000"}})
		if err != nil {
			return false
		}

		_, lvLeft := e.lvm.LV(lvName)
		getErr := e.cli.Get(t.Context(), client.ObjectKey{Name: "pvc-1-00000"}, &crdv1alpha1.SharedVolume{})

		return !lvLeft && apierrors.IsNotFound(getErr)
	})
}
