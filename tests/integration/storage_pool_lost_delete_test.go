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
	"encoding/json"
	"net/http"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/util/retry"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/config"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	satcontrollers "github.com/cozystack/blockstor/pkg/satellite/controllers"
	"github.com/cozystack/blockstor/pkg/sharedlun/vg"
	"github.com/cozystack/blockstor/pkg/storage"
	"github.com/cozystack/blockstor/tests/integration/harness"
)

// lostDeleteTimeout bounds a DeleteVolume of a lost volume: the
// satellite looks at a lost space's devices every attacher.Poll.
const lostDeleteTimeout = 40 * time.Second

// deleteVolumeLikeCSI is linstor-csi's DeleteVolume: it waits until no
// replica of the definition is in use, then deletes the definition. It
// reports whether it saw a replica in use before.
func deleteVolumeLikeCSI(t *testing.T, cli client.Client, restURL, rd string) bool {
	t.Helper()

	sawInUse := false

	harness.Eventually(t, lostDeleteTimeout, func() bool {
		status, body := b434HTTP(t, http.MethodGet, restURL+"/v1/resource-definitions/"+rd+"/resources", nil)
		if status != http.StatusOK {
			t.Fatalf("list the replicas of %s: %d %s", rd, status, body)
		}

		var replicas []apiv1.Resource
		if err := json.Unmarshal(body, &replicas); err != nil {
			t.Fatalf("decode the replicas: %v", err)
		}

		for i := range replicas {
			if inUse := replicas[i].State.InUse; inUse != nil && *inUse {
				sawInUse = true

				return false
			}
		}

		return true
	}, "no replica of "+rd+" in use")

	status, body := b434HTTP(t, http.MethodDelete, restURL+"/v1/resource-definitions/"+rd, nil)
	if status != http.StatusOK {
		t.Fatalf("delete %s: %d %s", rd, status, body)
	}

	harness.Eventually(t, lostDeleteTimeout, func() bool {
		err := cli.Get(t.Context(), client.ObjectKey{Name: rd}, &blockstoriov1alpha1.ResourceDefinition{})

		return apierrors.IsNotFound(err)
	}, rd+" deleted")

	return sawInUse
}

// docs/storage-pool-lost.md 4.2: a volume of a lost shared space that
// was attached and open deletes the way linstor-csi deletes it. The
// node's satellite fails the LV's device and removes it once its
// consumer closes it; until then the replica stays in use, and once
// nothing is left it is reported not in use and not attached, so the
// wait for no replica in use ends, the deletion runs, and the
// SharedVolume goes with it.
func TestALostSharedVolumeDeletesLikeDeleteVolume(t *testing.T) {
	e := startAttachEnv(t)
	ctx := t.Context()
	w1 := harness.NodeWorker1

	err := e.cli.Create(ctx, &blockstoriov1alpha1.SharedSpace{
		ObjectMeta: metav1.ObjectMeta{Name: "san-a"},
		Spec:       blockstoriov1alpha1.SharedSpaceSpec{VGName: "san_a"},
	})
	if err != nil {
		t.Fatalf("create the space: %v", err)
	}

	lostSetStatus(t, e.cli, "san-a", &blockstoriov1alpha1.SharedSpace{}, func(obj client.Object) {
		obj.(*blockstoriov1alpha1.SharedSpace).Status.VGUUID = "vg-uuid-1"
	})
	lostSetStatus(t, e.cli, attachVolume, &blockstoriov1alpha1.SharedVolume{}, func(obj client.Object) {
		obj.(*blockstoriov1alpha1.SharedVolume).Status.LVUUID = "lv-uuid-1"
	})

	// The last report of worker-1's satellite: attached, and open.
	e.report(t, w1, blockstoriov1alpha1.ResourceSharedStateActive, 1)
	lostSetStatus(t, e.cli, attachRD+"."+w1, &blockstoriov1alpha1.Resource{}, func(obj client.Object) {
		obj.(*blockstoriov1alpha1.Resource).Status.InUse = true
	})

	for _, node := range []string{w1, harness.NodeWorker2} {
		e.stack.Satellite.SimulatePoolMissing(node, "san")
	}

	harness.Eventually(t, lostFlowTimeout, func() bool {
		status, _ := b434HTTP(t, http.MethodDelete, e.stack.RestURL+"/v1/nodes/"+w1+"/storage-pools/san/lost", nil)

		return status == http.StatusOK
	}, "sp lost")

	// worker-1's device-mapper: the LV's device, open by its consumer
	// on the first looks, then closed and removed.
	device := vg.DMName("san_a", vg.LVName(attachRD, 0))
	fx := storage.NewFakeExec()
	fx.ExpectSequence("dmsetup info -c --noheadings --separator   -o name,open,uuid",
		storage.FakeResponse{Stdout: []byte(device + " 1 LVM-vguuid1lvuuid1\n")},
		storage.FakeResponse{Stdout: []byte(device + " 1 LVM-vguuid1lvuuid1\n")},
		storage.FakeResponse{Stdout: []byte(device + " 0 LVM-vguuid1lvuuid1\n")})
	fx.Responses["dmsetup table "+device] = storage.FakeResponse{Stdout: []byte("0 8192 linear 8:16 2048\n")}

	startLostSatellite(t, e.stack, w1, fx)

	if !deleteVolumeLikeCSI(t, e.cli, e.stack.RestURL, attachRD) {
		t.Fatal("the replica was never seen in use while its device was open")
	}

	waitGone(t, e.cli, attachRD+"."+w1, &blockstoriov1alpha1.Resource{})
	waitGone(t, e.cli, attachVolume, &blockstoriov1alpha1.SharedVolume{})
}

// docs/storage-pool-lost.md 4.1: a volume of a lost local pool deletes the
// way linstor-csi deletes it once its consumer stopped: the replica's
// usage is DRBD's role, which the mark does not hold.
func TestALostLocalVolumeDeletesLikeDeleteVolume(t *testing.T) {
	stack := harness.StartStack(t)
	harness.SeedThreeNodeCluster(t, stack)

	ctx := t.Context()
	cli := stack.Env.Client
	w1 := harness.NodeWorker1

	err := cli.Create(ctx, &blockstoriov1alpha1.ResourceDefinition{
		ObjectMeta: metav1.ObjectMeta{Name: "rd-lost"},
		Spec: blockstoriov1alpha1.ResourceDefinitionSpec{
			LayerStack:        []string{"DRBD", "STORAGE"},
			VolumeDefinitions: []blockstoriov1alpha1.ResourceDefinitionVolume{{VolumeNumber: 0, SizeKib: 4096}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	err = cli.Create(ctx, &blockstoriov1alpha1.Resource{
		ObjectMeta: metav1.ObjectMeta{Name: "rd-lost." + w1},
		Spec:       blockstoriov1alpha1.ResourceSpec{ResourceDefinitionName: "rd-lost", NodeName: w1, StoragePool: "lvm-thin"},
	})
	if err != nil {
		t.Fatal(err)
	}

	stack.Satellite.SimulatePoolMissing(w1, "lvm-thin")

	status, body := b434HTTP(t, http.MethodDelete, stack.RestURL+"/v1/nodes/"+w1+"/storage-pools/lvm-thin/lost", nil)
	if status != http.StatusOK {
		t.Fatalf("sp lost: %d %s", status, body)
	}

	// The consumer runs over the replica's DRBD peers, then stops: the
	// observer reports Primary, then Secondary.
	setInUse := func(inUse bool) {
		lostSetStatus(t, cli, "rd-lost."+w1, &blockstoriov1alpha1.Resource{}, func(obj client.Object) {
			obj.(*blockstoriov1alpha1.Resource).Status.InUse = inUse
		})
	}

	setInUse(true)

	go func() {
		time.Sleep(2 * time.Second)
		setInUse(false)
	}()

	if !deleteVolumeLikeCSI(t, cli, stack.RestURL, "rd-lost") {
		t.Fatal("the replica was never seen in use while its consumer ran")
	}

	waitGone(t, cli, "lvm-thin."+w1, &blockstoriov1alpha1.StoragePool{})
}

// lostSetStatus writes a status field of obj named name, as its owner
// would.
func lostSetStatus(t *testing.T, cli client.Client, name string, obj client.Object, set func(client.Object)) {
	t.Helper()

	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		err := cli.Get(t.Context(), client.ObjectKey{Name: name}, obj)
		if err != nil {
			return err
		}

		set(obj)

		return cli.Status().Update(t.Context(), obj)
	})
	if err != nil {
		t.Errorf("status of %s: %v", name, err)
	}
}

// startLostSatellite runs node's real satellite Resource reconciler over
// fx, the node's commands.
func startLostSatellite(t *testing.T, stack *harness.Stack, node string, fx *storage.FakeExec) {
	t.Helper()

	skip := true

	mgr, err := ctrl.NewManager(stack.Env.Cfg, ctrl.Options{
		Metrics:                metricsserver.Options{BindAddress: "0"},
		HealthProbeBindAddress: "0",
		Controller:             config.Controller{SkipNameValidation: &skip},
	})
	if err != nil {
		t.Fatalf("satellite manager: %v", err)
	}

	rec := &satcontrollers.ResourceReconciler{
		Client: mgr.GetClient(),
		Config: satcontrollers.Config{NodeName: node, Exec: fx, APIReader: mgr.GetAPIReader()},
	}

	err = rec.SetupWithManager(mgr)
	if err != nil {
		t.Fatalf("satellite %s: %v", node, err)
	}

	// t.Context is cancelled before the cleanups run.
	ctx := t.Context()
	done := make(chan struct{})

	go func() {
		defer close(done)

		err := mgr.Start(ctx)
		if err != nil && ctx.Err() == nil {
			t.Errorf("satellite %s: %v", node, err)
		}
	}()

	t.Cleanup(func() { <-done })
}
