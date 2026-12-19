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
	"encoding/json"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	controllerpkg "github.com/cozystack/blockstor/internal/controller"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/sharedlun/layer"
	k8sstore "github.com/cozystack/blockstor/pkg/store/k8s"
	"github.com/cozystack/blockstor/tests/integration/harness"
)

const (
	lostSpaceID = "san-gone"
	lostLayerID = "0000000a"
)

// seedLostSpaceSnapshot makes a space with a SHARED_LVM_QCOW2 pool on
// worker-1, a Ready layer and a taken shared snapshot s1 of pvc-gone
// that names it, and returns the layer's name.
func seedLostSpaceSnapshot(ctx context.Context, t *testing.T, cli client.Client) string {
	t.Helper()

	st := k8sstore.New(cli)

	space := &blockstoriov1alpha1.SharedSpace{
		ObjectMeta: metav1.ObjectMeta{Name: lostSpaceID},
		Spec:       blockstoriov1alpha1.SharedSpaceSpec{VGName: "san_gone"},
		Status:     blockstoriov1alpha1.SharedSpaceStatus{ExtentSizeKib: 4096, VGUUID: "vg-uu-id"},
	}
	if err := st.SharedSpaces().Create(ctx, space); err != nil {
		t.Fatal(err)
	}

	pool := &blockstoriov1alpha1.StoragePool{
		ObjectMeta: metav1.ObjectMeta{Name: "san.worker-1"},
		Spec: blockstoriov1alpha1.StoragePoolSpec{
			NodeName: "worker-1", PoolName: "san", ProviderKind: apiv1.StoragePoolKindSharedLVMQcow2, SharedSpaceID: lostSpaceID,
		},
	}
	if err := cli.Create(ctx, pool); err != nil {
		t.Fatal(err)
	}

	name := layer.ObjectName(lostSpaceID, lostLayerID)

	err := st.SharedLayers().Create(ctx, &blockstoriov1alpha1.SharedLayer{
		ObjectMeta: metav1.ObjectMeta{Name: name, Finalizers: []string{blockstoriov1alpha1.SharedLayerFinalizer}},
		Spec: blockstoriov1alpha1.SharedLayerSpec{
			SharedSpaceID: lostSpaceID, ID: lostLayerID, LVName: layer.LVName(lostLayerID), VirtualSizeKib: 1 << 20,
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	err = st.SharedLayers().PatchStatus(ctx, name, func(s *blockstoriov1alpha1.SharedLayerStatus) {
		s.Phase, s.LVUUID = blockstoriov1alpha1.SharedLayerPhaseReady, "layer-uu-id"
	})
	if err != nil {
		t.Fatal(err)
	}

	err = st.ResourceDefinitions().Create(ctx, &apiv1.ResourceDefinition{Name: "pvc-gone", LayerStack: []string{apiv1.LayerKindStorage}})
	if err != nil {
		t.Fatal(err)
	}

	err = st.Snapshots().Create(ctx, &apiv1.Snapshot{
		ResourceName: "pvc-gone", Name: "s1", SharedSpaceID: lostSpaceID, Flags: []string{apiv1.SnapshotFlagSuccessful},
		VolumeDefinitions: []apiv1.SnapshotVolumeDef{{VolumeNumber: 0, SizeKib: 1 << 20}},
		SharedLayers:      []apiv1.SnapshotSharedLayer{{VolumeNumber: 0, Layer: name}},
	})
	if err != nil {
		t.Fatal(err)
	}

	// The store writes no status on a create; a finished take leaves the
	// snapshot SUCCESSFUL.
	var taken blockstoriov1alpha1.Snapshot
	if err := cli.Get(ctx, client.ObjectKey{Name: "pvc-gone.s1"}, &taken); err != nil {
		t.Fatal(err)
	}

	taken.Status.Flags = []string{blockstoriov1alpha1.SnapshotStatusFlagSuccessful}
	if err := cli.Status().Update(ctx, &taken); err != nil {
		t.Fatal(err)
	}

	return name
}

// markSpaceLost is what `sp lost` writes on a shared space and its pool.
func markSpaceLost(ctx context.Context, t *testing.T, cli client.Client) {
	t.Helper()

	lost := &blockstoriov1alpha1.StorageLost{At: metav1.Now(), Pool: "worker-1/san"}

	if err := k8sstore.New(cli).SharedSpaces().MarkLost(ctx, lostSpaceID, lost); err != nil {
		t.Fatal(err)
	}

	// The stack's controllers write the pool too: the update is retried on
	// the fresh object rather than failing on their write.
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var pool blockstoriov1alpha1.StoragePool
		if err := cli.Get(ctx, client.ObjectKey{Name: "san.worker-1"}, &pool); err != nil {
			return err //nolint:wrapcheck // the API server's own answer
		}

		pool.Spec.Lost = lost

		return cli.Update(ctx, &pool) //nolint:wrapcheck // the API server's own answer
	})
	if err != nil {
		t.Fatal(err)
	}
}

// docs/shared-lun-snapshots.md, the lost space: a shared snapshot of a
// lost space is on no node and cannot be restored; its delete completes,
// and the layer it named goes without an lvremove once no node lists a
// device of it. The pool row and the space's object stay while the
// snapshot or the layer names the space, and go after.
func TestSharedSnapshotOfALostSpaceGoes(t *testing.T) {
	stack := harness.StartStack(t)
	harness.SeedThreeNodeCluster(t, stack)

	ctx := context.Background()
	cli := stack.Env.Client
	layerName := seedLostSpaceSnapshot(ctx, t, cli)

	// A space whose pool is in use has its members and the removal's
	// finalizer long before it can be lost. Without them a delete has no
	// member to wait for and drops the space with no teardown, which is
	// right for a space nobody joined but is not the flow under test.
	var settled blockstoriov1alpha1.SharedSpace

	harness.Eventually(t, lostFlowTimeout, func() bool {
		harness.MustGet(t, cli, lostSpaceID, &settled)

		return len(settled.Spec.Members) > 0 &&
			slices.Contains(settled.Finalizers, blockstoriov1alpha1.SharedSpaceFinalizer)
	}, "the space's members and the finalizer of its removal")

	markSpaceLost(ctx, t, cli)

	// A node still lists the layer's device: the layer must outlive the
	// snapshot's delete until it does not.
	err := k8sstore.New(cli).SharedSpaces().PatchStatus(ctx, lostSpaceID, func(s *blockstoriov1alpha1.SharedSpaceStatus) {
		s.LostLeftovers = []blockstoriov1alpha1.SharedSpaceLeftover{{Node: "worker-1", Devices: []string{"LVM-vguuidlayeruuid"}}}
	})
	if err != nil {
		t.Fatal(err)
	}

	var space blockstoriov1alpha1.SharedSpace

	harness.Eventually(t, lostFlowTimeout, func() bool {
		harness.MustGet(t, cli, lostSpaceID, &space)

		return slices.Contains(space.Finalizers, controllerpkg.SharedSpaceLostFinalizer)
	}, "the lost space's finalizer")

	if err := cli.Delete(ctx, &space); err != nil {
		t.Fatal(err)
	}

	status, body := b434HTTP(t, http.MethodGet, stack.RestURL+"/v1/resource-definitions/pvc-gone/snapshots/s1", nil)

	var shown apiv1.Snapshot
	if status != http.StatusOK || json.Unmarshal(body, &shown) != nil || len(shown.Nodes) != 0 {
		t.Fatalf("the snapshot of a lost space: %d %s", status, body)
	}

	status, body = b434HTTP(t, http.MethodPost, stack.RestURL+"/v1/resource-definitions/pvc-gone/snapshot-restore-resource/s1",
		map[string]any{"to_resource": "pvc-back", "nodes": []string{"worker-1"}})
	if status != http.StatusConflict || !strings.Contains(string(body), "StorageLost") {
		t.Fatalf("restore from a lost space: %d %s", status, body)
	}

	// The pool row and the space wait for the snapshot and the layer.
	time.Sleep(2 * time.Second)
	harness.MustGet(t, cli, "san.worker-1", &blockstoriov1alpha1.StoragePool{})
	harness.MustGet(t, cli, lostSpaceID, &space)

	status, body = b434HTTP(t, http.MethodDelete, stack.RestURL+"/v1/resource-definitions/pvc-gone/snapshots/s1", nil)
	if status != http.StatusOK {
		t.Fatalf("s d of a snapshot of a lost space: %d %s", status, body)
	}

	var item blockstoriov1alpha1.SharedLayer

	harness.Eventually(t, lostFlowTimeout, func() bool {
		harness.MustGet(t, cli, layerName, &item)

		return !item.DeletionTimestamp.IsZero()
	}, "the deletion of the layer nothing names")

	time.Sleep(2 * time.Second)
	harness.MustGet(t, cli, layerName, &item)

	err = k8sstore.New(cli).SharedSpaces().PatchStatus(ctx, lostSpaceID, func(s *blockstoriov1alpha1.SharedSpaceStatus) {
		s.LostLeftovers = nil
	})
	if err != nil {
		t.Fatal(err)
	}

	waitGone(t, cli, layerName, &blockstoriov1alpha1.SharedLayer{})
	waitGone(t, cli, "san.worker-1", &blockstoriov1alpha1.StoragePool{})

	// docs/shared-lun.md D61: with nothing naming it, the space's removal
	// starts; this stack runs no satellite, so its members' reports are
	// written here, as their satellites would.
	reportTeardownDone(ctx, t, cli, lostSpaceID)
	waitGone(t, cli, lostSpaceID, &blockstoriov1alpha1.SharedSpace{})
}

// reportTeardownDone waits for the removal of spaceID to start and writes
// every member's part done, as the members' satellites do once they ran
// it (docs/shared-lun.md 4.6).
func reportTeardownDone(ctx context.Context, t *testing.T, cli client.Client, spaceID string) {
	t.Helper()

	var space blockstoriov1alpha1.SharedSpace

	harness.Eventually(t, lostFlowTimeout, func() bool {
		harness.MustGet(t, cli, spaceID, &space)

		return space.Status.Teardown.Since != nil
	}, "the removal of "+spaceID+" started")

	err := k8sstore.New(cli).SharedSpaces().PatchStatus(ctx, spaceID, func(s *blockstoriov1alpha1.SharedSpaceStatus) {
		s.Teardown.Nodes = nil
		for _, m := range space.Spec.Members {
			s.Teardown.Nodes = append(s.Teardown.Nodes, blockstoriov1alpha1.SharedSpaceTeardownNode{Node: m.Node, Done: true})
		}
	})
	if err != nil {
		t.Fatal(err)
	}
}
