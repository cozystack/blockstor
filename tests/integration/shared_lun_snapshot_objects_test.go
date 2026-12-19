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
	"slices"
	"strings"
	"testing"
	"time"

	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/store"
	"github.com/cozystack/blockstor/tests/integration/harness"
)

const objectsFlowTimeout = 30 * time.Second

// seedObjectsDefinition makes a definition rd with one volume and a
// replica on worker-1 and worker-2 in pool, a pool of kind in space on
// both.
func seedObjectsDefinition(ctx context.Context, t *testing.T, cli client.Client, rd, pool, kind, space string) {
	t.Helper()

	for _, node := range []string{harness.NodeWorker1, harness.NodeWorker2} {
		err := cli.Create(ctx, &blockstoriov1alpha1.StoragePool{
			ObjectMeta: metav1.ObjectMeta{Name: pool + "." + node, Labels: map[string]string{"blockstor.org/node-name": node}},
			Spec:       blockstoriov1alpha1.StoragePoolSpec{NodeName: node, PoolName: pool, ProviderKind: kind, SharedSpaceID: space},
		})
		if err != nil {
			t.Fatalf("create pool %s on %s: %v", pool, node, err)
		}
	}

	err := cli.Create(ctx, &blockstoriov1alpha1.ResourceDefinition{
		ObjectMeta: metav1.ObjectMeta{Name: rd},
		Spec: blockstoriov1alpha1.ResourceDefinitionSpec{
			LayerStack:        []string{"STORAGE"},
			VolumeDefinitions: []blockstoriov1alpha1.ResourceDefinitionVolume{{VolumeNumber: 0, SizeKib: 1 << 20}},
		},
	})
	if err != nil {
		t.Fatalf("create definition %s: %v", rd, err)
	}

	for _, node := range []string{harness.NodeWorker1, harness.NodeWorker2} {
		err = cli.Create(ctx, &blockstoriov1alpha1.Resource{
			ObjectMeta: metav1.ObjectMeta{Name: rd + "." + node},
			Spec: blockstoriov1alpha1.ResourceSpec{
				ResourceDefinitionName: rd, NodeName: node, StoragePool: pool, Props: map[string]string{"StorPoolName": pool},
			},
		})
		if err != nil {
			t.Fatalf("create replica of %s on %s: %v", rd, node, err)
		}
	}
}

// writeSnapshotObject writes a Snapshot the way kubectl does: a node list,
// no shared label, no volumes.
func writeSnapshotObject(ctx context.Context, t *testing.T, cli client.Client, rd, name string) {
	t.Helper()

	err := cli.Create(ctx, &blockstoriov1alpha1.Snapshot{
		ObjectMeta: metav1.ObjectMeta{Name: rd + "." + name},
		Spec: blockstoriov1alpha1.SnapshotSpec{
			ResourceDefinitionName: rd, SnapshotName: name, Nodes: []string{harness.NodeWorker1},
		},
	})
	if err != nil {
		t.Fatalf("create snapshot %s of %s: %v", name, rd, err)
	}
}

// docs/shared-lun-snapshots.md S47: the objects are the whole API of
// shared snapshots. A Snapshot written straight into the API server for
// a definition in a qcow2 shared pool is classified by the running
// controllers: labelled with its space, its nodes cleared and its volumes
// filled, so the per-node path never takes it; one of a raw shared pool
// fails with the reason NotSupported, which REST shows as it answers it.
// A definition whose volume declares a restore from a snapshot that does
// not exist is reported refused on its condition.
func TestSharedSnapshotObjectsAreTheAPI(t *testing.T) {
	stack := harness.StartStack(t)
	harness.SeedThreeNodeCluster(t, stack)

	ctx := t.Context()
	cli := stack.Env.Client

	seedObjectsDefinition(ctx, t, cli, "pvc-objq", "sanq", "SHARED_LVM_QCOW2", "san-objq")
	seedObjectsDefinition(ctx, t, cli, "pvc-objr", "sanr", "SHARED_LVM", "san-objr")

	writeSnapshotObject(ctx, t, cli, "pvc-objq", "s1")
	writeSnapshotObject(ctx, t, cli, "pvc-objr", "s1")

	var snap blockstoriov1alpha1.Snapshot

	harness.Eventually(t, objectsFlowTimeout, func() bool {
		harness.MustGet(t, cli, "pvc-objq.s1", &snap)

		return snap.Labels[blockstoriov1alpha1.SnapshotLabelSharedSpace] == "san-objq"
	}, "the qcow2 snapshot classified as shared")

	if len(snap.Spec.Nodes) != 0 || snap.Spec.SuspendIO || len(snap.Spec.VolumeDefinitions) != 1 ||
		slices.ContainsFunc(snap.Finalizers, func(f string) bool { return strings.Contains(f, "node") }) {
		t.Fatalf("classified snapshot: spec %+v, finalizers %v", snap.Spec, snap.Finalizers)
	}

	harness.Eventually(t, objectsFlowTimeout, func() bool {
		harness.MustGet(t, cli, "pvc-objr.s1", &snap)

		cond := apimeta.FindStatusCondition(snap.Status.Conditions, blockstoriov1alpha1.SnapshotStatusConditionType)

		return cond != nil && cond.Reason == blockstoriov1alpha1.SnapshotReasonNotSupported
	}, "the raw shared snapshot refused with NotSupported")

	if !slices.Contains(snap.Status.Flags, blockstoriov1alpha1.SnapshotStatusFlagFailed) {
		t.Fatalf("refused snapshot not failed: %+v", snap.Status)
	}

	// REST reads through the apiserver's informer cache, which may trail
	// the controller's status write by a moment.
	harness.Eventually(t, objectsFlowTimeout, func() bool {
		code, body := sharedRequest(t, http.MethodGet, stack.RestURL+"/v1/resource-definitions/pvc-objr/snapshots/s1", "")

		return code == http.StatusOK && strings.Contains(body, "FAILED")
	}, "the refused snapshot reported FAILED over REST")

	err := cli.Create(ctx, &blockstoriov1alpha1.ResourceDefinition{
		ObjectMeta: metav1.ObjectMeta{Name: "pvc-objback"},
		Spec: blockstoriov1alpha1.ResourceDefinitionSpec{
			LayerStack: []string{"STORAGE"},
			VolumeDefinitions: []blockstoriov1alpha1.ResourceDefinitionVolume{{
				VolumeNumber: 0, SizeKib: 1 << 20, Props: map[string]string{store.RestoreFromSnapshotProp: "pvc-objq:gone"},
			}},
		},
	})
	if err != nil {
		t.Fatalf("create the restored definition: %v", err)
	}

	var rd blockstoriov1alpha1.ResourceDefinition

	harness.Eventually(t, objectsFlowTimeout, func() bool {
		harness.MustGet(t, cli, "pvc-objback", &rd)

		cond := apimeta.FindStatusCondition(rd.Status.Conditions, blockstoriov1alpha1.ResourceDefinitionConditionSharedVolumesRestored)

		return cond != nil && cond.Reason == blockstoriov1alpha1.SharedRestoreReasonRefused && cond.ObservedGeneration == rd.Generation
	}, "the restore from a missing snapshot reported refused")
}
