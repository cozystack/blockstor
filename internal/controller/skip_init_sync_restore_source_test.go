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
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	controllerpkg "github.com/cozystack/blockstor/internal/controller"
	"github.com/cozystack/blockstor/pkg/naming"
	"github.com/cozystack/blockstor/pkg/store"
	storek8s "github.com/cozystack/blockstor/pkg/store/k8s"
)

// TestSkipInitSyncRestoreRemoteNodeForcesSync is the controller half of the
// restore/clone data-integrity regression: a replica placed on a node that
// does NOT hold a ready copy of the restore source must not be stamped
// SkipInitialSync=true. Otherwise the satellite can seed a blank fallback
// volume as day0 UpToDate and the consumer reads zeros while the real data
// lives on another node.
func TestSkipInitSyncRestoreRemoteNodeForcesSync(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	scheme := newScheme(t)

	const (
		srcRD    = "pvc-src"
		snapName = "snap-1"
		rdName   = "pvc-clone"
		nodeName = "n3"
		resName  = rdName + "." + nodeName
	)

	src := &blockstoriov1alpha1.ResourceDefinition{
		ObjectMeta: metav1.ObjectMeta{Name: srcRD},
	}

	snap := &blockstoriov1alpha1.Snapshot{
		ObjectMeta: metav1.ObjectMeta{Name: storek8s.SnapshotCRName(srcRD, snapName)},
		Spec: blockstoriov1alpha1.SnapshotSpec{
			ResourceDefinitionName: srcRD,
			SnapshotName:           snapName,
			Nodes:                  []string{"n1", "n2"},
		},
		Status: blockstoriov1alpha1.SnapshotStatus{
			NodeStatus: []blockstoriov1alpha1.SnapshotPerNodeStatus{
				{NodeName: "n1", Ready: true},
				{NodeName: "n2", Ready: true},
			},
		},
	}

	rd := &blockstoriov1alpha1.ResourceDefinition{
		ObjectMeta: metav1.ObjectMeta{Name: rdName},
		Spec: blockstoriov1alpha1.ResourceDefinitionSpec{
			Props: map[string]string{store.RestoreFromSnapshotProp: srcRD + ":" + snapName},
			VolumeDefinitions: []blockstoriov1alpha1.ResourceDefinitionVolume{
				{VolumeNumber: 0, SizeKib: 1024},
			},
		},
	}

	res := &blockstoriov1alpha1.Resource{
		ObjectMeta: metav1.ObjectMeta{Name: resName},
		Spec: blockstoriov1alpha1.ResourceSpec{
			ResourceDefinitionName: rdName,
			NodeName:               nodeName,
		},
	}

	cli := fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(
			&blockstoriov1alpha1.Resource{},
			&blockstoriov1alpha1.ResourceDefinition{},
			&blockstoriov1alpha1.Snapshot{},
		).
		WithObjects(src, snap, rd, res).
		Build()

	rec := &controllerpkg.ResourceReconciler{Client: cli, Scheme: scheme}
	reconcileToSteadyState(t, ctx, rec, resName)

	got := &blockstoriov1alpha1.Resource{}
	if err := cli.Get(ctx, client.ObjectKey{Name: resName}, got); err != nil {
		t.Fatalf("get resource: %v", err)
	}

	if got.Spec.SkipInitialSync == nil {
		t.Fatal("SkipInitialSync was not stamped")
	}

	if *got.Spec.SkipInitialSync {
		t.Fatal("restore replica on a node without a ready source copy must get SkipInitialSync=false")
	}
}

// TestSkipInitSyncRestoreLocalNodeKeepsFastPath preserves the legitimate
// all-clone restore fast path: when the target node itself holds a ready
// copy of the source snapshot, a fresh restore set may still skip the
// initial sync.
func TestSkipInitSyncRestoreLocalNodeKeepsFastPath(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	scheme := newScheme(t)

	const (
		srcRD    = "pvc-src"
		snapName = "snap-1"
		rdName   = "pvc-clone"
		nodeName = "n1"
		resName  = rdName + "." + nodeName
	)

	src := &blockstoriov1alpha1.ResourceDefinition{
		ObjectMeta: metav1.ObjectMeta{Name: srcRD},
	}

	snap := &blockstoriov1alpha1.Snapshot{
		ObjectMeta: metav1.ObjectMeta{Name: storek8s.SnapshotCRName(srcRD, snapName)},
		Spec: blockstoriov1alpha1.SnapshotSpec{
			ResourceDefinitionName: srcRD,
			SnapshotName:           snapName,
			Nodes:                  []string{"n1", "n2"},
		},
		Status: blockstoriov1alpha1.SnapshotStatus{
			NodeStatus: []blockstoriov1alpha1.SnapshotPerNodeStatus{
				{NodeName: "n1", Ready: true},
				{NodeName: "n2", Ready: true},
			},
		},
	}

	rd := &blockstoriov1alpha1.ResourceDefinition{
		ObjectMeta: metav1.ObjectMeta{Name: rdName},
		Spec: blockstoriov1alpha1.ResourceDefinitionSpec{
			Props: map[string]string{store.RestoreFromSnapshotProp: srcRD + ":" + snapName},
			VolumeDefinitions: []blockstoriov1alpha1.ResourceDefinitionVolume{
				{VolumeNumber: 0, SizeKib: 1024},
			},
		},
	}

	res := &blockstoriov1alpha1.Resource{
		ObjectMeta: metav1.ObjectMeta{Name: resName},
		Spec: blockstoriov1alpha1.ResourceSpec{
			ResourceDefinitionName: rdName,
			NodeName:               nodeName,
		},
	}

	cli := fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(
			&blockstoriov1alpha1.Resource{},
			&blockstoriov1alpha1.ResourceDefinition{},
			&blockstoriov1alpha1.Snapshot{},
		).
		WithObjects(src, snap, rd, res).
		Build()

	rec := &controllerpkg.ResourceReconciler{Client: cli, Scheme: scheme}
	reconcileToSteadyState(t, ctx, rec, resName)

	got := &blockstoriov1alpha1.Resource{}
	if err := cli.Get(ctx, client.ObjectKey{Name: resName}, got); err != nil {
		t.Fatalf("get resource: %v", err)
	}

	if got.Spec.SkipInitialSync == nil || !*got.Spec.SkipInitialSync {
		t.Fatalf("restore replica on a node with a ready local source copy must keep SkipInitialSync=true, got %v",
			got.Spec.SkipInitialSync)
	}
}

// TestSkipInitSyncRestoreSourceUnavailableKeepsCurrentDecision pins the
// conservative compatibility boundary: when the source snapshot is absent
// or has no ready node yet, the controller cannot prove remote-only
// placement, so it leaves the existing fresh-RD decision unchanged. The
// satellite's bounded requeue / blank-fallback guard handles the local
// materialisation race.
func TestSkipInitSyncRestoreSourceUnavailableKeepsCurrentDecision(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name       string
		withSnap   bool
		nodeStatus []blockstoriov1alpha1.SnapshotPerNodeStatus
	}{
		{name: "missing snapshot", withSnap: false},
		{
			name:     "no ready nodes",
			withSnap: true,
			nodeStatus: []blockstoriov1alpha1.SnapshotPerNodeStatus{
				{NodeName: "n1", Ready: false},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			ctx := context.Background()
			scheme := newScheme(t)

			const (
				srcRD    = "pvc-src"
				snapName = "snap-1"
				rdName   = "pvc-clone"
				nodeName = "n3"
				resName  = rdName + "." + nodeName
			)

			src := &blockstoriov1alpha1.ResourceDefinition{
				ObjectMeta: metav1.ObjectMeta{Name: srcRD},
			}

			rd := &blockstoriov1alpha1.ResourceDefinition{
				ObjectMeta: metav1.ObjectMeta{Name: rdName},
				Spec: blockstoriov1alpha1.ResourceDefinitionSpec{
					Props: map[string]string{store.RestoreFromSnapshotProp: srcRD + ":" + snapName},
					VolumeDefinitions: []blockstoriov1alpha1.ResourceDefinitionVolume{
						{VolumeNumber: 0, SizeKib: 1024},
					},
				},
			}

			res := &blockstoriov1alpha1.Resource{
				ObjectMeta: metav1.ObjectMeta{Name: resName},
				Spec: blockstoriov1alpha1.ResourceSpec{
					ResourceDefinitionName: rdName,
					NodeName:               nodeName,
				},
			}

			builder := fake.NewClientBuilder().WithScheme(scheme).
				WithStatusSubresource(
					&blockstoriov1alpha1.Resource{},
					&blockstoriov1alpha1.ResourceDefinition{},
					&blockstoriov1alpha1.Snapshot{},
				).
				WithObjects(src, rd, res)

			if tc.withSnap {
				snap := &blockstoriov1alpha1.Snapshot{
					ObjectMeta: metav1.ObjectMeta{Name: storek8s.SnapshotCRName(srcRD, snapName)},
					Spec: blockstoriov1alpha1.SnapshotSpec{
						ResourceDefinitionName: srcRD,
						SnapshotName:           snapName,
						Nodes:                  []string{"n1"},
					},
					Status: blockstoriov1alpha1.SnapshotStatus{NodeStatus: tc.nodeStatus},
				}
				builder = builder.WithObjects(snap)
			}

			cli := builder.Build()
			rec := &controllerpkg.ResourceReconciler{Client: cli, Scheme: scheme}
			reconcileToSteadyState(t, ctx, rec, resName)

			got := &blockstoriov1alpha1.Resource{}
			if err := cli.Get(ctx, client.ObjectKey{Name: resName}, got); err != nil {
				t.Fatalf("get resource: %v", err)
			}

			if got.Spec.SkipInitialSync == nil || !*got.Spec.SkipInitialSync {
				t.Fatalf("unavailable source must keep the fresh-RD skip decision, got %v", got.Spec.SkipInitialSync)
			}
		})
	}
}

// TestSkipInitSyncRestoreRemoteNodeDecisionSurvivesRestart proves the
// decision is persisted in Spec, not recomputed from a satellite's
// process-local blank-fallback marker. A second reconciler instance over
// the same store must observe the same false decision.
func TestSkipInitSyncRestoreRemoteNodeDecisionSurvivesRestart(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	scheme := newScheme(t)

	const (
		srcRD    = "pvc-src"
		snapName = "snap-1"
		rdName   = "pvc-clone"
		nodeName = "n3"
		resName  = rdName + "." + nodeName
	)

	src := &blockstoriov1alpha1.ResourceDefinition{
		ObjectMeta: metav1.ObjectMeta{Name: srcRD},
	}

	snap := &blockstoriov1alpha1.Snapshot{
		ObjectMeta: metav1.ObjectMeta{Name: storek8s.SnapshotCRName(srcRD, snapName)},
		Spec: blockstoriov1alpha1.SnapshotSpec{
			ResourceDefinitionName: srcRD,
			SnapshotName:           snapName,
			Nodes:                  []string{"n1"},
		},
		Status: blockstoriov1alpha1.SnapshotStatus{
			NodeStatus: []blockstoriov1alpha1.SnapshotPerNodeStatus{
				{NodeName: "n1", Ready: true},
			},
		},
	}

	rd := &blockstoriov1alpha1.ResourceDefinition{
		ObjectMeta: metav1.ObjectMeta{Name: rdName},
		Spec: blockstoriov1alpha1.ResourceDefinitionSpec{
			Props: map[string]string{store.RestoreFromSnapshotProp: srcRD + ":" + snapName},
			VolumeDefinitions: []blockstoriov1alpha1.ResourceDefinitionVolume{
				{VolumeNumber: 0, SizeKib: 1024},
			},
		},
	}

	res := &blockstoriov1alpha1.Resource{
		ObjectMeta: metav1.ObjectMeta{Name: resName},
		Spec: blockstoriov1alpha1.ResourceSpec{
			ResourceDefinitionName: rdName,
			NodeName:               nodeName,
		},
	}

	cli := fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(
			&blockstoriov1alpha1.Resource{},
			&blockstoriov1alpha1.ResourceDefinition{},
			&blockstoriov1alpha1.Snapshot{},
		).
		WithObjects(src, snap, rd, res).
		Build()

	first := &controllerpkg.ResourceReconciler{Client: cli, Scheme: scheme}
	reconcileToSteadyState(t, ctx, first, resName)

	second := &controllerpkg.ResourceReconciler{Client: cli, Scheme: scheme}
	reconcileToSteadyState(t, ctx, second, resName)

	got := &blockstoriov1alpha1.Resource{}
	if err := cli.Get(ctx, client.ObjectKey{Name: resName}, got); err != nil {
		t.Fatalf("get resource: %v", err)
	}

	if got.Spec.SkipInitialSync == nil || *got.Spec.SkipInitialSync {
		t.Fatalf("remote-source restore decision must survive controller restart, got %v", got.Spec.SkipInitialSync)
	}
}

// TestSkipInitSyncRestoreRemoteNodeCaseInsensitiveNodeSpelling ensures the
// source-placement check uses the project's naming identity, not raw string
// equality: Node-1 and node-1 are the same satellite.
func TestSkipInitSyncRestoreRemoteNodeCaseInsensitiveNodeSpelling(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	scheme := newScheme(t)

	const (
		srcRD    = "pvc-src"
		snapName = "snap-1"
		rdName   = "pvc-clone"
		nodeName = "node-1"
		resName  = rdName + "." + nodeName
	)

	src := &blockstoriov1alpha1.ResourceDefinition{
		ObjectMeta: metav1.ObjectMeta{Name: srcRD},
	}

	snap := &blockstoriov1alpha1.Snapshot{
		ObjectMeta: metav1.ObjectMeta{Name: storek8s.SnapshotCRName(srcRD, snapName)},
		Spec: blockstoriov1alpha1.SnapshotSpec{
			ResourceDefinitionName: srcRD,
			SnapshotName:           snapName,
			Nodes:                  []string{"Node-1"},
		},
		Status: blockstoriov1alpha1.SnapshotStatus{
			NodeStatus: []blockstoriov1alpha1.SnapshotPerNodeStatus{
				{NodeName: "Node-1", Ready: true},
			},
		},
	}

	rd := &blockstoriov1alpha1.ResourceDefinition{
		ObjectMeta: metav1.ObjectMeta{Name: rdName},
		Spec: blockstoriov1alpha1.ResourceDefinitionSpec{
			Props: map[string]string{store.RestoreFromSnapshotProp: srcRD + ":" + snapName},
			VolumeDefinitions: []blockstoriov1alpha1.ResourceDefinitionVolume{
				{VolumeNumber: 0, SizeKib: 1024},
			},
		},
	}

	res := &blockstoriov1alpha1.Resource{
		ObjectMeta: metav1.ObjectMeta{Name: resName},
		Spec: blockstoriov1alpha1.ResourceSpec{
			ResourceDefinitionName: rdName,
			NodeName:               nodeName,
		},
	}

	cli := fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(
			&blockstoriov1alpha1.Resource{},
			&blockstoriov1alpha1.ResourceDefinition{},
			&blockstoriov1alpha1.Snapshot{},
		).
		WithObjects(src, snap, rd, res).
		Build()

	rec := &controllerpkg.ResourceReconciler{Client: cli, Scheme: scheme}
	reconcileToSteadyState(t, ctx, rec, resName)

	got := &blockstoriov1alpha1.Resource{}
	if err := cli.Get(ctx, client.ObjectKey{Name: resName}, got); err != nil {
		t.Fatalf("get resource: %v", err)
	}

	if got.Spec.SkipInitialSync == nil || !*got.Spec.SkipInitialSync {
		t.Fatalf("case-insensitive local source node must keep the fast path, got %v", got.Spec.SkipInitialSync)
	}
}

// TestSkipInitSyncRestoreHashedSourceDefinition ensures the source lookup
// round-trips through the registered spelling when the source definition's
// LINSTOR name is outside RFC 1123 and its CR name is a hash.
func TestSkipInitSyncRestoreHashedSourceDefinition(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	scheme := newScheme(t)

	const (
		srcRegistered = "My_Src"
		snapName      = "snap-1"
		rdName        = "pvc-clone"
		nodeName      = "n3"
		resName       = rdName + "." + nodeName
	)

	src := &blockstoriov1alpha1.ResourceDefinition{
		ObjectMeta: metav1.ObjectMeta{Name: naming.Key(srcRegistered)},
	}
	storek8s.SetOriginalName(&src.ObjectMeta, srcRegistered)

	snap := &blockstoriov1alpha1.Snapshot{
		ObjectMeta: metav1.ObjectMeta{Name: storek8s.SnapshotCRName(srcRegistered, snapName)},
		Spec: blockstoriov1alpha1.SnapshotSpec{
			ResourceDefinitionName: naming.Key(srcRegistered),
			SnapshotName:           snapName,
			Nodes:                  []string{"n1"},
		},
		Status: blockstoriov1alpha1.SnapshotStatus{
			NodeStatus: []blockstoriov1alpha1.SnapshotPerNodeStatus{
				{NodeName: "n1", Ready: true},
			},
		},
	}

	rd := &blockstoriov1alpha1.ResourceDefinition{
		ObjectMeta: metav1.ObjectMeta{Name: rdName},
		Spec: blockstoriov1alpha1.ResourceDefinitionSpec{
			Props: map[string]string{store.RestoreFromSnapshotProp: srcRegistered + ":" + snapName},
			VolumeDefinitions: []blockstoriov1alpha1.ResourceDefinitionVolume{
				{VolumeNumber: 0, SizeKib: 1024},
			},
		},
	}

	res := &blockstoriov1alpha1.Resource{
		ObjectMeta: metav1.ObjectMeta{Name: resName},
		Spec: blockstoriov1alpha1.ResourceSpec{
			ResourceDefinitionName: rdName,
			NodeName:               nodeName,
		},
	}

	cli := fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(
			&blockstoriov1alpha1.Resource{},
			&blockstoriov1alpha1.ResourceDefinition{},
			&blockstoriov1alpha1.Snapshot{},
		).
		WithObjects(src, snap, rd, res).
		Build()

	rec := &controllerpkg.ResourceReconciler{Client: cli, Scheme: scheme}
	reconcileToSteadyState(t, ctx, rec, resName)

	got := &blockstoriov1alpha1.Resource{}
	if err := cli.Get(ctx, client.ObjectKey{Name: resName}, got); err != nil {
		t.Fatalf("get resource: %v", err)
	}

	if got.Spec.SkipInitialSync == nil || *got.Spec.SkipInitialSync {
		t.Fatalf("hashed remote source definition must force SkipInitialSync=false, got %v", got.Spec.SkipInitialSync)
	}
}
