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

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/storage"
	"github.com/cozystack/blockstor/pkg/store/k8s"
)

// TestWriteStatusCompletesEveryCachedField is the SSA regression for the
// observer's single field manager: an apply that leaves out a field the
// manager previously owned releases that field. A partial observation must
// therefore be completed from the caches before it is applied, including
// promotion tokens, volumes and connections.
func TestWriteStatusCompletesEveryCachedField(t *testing.T) {
	t.Parallel()

	scheme := runtime.NewScheme()
	if err := blockstoriov1alpha1.AddToScheme(scheme); err != nil {
		t.Fatalf("AddToScheme: %v", err)
	}

	const (
		rdName   = "pvc-ssa"
		nodeName = "n1"
	)

	resName := k8s.ResourceCRName(rdName, nodeName)

	res := &blockstoriov1alpha1.Resource{
		ObjectMeta: metav1.ObjectMeta{Name: resName},
		Spec: blockstoriov1alpha1.ResourceSpec{
			ResourceDefinitionName: rdName,
			NodeName:               nodeName,
			StoragePool:            "pool",
		},
	}

	var sent []blockstoriov1alpha1.ResourceStatus

	base := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&blockstoriov1alpha1.Resource{}).
		WithObjects(res).
		Build()

	cli := interceptor.NewClient(base, interceptor.Funcs{
		SubResourcePatch: func(ctx context.Context, c client.Client, sub string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
			if r, ok := obj.(*blockstoriov1alpha1.Resource); ok && isObserverStatusApply(opts) {
				sent = append(sent, *r.Status.DeepCopy())
			}

			return c.SubResource(sub).Patch(ctx, obj, patch, opts...)
		},
	})

	o := &ObserverRunnable{
		Client:   cli,
		Exec:     storage.NewFakeExec(),
		NodeName: nodeName,
	}

	score := int32(10102)
	mayPromote := true

	full := &observation{
		ResourceName:   rdName,
		HasResource:    true,
		DrbdState:      "UpToDate",
		Role:           "Secondary",
		Suspended:      "No",
		PromotionScore: &score,
		MayPromote:     &mayPromote,
		Volumes: []volumeObservation{
			{
				VolumeNumber: 0,
				DiskState:    "UpToDate",
				CurrentUUID:  "6E3A5D0B2C1F4A96",
				Quorum:       true,
				HasQuorum:    true,
			},
		},
		Connections: []connectionObservation{
			{
				PeerNodeName:     "n2",
				Connected:        true,
				Message:          "Connected",
				ReplicationState: "Established",
				PeerVolumes: []peerVolumeObservation{
					{VolumeNumber: 0, PeerDiskState: "UpToDate", ReplicationState: "Established"},
				},
			},
		},
	}

	o.mergeVolumes(full)
	o.mergeConnections(full)
	o.mergeResource(full)

	// A later frame may carry only a resource-level state change. The apply
	// must still carry every cached field owned by the same field manager.
	partial := &observation{ResourceName: rdName, DrbdState: "UpToDate"}
	if err := o.writeStatus(t.Context(), partial); err != nil {
		t.Fatalf("writeStatus: %v", err)
	}

	if len(sent) != 1 {
		t.Fatalf("expected one observer status apply, got %d", len(sent))
	}

	got := sent[0]

	if len(got.Volumes) != 1 || got.Volumes[0].DiskState != "UpToDate" {
		t.Fatalf("partial apply lost cached volumes: %+v", got.Volumes)
	}

	if got.Volumes[0].CurrentGI != "6E3A5D0B2C1F4A96" {
		t.Fatalf("partial apply lost cached currentGI: %+v", got.Volumes[0])
	}

	if len(got.Connections) != 1 || !got.Connections[0].Connected {
		t.Fatalf("partial apply lost cached connections: %+v", got.Connections)
	}

	if got.PromotionScore == nil || *got.PromotionScore != score {
		t.Fatalf("partial apply lost cached promotionScore: %v", got.PromotionScore)
	}

	if got.MayPromote == nil || *got.MayPromote != mayPromote {
		t.Fatalf("partial apply lost cached mayPromote: %v", got.MayPromote)
	}

	if got.Role != "Secondary" {
		t.Fatalf("partial apply lost cached role: %q", got.Role)
	}
}

// TestWriteResourceKeepsFullViewOnUnchangedStatisticsFrame pins the
// event-path half of the same regression: a statistics frame that changes
// no cached volume or connection must not produce an apply that omits them.
func TestWriteResourceKeepsFullViewOnUnchangedStatisticsFrame(t *testing.T) {
	t.Parallel()

	scheme := runtime.NewScheme()
	if err := blockstoriov1alpha1.AddToScheme(scheme); err != nil {
		t.Fatalf("AddToScheme: %v", err)
	}

	const (
		rdName   = "pvc-ssa-tick"
		nodeName = "n1"
	)

	resName := k8s.ResourceCRName(rdName, nodeName)

	res := &blockstoriov1alpha1.Resource{
		ObjectMeta: metav1.ObjectMeta{Name: resName},
		Spec: blockstoriov1alpha1.ResourceSpec{
			ResourceDefinitionName: rdName,
			NodeName:               nodeName,
			StoragePool:            "pool",
		},
	}

	var sent []blockstoriov1alpha1.ResourceStatus

	base := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&blockstoriov1alpha1.Resource{}).
		WithObjects(res).
		Build()

	cli := interceptor.NewClient(base, interceptor.Funcs{
		SubResourcePatch: func(ctx context.Context, c client.Client, sub string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
			if r, ok := obj.(*blockstoriov1alpha1.Resource); ok && isObserverStatusApply(opts) {
				sent = append(sent, *r.Status.DeepCopy())
			}

			return c.SubResource(sub).Patch(ctx, obj, patch, opts...)
		},
	})

	o := &ObserverRunnable{
		Client:   cli,
		Exec:     storage.NewFakeExec(),
		NodeName: nodeName,
	}

	full := &observation{
		ResourceName: rdName,
		HasResource:  true,
		DrbdState:    "UpToDate",
		Role:         "Secondary",
		Volumes: []volumeObservation{
			{VolumeNumber: 0, DiskState: "UpToDate", CurrentUUID: "6E3A5D0B2C1F4A96"},
		},
		Connections: []connectionObservation{
			{PeerNodeName: "n2", Connected: true, Message: "Connected", ReplicationState: "Established"},
		},
	}

	o.mergeVolumes(full)
	o.mergeConnections(full)
	o.mergeResource(full)

	// A statistics tick with no volume/connection delta. mergeVolumes nils
	// ev.Volumes in this case; the writer must still send the full cache.
	tick := &observation{ResourceName: rdName}
	o.mergeVolumes(tick)
	o.mergeConnections(tick)
	o.mergeResource(tick)

	o.writeResource(t.Context(), nil, rdName, pendingWrite{})

	if len(sent) == 0 {
		t.Fatal("expected an observer status apply for the statistics tick")
	}

	got := sent[len(sent)-1]

	if len(got.Volumes) != 1 || got.Volumes[0].DiskState != "UpToDate" {
		t.Fatalf("unchanged statistics tick lost cached volumes: %+v", got.Volumes)
	}

	if len(got.Connections) != 1 || !got.Connections[0].Connected {
		t.Fatalf("unchanged statistics tick lost cached connections: %+v", got.Connections)
	}
}
