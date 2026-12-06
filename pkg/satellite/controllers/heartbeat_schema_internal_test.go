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
	"errors"
	"testing"

	"github.com/go-logr/logr"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
)

// The API server's answer to an apply carrying a field the installed CRD
// does not declare, as the stand saw it, and an unrelated refusal.
var (
	errTypedPatch = errors.New("failed to create typed patch object (/node2; blockstor.org/v1alpha1, Kind=Node): " +
		".status.storageProviders: field not declared in schema")
	errEtcd = errors.New("etcdserver: request timed out")

	errUnknownField = apierrors.NewInternalError(errTypedPatch)
)

// A satellite rolled out before the CRD that declares
// status.storageProviders (or after an older chart reverted the CRD) still
// stamps its heartbeat: the node must not go OFFLINE over a status field it
// cannot record.
func TestHeartbeatStampsWithoutAFieldTheCRDLacks(t *testing.T) {
	t.Parallel()

	scheme := runtime.NewScheme()
	if err := blockstoriov1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}

	var stamped []*blockstoriov1alpha1.Node

	cli := fake.NewClientBuilder().WithScheme(scheme).
		WithObjects(&blockstoriov1alpha1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node2"}}).
		WithStatusSubresource(&blockstoriov1alpha1.Node{}).
		WithInterceptorFuncs(interceptor.Funcs{
			SubResourcePatch: func(_ context.Context, _ client.Client, _ string, obj client.Object, _ client.Patch,
				_ ...client.SubResourcePatchOption,
			) error {
				node, _ := obj.(*blockstoriov1alpha1.Node)
				if len(node.Status.StorageProviders) > 0 {
					return errUnknownField
				}

				stamped = append(stamped, node.DeepCopy())

				return nil
			},
		}).
		Build()

	hb := &HeartbeatRunnable{Client: cli, NodeName: "node2", Incarnation: "inc-1"}

	err := hb.stamp(t.Context(), logr.Discard())
	if err != nil {
		t.Fatalf("the heartbeat failed over a field the CRD lacks: %v", err)
	}

	if len(stamped) != 1 || stamped[0].Status.LastHeartbeatTime == nil || stamped[0].Status.SatelliteIncarnation != "inc-1" {
		t.Fatalf("stamped %+v", stamped)
	}
}

// Any other refusal still fails the stamp, without a second try.
func TestHeartbeatKeepsOtherRefusals(t *testing.T) {
	t.Parallel()

	scheme := runtime.NewScheme()
	if err := blockstoriov1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}

	attempts := 0
	cli := fake.NewClientBuilder().WithScheme(scheme).
		WithObjects(&blockstoriov1alpha1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node2"}}).
		WithStatusSubresource(&blockstoriov1alpha1.Node{}).
		WithInterceptorFuncs(interceptor.Funcs{
			SubResourcePatch: func(context.Context, client.Client, string, client.Object, client.Patch,
				...client.SubResourcePatchOption,
			) error {
				attempts++

				return apierrors.NewInternalError(errEtcd)
			},
		}).
		Build()

	hb := &HeartbeatRunnable{Client: cli, NodeName: "node2"}

	err := hb.stamp(t.Context(), logr.Discard())
	if err == nil || attempts != 1 {
		t.Fatalf("err %v after %d attempts", err, attempts)
	}
}
