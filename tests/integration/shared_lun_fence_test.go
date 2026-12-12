//go:build integration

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
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/internal/controller"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	storek8s "github.com/cozystack/blockstor/pkg/store/k8s"
	"github.com/cozystack/blockstor/tests/integration/harness"
)

// m2 of review r3, D51 against the API server: on an Enabled space whose
// status was wiped, a member that is fenced but whose preempt was never
// verified is neither released (its node carries the out-of-service
// taint) nor admitted again (its node is back and clean). The decision
// rests on spec.reservationsEnforced and spec.members alone.
func TestAWipedStatusReleasesAndAdmitsNothing(t *testing.T) {
	for name, back := range map[string]bool{"tainted": false, "back and clean": true} {
		t.Run(name, func(t *testing.T) {
			env := harness.Start(t)
			cli := env.Client
			ctx := t.Context()

			status := crdv1alpha1.NodeConnectionStatusOffline
			kn := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "n1"}}

			if back {
				status = crdv1alpha1.NodeConnectionStatusOnline
			} else {
				kn.Spec.Taints = []corev1.Taint{{Key: controller.OutOfServiceTaint, Effect: corev1.TaintEffectNoExecute}}
			}

			objs := []client.Object{
				kn,
				&crdv1alpha1.Node{ObjectMeta: metav1.ObjectMeta{Name: "n1"}, Spec: crdv1alpha1.NodeSpec{Type: "SATELLITE"}},
				&crdv1alpha1.StoragePool{
					ObjectMeta: metav1.ObjectMeta{Name: "san.n1"},
					Spec: crdv1alpha1.StoragePoolSpec{
						NodeName: "n1", PoolName: "san", ProviderKind: apiv1.StoragePoolKindSharedLVM, SharedSpaceID: "san-a",
					},
				},
				&crdv1alpha1.SharedSpace{
					ObjectMeta: metav1.ObjectMeta{Name: "san-a"},
					Spec: crdv1alpha1.SharedSpaceSpec{
						VGName: "san_a", ReservationsEnforced: true,
						Members: []crdv1alpha1.SharedSpaceMember{
							{Node: "n1", KeyEpoch: 1, Fenced: true, Evidence: "an earlier statement"},
						},
					},
				},
			}

			if !back {
				objs = append(objs, &crdv1alpha1.SharedVolume{
					ObjectMeta: metav1.ObjectMeta{Name: "pvc-1-0"},
					Spec: crdv1alpha1.SharedVolumeSpec{
						SharedSpaceID: "san-a", ResourceDefinition: "pvc-1", Format: crdv1alpha1.SharedVolumeFormatRaw,
						VirtualSizeKib: 1024, PhysicalSizeKib: 1024,
						Attach: crdv1alpha1.SharedVolumeAttach{Epoch: 1, Nodes: []string{"n1"}},
					},
				})
			}

			for _, obj := range objs {
				if err := cli.Create(ctx, obj); err != nil {
					t.Fatalf("create %T: %v", obj, err)
				}
			}

			var bn crdv1alpha1.Node
			if err := cli.Get(ctx, client.ObjectKey{Name: "n1"}, &bn); err != nil {
				t.Fatal(err)
			}

			bn.Status.ConnectionStatus = status
			if err := cli.Status().Update(ctx, &bn); err != nil {
				t.Fatal(err)
			}

			r := &controller.FenceReconciler{Client: cli, Reader: cli, Store: storek8s.New(cli)}

			for range 3 {
				_, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKey{Name: "san-a"}})
				if err != nil {
					t.Fatal(err)
				}
			}

			var space crdv1alpha1.SharedSpace
			if err := cli.Get(ctx, client.ObjectKey{Name: "san-a"}, &space); err != nil {
				t.Fatal(err)
			}

			if m := space.Spec.Members[0]; !m.Fenced || m.Preempted || m.KeyEpoch != 1 || !space.Spec.ReservationsEnforced {
				t.Fatalf("the unverified fence must stay as decided, got %+v enforced %v", m, space.Spec.ReservationsEnforced)
			}

			if back {
				return
			}

			var vol crdv1alpha1.SharedVolume
			if err := cli.Get(ctx, client.ObjectKey{Name: "pvc-1-0"}, &vol); err != nil {
				t.Fatal(err)
			}

			if len(vol.Spec.Attach.Nodes) != 1 {
				t.Fatalf("a volume of a fence not verified must stay attached, got %+v", vol.Spec.Attach)
			}
		})
	}
}
