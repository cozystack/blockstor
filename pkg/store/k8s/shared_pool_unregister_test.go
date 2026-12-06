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

package k8s_test

import (
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/store"
	"github.com/cozystack/blockstor/pkg/store/k8s"
)

// D26: the property goes with the node's last pool of the space. The REST
// delete unregisters right after asking for the pool's deletion, while the
// satellite's finalizer still holds the object; the terminating pool must
// not keep the property on the node.
func TestUnregisterSharedPoolIgnoresATerminatingPool(t *testing.T) {
	t.Parallel()

	scheme := runtime.NewScheme()
	if err := crdv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}

	prop := apiv1.SharedSpaceNodeProp("san-a")
	node := &crdv1alpha1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "node-a"},
		Spec:       crdv1alpha1.NodeSpec{Props: map[string]string{prop: "true"}},
	}
	pool := &crdv1alpha1.StoragePool{
		ObjectMeta: metav1.ObjectMeta{Name: "san.node-a", Finalizers: []string{"blockstor.org/satellite"}},
		Spec: crdv1alpha1.StoragePoolSpec{
			NodeName: "node-a", PoolName: "san", ProviderKind: apiv1.StoragePoolKindSharedLVM, SharedSpaceID: "san-a",
		},
	}

	cli := fake.NewClientBuilder().WithScheme(scheme).WithObjects(node, pool).Build()
	st := k8s.New(cli)

	err := st.StoragePools().Delete(t.Context(), "node-a", "san")
	if err != nil {
		t.Fatal(err)
	}

	err = store.UnregisterSharedPool(t.Context(), st, "node-a", "san-a")
	if err != nil {
		t.Fatal(err)
	}

	got, err := st.Nodes().Get(t.Context(), "node-a")
	if err != nil {
		t.Fatal(err)
	}

	if _, ok := got.Props[prop]; ok {
		t.Fatalf("node-a keeps %s after its last pool of the space was deleted", prop)
	}
}
