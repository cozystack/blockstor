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
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/store"
	"github.com/cozystack/blockstor/pkg/store/k8s"
)

// docs/storage-pool-lost.md 4.6: the lost record survives every spec
// write of the pool, which rebuilds the spec from the wire form, and
// the pool reads Faulty with a report that says why.
func TestALostPoolKeepsItsRecordThroughSpecWrites(t *testing.T) {
	t.Parallel()

	at := metav1.NewTime(time.Date(2026, 12, 4, 10, 0, 0, 0, time.UTC))
	pool := &crdv1alpha1.StoragePool{
		ObjectMeta: metav1.ObjectMeta{Name: "lvm.n1"},
		Spec: crdv1alpha1.StoragePoolSpec{
			NodeName: "n1", PoolName: "lvm", ProviderKind: "LVM",
			Lost: &crdv1alpha1.StorageLost{At: at, Requester: "admin", Pool: "n1/lvm"},
		},
	}

	cli := bug55NewFakeClient(t, pool)
	st := k8s.New(cli)

	err := st.StoragePools().PatchStoragePoolSpec(t.Context(), "n1", "lvm", func(sp *apiv1.StoragePool) error {
		sp.Props = map[string]string{"k": "v"}

		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	got, err := st.StoragePools().Get(t.Context(), "n1", "lvm")
	if err != nil {
		t.Fatal(err)
	}

	if err := st.StoragePools().Update(t.Context(), &got); err != nil {
		t.Fatal(err)
	}

	var crd crdv1alpha1.StoragePool
	if err := cli.Get(t.Context(), client.ObjectKey{Name: "lvm.n1"}, &crd); err != nil {
		t.Fatal(err)
	}

	if crd.Spec.Lost == nil || !crd.Spec.Lost.At.Equal(&at) || crd.Spec.Lost.Pool != "n1/lvm" {
		t.Fatalf("lost after the writes: %+v", crd.Spec.Lost)
	}

	if got.State != "Faulty" || len(got.Reports) != 1 || !strings.Contains(got.Reports[0].Message, "declared lost") {
		t.Fatalf("wire %q %+v", got.State, got.Reports)
	}
}

// 4.4: a probe request is a token on the pool's annotation, and the
// satellite's answer reaches the wire form with it.
func TestAProbeRequestIsATokenAndItsAnswerIsRead(t *testing.T) {
	t.Parallel()

	pool := &crdv1alpha1.StoragePool{
		ObjectMeta: metav1.ObjectMeta{Name: "lvm.n1"},
		Spec:       crdv1alpha1.StoragePoolSpec{NodeName: "n1", PoolName: "lvm", ProviderKind: "LVM"},
	}

	cli := bug55NewFakeClient(t, pool)
	st := k8s.New(cli)

	probes, ok := st.StoragePools().(store.PoolProbes)
	if !ok {
		t.Fatal("the store cannot request probes")
	}

	if err := probes.RequestPoolProbe(t.Context(), "n1", "lvm", "tok-1"); err != nil {
		t.Fatal(err)
	}

	var crd crdv1alpha1.StoragePool
	if err := cli.Get(t.Context(), client.ObjectKey{Name: "lvm.n1"}, &crd); err != nil {
		t.Fatal(err)
	}

	if crd.Annotations[crdv1alpha1.AnnotationProbeRequested] != "tok-1" {
		t.Fatalf("annotations %v", crd.Annotations)
	}

	crd.Status.Probe = &crdv1alpha1.PoolProbe{Token: "tok-1", ObservedAt: metav1.Now(), Active: []string{"dm lvm-x"}}
	if err := cli.Status().Update(t.Context(), &crd); err != nil {
		t.Fatal(err)
	}

	got, err := st.StoragePools().Get(t.Context(), "n1", "lvm")
	if err != nil {
		t.Fatal(err)
	}

	if got.ProbeRequested != "tok-1" || got.Probe == nil || got.Probe.Token != "tok-1" || len(got.Probe.Active) != 1 {
		t.Fatalf("wire %+v %+v", got.ProbeRequested, got.Probe)
	}
}

// docs/storage-pool-lost.md 3: a request reads to the second, as its
// answer will, and carries when the API server took it: the newest
// managedFields entry of the main resource that owns spec.lostRequest,
// not the writer's at.
func TestALostRequestReadsWithTheAPIServersStamp(t *testing.T) {
	t.Parallel()

	at := time.Date(2026, 12, 13, 10, 0, 0, 500_000_000, time.UTC)
	written := metav1.NewTime(time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC))
	other := metav1.NewTime(written.Add(time.Hour))

	crd := &crdv1alpha1.StoragePool{
		ObjectMeta: metav1.ObjectMeta{
			Name: "lvm.n1",
			ManagedFields: []metav1.ManagedFieldsEntry{
				{Manager: "kubectl-patch", Time: &written, FieldsV1: &metav1.FieldsV1{
					Raw: []byte(`{"f:spec":{"f:lostRequest":{".":{},"f:at":{},"f:requester":{}}}}`),
				}},
				{Manager: "satellite", Time: &other, FieldsV1: &metav1.FieldsV1{Raw: []byte(`{"f:spec":{"f:props":{}}}`)}},
				{Manager: "controller", Time: &other, Subresource: "status", FieldsV1: &metav1.FieldsV1{
					Raw: []byte(`{"f:status":{"f:lostRequest":{}}}`),
				}},
			},
		},
		Spec: crdv1alpha1.StoragePoolSpec{
			NodeName: "n1", PoolName: "lvm", ProviderKind: "LVM",
			LostRequest: &crdv1alpha1.StorageLostRequest{Requester: "alice", At: metav1.NewTime(at)},
		},
	}

	req := k8s.StoragePoolToWire(crd).LostRequest
	if req == nil || !req.At.Equal(at.Truncate(time.Second)) || !req.WrittenAt.Equal(written.Time) {
		t.Fatalf("request %+v", req)
	}
}
