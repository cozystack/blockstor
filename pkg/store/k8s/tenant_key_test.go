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

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/store/k8s"
)

func storeTenantKey() *apiv1.TenantKeyRef {
	return &apiv1.TenantKeyRef{Namespace: "tenant-a", Name: "volume-key"}
}

// A definition created under a tenant key keeps it through every rewrite
// from the wire, and the API server refuses to change, drop or add one
// afterwards.
func TestTenantKeyIsFixedAtCreate(t *testing.T) {
	requireEnvtest(t)

	ctx := t.Context()
	st := k8s.New(fixture.client)

	err := st.ResourceDefinitions().Create(ctx, &apiv1.ResourceDefinition{Name: "pvc-tk", EncryptionKey: storeTenantKey()})
	if err != nil {
		t.Fatalf("create: %v", err)
	}

	err = st.ResourceDefinitions().Create(ctx, &apiv1.ResourceDefinition{Name: "pvc-plain"})
	if err != nil {
		t.Fatalf("create plain: %v", err)
	}

	rd, err := st.ResourceDefinitions().Get(ctx, "pvc-tk")
	if err != nil || !rd.EncryptionKey.Equal(storeTenantKey()) {
		t.Fatalf("read back %v, %v", rd.EncryptionKey, err)
	}

	rd.EncryptionKey = nil
	rd.Props = map[string]string{"Aux/foo": "bar"}

	err = st.ResourceDefinitions().Update(ctx, &rd)
	if err != nil {
		t.Fatalf("update: %v", err)
	}

	if rd, _ = st.ResourceDefinitions().Get(ctx, "pvc-tk"); !rd.EncryptionKey.Equal(storeTenantKey()) {
		t.Fatalf("the key after a wire update: %v", rd.EncryptionKey)
	}

	update := func(name string, mutate func(*crdv1alpha1.ResourceDefinition)) error {
		var cur crdv1alpha1.ResourceDefinition

		err := fixture.client.Get(ctx, client.ObjectKey{Name: name}, &cur)
		if err != nil {
			t.Fatalf("get: %v", err)
		}

		mutate(&cur)

		return fixture.client.Update(ctx, &cur)
	}

	for name, tc := range map[string]struct {
		rd     string
		mutate func(*crdv1alpha1.ResourceDefinition)
	}{
		"changed":       {"pvc-tk", func(rd *crdv1alpha1.ResourceDefinition) { rd.Spec.Encryption.KeySecretRef.Name = "other" }},
		"removed":       {"pvc-tk", func(rd *crdv1alpha1.ResourceDefinition) { rd.Spec.Encryption.KeySecretRef = nil }},
		"block removed": {"pvc-tk", func(rd *crdv1alpha1.ResourceDefinition) { rd.Spec.Encryption = nil }},
		"added later": {"pvc-plain", func(rd *crdv1alpha1.ResourceDefinition) {
			rd.Spec.Encryption = &crdv1alpha1.EncryptionConfig{KeySecretRef: &crdv1alpha1.TenantKeyRef{Namespace: "a", Name: "b"}}
		}},
	} {
		if err := update(tc.rd, tc.mutate); !apierrors.IsInvalid(err) {
			t.Errorf("%s: err %v, want Invalid", name, err)
		}
	}
}

// A snapshot records its definition's tenant key, keeps it through a wire
// update, and the API server refuses to change it; its passwords may only
// be re-wrapped under another key version.
func TestSnapshotRecordsTheTenantKey(t *testing.T) {
	requireEnvtest(t)

	ctx := t.Context()
	st := k8s.New(fixture.client)

	err := st.ResourceDefinitions().Create(ctx, &apiv1.ResourceDefinition{Name: "pvc-tks", EncryptionKey: storeTenantKey()})
	if err != nil {
		t.Fatalf("create: %v", err)
	}

	err = fixture.client.Create(ctx, replicaWithKeys("pvc-tks", "node-a", map[int32]*crdv1alpha1.LUKSKey{0: testLUKSKey(1)}))
	if err != nil {
		t.Fatalf("create the replica: %v", err)
	}

	err = st.Snapshots().Create(ctx, &apiv1.Snapshot{ResourceName: "pvc-tks", Name: "s1"})
	if err != nil {
		t.Fatalf("snapshot: %v", err)
	}

	snap, err := st.Snapshots().Get(ctx, "pvc-tks", "s1")
	if err != nil || !snap.EncryptionKey.Equal(storeTenantKey()) {
		t.Fatalf("snapshot key %v, %v", snap.EncryptionKey, err)
	}

	snap.Props = map[string]string{"Aux/foo": "bar"}
	if err := st.Snapshots().Update(ctx, &snap); err != nil {
		t.Fatalf("update: %v", err)
	}

	var raw crdv1alpha1.Snapshot
	if err := fixture.client.Get(ctx, client.ObjectKey{Name: "pvc-tks.s1"}, &raw); err != nil {
		t.Fatalf("get: %v", err)
	}

	if raw.Spec.EncryptionKeyRef == nil || raw.Spec.EncryptionKeyRef.Name != storeTenantKey().Name {
		t.Fatalf("key after a wire update: %+v", raw.Spec.EncryptionKeyRef)
	}

	changed := raw.DeepCopy()
	changed.Spec.EncryptionKeyRef = nil

	if err := fixture.client.Update(ctx, changed); !apierrors.IsInvalid(err) {
		t.Errorf("dropping the key: err %v, want Invalid", err)
	}

	rewrapped := raw.DeepCopy()
	rewrapped.Spec.LUKSKeys[0].KeyID = "0000000000000000"
	rewrapped.Spec.LUKSKeys[0].Wrapped = testLUKSKey(2).Wrapped

	if err := fixture.client.Update(ctx, rewrapped); err != nil {
		t.Fatalf("re-wrapping a recorded password: %v", err)
	}

	tampered := rewrapped.DeepCopy()
	if err := fixture.client.Get(ctx, client.ObjectKey{Name: "pvc-tks.s1"}, tampered); err != nil {
		t.Fatalf("get: %v", err)
	}

	tampered.Spec.LUKSKeys[0].Wrapped = testLUKSKey(3).Wrapped

	if err := fixture.client.Update(ctx, tampered); !apierrors.IsInvalid(err) {
		t.Errorf("changing a recorded password under the same key: err %v, want Invalid", err)
	}

	tampered.Spec.LUKSKeys = nil
	if err := fixture.client.Update(ctx, tampered); !apierrors.IsInvalid(err) {
		t.Errorf("dropping the recorded passwords: err %v, want Invalid", err)
	}
}
