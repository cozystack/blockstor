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
	"bytes"
	"context"
	"slices"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/internal/controller"
	"github.com/cozystack/blockstor/pkg/keyring"
	"github.com/cozystack/blockstor/pkg/store/k8s"
)

var tkRef = &blockstoriov1alpha1.TenantKeyRef{Namespace: "tenant-a", Name: "volume-key"}

func tkKey(t *testing.T, pass string) *keyring.MasterKey {
	t.Helper()

	key, err := keyring.DeriveTenantKey([]byte(pass), keyring.TenantSalt(tkRef.Namespace, tkRef.Name))
	if err != nil {
		t.Fatalf("derive: %v", err)
	}

	return key
}

func tkWrap(t *testing.T, key *keyring.MasterKey, password string) *blockstoriov1alpha1.LUKSKey {
	t.Helper()

	wrapped, err := key.WrapVolumePassword([]byte(password))
	if err != nil {
		t.Fatalf("wrap: %v", err)
	}

	return &blockstoriov1alpha1.LUKSKey{KeyID: wrapped.KeyID, Wrapped: wrapped.Wrapped, Origin: blockstoriov1alpha1.LUKSKeyOriginGenerated}
}

func tkUnwrap(t *testing.T, key *keyring.MasterKey, stored *blockstoriov1alpha1.LUKSKey) string {
	t.Helper()

	plain, err := key.UnwrapVolumePassword(keyring.WrappedKey{KeyID: stored.KeyID, Wrapped: stored.Wrapped})
	if err != nil {
		t.Fatalf("unwrap under %s: %v", key.KeyID(), err)
	}

	return string(plain)
}

type tkRig struct {
	cli client.Client
	rec *controller.TenantKeyReconciler
}

func newTKRig(t *testing.T, secretData map[string]string, objs ...client.Object) *tkRig {
	t.Helper()

	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatalf("scheme: %v", err)
	}

	if err := blockstoriov1alpha1.AddToScheme(scheme); err != nil {
		t.Fatalf("scheme: %v", err)
	}

	rd := &blockstoriov1alpha1.ResourceDefinition{
		ObjectMeta: metav1.ObjectMeta{Name: "pvc-t"},
		Spec:       blockstoriov1alpha1.ResourceDefinitionSpec{Encryption: &blockstoriov1alpha1.EncryptionConfig{KeySecretRef: tkRef.DeepCopy()}},
	}
	objs = append(objs, rd)

	if secretData != nil {
		secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: tkRef.Namespace, Name: tkRef.Name}, Data: map[string][]byte{}}
		for k, v := range secretData {
			secret.Data[k] = []byte(v)
		}

		objs = append(objs, secret)
	}

	cli := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).
		WithStatusSubresource(&blockstoriov1alpha1.ResourceDefinition{}).
		WithIndex(&blockstoriov1alpha1.Resource{}, k8s.FieldResourceDefinitionName, func(obj client.Object) []string {
			return []string{obj.(*blockstoriov1alpha1.Resource).Spec.ResourceDefinitionName}
		}).Build()

	return &tkRig{cli: cli, rec: &controller.TenantKeyReconciler{Client: cli, Reader: cli}}
}

func (r *tkRig) reconcile(t *testing.T) ctrl.Result {
	t.Helper()

	res, err := r.rec.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKey{Name: "pvc-t"}})
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}

	return res
}

func tkReplica(key *blockstoriov1alpha1.LUKSKey) *blockstoriov1alpha1.Resource {
	return &blockstoriov1alpha1.Resource{
		ObjectMeta: metav1.ObjectMeta{Name: "pvc-t.n1", Labels: map[string]string{k8s.LabelResourceDefinition: "pvc-t"}},
		Spec: blockstoriov1alpha1.ResourceSpec{
			ResourceDefinitionName: "pvc-t", NodeName: "n1",
			Volumes: []blockstoriov1alpha1.ResourceVolumeSpec{{VolumeNumber: 0, LUKSKey: key}},
		},
	}
}

func tkSnapshot(key *blockstoriov1alpha1.LUKSKey) *blockstoriov1alpha1.Snapshot {
	return &blockstoriov1alpha1.Snapshot{
		ObjectMeta: metav1.ObjectMeta{Name: "pvc-t.s1", Labels: map[string]string{k8s.LabelResourceDefinition: "pvc-t"}},
		Spec: blockstoriov1alpha1.SnapshotSpec{
			ResourceDefinitionName: "pvc-t", SnapshotName: "s1", EncryptionKeyRef: tkRef.DeepCopy(),
			LUKSKeys: []blockstoriov1alpha1.SnapshotLUKSKey{{NodeName: "n1", VolumeNumber: 0, LUKSKey: *key}},
		},
	}
}

func (r *tkRig) state(t *testing.T) (*blockstoriov1alpha1.LUKSKey, *blockstoriov1alpha1.LUKSKey, []string) {
	t.Helper()

	var (
		res  blockstoriov1alpha1.Resource
		snap blockstoriov1alpha1.Snapshot
		rd   blockstoriov1alpha1.ResourceDefinition
	)

	for name, obj := range map[string]client.Object{"pvc-t.n1": &res, "pvc-t.s1": &snap, "pvc-t": &rd} {
		if err := r.cli.Get(t.Context(), client.ObjectKey{Name: name}, obj); err != nil {
			t.Fatalf("get %s: %v", name, err)
		}
	}

	var ids []string
	if rd.Status.Encryption != nil {
		ids = rd.Status.Encryption.KeyIDs
	}

	return res.Spec.Volumes[0].LUKSKey, &snap.Spec.LUKSKeys[0].LUKSKey, ids
}

func sameWrapped(a, b *blockstoriov1alpha1.LUKSKey) bool {
	return a.KeyID == b.KeyID && bytes.Equal(a.Wrapped, b.Wrapped)
}

// After a passphrase change the replica's and the snapshot's passwords move
// from the old key version to the new one, still the same passwords, and
// the status lists only the new version once they have.
func TestTenantKeyRotationRewrapsEveryPassword(t *testing.T) {
	t.Parallel()

	oldKey, newKey := tkKey(t, "old pass"), tkKey(t, "new pass")

	rig := newTKRig(t, map[string]string{"passphrase": "new pass", "passphrase.previous": "old pass"},
		tkReplica(tkWrap(t, oldKey, "replica-dek")), tkSnapshot(tkWrap(t, oldKey, "snapshot-dek")))

	if res := rig.reconcile(t); res.RequeueAfter == 0 {
		t.Error("a definition under a tenant key is not looked at again")
	}

	replica, snap, ids := rig.state(t)

	if replica.KeyID != newKey.KeyID() || tkUnwrap(t, newKey, replica) != "replica-dek" {
		t.Errorf("replica under %s", replica.KeyID)
	}

	if snap.KeyID != newKey.KeyID() || tkUnwrap(t, newKey, snap) != "snapshot-dek" {
		t.Errorf("snapshot under %s", snap.KeyID)
	}

	if !slices.Equal(ids, []string{newKey.KeyID()}) {
		t.Errorf("status keyIDs %v, want only the new version", ids)
	}
}

// Without the Secret nothing is touched and nothing is wrapped under any
// other key.
func TestTenantKeyRotationWithoutTheSecret(t *testing.T) {
	t.Parallel()

	oldKey := tkKey(t, "old pass")
	stored := tkWrap(t, oldKey, "replica-dek")

	rig := newTKRig(t, nil, tkReplica(stored), tkSnapshot(tkWrap(t, oldKey, "snapshot-dek")))
	rig.reconcile(t)

	replica, _, _ := rig.state(t)
	if !sameWrapped(replica, stored) {
		t.Fatalf("the password changed without the tenant key: %+v", replica)
	}
}

// A password under a version the Secret no longer holds stays as it is and
// keeps its version listed, so the operator sees it still in use.
func TestTenantKeyRotationKeepsAnUnknownVersion(t *testing.T) {
	t.Parallel()

	lost := tkWrap(t, tkKey(t, "lost pass"), "replica-dek")
	newKey := tkKey(t, "new pass")

	rig := newTKRig(t, map[string]string{"passphrase": "new pass"},
		tkReplica(lost), tkSnapshot(tkWrap(t, newKey, "snapshot-dek")))
	rig.reconcile(t)

	replica, _, ids := rig.state(t)
	if !sameWrapped(replica, lost) {
		t.Fatal("a password under an unknown version was rewritten")
	}

	want := []string{lost.KeyID, newKey.KeyID()}
	slices.Sort(want)

	if !slices.Equal(ids, want) {
		t.Errorf("status keyIDs %v, want %v", ids, want)
	}
}

// A definition deleted while it is reconciled, its replicas and snapshot
// with it, is not an error: deleting a volume under a tenant key logged one
// for every such definition.
func TestTenantKeyRotationOfADefinitionDeletedMeanwhile(t *testing.T) {
	t.Parallel()

	oldKey := tkKey(t, "old pass")

	rig := newTKRig(t, map[string]string{"passphrase": "new pass", "passphrase.previous": "old pass"},
		tkReplica(tkWrap(t, oldKey, "replica-dek")), tkSnapshot(tkWrap(t, oldKey, "snapshot-dek")))

	gone := func(obj client.Object) error {
		return apierrors.NewNotFound(blockstoriov1alpha1.GroupVersion.WithResource("objects").GroupResource(), obj.GetName())
	}

	rig.rec.Client = interceptor.NewClient(rig.cli.(client.WithWatch), interceptor.Funcs{
		Update: func(_ context.Context, _ client.WithWatch, obj client.Object, _ ...client.UpdateOption) error {
			return gone(obj)
		},
		SubResourcePatch: func(_ context.Context, _ client.Client, _ string, obj client.Object, _ client.Patch, _ ...client.SubResourcePatchOption) error {
			return gone(obj)
		},
	})

	rig.reconcile(t)
}
