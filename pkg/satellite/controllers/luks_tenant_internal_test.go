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
	"bytes"
	"testing"

	"github.com/cockroachdb/errors"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/keyring"
	"github.com/cozystack/blockstor/pkg/luks"
)

func tenantRef() *blockstoriov1alpha1.TenantKeyRef {
	return &blockstoriov1alpha1.TenantKeyRef{Namespace: "tenant-a", Name: "volume-key"}
}

// tenantDefinition is the rig replica's definition under the tenant key.
func tenantDefinition() *blockstoriov1alpha1.ResourceDefinition {
	return &blockstoriov1alpha1.ResourceDefinition{
		ObjectMeta: metav1.ObjectMeta{Name: "pvc-k"},
		Spec: blockstoriov1alpha1.ResourceDefinitionSpec{
			Encryption: &blockstoriov1alpha1.EncryptionConfig{KeySecretRef: tenantRef()},
		},
	}
}

func tenantSecret(data map[string]string) *corev1.Secret {
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: tenantRef().Namespace, Name: tenantRef().Name},
		Data:       map[string][]byte{},
	}

	for k, v := range data {
		secret.Data[k] = []byte(v)
	}

	return secret
}

func tenantKey(t *testing.T, pass string) *keyring.MasterKey {
	t.Helper()

	key, err := keyring.DeriveTenantKey([]byte(pass), keyring.TenantSalt(tenantRef().Namespace, tenantRef().Name))
	if err != nil {
		t.Fatalf("derive: %v", err)
	}

	return key
}

// A volume under a tenant key gets its password wrapped under that key and
// no other: the cluster master key cannot unwrap it, so deleting the tenant
// key leaves nothing that opens the volume.
func TestGenerateWrapsUnderTheTenantKeyAlone(t *testing.T) {
	t.Parallel()

	rig := newKeysRig(t, true, keysReplica(), tenantDefinition(), tenantSecret(map[string]string{"passphrase": "tenant pass"}))

	password, err := rig.keys.Generate(t.Context(), keysVol0())
	if err != nil {
		t.Fatalf("Generate: %v", err)
	}

	stored := luksKeyOf(rig.replica(t), 0)
	if stored == nil || stored.KeyID != tenantKey(t, "tenant pass").KeyID() {
		t.Fatalf("stored %+v, want it under the tenant key", stored)
	}

	if _, err := rig.master.UnwrapVolumePassword(keyring.WrappedKey{KeyID: stored.KeyID, Wrapped: stored.Wrapped}); err == nil {
		t.Fatal("the cluster master key unwraps a tenant volume's password")
	}

	plain, err := tenantKey(t, "tenant pass").UnwrapVolumePassword(keyring.WrappedKey{KeyID: stored.KeyID, Wrapped: stored.Wrapped})
	if err != nil || !bytes.Equal(plain, password) {
		t.Fatalf("the tenant key unwraps %q, %v", plain, err)
	}

	again, err := rig.keys.Stored(t.Context(), keysVol0())
	if err != nil || !bytes.Equal(again, password) {
		t.Fatalf("Stored %q, %v", again, err)
	}
}

// The cluster master key being locked does not touch a tenant volume.
func TestTenantVolumeOpensWhileTheMasterKeyIsLocked(t *testing.T) {
	t.Parallel()

	rig := newKeysRig(t, false, keysReplica(), tenantDefinition(), tenantSecret(map[string]string{"passphrase": "tenant pass"}))

	if _, err := rig.keys.Generate(t.Context(), keysVol0()); err != nil {
		t.Fatalf("Generate on a locked cluster: %v", err)
	}
}

// Without the tenant key Secret nothing is generated, stored or unwrapped,
// and the master key is not used in its place.
func TestTenantKeyMissing(t *testing.T) {
	t.Parallel()

	rig := newKeysRig(t, true, keysReplica(), tenantDefinition())

	_, err := rig.keys.Generate(t.Context(), keysVol0())
	if !errors.Is(err, luks.ErrTenantKeyMissing) {
		t.Fatalf("Generate: %v, want ErrTenantKeyMissing", err)
	}

	if luksKeyOf(rig.replica(t), 0) != nil {
		t.Fatal("a password was stored without the tenant key")
	}

	stored := rig.wrap(t, tenantKey(t, "tenant pass"), "dek")

	replica := rig.replica(t)
	replica.Spec.Volumes = []blockstoriov1alpha1.ResourceVolumeSpec{{VolumeNumber: 0, LUKSKey: stored}}

	if err := rig.cli.Update(t.Context(), replica); err != nil {
		t.Fatalf("update: %v", err)
	}

	if _, err := rig.keys.Stored(t.Context(), keysVol0()); !errors.Is(err, luks.ErrTenantKeyMissing) {
		t.Fatalf("Stored: %v, want ErrTenantKeyMissing", err)
	}

	empty := newKeysRig(t, true, keysReplica(stored), tenantDefinition(), tenantSecret(map[string]string{"other": "x"}))
	if _, err := empty.keys.Stored(t.Context(), keysVol0()); !errors.Is(err, luks.ErrTenantKeyMissing) {
		t.Fatalf("Stored with no passphrase in the Secret: %v, want ErrTenantKeyMissing", err)
	}
}

// A password wrapped under an earlier passphrase opens while the Secret
// keeps that passphrase as `passphrase.*`, and not once it is dropped.
func TestTenantKeyVersions(t *testing.T) {
	t.Parallel()

	rig := newKeysRig(t, true)
	stored := rig.wrap(t, tenantKey(t, "old pass"), "dek")

	rotating := newKeysRig(t, true, keysReplica(stored), tenantDefinition(),
		tenantSecret(map[string]string{"passphrase": "new pass", "passphrase.previous": "old pass"}))

	plain, err := rotating.keys.Stored(t.Context(), keysVol0())
	if err != nil || string(plain) != "dek" {
		t.Fatalf("Stored during the change: %q, %v", plain, err)
	}

	done := newKeysRig(t, true, keysReplica(stored), tenantDefinition(), tenantSecret(map[string]string{"passphrase": "new pass"}))
	if _, err := done.keys.Stored(t.Context(), keysVol0()); !errors.Is(err, luks.ErrTenantKeyMismatch) {
		t.Fatalf("Stored once the old passphrase is gone: %v, want ErrTenantKeyMismatch", err)
	}
}

// A restore takes only a snapshot under the same key as its definition:
// one under another tenant key, or under the master key, offers nothing.
func TestSnapshotCandidatesStayUnderOneKey(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		snapKey *blockstoriov1alpha1.TenantKeyRef
		want    bool
	}{
		"same tenant key": {tenantRef(), true},
		"another tenant":  {&blockstoriov1alpha1.TenantKeyRef{Namespace: "tenant-b", Name: "volume-key"}, false},
		"master key":      {nil, false},
	} {
		rig := newKeysRig(t, true, keysReplica(), tenantDefinition(), tenantSecret(map[string]string{"passphrase": "tenant pass"}))

		snap := &blockstoriov1alpha1.Snapshot{
			ObjectMeta: metav1.ObjectMeta{Name: "pvc-src.snap1"},
			Spec: blockstoriov1alpha1.SnapshotSpec{
				ResourceDefinitionName: "pvc-src", SnapshotName: "snap1", EncryptionKeyRef: tc.snapKey,
				LUKSKeys: []blockstoriov1alpha1.SnapshotLUKSKey{
					{NodeName: "n1", VolumeNumber: 0, LUKSKey: *rig.wrap(t, tenantKey(t, "tenant pass"), "src-dek")},
				},
			},
		}

		if err := rig.cli.Create(t.Context(), snap); err != nil {
			t.Fatalf("%s: create: %v", name, err)
		}

		vol := keysVol0()
		vol.SourceSnapshot = "pvc-src:snap1"

		candidates, err := rig.keys.SnapshotCandidates(t.Context(), vol)

		switch {
		case tc.want && (err != nil || len(candidates) != 1 || string(candidates[0].Password) != "src-dek"):
			t.Errorf("%s: candidates %+v, %v", name, candidates, err)
		case !tc.want && !errors.Is(err, luks.ErrLUKSKeyMissing):
			t.Errorf("%s: %v, want ErrLUKSKeyMissing", name, err)
		}
	}
}
