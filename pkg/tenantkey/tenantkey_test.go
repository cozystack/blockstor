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

package tenantkey_test

import (
	"errors"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/keyring"
	"github.com/cozystack/blockstor/pkg/tenantkey"
)

func TestParseRef(t *testing.T) {
	t.Parallel()

	ref, err := tenantkey.ParseRef(" tenant-a/volume-key ")
	if err != nil || ref.Namespace != "tenant-a" || ref.Name != "volume-key" {
		t.Fatalf("ParseRef: %+v, %v", ref, err)
	}

	for _, bad := range []string{"", "volume-key", "/volume-key", "tenant-a/", "a/b/c", "Tenant/key", "tenant/Key_1"} {
		if _, err := tenantkey.ParseRef(bad); !errors.Is(err, tenantkey.ErrBadRef) {
			t.Errorf("ParseRef(%q): %v, want ErrBadRef", bad, err)
		}
	}
}

func newClient(t *testing.T, objs ...client.Object) client.Client {
	t.Helper()

	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatalf("scheme: %v", err)
	}

	return fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).Build()
}

func keySecret(data map[string]string) *corev1.Secret {
	secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: "tenant-a", Name: "volume-key"}, Data: map[string][]byte{}}
	for k, v := range data {
		secret.Data[k] = []byte(v)
	}

	return secret
}

func keyRef() *blockstoriov1alpha1.TenantKeyRef {
	return &blockstoriov1alpha1.TenantKeyRef{Namespace: "tenant-a", Name: "volume-key"}
}

func keyID(t *testing.T, pass string) string {
	t.Helper()

	key, err := keyring.DeriveTenantKey([]byte(pass), keyring.TenantSalt("tenant-a", "volume-key"))
	if err != nil {
		t.Fatalf("derive: %v", err)
	}

	return key.KeyID()
}

// The ring holds a version per passphrase, the current one active and the
// earlier ones (`passphrase.*`) for unwrapping only; other data keys are
// not keys.
func TestLoadReadsEveryVersion(t *testing.T) {
	t.Parallel()

	loader := &tenantkey.Loader{Reader: newClient(t, keySecret(map[string]string{
		"passphrase": "new", "passphrase.previous": "old", "unrelated": "x",
	}))}

	ring, err := loader.Load(t.Context(), keyRef())
	if err != nil {
		t.Fatalf("Load: %v", err)
	}

	if ring.Active().KeyID() != keyID(t, "new") {
		t.Errorf("active %s, want the current passphrase's", ring.Active().KeyID())
	}

	if _, ok := ring.ByID(keyID(t, "old")); !ok {
		t.Error("the earlier passphrase is not a version")
	}

	if _, ok := ring.ByID(keyID(t, "x")); ok || len(ring.IDs()) != 2 {
		t.Errorf("versions %v, want the two passphrases only", ring.IDs())
	}
}

// A Secret that is gone, or holds no current passphrase, yields no key.
func TestLoadRefusals(t *testing.T) {
	t.Parallel()

	_, err := (&tenantkey.Loader{Reader: newClient(t)}).Load(t.Context(), keyRef())
	if !errors.Is(err, tenantkey.ErrSecretMissing) {
		t.Errorf("no Secret: %v, want ErrSecretMissing", err)
	}

	_, err = (&tenantkey.Loader{Reader: newClient(t, keySecret(map[string]string{"passphrase.old": "old"}))}).Load(t.Context(), keyRef())
	if !errors.Is(err, tenantkey.ErrNoPassphrase) {
		t.Errorf("no current passphrase: %v, want ErrNoPassphrase", err)
	}
}

// A deleted Secret is not served from the cache: the derived keys go with it.
func TestLoadForgetsADeletedSecret(t *testing.T) {
	t.Parallel()

	secret := keySecret(map[string]string{"passphrase": "pass"})
	cli := newClient(t, secret)
	loader := &tenantkey.Loader{Reader: cli}

	if _, err := loader.Load(t.Context(), keyRef()); err != nil {
		t.Fatalf("Load: %v", err)
	}

	if err := cli.Delete(t.Context(), secret); err != nil {
		t.Fatalf("delete: %v", err)
	}

	if _, err := loader.Load(t.Context(), keyRef()); !errors.Is(err, tenantkey.ErrSecretMissing) {
		t.Fatalf("after the delete: %v, want ErrSecretMissing", err)
	}
}
