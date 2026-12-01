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

package keyring_test

import (
	"errors"
	"testing"

	"github.com/cozystack/blockstor/pkg/keyring"
)

// A tenant key is a function of the passphrase and the Secret it lives in:
// stable across derivations, different for another passphrase or another
// Secret, and able to unwrap only what it wrapped.
func TestDeriveTenantKey(t *testing.T) {
	t.Parallel()

	derive := func(pass, ns, name string) *keyring.MasterKey {
		t.Helper()

		key, err := keyring.DeriveTenantKey([]byte(pass), keyring.TenantSalt(ns, name))
		if err != nil {
			t.Fatalf("derive: %v", err)
		}

		return key
	}

	key := derive("tenant pass", "tenant-a", "volume-key")

	if again := derive("tenant pass", "tenant-a", "volume-key"); again.KeyID() != key.KeyID() {
		t.Fatalf("the same passphrase and Secret gave key IDs %s and %s", key.KeyID(), again.KeyID())
	}

	for name, other := range map[string]*keyring.MasterKey{
		"another passphrase": derive("other pass", "tenant-a", "volume-key"),
		"another namespace":  derive("tenant pass", "tenant-b", "volume-key"),
		"another Secret":     derive("tenant pass", "tenant-a", "other-key"),
	} {
		if other.KeyID() == key.KeyID() {
			t.Errorf("%s gave the same key", name)
		}
	}

	wrapped, err := key.WrapVolumePassword([]byte("dek"))
	if err != nil {
		t.Fatalf("wrap: %v", err)
	}

	plain, err := derive("tenant pass", "tenant-a", "volume-key").UnwrapVolumePassword(wrapped)
	if err != nil || string(plain) != "dek" {
		t.Fatalf("unwrap: %q, %v", plain, err)
	}

	if _, err := derive("other pass", "tenant-a", "volume-key").UnwrapVolumePassword(wrapped); err == nil {
		t.Fatal("another passphrase unwrapped the password")
	}

	if _, err := keyring.DeriveTenantKey(nil, keyring.TenantSalt("a", "b")); !errors.Is(err, keyring.ErrEmptyPassphrase) {
		t.Fatalf("empty passphrase: %v", err)
	}
}
