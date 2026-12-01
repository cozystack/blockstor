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

package keyring

import (
	"crypto/sha256"

	"github.com/cockroachdb/errors"
	"golang.org/x/crypto/argon2"
)

// tenantSaltDomain separates the salt of a tenant key from any other
// SHA-256 over the same name.
const tenantSaltDomain = "blockstor.org/tenant-key/v1\x00"

// ErrEmptyPassphrase is a tenant key Secret whose passphrase is empty.
var ErrEmptyPassphrase = errors.New("the tenant passphrase is empty")

// TenantSalt is the Argon2id salt of the tenant key named by the Secret
// namespace/name. It is derived rather than stored, so a tenant key has no
// state outside its Secret: the same passphrase in the same Secret gives the
// same key on every component and after every restart, and the same
// passphrase in two Secrets gives two keys.
func TenantSalt(namespace, name string) []byte {
	sum := sha256.Sum256([]byte(tenantSaltDomain + namespace + "/" + name))

	return sum[:saltSize]
}

// DeriveTenantKey turns a tenant's passphrase into the key its volume
// passwords are wrapped under, with the Argon2id parameters of the
// keyring's own slots. The result is a MasterKey in all but name: its key
// ID is public, and WrapVolumePassword and UnwrapVolumePassword work with
// it unchanged. The passphrase bytes are taken verbatim.
func DeriveTenantKey(passphrase, salt []byte) (*MasterKey, error) {
	if len(passphrase) == 0 {
		return nil, ErrEmptyPassphrase
	}

	raw := argon2.IDKey(passphrase, salt, argonTime, argonMemoryKiB, argonParallelism, MasterKeySize)
	defer clear(raw)

	return masterKeyFrom(raw)
}
