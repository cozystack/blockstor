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

// Package tenantkey reads tenant keys: the per-tenant keys a resource
// definition's LUKS volume passwords are wrapped under in place of the
// cluster master key (docs/encryption-keys.md section 13).
//
// A tenant key lives in a Secret in the tenant's namespace. Its data key
// `passphrase` is the current passphrase; every other data key starting
// with `passphrase.` is an earlier one, kept while the passwords wrapped
// under it are re-wrapped. Each passphrase derives one key version
// (keyring.DeriveTenantKey), named by its public key ID. blockstor only
// reads the Secret: deleting it leaves no copy of the key anywhere, and
// every password wrapped under it with nothing to unwrap it.
package tenantkey

import (
	"context"
	"slices"
	"sort"
	"strings"
	"sync"

	"github.com/cockroachdb/errors"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/util/validation"
	"sigs.k8s.io/controller-runtime/pkg/client"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/keyring"
)

// PropKey is the property that names a definition's tenant key, as
// `<namespace>/<name>`, on the definition or on its resource group. It is
// read once, when the definition is created, into
// spec.encryption.keySecretRef. linstor-csi sets it on the group it makes
// for a StorageClass from the parameter
// `property.linstor.csi.linbit.com/Aux/blockstor.org/tenant-key-ref`.
//
// The value is a reference, not key material, and the name must stay clear
// of the REST redaction deny list (pkg/rest/security_props_redaction.go):
// linstor-csi reads the group back on every CreateVolume and refuses to go
// on when a property it set reads back as anything else.
const PropKey = "Aux/blockstor.org/tenant-key-ref"

// RetiredPropKey is the name PropKey had before any release. The REST
// layer redacted it, which broke every volume after the first on a
// StorageClass. A definition whose own or group property still uses it is
// refused when it is created, rather than silently landing under the
// cluster master key.
const RetiredPropKey = "Aux/blockstor.org/encryption-key-secret"

// ActiveDataKey is the Secret data key of the current passphrase, and
// RetiredDataKeyPrefix the prefix of the earlier ones.
const (
	ActiveDataKey        = "passphrase"
	RetiredDataKeyPrefix = "passphrase."
)

var (
	// ErrSecretMissing is a tenant key Secret that is not there, or that
	// this component may not read.
	ErrSecretMissing = errors.New("tenant key Secret is missing")

	// ErrNoPassphrase is a tenant key Secret without a usable `passphrase`.
	ErrNoPassphrase = errors.New("tenant key Secret has no passphrase")

	// ErrBadRef is a property value that is not `<namespace>/<name>`.
	ErrBadRef = errors.New("not a tenant key reference")
)

// ParseRef reads a PropKey value.
func ParseRef(value string) (*blockstoriov1alpha1.TenantKeyRef, error) {
	namespace, name, ok := strings.Cut(strings.TrimSpace(value), "/")
	if !ok || strings.Contains(name, "/") {
		return nil, errors.Wrapf(ErrBadRef, "%q: want <namespace>/<name>", value)
	}

	if msgs := validation.IsDNS1123Label(namespace); len(msgs) > 0 {
		return nil, errors.Wrapf(ErrBadRef, "%q: namespace: %s", value, strings.Join(msgs, "; "))
	}

	if msgs := validation.IsDNS1123Subdomain(name); len(msgs) > 0 {
		return nil, errors.Wrapf(ErrBadRef, "%q: name: %s", value, strings.Join(msgs, "; "))
	}

	return &blockstoriov1alpha1.TenantKeyRef{Namespace: namespace, Name: name}, nil
}

// Ring is the key versions one tenant key Secret holds.
type Ring struct {
	ref      *blockstoriov1alpha1.TenantKeyRef
	active   *keyring.MasterKey
	versions map[string]*keyring.MasterKey
}

// Ref names the Secret the ring was read from.
func (r *Ring) Ref() *blockstoriov1alpha1.TenantKeyRef { return r.ref }

// Active is the version new passwords are wrapped under.
func (r *Ring) Active() *keyring.MasterKey { return r.active }

// ByID returns the version with key ID id.
func (r *Ring) ByID(id string) (*keyring.MasterKey, bool) {
	key, ok := r.versions[id]

	return key, ok
}

// IDs are the key IDs of every version, sorted.
func (r *Ring) IDs() []string {
	ids := make([]string, 0, len(r.versions))
	for id := range r.versions {
		ids = append(ids, id)
	}

	sort.Strings(ids)

	return ids
}

// Loader reads tenant key Secrets by name, past any cache, and derives
// each passphrase once per Secret revision: the derivation is Argon2id,
// and a reconcile that opens a volume reads the Secret every time.
type Loader struct {
	// Reader reads the Secrets. It needs `get` on each one, which a Role
	// in the tenant's namespace grants by name.
	Reader client.Reader

	mu    sync.Mutex
	cache map[string]cachedRing
}

type cachedRing struct {
	resourceVersion string
	ring            *Ring
}

// Load returns the key versions the Secret ref names holds.
// ErrSecretMissing: the Secret is gone, or not readable; ErrNoPassphrase:
// it has no `passphrase`.
func (l *Loader) Load(ctx context.Context, ref *blockstoriov1alpha1.TenantKeyRef) (*Ring, error) {
	var secret corev1.Secret

	err := l.Reader.Get(ctx, client.ObjectKey{Namespace: ref.Namespace, Name: ref.Name}, &secret)
	if apierrors.IsNotFound(err) || apierrors.IsForbidden(err) {
		l.forget(ref)

		return nil, errors.Wrapf(errors.WithSecondaryError(ErrSecretMissing, err), "Secret %s", ref)
	}

	if err != nil {
		return nil, errors.Wrapf(err, "read tenant key Secret %s", ref)
	}

	l.mu.Lock()
	cached, ok := l.cache[ref.String()]
	l.mu.Unlock()

	if ok && cached.resourceVersion == secret.ResourceVersion && secret.ResourceVersion != "" {
		return cached.ring, nil
	}

	ring, err := ringOf(ref, &secret)
	if err != nil {
		return nil, err
	}

	l.mu.Lock()
	if l.cache == nil {
		l.cache = map[string]cachedRing{}
	}

	l.cache[ref.String()] = cachedRing{resourceVersion: secret.ResourceVersion, ring: ring}
	l.mu.Unlock()

	return ring, nil
}

// forget drops what was derived from a Secret that is gone, so the keys
// do not outlive it in this process longer than the reconcile at hand.
func (l *Loader) forget(ref *blockstoriov1alpha1.TenantKeyRef) {
	l.mu.Lock()
	defer l.mu.Unlock()

	delete(l.cache, ref.String())
}

// ringOf derives every passphrase the Secret holds.
func ringOf(ref *blockstoriov1alpha1.TenantKeyRef, secret *corev1.Secret) (*Ring, error) {
	if len(secret.Data[ActiveDataKey]) == 0 {
		return nil, errors.Wrapf(ErrNoPassphrase, "Secret %s, data key %q", ref, ActiveDataKey)
	}

	salt := keyring.TenantSalt(ref.Namespace, ref.Name)
	ring := &Ring{ref: ref.DeepCopy(), versions: map[string]*keyring.MasterKey{}}

	keys := make([]string, 0, len(secret.Data))
	for key := range secret.Data {
		if key == ActiveDataKey || strings.HasPrefix(key, RetiredDataKeyPrefix) {
			keys = append(keys, key)
		}
	}

	slices.Sort(keys)

	for _, dataKey := range keys {
		if len(secret.Data[dataKey]) == 0 {
			continue
		}

		key, err := keyring.DeriveTenantKey(secret.Data[dataKey], salt)
		if err != nil {
			return nil, errors.Wrapf(err, "Secret %s, data key %q", ref, dataKey)
		}

		ring.versions[key.KeyID()] = key

		if dataKey == ActiveDataKey {
			ring.active = key
		}
	}

	return ring, nil
}
