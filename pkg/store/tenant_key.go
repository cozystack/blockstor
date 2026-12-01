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

package store

import (
	"context"

	"github.com/cockroachdb/errors"

	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/tenantkey"
)

// ErrTenantKeyConflict is a definition whose own key choice and the key of
// the data it is made from differ: a restore or clone into a definition, or
// under a group, that names another tenant key, or the cluster master key
// for data under a tenant key, or the other way round. Its passwords would
// have to be unwrapped under one key and wrapped under the other, which
// blockstor does not do.
var ErrTenantKeyConflict = errors.New("the definition and the data it is made from are under different encryption keys")

// ErrTenantKeyRef is a tenant key property that names no Secret.
var ErrTenantKeyRef = errors.New("invalid tenant key property")

// TenantKeySource is the key of the data a definition is made from: a
// snapshot restored or a definition cloned. Nil for a definition made empty.
type TenantKeySource struct {
	// Key is the source's tenant key, nil for the cluster master key.
	Key *apiv1.TenantKeyRef

	// From names the source in messages.
	From string
}

// StampTenantKey decides, before rd is created, which key its LUKS volume
// passwords are wrapped under, and records it on rd.EncryptionKey: the
// tenant key the property tenantkey.PropKey names on rd, or else on its
// resource group, and none (the cluster master key) when neither names
// one. A definition made from data takes the data's key; one whose own
// choice names another key is refused with ErrTenantKeyConflict.
//
// The choice is made once. The property is not read again after the
// definition exists, so a group edited later does not move volumes between
// keys.
func StampTenantKey(ctx context.Context, st Store, rd *apiv1.ResourceDefinition, source *TenantKeySource) error {
	chosen, named, err := tenantKeyChoice(ctx, st, rd)
	if err != nil {
		return err
	}

	if source == nil {
		rd.EncryptionKey = chosen

		return nil
	}

	if named && !chosen.Equal(source.Key) {
		return errors.Wrapf(ErrTenantKeyConflict, "%s is under %s, %q asks for %s",
			source.From, keyName(source.Key), rd.Name, keyName(chosen))
	}

	if !named && rd.EncryptionKey != nil && !rd.EncryptionKey.Equal(source.Key) {
		return errors.Wrapf(ErrTenantKeyConflict, "%s is under %s, %q is under %s",
			source.From, keyName(source.Key), rd.Name, keyName(rd.EncryptionKey))
	}

	if source.Key != nil {
		key := *source.Key
		rd.EncryptionKey = &key
	} else {
		rd.EncryptionKey = nil
	}

	return nil
}

// RefuseTenantKeyChange refuses data from source going into the existing
// definition target when the two are under different keys.
func RefuseTenantKeyChange(target *apiv1.ResourceDefinition, source *TenantKeySource) error {
	if target.EncryptionKey.Equal(source.Key) {
		return nil
	}

	return errors.Wrapf(ErrTenantKeyConflict, "%s is under %s, %q is under %s",
		source.From, keyName(source.Key), target.Name, keyName(target.EncryptionKey))
}

// tenantKeyChoice is the key rd's own property or its group's names, and
// whether either names one.
func tenantKeyChoice(ctx context.Context, st Store, rd *apiv1.ResourceDefinition) (*apiv1.TenantKeyRef, bool, error) {
	err := refuseRetiredTenantKeyProp(rd.Props, "definition "+rd.Name)
	if err != nil {
		return nil, false, err
	}

	value, ok := rd.Props[tenantkey.PropKey]

	if !ok && rd.ResourceGroupName != "" {
		rg, getErr := st.ResourceGroups().Get(ctx, rd.ResourceGroupName)

		switch {
		case getErr == nil:
			err = refuseRetiredTenantKeyProp(rg.Props, "resource group "+rg.Name)
			if err != nil {
				return nil, false, err
			}

			value, ok = rg.Props[tenantkey.PropKey]
		case !errors.Is(getErr, ErrNotFound):
			return nil, false, errors.Wrapf(getErr, "read resource group %q for its tenant key", rd.ResourceGroupName)
		}
	}

	if !ok || value == "" {
		return nil, false, nil
	}

	ref, err := tenantkey.ParseRef(value)
	if err != nil {
		return nil, false, errors.Wrapf(errors.WithSecondaryError(ErrTenantKeyRef, err),
			"%s on %q or its group", tenantkey.PropKey, rd.Name)
	}

	return &apiv1.TenantKeyRef{Namespace: ref.Namespace, Name: ref.Name}, true, nil
}

// refuseRetiredTenantKeyProp refuses a definition that names its key
// through tenantkey.RetiredPropKey: ignoring it would put a volume the
// tenant meant to own under the cluster master key.
func refuseRetiredTenantKeyProp(props map[string]string, where string) error {
	if _, ok := props[tenantkey.RetiredPropKey]; !ok {
		return nil
	}

	return errors.Wrapf(ErrTenantKeyRef, "%s sets %s, which is no longer read; name the key with %s",
		where, tenantkey.RetiredPropKey, tenantkey.PropKey)
}

func keyName(ref *apiv1.TenantKeyRef) string {
	if ref == nil {
		return "the cluster master key"
	}

	return "tenant key " + ref.String()
}
