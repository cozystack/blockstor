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

package rest

import (
	"context"
	"errors"

	"sigs.k8s.io/controller-runtime/pkg/log"

	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/naming"
	"github.com/cozystack/blockstor/pkg/store"
)

// providerKinds fills the provider_kind of the volumes a REST answer
// lists, as LINSTOR does: every volume carries the provider kind of its
// storage pool (Json.apiToVolume), DISKLESS on a diskless or TIE_BREAKER
// replica. A shared pool's volume shows the kind LINSTOR clients see
// for the pool (apiv1.WireProviderKind): LVM for SHARED_LVM, LVM_THIN
// for SHARED_LVM_THIN. linstor-csi reads it to tell a pool that can
// activate a volume on several nodes at once from one that cannot, and
// refused the RWX attachment of every shared volume while it was empty.
//
// One resolver serves one request: each (node, pool) is read once, and
// a pool that cannot be read leaves the field empty rather than failing
// the read.
type providerKinds struct {
	s     *Server
	kinds map[poolKey]string
}

// poolKey is a storage pool by node and name, as the store keys them.
type poolKey struct{ node, pool string }

func (s *Server) providerKinds() *providerKinds {
	return &providerKinds{s: s, kinds: map[poolKey]string{}}
}

// stamp sets the provider kind of each of rsc's volumes in vols.
func (p *providerKinds) stamp(ctx context.Context, rsc *apiv1.Resource, vols []apiv1.Volume) {
	for i := range vols {
		vols[i].ProviderKind = p.kindOf(ctx, rsc, &vols[i])
	}
}

func (p *providerKinds) kindOf(ctx context.Context, rsc *apiv1.Resource, vol *apiv1.Volume) string {
	pool := vol.StoragePool
	if pool == "" {
		pool = rsc.Props[storPoolPropKey]
	}

	// No node has a pool by the sentinel's name to read the kind from.
	if isDisklessReplica(rsc) || pool == disklessStorPoolName {
		return apiv1.StoragePoolKindDiskless
	}

	if pool == "" {
		return ""
	}

	key := poolKey{node: naming.Key(rsc.NodeName), pool: naming.Key(pool)}
	if kind, ok := p.kinds[key]; ok {
		return kind
	}

	var kind string

	sp, err := p.s.Store.StoragePools().Get(ctx, rsc.NodeName, pool)
	switch {
	case err == nil:
		kind = apiv1.WireProviderKind(sp.ProviderKind)
	case !errors.Is(err, store.ErrNotFound):
		log.FromContext(ctx).WithName("rest").Error(err,
			"read storage pool; answering its volumes without provider_kind",
			"node", rsc.NodeName, "storagePool", pool)
	}

	p.kinds[key] = kind

	return kind
}
