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
	"net/http"

	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/store"
)

// `sp create` creates a SharedSpace for its node to adopt;
// the explicit deletes of D12 delete SharedVolumes; `node lost` clears a
// node from both kinds' status.
// +kubebuilder:rbac:groups=blockstor.org,resources=sharedspaces,verbs=get;list;watch;create
// +kubebuilder:rbac:groups=blockstor.org,resources=sharedspaces/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=blockstor.org,resources=sharedvolumes,verbs=get;list;watch;delete
// +kubebuilder:rbac:groups=blockstor.org,resources=sharedvolumes/status,verbs=get;update;patch

// errAdoptUnknownVG refuses to adopt a volume group the node has not
// reported (Bug 135's check, applied only when the space is new).
var errAdoptUnknownVG = errors.New("the node does not report this volume group")

// sharedDoorStatus maps the refusals of the shared-pool doors.
func sharedDoorStatus(err error) (int, bool) {
	switch {
	case errors.Is(err, store.ErrSharedSpaceID), errors.Is(err, store.ErrSharedVGInvalid),
		errors.Is(err, errAdoptUnknownVG):
		return http.StatusBadRequest, true
	case errors.Is(err, store.ErrSharedKindNotServed), errors.Is(err, store.ErrSharedVGName),
		errors.Is(err, store.ErrSharedSpaceLost), errors.Is(err, store.ErrLostLeftovers),
		errors.Is(err, store.ErrSharedSpaceRemoving):
		return http.StatusConflict, true
	case errors.Is(err, store.ErrNoSharedStore):
		return http.StatusNotImplemented, true
	}

	return 0, false
}

// createSharedStoragePool is `sp create` of a shared kind (docs/shared-lun.md
// 4.3): it registers the node's pool and gives the node the property of
// D26 in the same request, and writes nothing to the LUN. A space that
// does not exist yet is created for the node to adopt the volume group it
// sees; only then is the volume group checked against what the node
// reported.
func (s *Server) createSharedStoragePool(ctx context.Context, w http.ResponseWriter, nodeObj *apiv1.Node, body *apiv1.StoragePool) {
	beforeAdopt := func() error {
		msg, refused := refuseUnknownBackingStorage(nodeObj, body)
		if refused {
			return errors.Join(errAdoptUnknownVG, errors.New(msg)) //nolint:err113 // the message is the check's
		}

		return nil
	}

	err := store.RegisterSharedPool(ctx, s.Store, nodeObj, body, beforeAdopt)
	if status, ok := sharedDoorStatus(err); ok {
		writeError(w, status, err.Error())

		return
	}

	if err != nil {
		s.writeStoragePoolCreate(w, body, nodeObj.Name, err)

		return
	}

	// D48: the answer carries the probe of persistent reservations, the
	// warning `sp l` shows, now that `sp create` is the only door.
	writeJSON(w, http.StatusCreated, append([]apiv1.APICallRc{{
		RetCode: maskInfo,
		Message: "storage pool created: " + body.StoragePoolName + " on " + nodeObj.Name,
	}}, s.sharedProbeResult(ctx, body.SharedSpaceID)...))
}

// dropSharedNodeProp removes the property of D26 after the node's last
// pool of the space was deleted.
func (s *Server) dropSharedNodeProp(ctx context.Context, pool *apiv1.StoragePool) error {
	if !apiv1.IsSharedPoolKind(pool.ProviderKind) {
		return nil
	}

	return store.UnregisterSharedPool(ctx, s.Store, pool.NodeName, pool.SharedSpaceID) //nolint:wrapcheck // names what failed
}

// deleteSharedVolumesWithLastReplica is D12's explicit delete of the last
// replica: it removes the definition's shared volumes once no replica is
// left. It answers false after writing the error.
func (s *Server) deleteSharedVolumesWithLastReplica(ctx context.Context, w http.ResponseWriter, rdName string) bool {
	err := store.DeleteSharedVolumesWithLastReplica(ctx, s.Store, rdName)
	if err != nil {
		writeStoreError(w, err)

		return false
	}

	return true
}
