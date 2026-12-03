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
	"maps"
	"net/http"

	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/store"
	"github.com/cozystack/blockstor/pkg/validate"
)

// The doors create SharedSpaces and record the PV UUID in their status;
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
	case errors.Is(err, store.ErrSharedKindNotServed), errors.Is(err, store.ErrSharedVGName):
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

	s.writeStoragePoolCreate(w, body, nodeObj.Name, err)
}

// sharedDevicePoolKinds maps the provider kind of `ps cdp` to the shared
// kind its pool gets when the request names a shared space.
//
//nolint:gochecknoglobals // a fixed table
var sharedDevicePoolKinds = map[string]string{
	apiv1.StoragePoolKindLVM:     apiv1.StoragePoolKindSharedLVM,
	apiv1.StoragePoolKindLVMThin: apiv1.StoragePoolKindSharedLVMThin,
}

// sharedDevicePoolRefusal refuses a shared kind this release does not
// serve (400) and one the node's satellite does not serve (409).
func sharedDevicePoolRefusal(node *apiv1.Node, kind string) (int, error) {
	err := validate.SharedPoolKindServed(kind)
	if err != nil {
		return http.StatusBadRequest, err //nolint:wrapcheck // the refusal is the answer
	}

	if !node.SatelliteServes(kind) {
		return http.StatusConflict, store.ErrSharedKindNotServed
	}

	return 0, nil
}

// createSharedDevicePool is `ps cdp` with a shared space, the one door that
// writes to the LUN (4.3). It does not stamp the device for the local
// attach path, which would wipe it: it creates the SharedSpace with this
// node and device recorded, and the node's satellite initialises the LUN
// under the space's Lease. When the space exists, nothing is initialised
// and only the pool is registered.
func (s *Server) createSharedDevicePool(w http.ResponseWriter, r *http.Request, node string, req *physicalStorageCreateRequest) {
	ctx := r.Context()

	nodeObj, err := getNodeWithCacheRetry(ctx, s.Store, node)
	if err != nil {
		writeStoreError(w, err)

		return
	}

	pool := sharedDevicePool(node, req)

	code, err := sharedDevicePoolRefusal(&nodeObj, pool.ProviderKind)
	if err != nil {
		writeError(w, code, err.Error())

		return
	}

	targets, busy, err := pickCDPDevicesWithCacheRetry(ctx, s.Store, node, req.DevicePaths)
	if err != nil {
		writeStoreError(w, err)

		return
	}

	if busy != nil {
		writePhysicalStorageBusyDevice(w, node, busy)

		return
	}

	if len(targets) != 1 {
		writeError(w, http.StatusNotFound, "no free PhysicalDevice on node "+node+" matches "+req.DevicePaths[0])

		return
	}

	_, err = store.ClaimSharedSpace(ctx, s.Store, store.SharedClaim{
		SpaceID: pool.SharedSpaceID, VGName: req.PoolName, Node: node, Device: targets[0].DevicePath,
	})
	if err == nil {
		err = store.RegisterSharedPool(ctx, s.Store, &nodeObj, pool, nil)
	}

	switch {
	case err == nil:
		writePhysicalStorageCreateAccepted(w, node, requestedVdoSetup(req), s.sharedProbeResult(ctx, pool.SharedSpaceID)...)
	case errors.Is(err, store.ErrAlreadyExists):
		s.refuseDuplicateStoragePool(w, pool, node)
	default:
		if status, ok := sharedDoorStatus(err); ok {
			writeError(w, status, err.Error())

			return
		}

		writeStoreError(w, err)
	}
}

// sharedDevicePool is the pool a `ps cdp` with a shared space registers.
func sharedDevicePool(node string, req *physicalStorageCreateRequest) *apiv1.StoragePool {
	props := map[string]string{}
	maps.Copy(props, req.WithStoragePool.Props)
	props[propLvmVG] = req.PoolName

	name := req.WithStoragePool.Name
	if name == "" {
		name = req.PoolName
	}

	return &apiv1.StoragePool{
		StoragePoolName: name,
		NodeName:        node,
		ProviderKind:    sharedDevicePoolKinds[req.ProviderKind],
		SharedSpaceID:   req.WithStoragePool.SharedSpace,
		Props:           props,
	}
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
