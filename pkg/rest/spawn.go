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
	"maps"
	"net/http"
	"strconv"

	"github.com/cockroachdb/errors"
	"sigs.k8s.io/controller-runtime/pkg/log"

	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/placer"
	"github.com/cozystack/blockstor/pkg/store"
)

// registerSpawn wires /v1/resource-groups/{rg}/spawn — the call linstor-csi
// makes on every CreateVolume.
func (s *Server) registerSpawn(mux *http.ServeMux) {
	mux.HandleFunc("POST /v1/resource-groups/{rg}/spawn", s.requireStore(s.handleSpawn))
}

// handleSpawn creates a ResourceDefinition + VolumeDefinitions from a
// ResourceGroup template and places replicas by the group's select filter,
// as upstream `linstor rg spawn` does, unless the caller asks for the
// definitions only.
func (s *Server) handleSpawn(w http.ResponseWriter, r *http.Request) {
	rgName := r.PathValue("rg")

	var req apiv1.ResourceGroupSpawn

	if !decodeJSON(w, r, &req) {
		return
	}

	if refusePropsModifyOnCreate(w, "resource group spawn", req.OverrideProps, req.DeleteProps, req.DeleteNamespace) {
		return
	}

	// CreateVolume hot path — the just-created RG may not yet be visible
	// on this apiserver replica's informer cache; retry on NotFound.
	// See pkg/rest/cache_retry.go.
	rg, err := getRGWithCacheRetry(r.Context(), s.Store, rgName)
	if err != nil {
		writeStoreError(w, err)

		return
	}

	if req.ResourceDefinitionName == "" {
		writeError(w, http.StatusBadRequest,
			"resource_definition_name is required: blockstor does not generate names, "+
				"so a spawn by external name alone is refused; pass a resource definition name")

		return
	}

	// Bug C.4 (bug-hunt v3): the spawned RD name flows straight into
	// `buildSpawnedRD` → `Store.ResourceDefinitions().Create()`. When the
	// caller supplies a mixed-case / invalid name, the k8s CRD store
	// slugifies the metadata.name and the lowercased value no longer
	// matches the spec.resourceDefinitionName CRD admission check; the
	// store-side rejection leaves a half-built RD entry in the linstor
	// view and the operator sees a raw "metadata.name must equal …"
	// leak — the same Bug-97 class the direct `rd c` path already gates
	// against. Mirror that gate here at the wire boundary, BEFORE any
	// Store.Create call, so the failure mode is one consistent LINSTOR
	// envelope and no orphan state is left behind.
	nameErr := validateLinstorName("resource definition", req.ResourceDefinitionName)
	if nameErr != nil {
		writeError(w, http.StatusBadRequest, nameErr.Error())

		return
	}

	// Bug 381 (P3, bughunt round 11 — 2026-06-02): the spawn fast
	// path silently accepted non-positive `volume_sizes`, spawning
	// the RD with a zero-sized VD — the satellite reconciler then
	// looped on `drbdadm create-md` indefinitely (DRBD's per-device
	// minimum is ~4 MiB once metadata is reserved). Reject
	// non-positive entries at the wire boundary BEFORE `Store.Create`
	// so a bad spawn is one consistent LINSTOR envelope and no orphan
	// RD is left behind.
	//
	// Bug 391 (spawn-size unit, 2026-06-06): `volume_sizes` is KiB,
	// NOT bytes. The python linstor client encodes the operator's
	// size argument with `parse_volume_size_to_kib` before POSTing
	// (e.g. `rg spawn-resources <rg> <rd> 32M` → `[32768]`), and the
	// upstream REST API spec documents the field as "sizes (in kib)".
	// The handler previously divided every entry by 1024 (treating it
	// as bytes — the Bug-92 shape that applies to a DIFFERENT field),
	// so `32M` landed as a 32 KiB VD. Each entry is now used directly
	// as size_kib, matching the `vd c` path (volume_definitions.go,
	// which reads `size_kib` verbatim).
	//
	// The full [4096 KiB, 1 PiB] gate applies here, not just a
	// non-positive check. It used to be skipped on the grounds that the
	// bound would kick in later on a `vd c`, which left the spawn free to
	// create the definition first and fail afterwards.
	//
	// The CRD carries the same bound, so the schema refuses this too. The
	// check still runs here because it names the offending size in the
	// LINSTOR-shaped error the client expects, and because it runs before
	// the first write rather than part-way through the spawn.
	for i, sizeKib := range req.VolumeSizes {
		reason := validateVDSize(sizeKib)
		if reason == nil {
			continue
		}

		writeVDSizeRejection(w, req.ResourceDefinitionName, int32(i), sizeKib, reason)

		return
	}

	// Over-subscription gate (Scenarios 7.19/7.20/7.21). The cap is
	// computed against the RG's effective SelectFilter (merged with
	// spawn-time overrides) so the operator's `not_place_with_rsc` /
	// pool-restriction overrides take effect before we look at sizes.
	// `definitions_only` spawns still go through the gate — defining
	// a 1 TiB VD on a 10 GiB cluster is just as much an operator
	// error as actually trying to place it.
	if !canonicalSpawnGroupStack(w, &rg) {
		return
	}

	if rejected := s.rejectIfExceedsOversubGate(r.Context(), w, &rg, &req); rejected {
		return
	}

	s.spawnCreate(w, r, rgName, &rg, &req)
}

// canonicalSpawnGroupStack validates the stack a spawn copies from its
// group, and stores the canonical spelling on the local copy so the spawned
// RD carries it. The REST group doors validate that stack, but a group
// written straight to the CRD before admission checked the order may carry
// one the satellite cannot build; the spawn is then refused with the 400
// the definition door gives that stack, before anything is written. Returns
// false when the HTTP error has already been written.
func canonicalSpawnGroupStack(w http.ResponseWriter, rg *apiv1.ResourceGroup) bool {
	err := canonicalizeLayerStack(&rg.SelectFilter.LayerStack)
	if err != nil {
		writeError(w, http.StatusBadRequest, "resource group '"+rg.Name+"': "+err.Error())

		return false
	}

	return true
}

// spawnCreate runs the mutation half of handleSpawn — build RD,
// create VDs, run autoplace. Extracted so handleSpawn stays under
// the funlen budget; the split also matches the natural
// "validate → mutate" boundary in the request lifecycle.
func (s *Server) spawnCreate(w http.ResponseWriter, r *http.Request, rgName string, rg *apiv1.ResourceGroup, req *apiv1.ResourceGroupSpawn) {
	rd := buildSpawnedRD(req, rgName, rg)

	// The peer slots the spawned definition's replicas get: the spawn's
	// peer_slots, else the group's, as LINSTOR's spawn resolves them.
	if !s.prepareDRBDLayer(w, r, &rd, req.PeerSlots, "") {
		return
	}

	if !s.createSpawnDefinition(w, r, &rd, rg.UUID) {
		return
	}

	err := s.spawnVolumeDefinitions(r.Context(), rd.Name, rg, req.VolumeSizes)
	if err != nil {
		rollbackSpawn(r.Context(), s.Store, rd.Name)
		writeError(w, http.StatusInternalServerError, err.Error())

		return
	}

	// definitions_only asks for the definition and its volumes without a
	// placement (`linstor rg spawn --definition-only`).
	if req.DefinitionsOnly {
		writeJSON(w, http.StatusCreated, []apiv1.APICallRc{{
			RetCode: maskInfo,
			Message: "resource definition spawned without placement (definitions_only): " + rd.Name,
		}})

		return
	}

	// Upstream LINSTOR's `linstor rg spawn` autoplaces according to
	// the RG's SelectFilter — that's the operator-visible contract:
	// spawn = create RD + VDs + place replicas. Without this step,
	// `r l` would be empty after spawn until the operator runs a
	// separate `r c --auto-place=N`.
	deployed, placeErr := spawnAutoplace(r.Context(), s, rd.Name, rg, req)

	if s.refuseSpawnBeyondPeerSlots(w, r, rd.Name, placeErr) {
		return
	}

	if placeErr != nil {
		log.FromContext(r.Context()).WithName("rest").
			Error(placeErr, "spawn autoplace", "rd", rd.Name)

		writeJSON(w, http.StatusCreated, []apiv1.APICallRc{{
			RetCode: maskInfo,
			Message: "resource definition spawned, autoplace deferred: " + rd.Name + ": " + placeErr.Error(),
		}})

		return
	}

	// LINSTOR's spawn places through the same autoplace, and so answers
	// once deployResources saw the satellites build the replicas.
	notReady := s.waitDeployedReplicasReady(r.Context(), rd.Name, deployed)

	writeJSON(w, http.StatusCreated, append([]apiv1.APICallRc{{
		RetCode: maskInfo,
		Message: "resource definition spawned: " + rd.Name,
	}}, notReady...))
}

// The group delete checks for children after its write. Check the original
// parent after this write as well, so a group that was deleted before the
// definition became visible cannot leave a stranded definition behind.
func (s *Server) createSpawnDefinition(w http.ResponseWriter, r *http.Request, rd *apiv1.ResourceDefinition, groupUUID string) bool {
	ctx := r.Context()

	err := s.Store.ResourceDefinitions().Create(ctx, rd)
	if err != nil {
		writeStoreError(w, err)

		return false
	}

	current, err := s.Store.ResourceGroups().GetUncached(ctx, rd.ResourceGroupName)
	if err == nil && (groupUUID == "" || current.UUID == groupUUID) {
		return true
	}

	rollbackSpawn(ctx, s.Store, rd.Name)

	if err != nil && !errors.Is(err, store.ErrNotFound) {
		writeStoreError(w, err)
	} else {
		writeError(w, http.StatusNotFound, "resource group '"+rd.ResourceGroupName+"' was deleted during spawn; retry with an existing group")
	}

	return false
}

// refuseSpawnBeyondPeerSlots answers a spawn whose placement the peer
// slots cannot hold, and reports whether it did. LINSTOR spawns the
// definition and places its replicas in one transaction, so such a
// spawn fails whole and leaves no definition behind.
func (s *Server) refuseSpawnBeyondPeerSlots(w http.ResponseWriter, r *http.Request, rdName string, placeErr error) bool {
	if !errors.Is(placeErr, store.ErrInsufficientPeerSlots) {
		return false
	}

	rollbackSpawn(r.Context(), s.Store, rdName)
	writeStoreError(w, placeErr)

	return true
}

// spawnAutoplace runs the same placer/select-filter merge that
// /v1/resource-definitions/{rd}/autoplace does, but inline as part
// of the spawn call. Mirrors upstream LINSTOR's "spawn = create +
// place" semantic. PartialPlaceCount=0 (no RG constraint) skips
// placement entirely so plain-CRD spawns without a SelectFilter
// stay definition-only. Returns the nodes the placement deployed to.
func spawnAutoplace(ctx context.Context, s *Server, rdName string, rg *apiv1.ResourceGroup, req *apiv1.ResourceGroupSpawn) ([]string, error) {
	// CreateVolume hot path — the RD we just wrote on `s.Store` may not
	// be visible yet on a sibling apiserver replica's informer cache if
	// the Spawn POST was load-balanced across pods mid-request. The
	// CRD write went through the apiserver-direct path; the immediate
	// read goes through the informer cache. Retry on NotFound.
	rd, err := getRDWithCacheRetry(ctx, s.Store, rdName)
	if err != nil {
		return nil, errors.Wrap(err, "get spawned RD")
	}

	// Merge spawn-time PartialFilter overrides on top of the RG's
	// SelectFilter — same precedence as upstream's spawn.
	filter := mergeAutoplaceFilter(ctx, s.Store, &rd, &req.SelectFilter)

	// Default to RG's PlaceCount when caller didn't override.
	if filter.PlaceCount == 0 {
		filter.PlaceCount = rg.SelectFilter.PlaceCount
	}

	if filter.PlaceCount == 0 {
		return nil, nil
	}

	placement, err := placer.New(s.Store).PlaceDeployed(ctx, rdName, &filter)
	if err != nil {
		return nil, errors.Wrap(err, "autoplace")
	}

	if placement.Placed < placement.Want {
		return nil, errors.Errorf("not enough candidate storage pools: placed %d of %d", placement.Placed, placement.Want)
	}

	return placement.Deployed, nil
}

func buildSpawnedRD(req *apiv1.ResourceGroupSpawn, rgName string, rg *apiv1.ResourceGroup) apiv1.ResourceDefinition {
	rd := apiv1.ResourceDefinition{
		Name:              req.ResourceDefinitionName,
		ExternalName:      req.ResourceDefinitionExternal,
		ResourceGroupName: rgName,
	}

	// The group's props come through laundered: the props blockstor reads
	// back off a definition must not be inherited, or a group carrying one,
	// which linstor-csi fills from StorageClass parameters verbatim, would
	// mark every definition it spawns as restoring from another resource's
	// snapshot.
	if len(rg.Props) > 0 {
		rd.Props = make(map[string]string, len(rg.Props))
		maps.Copy(rd.Props, store.TravellingProps(rg.Props))
	}

	// Sticky LayerStack inheritance (Bug 54). Mirrors handleRDCreate's
	// inheritLayerStackFromRG: when the operator pinned a SelectFilter
	// LayerStack on the RG, the spawned RD must carry it so the
	// dispatcher's RD.LayerStack read produces the right composition
	// for satellite reconcile (otherwise the legacy needsDRBD default
	// re-stacks DRBD on an STORAGE-only RG).
	if len(rg.SelectFilter.LayerStack) > 0 {
		rd.LayerStack = append([]string(nil), rg.SelectFilter.LayerStack...)
	}

	return rd
}

// spawnVolumeDefinitions creates one VD per requested size on the named RD.
// Volume numbers follow the slice index, matching upstream LINSTOR. Each
// `sizes` entry is size_kib (Bug 391) — the python client + upstream REST
// spec both encode `volume_sizes` in KiB — so it is stamped on the VD
// verbatim, identically to the `vd c` path.
func (s *Server) spawnVolumeDefinitions(ctx context.Context, rdName string, rg *apiv1.ResourceGroup, sizes []int64) error {
	for i, sizeKib := range sizes {
		volNum := int32(i)

		vd := apiv1.VolumeDefinition{
			VolumeNumber: volNum,
			SizeKib:      sizeKib,
			Props:        copyVolumeGroupProps(rg.VolumeGroups, volNum),
		}

		err := s.Store.VolumeDefinitions().Create(ctx, rdName, &vd)
		if err != nil {
			return err //nolint:wrapcheck // wrapped by caller
		}
	}

	return nil
}

// copyVolumeGroupProps picks the props for the matching volume number out
// of the RG template, returning nil when there is no template entry.
func copyVolumeGroupProps(vgs []apiv1.VolumeGroup, volNumber int32) map[string]string {
	for i := range vgs {
		if vgs[i].VolumeNumber != volNumber {
			continue
		}

		if len(vgs[i].Props) == 0 {
			return nil
		}

		// The same filter as the group's own props: a passphrase
		// property left on a volume group is never read, and copying it
		// would put the plaintext key on every spawned volume.
		return store.TravellingProps(vgs[i].Props)
	}

	return nil
}

// rollbackSpawn best-effort cleans up a half-spawned RD. Errors are
// swallowed because we are already on an error path; the controller's
// reconciler will sweep stale RDs on next pass.
//
// Detached like every other compensation, and bounded by the same budget, so
// the graceful-shutdown window derived from that budget covers it too: an
// unbounded delete against an apiserver that stopped answering would outlive
// the window and be cut off by the kill instead.
func rollbackSpawn(ctx context.Context, st store.Store, rdName string) {
	deleteCtx, cancel := detachedCompensation(ctx)
	defer cancel()

	err := st.ResourceDefinitions().Delete(deleteCtx, rdName)
	if err != nil && !errors.Is(err, store.ErrNotFound) {
		log.FromContext(ctx).WithName("rest").
			Error(err, "rollback spawn: delete RD", "rd", rdName)
	}
}

// rejectIfExceedsOversubGate computes the cluster's effective
// MaxVolumeSize for the spawn's pool selection and rejects any
// requested volume size that exceeds it. Returns true when the
// caller should bail out (a response has already been written).
//
// The gate is honoured BEFORE we touch the store so a 409 path
// doesn't leave a half-built RD behind — no rollback needed.
//
// Empty / zero VolumeSizes (e.g. definitions_only spawns that
// list no volumes yet) skip the check; there's nothing to gate.
func (s *Server) rejectIfExceedsOversubGate(ctx context.Context, w http.ResponseWriter, rg *apiv1.ResourceGroup, req *apiv1.ResourceGroupSpawn) bool {
	if len(req.VolumeSizes) == 0 {
		return false
	}

	filter := effectiveSpawnFilter(rg, req)

	info, err := s.computeSizeInfo(ctx, &filter)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())

		return true
	}

	capKib := info.SpaceInfo.MaxVlmSizeInKib
	if capKib <= 0 {
		// No candidate pools at the requested placement — let the
		// downstream autoplace step surface the failure with its
		// own error (it has richer context: per-pool exclusion
		// reasons). The gate is specifically about
		// "size > available"; "no available pools at all" is a
		// different failure mode handled elsewhere.
		return false
	}

	for i, sizeKib := range req.VolumeSizes {
		if sizeKib > capKib {
			writeError(w, http.StatusConflict,
				"over-subscription gate: volume "+
					strconvI(i)+
					" size "+strconvI64(sizeKib)+
					" KiB exceeds MaxVolumeSize "+strconvI64(capKib)+
					" KiB (raise MaxFreeCapacityOversubscriptionRatio / "+
					"MaxTotalCapacityOversubscriptionRatio / MaxOversubscriptionRatio "+
					"on the storage pool or controller, or shrink the request)")

			return true
		}
	}

	return false
}

// effectiveSpawnFilter merges the spawn-time SelectFilter overrides
// onto the RG's SelectFilter — the same precedence the autoplacer
// uses post-spawn (`spawnAutoplace`). Returns the merged copy so the
// caller can safely pass a pointer without mutating the RG.
func effectiveSpawnFilter(rg *apiv1.ResourceGroup, req *apiv1.ResourceGroupSpawn) apiv1.AutoSelectFilter {
	filter := rg.SelectFilter

	if req.SelectFilter.PlaceCount != 0 {
		filter.PlaceCount = req.SelectFilter.PlaceCount
	}

	if req.SelectFilter.StoragePool != "" {
		filter.StoragePool = req.SelectFilter.StoragePool
	}

	if len(req.SelectFilter.StoragePoolList) > 0 {
		filter.StoragePoolList = req.SelectFilter.StoragePoolList
	}

	if len(req.SelectFilter.NodeNameList) > 0 {
		filter.NodeNameList = req.SelectFilter.NodeNameList
	}

	return filter
}

// strconvI and strconvI64 are tiny inline integer-to-string
// helpers so the gate error message stays a single expression
// without dragging fmt + its allocations onto a path the CSI
// driver hits on every CreateVolume.
func strconvI(v int) string     { return strconv.Itoa(v) }
func strconvI64(v int64) string { return strconv.FormatInt(v, 10) }
