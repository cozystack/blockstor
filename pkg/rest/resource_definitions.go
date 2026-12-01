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

	"github.com/cockroachdb/errors"
	"sigs.k8s.io/controller-runtime/pkg/log"

	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/drbd"
	"github.com/cozystack/blockstor/pkg/naming"
	"github.com/cozystack/blockstor/pkg/passphrase"
	"github.com/cozystack/blockstor/pkg/propwhitelist"
	"github.com/cozystack/blockstor/pkg/store"
)

// registerResourceDefinitions wires /v1/resource-definitions CRUD. Spawn,
// Clone, snapshot-restore, and per-volume endpoints land in later slices.
func (s *Server) registerResourceDefinitions(mux *http.ServeMux) {
	mux.HandleFunc("GET /v1/resource-definitions", s.requireStore(s.handleRDList))
	mux.HandleFunc("GET /v1/resource-definitions/{rd}", s.requireStore(s.handleRDGet))
	mux.HandleFunc("POST /v1/resource-definitions", s.requireStore(s.handleRDCreate))
	mux.HandleFunc("PUT /v1/resource-definitions/{rd}", s.requireStore(s.handleRDUpdate))
	mux.HandleFunc("DELETE /v1/resource-definitions/{rd}", s.requireStore(s.handleRDDelete))
}

func (s *Server) handleRDList(w http.ResponseWriter, r *http.Request) {
	rds, err := s.Store.ResourceDefinitions().List(r.Context())
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())

		return
	}

	// Optional filter the upstream LINSTOR CLI sends on
	// `linstor rd l --resource-definitions <name>...`: the Python
	// CLI urlencodes the names as `?resource_definitions=a&resource_definitions=b`,
	// golinstor as the comma-joined `?resource_definitions=a,b` form.
	// Without honouring this, `rd l --resource-definitions X` returns
	// the full RD list and the CLI renders ALL RDs — Bug 61.
	// Semantics mirror upstream: names match as the store keys them
	// (naming.Same, case-insensitive inside RFC 1123),
	// unknown names => empty list (NOT 404); missing param => no filter.
	nameFilter := multiValueQuery(r, "resource_definitions")
	propFilter := propsQuery(r)

	if len(nameFilter) > 0 || len(propFilter) > 0 {
		filtered := rds[:0]

		for i := range rds {
			if matchAnyName(nameFilter, rds[i].Name) && matchProps(propFilter, rds[i].Props) {
				filtered = append(filtered, rds[i])
			}
		}

		rds = filtered
	}

	// Defensive non-nil: linstor-csi's RD-list decoder treats a `null`
	// body as malformed. Both store backends `make()` their result,
	// but pin the invariant at the wire edge.
	if rds == nil {
		rds = []apiv1.ResourceDefinition{}
	}

	// `?with_volume_definitions=true` is the upstream LINSTOR query
	// the Python CLI sends on `linstor vd l` — it expects RDs with
	// their VDs inlined under `volume_definitions`. Without this
	// handling, `vd l` renders an empty table even when VDs exist
	// (the Python CLI never falls back to per-RD GETs).
	if queryFlag(r, "with_volume_definitions") {
		for i := range rds {
			vds, vdErr := s.Store.VolumeDefinitions().List(r.Context(), rds[i].Name)
			if vdErr != nil {
				writeError(w, http.StatusInternalServerError, vdErr.Error())

				return
			}

			s.reportAppliedSizes(r.Context(), rds[i].Name, vds)
			rds[i].VolumeDefinitions = vds
		}
	}

	// Inherited-prop visibility on the read side: `linstor rd lp` calls
	// resource_dfn_list with a name filter and renders the bare `props`
	// map. Without an inheritance merge the operator's `c sp <key> <v>`
	// is invisible at the RD scope even though it is effective at the
	// DRBD layer. Stamp the merged scope-tagged map AND inline the
	// inherited keys into `props` (locally-set RD keys still win).
	for i := range rds {
		mergeErr := s.stampRDEffectiveProps(r.Context(), &rds[i])
		if mergeErr != nil {
			writeStoreError(w, mergeErr)

			return
		}

		// Bug 349: `linstor rd l` renders the Layers column from
		// `layer_data[].type`. The k8s store's `crdToWireRD` projection
		// persists only Spec.LayerStack (the canonical source of truth
		// for the composition); without re-synthesising layer_data on
		// the read path the column collapses to empty. Mirror the same
		// stamp on the per-RD GET so `linstor rd l --resource-definitions
		// <name>` and `linstor rd s <name>` agree with the bulk list.
		stampRDLayerDataFromStack(&rds[i])
	}

	// Bug-hunt v0.1.3 Finding 2: strip controller-internal
	// `blockstor.org/*` + `bug<N>.blockstor.org/*` annotations
	// from every RD before the JSON encode. See
	// pkg/rest/internal_annotations.go.
	stripInternalAnnotationsFromRDs(rds)

	writeJSON(w, http.StatusOK, rds)
}

func (s *Server) handleRDGet(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("rd")

	// CreateVolume hot path: a `GET /resource-definitions/{rd}` after a
	// fresh spawn / RD-create may land on a sibling apiserver replica
	// whose informer cache trails the write. Retry on NotFound to
	// absorb the cache lag — see pkg/rest/cache_retry.go.
	rd, err := getRDWithCacheRetry(r.Context(), s.Store, name)
	if err != nil {
		writeStoreError(w, err)

		return
	}

	// Inherited-prop visibility (Bug-105 follow-up): merge the
	// Controller→RG→RD chain so `linstor rd lp <rd>` renders inherited
	// entries. See stampRDEffectiveProps for the precedence rules.
	err = s.stampRDEffectiveProps(r.Context(), &rd)
	if err != nil {
		writeStoreError(w, err)

		return
	}

	// Bug 349: re-synthesise layer_data from Spec.LayerStack on the
	// per-RD GET path, matching the bulk-list handler above. See
	// stampRDLayerDataFromStack for the projection rules.
	stampRDLayerDataFromStack(&rd)

	// Bug-hunt v0.1.3 Finding 2: strip controller-internal
	// annotations on the single-RD wire shape — mirrors the bulk-list
	// scrub above.
	rd.Annotations = stripInternalAnnotations(rd.Annotations)

	writeJSON(w, http.StatusOK, rd)
}

// stampRDLayerDataFromStack populates rd.LayerData from rd.LayerStack
// when the wire field is empty. Bug 349 fix: the k8s store's
// `crdToWireRD` projection persists only Spec.LayerStack (the canonical
// source of truth), so the read-side rd.LayerData arrived empty and the
// python-linstor CLI's `rd l` Layers column — which `,`-joins
// `layer_data[].type` — rendered as blank. Synthesising the flat
// `[{type:"DRBD"}, {type:"STORAGE"}]` array from the stored stack on
// the wire boundary keeps the column populated without round-tripping
// a redundant copy through every CRD.
//
// When rd.LayerStack itself is empty, fall back to the upstream LINSTOR
// default (`DRBD,STORAGE`) — `inheritLayerStackFromRG` doesn't reach
// pre-existing RDs created before the inheritance fix, and the CLI
// would still render an empty cell for them otherwise.
//
// The DRBD entry carries the definition's peer slots in its `data`, where
// LINSTOR reports them (`DrbdResourceDefinitionLayer.peer_slots`); a
// definition without a recorded count has 15.
//
// Idempotent: a non-nil rd.LayerData (e.g. populated by a future
// satellite-side enrichment) is left untouched.
func stampRDLayerDataFromStack(rd *apiv1.ResourceDefinition) {
	if rd == nil {
		return
	}

	if len(rd.LayerData) > 0 {
		return
	}

	stack := rd.LayerStack
	if len(stack) == 0 {
		stack = apiv1.DefaultLayerStack()
	}

	out := make([]apiv1.ResourceLayer, 0, len(stack))
	for _, kind := range stack {
		layer := apiv1.ResourceLayer{Type: kind}
		if kind == apiv1.LayerKindDRBD {
			layer.Data = map[string]any{"peer_slots": rdPeerSlots(rd)}
		}

		out = append(out, layer)
	}

	rd.LayerData = out
}

// rdPeerSlots is the peer-slot count new replicas of rd get: the recorded
// one, or the 15 a definition without one was created with.
func rdPeerSlots(rd *apiv1.ResourceDefinition) int {
	if rd.PeerSlots > 0 {
		return int(rd.PeerSlots)
	}

	return drbd.LegacyPeerSlots
}

// stampRDEffectiveProps populates rd.EffectiveProps with the merged
// scope-tagged Controller→RG→RD view, and inlines inherited keys into
// rd.Props (without overwriting locally-set RD keys) so the python CLI's
// `rd lp` table — which reads the bare `props` map — sees inherited
// entries. Mirrors the parent-fetch soft-fail semantics of
// effectivePropsForRD: a missing parent RG yields a partial map rather
// than a 5xx, since the read-side handler MUST stay forgiving on a
// half-migrated cluster.
//
// Idempotent: calling on an RD whose Props already contains every
// merged key (e.g. a re-render on the same response) is a no-op.
func (s *Server) stampRDEffectiveProps(ctx context.Context, rd *apiv1.ResourceDefinition) error {
	eff, err := effectivePropsForRD(ctx, s.Client, s.Store, rd)
	if err != nil {
		return err
	}

	if len(eff) == 0 {
		return nil
	}

	rd.EffectiveProps = eff

	if rd.Props == nil {
		rd.Props = map[string]string{}
	}

	for key, entry := range eff {
		// RD-scope keys are already in rd.Props verbatim; only inline
		// parent-scope keys the RD didn't override. The scope check
		// uses the entry's recorded origin so an RD that locally
		// shadows an inherited key keeps its own value untouched.
		if entry.Scope == apiv1.EffectivePropScopeResourceDefinition {
			continue
		}

		if _, alreadySet := rd.Props[key]; alreadySet {
			continue
		}

		rd.Props[key] = entry.Value
	}

	// Bug 115: scrub sensitive controller-scope keys (passphrase,
	// password, shared-secret, cram-hmac-alg, ...) from both the
	// inlined `props` map AND the scope-annotated `effective_props`
	// bag before they cross the REST boundary. Inheritance is still
	// surfaced — operators see that the prop IS set, just not the
	// secret material. Applied here (after the inheritance merge)
	// so every read-side handler that re-uses stampRDEffectiveProps
	// inherits the redaction for free.
	redactSensitiveProps(rd.Props)
	redactSensitiveEffectiveProps(rd.EffectiveProps)

	return nil
}

// prepareNewRD settles what a new definition gets before it is written:
// its tenant key, if it or its group names one, fixed before any replica
// can format a volume under another key, and the peer slots and peer
// authentication its replicas get, resolved as LINSTOR resolves them when
// it creates the DRBD layer. False means a refusal has been written.
func (s *Server) prepareNewRD(w http.ResponseWriter, r *http.Request, rd *apiv1.ResourceDefinition, body *apiv1.ResourceDefinitionCreate) bool {
	err := store.StampTenantKey(r.Context(), s.Store, rd, nil)
	if err != nil {
		writeStoreError(w, err)

		return false
	}

	return s.prepareDRBDLayer(w, r, rd, body.DrbdPeerSlots, body.DrbdSecret)
}

func (s *Server) handleRDCreate(w http.ResponseWriter, r *http.Request) {
	var body apiv1.ResourceDefinitionCreate

	// Bug 158/161 + Bug 146: typed-envelope decode that routes
	// oversized-body errors to 413, empty/malformed bodies to a
	// scrubbed 400 envelope (no Go-side `v1.RD` leak, no raw decoder
	// strings on the wire), and refuses unknown top-level fields so
	// a stray key can't slip past upstream contract.
	if !decodeJSON(w, r, &body) {
		return
	}

	rd := body.ResourceDefinition
	if body.ExternalName != "" && rd.ExternalName == "" {
		rd.ExternalName = body.ExternalName
	}

	if !s.validateRDCreateBody(w, r, &body, &rd) {
		return
	}

	// Upstream LINSTOR parity: every RD belongs to an RG. The
	// well-known DfltRscGrp serves as the catch-all for clients that
	// don't specify one (linstor-csi, the legacy CSI shipper, manual
	// `linstor rd create` without `--resource-group`, etc). Without
	// this default some CLI subcommands fail open lookups and operator
	// workflows that walk `rd → rg → spawn args` break silently.
	err := s.ensureDefaultRGAssignment(r.Context(), &rd)
	if err != nil {
		writeStoreError(w, err)

		return
	}

	// Sticky LayerStack inheritance from the parent RG (Bug 54).
	// `linstor rd c <rd> --resource-group <rg>` does NOT carry layer_stack
	// on the wire — the upstream CLI relies on the controller to walk
	// rd → rg and stamp the RG's SelectFilter.LayerStack onto the RD at
	// create time. Without this stamp, RD.LayerStack stays empty, the
	// dispatcher's `rd.Spec.LayerStack` read at pkg/dispatcher/dispatcher.go
	// surfaces nil, and the satellite's `needsDRBD(layers []string)` legacy
	// default treats empty == DRBD+STORAGE — so an `STORAGE`-only RG ends
	// up spawning DRBD-stacked Resources, contradicting the operator's
	// SelectFilter.
	err = s.inheritLayerStackFromRG(r.Context(), &rd)
	if err != nil {
		writeStoreError(w, err)

		return
	}

	// Bug 434 (defense-in-depth): validateRDCreateBody validates an
	// EXPLICIT layer_list, but it runs BEFORE the RG inherit above — so an
	// invalid stack inherited from an RG (e.g. one that predates the
	// rg-modify validation gate) would reach the store unchecked. Re-validate
	// the resolved (possibly inherited) stack here, mirroring the create
	// path's 400, so an unmaterialisable layer chain never persists onto an RD.
	lsErr := canonicalizeLayerStack(&rd.LayerStack)
	if lsErr != nil {
		writeError(w, http.StatusBadRequest, lsErr.Error())

		return
	}

	// Bug 262 (P2): stand-caught — `linstor rd lp <new-rd> | grep
	// quorum` reported `DrbdOptions/Resource/quorum off` on freshly-
	// created RDs because the RG-create surface never seeded the
	// auto-quorum default. Combined with the auto-tiebreaker
	// reconciler stamping a witness on 2-diskful RDs, the cluster
	// silently runs the 3-voter set with quorum off — defeating the
	// purpose of the witness. Stamp the upstream-default policy
	// (`auto-quorum=majority` + `on-no-quorum=suspend-io`) onto every
	// fresh RD if the operator didn't pin one explicitly; the
	// universal write point is here (every path lands through
	// handleRDCreate), so a single seed covers RG-spawn, rd-create,
	// and the linstor-csi CreateVolume hot path.
	seedAutoQuorumDefaults(&rd)

	if !s.prepareNewRD(w, r, &rd, &body) {
		return
	}

	err = s.Store.ResourceDefinitions().Create(r.Context(), &rd)
	if err != nil {
		// Typed, so a duplicate name, or one whose earlier definition is
		// still draining replicas, carries FAIL_EXISTS_RSC_DFN as LINSTOR's
		// does.
		writeStoreErrorTyped(w, err, storeKindResourceDfn)

		return
	}

	// Bug 174 post-write re-check on the RG side. Mirrors the
	// Bug 145 SP-delete close and the Bug 174 Node-delete close:
	// the pre-write Bug 134 unknown-RG gate and the RD store
	// Create are not atomic, so a concurrent `linstor rg d <rg>`
	// can slip between the two and drop the RG out from under the
	// just-persisted RD. The `rg d` handler's own post-Delete
	// re-walk closes the other half of the race; this re-check
	// closes the half where the RD Create lands AFTER the `rg d`
	// handler's post-walk has already committed the delete.
	if !s.refuseRDCreateOnRGDeletedRace(w, r, &rd) {
		return
	}

	writeJSON(w, http.StatusCreated, []apiv1.APICallRc{{
		RetCode: maskInfo,
		Message: "resource definition created: " + rd.Name,
	}})
}

// refuseRDCreateOnRGDeletedRace closes the Bug 174 TOCTOU window
// on the RD-create side. Called immediately after the RD has been
// persisted, it re-verifies that the pinned ResourceGroup still
// exists. On a miss, it rolls back the just-persisted RD (so no
// orphan CRD survives) and writes the same 404 + envelope shape
// the pre-write Bug 134 gate uses.
//
// Returns true when the caller may continue; false when the HTTP
// error has already been written and the RD has been rolled back.
// Mirrors refuseResourceCreateOnSPDeletedRace / Bug 174's Node
// sibling exactly.
func (s *Server) refuseRDCreateOnRGDeletedRace(w http.ResponseWriter, r *http.Request, rd *apiv1.ResourceDefinition) bool {
	if rd.ResourceGroupName == "" {
		return true
	}

	// CreateVolume hot path: the RG may have been created moments ago
	// (first volume of a fresh StorageClass) and the local informer
	// cache may not have observed it yet. Without the retry this
	// post-write re-check would mistake cache lag for the Bug 174
	// delete race, ROLL BACK the just-persisted RD, and fail the whole
	// CreateVolume — see pkg/rest/cache_retry.go. A real concurrent
	// `rg d` still trips the rollback after the budget.
	_, err := getRGWithCacheRetry(r.Context(), s.Store, rd.ResourceGroupName)
	if err == nil {
		return true
	}

	if errors.Is(err, store.ErrNotFound) {
		// Roll back the just-persisted RD so the operator doesn't
		// get a phantom CRD on a failed call. Best-effort: if the
		// rollback itself errors (store gone, context cancelled),
		// the operator still gets the 404 envelope and the
		// downstream rg-inherited reads will surface the dangling-
		// RG error on the next access.
		_ = s.Store.ResourceDefinitions().Delete(r.Context(), rd.Name)

		writeError(w, http.StatusNotFound,
			"resource group '"+rd.ResourceGroupName+"' was deleted "+
				"concurrently with the resource-definition create: "+
				"retry after re-creating the resource group, "+
				"or pick a different resource group")

		return false
	}

	writeStoreError(w, err)

	return false
}

// validateRDCreateBody runs every pre-store wire-boundary gate for
// `POST /v1/resource-definitions` back-to-back: name (Bug 97), flags
// (Bug 167), layer-stack merge + LUKS prereq (Bug 95/116), and the
// RG-exists gate (Bug 134). Each gate writes its own LINSTOR envelope
// on failure; the function returns true when the caller may proceed
// to the RG-assignment step, false when the HTTP error has already
// been written.
//
// Pulled out of handleRDCreate so that handler stays under funlen's
// 60-line cap and so each new wire-boundary refusal lives in one
// canonical spot rather than as another diff inside the parent.
func (s *Server) validateRDCreateBody(w http.ResponseWriter, r *http.Request, body *apiv1.ResourceDefinitionCreate, rd *apiv1.ResourceDefinition) bool {
	if refusePropsModifyOnCreate(w, "resource definition create", body.OverrideProps, body.DeleteProps, body.DeleteNamespace) {
		return false
	}

	// Bug 97: refuse whitespace-only / RFC-1123-illegal names at the
	// REST wire boundary, BEFORE pkg/naming.Key() slugifies +
	// hash-prefixes the input. Without this gate `linstor rd c "  "`
	// leaked the raw apimachinery "metadata.name: Invalid value:
	// \"<hex>-\"" error and exposed the internal hash-prefix scheme;
	// with the gate the operator sees a LINSTOR-shaped envelope
	// naming the offending input.
	nameErr := validateLinstorName("resource definition", rd.Name)
	if nameErr != nil {
		writeError(w, http.StatusBadRequest, nameErr.Error())

		return false
	}

	if refuseUnwhitelistedProps(w, propwhitelist.ResourceDefinition, rd.Props) {
		return false
	}

	// Bug 167: refuse RD-create bodies carrying a flag string outside
	// the documented upstream LINSTOR enum. Pre-fix the phantom flag
	// persisted onto the CRD and the dispatcher/reconciler then had to
	// guess whether the typo was a no-op or a misspelled real flag.
	flagErr := validateResourceDefinitionFlags(rd.Flags)
	if flagErr != nil {
		writeError(w, http.StatusBadRequest, flagErr.Error())

		return false
	}

	// The props blockstor reads back to decide what to do with a definition
	// are refused on modify; a create carrying them would make a definition
	// born restoring from somebody else's snapshot, or refused by every
	// resume over a rollback that never ran.
	if key := store.ServerOwnedPropEdit(rd.Props, nil, nil); key != "" {
		writeJSON(w, http.StatusBadRequest, []apiv1.APICallRc{{
			RetCode: apiCallRcError,
			Message: "resource definition '" + rd.Name + "': props carry " + key + ", which blockstor sets itself",
			Cause:   key + " records what blockstor did to this definition, and is read back to decide what to do next",
			Correc:  "drop " + key + " from the definition's props",
		}})

		return false
	}

	err := s.validateRDLayerStackOnCreate(r.Context(), body, rd)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())

		return false
	}

	// Bug 134: when the caller pinned a resource group by name
	// (`linstor rd c <rd> --resource-group <rg>` lands as
	// `resource_definition.resource_group_name`), the RG must
	// already exist. Without this gate the RD persisted with a
	// dangling RG reference; downstream rg-inherited operations
	// then silently fell back to DfltRscGrp (or errored on later
	// reads) and the operator's only feedback was "SUCCESS" on the
	// create. Mirrors Bug 118's pool-existence gate — 404 + LINSTOR
	// envelope naming the missing RG. Empty name is left for
	// ensureDefaultRGAssignment to handle (DfltRscGrp fallback).
	return s.refuseRDCreateOnUnknownRG(w, r, rd)
}

// refuseRDCreateOnUnknownRG is Bug 134's gate. When the caller pinned
// a resource group by name on RD create, the RG must already exist —
// otherwise the RD persisted with a dangling RG reference and the
// downstream rg-inherited reads silently fell back to DfltRscGrp.
// Empty `ResourceGroupName` is left to ensureDefaultRGAssignment for
// the DfltRscGrp fallback (the caller didn't pick an RG, so there's
// no name to validate). Mirrors Bug 118's pool-existence gate shape —
// 404 + LINSTOR envelope naming the missing RG. Returns true when the
// caller may proceed, false when the HTTP error has already been
// written.
func (s *Server) refuseRDCreateOnUnknownRG(w http.ResponseWriter, r *http.Request, rd *apiv1.ResourceDefinition) bool {
	found, err := s.lookupPinnedRG(r.Context(), rd.ResourceGroupName)
	if err != nil {
		writeStoreError(w, err)

		return false
	}

	if !found {
		writeError(w, http.StatusNotFound, unknownRGMessage(rd.ResourceGroupName))

		return false
	}

	return true
}

// lookupPinnedRG resolves a resource group a caller pinned by name. found is
// false with a nil error when the group simply is not there; a non-nil error
// is a store failure, which is a different answer and deserves a different
// response.
//
// CreateVolume hot path: linstor-csi ensures the StorageClass's RG (POST
// /v1/resource-groups) and POSTs the RD referencing it back-to-back; the
// local informer cache may not have observed the RG write yet. Retrying the
// NotFound under the standard budget keeps the Bug 134 gate from refusing a
// perfectly valid create — see pkg/rest/cache_retry.go. A real typo still
// comes back unknown once the budget is spent.
//
// The empty name means the caller pinned no group, which is not an error on
// any of the endpoints that ask.
func (s *Server) lookupPinnedRG(ctx context.Context, rgName string) (bool, error) {
	if rgName == "" {
		return true, nil
	}

	_, err := getRGWithCacheRetry(ctx, s.Store, rgName)
	if err == nil {
		return true, nil
	}

	if errors.Is(err, store.ErrNotFound) {
		return false, nil
	}

	return false, err
}

// unknownRGMessage is the single wording for a pinned group that is not
// there, so an operator reads the same correction whichever endpoint refused
// them for it.
func unknownRGMessage(rgName string) string {
	return "resource group '" + rgName +
		"' not found: create the resource group first with " +
		"`linstor rg c <name>` or pass a valid existing " +
		"resource group name"
}

// refuseRDUpdateOnUnknownRG is Bug 372's gate, the symmetric pair to
// refuseRDCreateOnUnknownRG. Pre-fix `PUT /v1/resource-definitions/
// {rd}` with a `resource_group` / `resource_group_name` /
// `dst_rsc_grp` value naming a non-existent RG returned 200 +
// "resource definition modified" and silently stamped the bogus name
// onto `RD.Spec.ResourceGroupName`. The RD then lived on with a
// dangling reference: `linstor rd l` rendered fine, but the placer's
// Controller→RG→RD prop-inheritance walk silently dropped the RG
// tier, breaking auto-place, auto-diskful, place_count observability,
// and rebalance scheduling.
//
// Reuses refuseRDCreateOnUnknownRG since the gate semantics are
// identical — the wire envelope wording stays uniform across create
// and modify.
//
// Skip the gate when `rgChange` equals the RD's current
// ResourceGroupName: Bug 163's GET→jq→PUT round-trip echoes the
// stored RG name back unchanged, and the well-known `DfltRscGrp` is
// lazily-created (ensureDefaultRGAssignment on RD create) — an
// existing RD may legitimately reference an RG name that `Get`
// surfaces as ErrNotFound during the round-trip window. A no-op
// stamp must never refuse; only a real move to a fresh name does.
//
// Empty `rgChange` (the canonical `rd set-property` shape that
// doesn't touch the RG link) bypasses the gate entirely — the
// downstream merge leaves ResourceGroupName alone.
//
// Returns true when the caller may proceed; false when the HTTP
// error has already been written.
func (s *Server) refuseRDUpdateOnUnknownRG(w http.ResponseWriter, r *http.Request, rdName, rgChange string) bool {
	if rgChange == "" {
		return true
	}

	current, getErr := s.Store.ResourceDefinitions().Get(r.Context(), rdName)
	if getErr == nil && naming.Same(current.ResourceGroupName, rgChange) {
		return true
	}

	probe := apiv1.ResourceDefinition{ResourceGroupName: rgChange}

	return s.refuseRDCreateOnUnknownRG(w, r, &probe)
}

// DefaultResourceGroupName is the well-known RG every RD falls into
// when the caller didn't pin one. Matches upstream LINSTOR's
// `DfltRscGrp` literal so golinstor / linstor-csi callers that walk
// rd → rg discovery see the expected name.
const DefaultResourceGroupName = "DfltRscGrp"

// ensureDefaultRGAssignment sets rd.ResourceGroupName to the default
// when the caller didn't supply one, and lazily creates the
// well-known RG on first use. An explicit caller-supplied RG is left
// alone (existence is the caller's concern — matches upstream's
// "RD-create doesn't validate RG existence at the wire layer").
// Idempotent across concurrent RD-create races: ErrAlreadyExists from
// the RG-create path is swallowed.
func (s *Server) ensureDefaultRGAssignment(ctx context.Context, rd *apiv1.ResourceDefinition) error {
	if rd.ResourceGroupName != "" {
		return nil
	}

	rd.ResourceGroupName = DefaultResourceGroupName

	_, err := s.Store.ResourceGroups().Get(ctx, DefaultResourceGroupName)
	if err == nil {
		return nil
	}

	if !errors.Is(err, store.ErrNotFound) {
		return err //nolint:wrapcheck // surfaced via writeStoreError
	}

	// Description left empty to match upstream LINSTOR's auto-created
	// `DfltRscGrp` verbatim (Bug 57). Upstream's `linstor rg l` shows an
	// empty Description column for this RG; tools and runbooks compare
	// the full row byte-for-byte, so any "helpful" prose here diverges
	// from canonical wire output.
	defaultRG := apiv1.ResourceGroup{
		Name: DefaultResourceGroupName,
	}

	err = s.Store.ResourceGroups().Create(ctx, &defaultRG)
	if err != nil && !errors.Is(err, store.ErrAlreadyExists) {
		return err //nolint:wrapcheck // surfaced via writeStoreError
	}

	return nil
}

// inheritLayerStackFromRG copies the parent RG's SelectFilter.LayerStack
// onto the RD when the RD itself didn't carry one. Caller-supplied
// rd.LayerStack wins (explicit > inherited). The result is stamped onto
// the stored RD so a later `linstor rg modify` that flips the parent's
// LayerStack does NOT retroactively re-layer existing RDs — "sticky at
// create time", just like upstream LINSTOR's behaviour. The satellite
// reads only the stamped value and never resolves through the group.
//
// NotFound on the parent RG is swallowed: the lazily-created DfltRscGrp
// in ensureDefaultRGAssignment may race with this lookup on a sibling
// apiserver replica, and the default RG carries no SelectFilter anyway.
// An RD left empty here, or created outside REST, is pinned by the
// controller (ResourceDefinitionReconciler.pinLayerStack) before the
// satellite builds anything for it.
func (s *Server) inheritLayerStackFromRG(ctx context.Context, rd *apiv1.ResourceDefinition) error {
	if len(rd.LayerStack) > 0 {
		return nil
	}

	if rd.ResourceGroupName == "" {
		return nil
	}

	rg, err := s.Store.ResourceGroups().Get(ctx, rd.ResourceGroupName)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil
		}

		return err //nolint:wrapcheck // surfaced via writeStoreError
	}

	if len(rg.SelectFilter.LayerStack) == 0 {
		return nil
	}

	rd.LayerStack = append([]string(nil), rg.SelectFilter.LayerStack...)

	return nil
}

// seedAutoQuorumDefaults stamps the upstream LINSTOR auto-quorum
// policy (`auto-quorum=majority` + `on-no-quorum=suspend-io`) onto a
// fresh RD's Props bag when the operator didn't pin one explicitly.
// Bug 262 fix.
//
// Operator-supplied values win — silently overriding an explicit
// `disabled` / `io-error` would re-introduce the silent-quorum
// surface from the other direction (the operator's manual quorum
// policy is load-bearing for split-brain handling).
//
// Stamped on RD create rather than RG create so the invariant holds
// for RDs spawned against pre-existing RGs that don't carry the
// prop, RDs created via the rd-spawn-from-rg path, and the
// linstor-csi CreateVolume hot path — every RD-create entry lands
// through handleRDCreate.
func seedAutoQuorumDefaults(rd *apiv1.ResourceDefinition) {
	if rd.Props == nil {
		rd.Props = map[string]string{}
	}

	const (
		autoQuorumKey  = "DrbdOptions/auto-quorum"
		onNoQuorumKey  = "DrbdOptions/Resource/on-no-quorum"
		defaultPolicy  = "majority"
		defaultOnNoneQ = "suspend-io"
	)

	if _, present := rd.Props[autoQuorumKey]; !present {
		rd.Props[autoQuorumKey] = defaultPolicy
	}

	if _, present := rd.Props[onNoQuorumKey]; !present {
		rd.Props[onNoQuorumKey] = defaultOnNoneQ
	}
}

// layerListField is the wire name of the layer stack, used where the value is
// reported back to the caller rather than decoded.
const layerListField = "layer_list"

// mergeRDCreateLayerInputs reconciles the three wire shapes
// `POST /v1/resource-definitions` accepts for the layer
// composition:
//
//  1. body.LayerList — top-level `layer_list` field. Golinstor SDK
//     and several non-python HTTP clients populate this (the v2
//     operator-poke report's Bug 116 reproducer landed here).
//  2. rd.LayerStack — nested `resource_definition.layer_stack`.
//     The OpenAPI ResourceDefinition.layer_stack field; used by
//     RG-spawn and raw HTTP clients.
//  3. rd.LayerData — nested `resource_definition.layer_data`. The
//     python-linstor CLI's `--layer-list ...` wire shape (Bug 95).
//
// Precedence: if multiple non-empty inputs disagree, the request is
// AMBIGUOUS → 400. If they agree (or only one is set), the merged
// view lands on `rd.LayerStack` so every downstream consumer (the
// validator, the LUKS-prereq gate, the RG-stack inheritance helper,
// and `wireToCRDRDSpec`) sees the same canonical slice.
//
// Bug 116 root cause: pre-fix, `body.LayerList` was silently dropped
// (no struct field on `ResourceDefinitionCreate`) and the LUKS gate
// ran against an empty `rd.LayerStack`, so any non-python client
// that posts `{"resource_definition": {"name": "X"}, "layer_list":
// ["DRBD","LUKS","STORAGE"]}` got an unencrypted RD silently.
func mergeRDCreateLayerInputs(body *apiv1.ResourceDefinitionCreate, rd *apiv1.ResourceDefinition) error {
	// `layer_data` only enters the merge after we project it down to
	// the bare string list; the validator + LUKS gate read a flat
	// stack, not the LayerData tree.
	fromLayerData := layerStackFromLayerData(rd.LayerData)

	views := []rdLayerInputView{
		{label: layerListField, stack: body.LayerList},
		{label: "resource_definition.layer_stack", stack: rd.LayerStack},
		{label: "resource_definition.layer_data", stack: fromLayerData},
	}

	var (
		picked    []string
		pickedLbl string
	)

	for _, view := range views {
		if len(view.stack) == 0 {
			continue
		}

		if picked == nil {
			picked = view.stack
			pickedLbl = view.label

			continue
		}

		if !layerStacksEqual(picked, view.stack) {
			return errors.Wrapf(ErrAmbiguousRDLayerInputs,
				"%s=%v conflicts with %s=%v",
				pickedLbl, picked, view.label, view.stack)
		}
	}

	if picked != nil {
		rd.LayerStack = append([]string(nil), picked...)
	}

	return nil
}

// rdLayerInputView is one of the three wire shapes the RD-create
// handler accepts for the layer composition. Lifted out of
// mergeRDCreateLayerInputs as a named type so the closure scope
// stays simple and varnamelen-friendly.
type rdLayerInputView struct {
	label string
	stack []string
}

// ErrAmbiguousRDLayerInputs is the static sentinel surfaced as a
// 400 when an RD-create body carries conflicting non-empty values
// across `layer_list` / `resource_definition.layer_stack` /
// `resource_definition.layer_data`. Sentinel-shaped so callers
// (and the test suite) can errors.Is-detect the class without
// scraping the message; the wrapper carries the field names.
var ErrAmbiguousRDLayerInputs = errors.New(
	"ambiguous resource definition create: pass a single layer composition " +
		"(one of layer_list, resource_definition.layer_stack, " +
		"resource_definition.layer_data) or ensure all populated fields agree")

// layerStacksEqual compares two flat layer slices element-wise.
// nil and empty are equivalent (both → "no opinion at this rung",
// already filtered upstream); non-empty slices must agree on both
// length and order.
func layerStacksEqual(left, right []string) bool {
	if len(left) != len(right) {
		return false
	}

	for i := range left {
		if left[i] != right[i] {
			return false
		}
	}

	return true
}

// validateRDLayerStackOnCreate is the wire-boundary layer-validation
// fan-in for `handleRDCreate`. It merges the top-level `layer_list`
// (Bug 116) plus the nested `resource_definition.layer_stack` and
// `resource_definition.layer_data` (Bug 95) views onto the canonical
// `rd.LayerStack`, runs the structural validator (allowlist +
// ordering rules), then enforces the LUKS-prereq gate. All three
// errors surface as a single 400 by the caller — no intermediate
// writes happen until the store-side cascade kicks in.
//
// Returns nil for the happy path.
func (s *Server) validateRDLayerStackOnCreate(ctx context.Context, body *apiv1.ResourceDefinitionCreate, rd *apiv1.ResourceDefinition) error {
	err := mergeRDCreateLayerInputs(body, rd)
	if err != nil {
		return err
	}

	err = canonicalizeLayerStack(&rd.LayerStack)
	if err != nil {
		return err
	}

	// Bug 95: refuse to create a LUKS-stacked RD when no encryption
	// passphrase has been set on the controller scope. Without the
	// passphrase the satellite's LUKS layer has no key material to
	// seed `cryptsetup luksFormat` with, so the previous behaviour
	// (silently dropping LUKS at the projection edge) hid the
	// misconfiguration as plaintext-on-DRBD.
	return s.refuseLUKSWithoutPassphrase(ctx, rd.LayerStack)
}

// normaliseLayerStackFromLayerData mirrors the python-linstor CLI's
// RD-create wire shape onto our internal canonical view.
//
// layerStackFromLayerData walks the wire `layer_data` array — a
// flat list of `{type: ...}` entries the python-linstor CLI sends on
// `rd c --layer-list ...` — and projects it down to the
// `["DRBD","LUKS","STORAGE"]` string slice the rest of the create
// path operates on. Empty input → empty output (caller falls through
// to the validator's "empty → default" rule).
func layerStackFromLayerData(data []apiv1.ResourceLayer) []string {
	if len(data) == 0 {
		return nil
	}

	out := make([]string, 0, len(data))

	for _, layer := range data {
		if layer.Type == "" {
			continue
		}

		out = append(out, layer.Type)
	}

	return out
}

// ErrLUKSRequiresPassphrase is the static sentinel surfaced as a 400
// when an RD-create body asks for a LUKS layer but the cluster has
// no master passphrase in the encryption Secret.
// Sentinel-shaped to match the layer-validation style; the handler
// wraps it with the human-readable remediation hint.
var ErrLUKSRequiresPassphrase = errors.New(
	"LUKS layer requires the cluster master passphrase to be set first")

// refuseLUKSWithoutPassphrase rejects an RD-create whose LayerStack
// includes LUKS when the cluster has no keyring (Bug 95): no replica
// could get a password, and the operator should see the missing
// prerequisite at once instead of replicas that never come up. A locked
// keyring is not refused; replicas wait for it, as they do under
// LINSTOR.
//
// Falls through (nil) when the controller client is unconfigured —
// the test-only code paths that build a Server without a Client
// can't read the Secrets anyway. The k8s-deployed apiserver always has
// a real client wired.
func (s *Server) refuseLUKSWithoutPassphrase(ctx context.Context, layers []string) error {
	if !apiv1.LayerInStack(layers, apiv1.LayerKindLUKS) {
		return nil
	}

	if s.Client == nil {
		return nil
	}

	status, err := s.encryptionStatus(ctx)
	if err != nil {
		return errors.Wrap(err, "read the keyring for the LUKS prerequisite check")
	}

	if status.State != passphrase.StateUnset {
		return nil
	}

	return errors.Wrap(ErrLUKSRequiresPassphrase,
		"run `linstor encryption create-passphrase`, or name a passphrase Secret in the ControllerConfig, "+
			"before creating a LUKS-layered RD")
}

// resourceDefinitionModifyBody is the shape upstream golinstor sends
// on `PUT /v1/resource-definitions/{rd}` — driven by `linstor rd
// set-property`, `linstor rd modify --resource-group`, and similar
// CLI subcommands. Top-level fields are the modify delta, not the
// full RD spec; the bare RD wire shape doesn't carry these
// modify-only keys.
type resourceDefinitionModifyBody struct {
	OverrideProps    map[string]string `json:"override_props,omitempty"`
	DeleteProps      []string          `json:"delete_props,omitempty"`
	DeleteNamespaces []string          `json:"delete_namespaces,omitempty"`
	DrbdPeerSlots    int32             `json:"drbd_peer_slots,omitempty"`
	DrbdPort         int32             `json:"drbd_port,omitempty"`
	// resource_group: upstream linstor CLI's `rd modify --resource-group`
	// (matches golinstor `ResourceDefinitionCreate.ResourceGroup`).
	ResourceGroup string `json:"resource_group,omitempty"`
	// resource_group_name: legacy callers that PUT the full RD shape
	// instead of the modify envelope (matches the read-side
	// `ResourceDefinition` wire field). Accept both — first non-empty wins.
	ResourceGroupName string `json:"resource_group_name,omitempty"`
	// Bug 232: after Bug 222 bumped the wire-advertised rest_api_version
	// to 1.27.0, python-linstor's `_require_version()` gates open up
	// the `--dst-rsc-grp` / `--force-mv-rsc-grp` arguments on the
	// `rd modify` and `rd move` CLI paths. Upstream's JsonGenTypes
	// uses these same names for the BackupRestore / BackupShip /
	// BackupSchedule schemas; python-linstor reuses the spelling for
	// the RD-modify body when sending the cross-RG-move intent.
	// Pre-fix the DisallowUnknownFields decoder rejects them as 400
	// + "unknown field" and the CLI crashes on the malformed envelope.
	//
	// `dst_rsc_grp` is wired through as a `resource_group`-equivalent
	// alias — when non-empty it updates RD.Spec.ResourceGroupName,
	// matching the existing `resource_group` / `resource_group_name`
	// fields (first non-empty wins, see handleRDUpdate).
	//
	// `force_mv_rsc_grp` is accepted-and-no-op. Upstream's purpose is
	// to bypass the BalanceResourceTask safety check when moving an
	// RD with replicas across RGs; blockstor's reconciler-driven
	// placement doesn't run that BalanceResourceTask today, so the
	// flag has no behaviour to gate.
	// TODO(bug-232-followup): if/when blockstor grows a cross-RG
	// rebalance safety guard, key it off this flag.
	DstRscGrp     string `json:"dst_rsc_grp,omitempty"`
	ForceMvRscGrp bool   `json:"force_mv_rsc_grp,omitempty"`

	// Bug 161 (DisallowUnknownFields): the legacy "PUT the full
	// ResourceDefinition read-side shape" wire convention is still
	// in use — golinstor (older versions), home-grown clients, and
	// the existing test suite all marshal `apiv1.ResourceDefinition`
	// verbatim and PUT it here. Accept the full set of read-side
	// keys so DisallowUnknownFields doesn't break that contract.
	// The path's `{rd}` segment remains authoritative for the target,
	// and only the modify-shaped fields above drive the merge — the
	// fields below are informational and ignored by mergeRDPatch.
	//
	// Bug 163 (DisallowUnknownFields, P0): operators piping
	// `curl GET /v1/resource-definitions/{rd} | curl PUT @-` need
	// every read-side key the GET emits to be tolerated on PUT.
	// `effective_props` (computed Controller→RG→RD merge) and
	// `volume_definitions` (inline VD list on
	// `?with_volume_definitions=true`) round-trip through here as
	// read-only metadata — informational on write, ignored by
	// the merge.
	Name              string                    `json:"name,omitempty"`
	ExternalName      string                    `json:"external_name,omitempty"`
	Props             map[string]string         `json:"props,omitempty"`
	Annotations       map[string]string         `json:"annotations,omitempty"`
	Flags             []string                  `json:"flags,omitempty"`
	LayerData         []apiv1.ResourceLayer     `json:"layer_data,omitempty"`
	LayerStack        []string                  `json:"layer_stack,omitempty"`
	UUID              string                    `json:"uuid,omitempty"`
	EffectiveProps    apiv1.EffectiveProperties `json:"effective_props,omitempty"`
	VolumeDefinitions []apiv1.VolumeDefinition  `json:"volume_definitions,omitempty"`
}

func (s *Server) handleRDUpdate(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("rd")

	var patch resourceDefinitionModifyBody

	if !decodeJSON(w, r, &patch) {
		return
	}

	// Bug 167: refuse RD-modify bodies carrying a flag string outside
	// the documented upstream LINSTOR enum. The legacy "PUT the full
	// ResourceDefinition read-side shape" wire convention (Bug 161) is
	// still in use; without this gate a stray `flags` value sneaks
	// through the merge and the phantom flag persists on the CRD.
	flagErr := validateResourceDefinitionFlags(patch.Flags)
	if flagErr != nil {
		writeError(w, http.StatusBadRequest, flagErr.Error())

		return
	}

	// PUT semantics for the upstream linstor CLI's `rd set-property`
	// are MERGE, not REPLACE — golinstor sends only the override_props
	// / delete_props delta and expects the rest of the RD spec to be
	// preserved. A naïve Decode(&fullRD) + Update wipes the whole
	// spec (VolumeDefinitions vanish, the resource reconciler can't
	// spawn replicas, the cluster stalls). Bug 204b: route through
	// PatchResourceDefinitionSpec so the override / delete delta is
	// re-applied to the freshly-fetched RD on every retry — the
	// previous `Get → mutate → Update` path's retry loop replayed the
	// caller's stale wire snapshot and silently lost concurrent
	// disjoint writes from racing drbd-passphrase / autoplace /
	// r-conn paths.
	rgChange := patch.ResourceGroup
	if rgChange == "" {
		rgChange = patch.ResourceGroupName
	}
	// Bug 232: `dst_rsc_grp` is python-linstor 1.27.0's third spelling
	// for the same cross-RG-move intent (see resourceDefinitionModifyBody
	// docstring). First non-empty wins so the existing
	// `resource_group` / `resource_group_name` callers keep their
	// precedence; `dst_rsc_grp` is the fallback when the operator goes
	// through the `--dst-rsc-grp` CLI flag.
	if rgChange == "" {
		rgChange = patch.DstRscGrp
	}

	// Bug 372 (P1): refuse rgChange that names a non-existent RG. See
	// refuseRDUpdateOnUnknownRG below for the full rationale.
	if !s.refuseRDUpdateOnUnknownRG(w, r, name, rgChange) {
		return
	}

	if s.refuseOwnedPropEdits(w, r, name, &patch) {
		return
	}

	if !s.refuseRDPeerSlotsModify(w, r, name, patch.DrbdPeerSlots) {
		return
	}

	err := s.Store.ResourceDefinitions().PatchResourceDefinitionSpec(r.Context(), name,
		func(rd *apiv1.ResourceDefinition) error { return applyRDModify(rd, &patch, rgChange) })
	if errors.Is(err, store.ErrRollbackStepMarkKept) {
		writeJSON(w, http.StatusBadRequest, []apiv1.APICallRc{{
			RetCode: apiCallRcError,
			Message: "resource definition '" + name + "': " + store.ErrRollbackStepMarkKept.Error(),
			Correc:  "delete '" + name + "' by hand",
		}})

		return
	}

	if err != nil {
		writeStoreError(w, err)

		return
	}

	writeJSON(w, http.StatusOK, []apiv1.APICallRc{{
		RetCode: maskInfo,
		Message: "resource definition modified: " + name,
	}})
}

// refuseOwnedPropEdits answers a modify that edits the props blockstor owns on
// a definition and reports whether it did.
func (s *Server) refuseOwnedPropEdits(
	w http.ResponseWriter, r *http.Request, name string, patch *resourceDefinitionModifyBody,
) bool {
	// The props blockstor writes to record what a definition is, and reads
	// back to decide what to do with it, are not the caller's to edit: a
	// delete_namespaces of "Blockstor" mid-restore took the adoption mark
	// with it, and a creator's rollback then reaped a definition a retry had
	// already answered for. The clone door refuses the same edits.
	if refuseServerOwnedModify(w, name, patch) {
		return true
	}

	if refuseRetiredTenantKeyProp(w, "resource definition '"+name+"'", patch.OverrideProps) ||
		refuseUnwhitelistedProps(w, propwhitelist.ResourceDefinition, patch.OverrideProps) {
		return true
	}

	if store.DeletesRestoreMarker(patch.OverrideProps, patch.DeleteProps) {
		err := store.RestoreMarkerClearRefusal(r.Context(), s.Store, name)
		if errors.Is(err, store.ErrRestoreUnfinished) {
			writeJSON(w, http.StatusBadRequest, []apiv1.APICallRc{{
				RetCode: apiCallRcError,
				Message: "resource definition '" + name + "': " + err.Error(),
				Cause:   store.RestoreFromSnapshotProp + " is what makes the satellite restore a volume from the snapshot",
				Correc:  "finish the restore, then delete " + store.RestoreFromSnapshotProp,
			}})

			return true
		}

		if err != nil {
			writeStoreError(w, err)

			return true
		}
	}

	return false
}

// refuseServerOwnedModify answers an `rd modify` that would edit a prop
// blockstor sets itself; see store.ServerOwnedPropEditByOperator. True means
// the refusal has been written.
func refuseServerOwnedModify(w http.ResponseWriter, name string, patch *resourceDefinitionModifyBody) bool {
	key := store.ServerOwnedPropEditByOperator(patch.OverrideProps, patch.DeleteProps, patch.DeleteNamespaces)
	if key == "" {
		return false
	}

	writeJSON(w, http.StatusBadRequest, []apiv1.APICallRc{{
		RetCode: apiCallRcError,
		Message: "resource definition '" + name + "': the prop edits would change " + key +
			", which blockstor sets itself",
		Cause:  key + " records what blockstor did to this definition, and is read back to decide what to do next",
		Correc: "drop " + key + " from override_props, delete_props and delete_namespaces",
	}})

	return true
}

// applyRDModify applies an `rd modify` body to the definition inside its
// patch.
func applyRDModify(rd *apiv1.ResourceDefinition, patch *resourceDefinitionModifyBody, rgChange string) error {
	// Corner-case B5 / I1: shared property-modify core — an empty
	// override value deletes the key (upstream `set-property KEY ""`
	// = delete-property), matching the RG path and the UG9 NOTE.
	before := maps.Clone(rd.Props)

	rd.Props = applyPropsModify(rd.Props, patch.OverrideProps, patch.DeleteProps)

	// The body declares delete_namespaces, so it is honoured rather than
	// accepted and dropped: answering 200 for an edit that did not happen
	// is the reason the clone paths refuse what they cannot honour.
	deletePropNamespaces(rd.Props, patch.DeleteNamespaces)

	// Judged against the mark the definition holds now, inside the patch:
	// only a mark over a definition the rollback left whole is the
	// operator's to clear; see store.RollbackMarkClearRefusal.
	err := store.RollbackMarkClearRefusal(before, rd.Props)
	if err != nil {
		return err //nolint:wrapcheck // answered as a 400 by the caller
	}

	if rgChange != "" {
		rd.ResourceGroupName = rgChange
	}

	// The count new replicas get; the replicas already there keep the
	// one their metadata was created with, as in LINSTOR.
	if patch.DrbdPeerSlots > 0 {
		rd.PeerSlots = patch.DrbdPeerSlots
	}

	return nil
}

// refuseRDPeerSlotsModify answers an `rd modify --peer-slots` LINSTOR
// refuses: a count no superblock holds, or one too low for the replicas
// with a disk the definition already has, keeping a slot for one more
// (drbd.CheckPeerSlotCount). True means the caller may go on.
func (s *Server) refuseRDPeerSlotsModify(w http.ResponseWriter, r *http.Request, name string, peerSlots int32) bool {
	if peerSlots == 0 {
		return true
	}

	err := drbd.ValidatePeerSlots(int64(peerSlots))
	if err != nil {
		writeStoreError(w, err)

		return false
	}

	replicas, err := s.Store.Resources().ListByDefinition(r.Context(), name)
	if err != nil {
		writeStoreError(w, err)

		return false
	}

	diskful := 0

	for i := range replicas {
		if !isDisklessReplica(&replicas[i]) {
			diskful++
		}
	}

	err = drbd.CheckPeerSlotCount(int(peerSlots), diskful)
	if err != nil {
		writeStoreError(w, errors.Wrapf(err, "resource definition %q", name))

		return false
	}

	return true
}

// markAndCascadeRDDelete flags the definition DELETE and stamps the
// delete on every child replica, the order handleRDDelete relies on.
func (s *Server) markAndCascadeRDDelete(ctx context.Context, name string) error {
	err := store.MarkDefinitionDeleting(ctx, s.Store, name)
	if err != nil {
		return err //nolint:wrapcheck // the caller maps store errors to REST codes
	}

	return s.cascadeDeleteResources(ctx, name)
}

// handleRDDelete drops an RD plus cascades the per-replica teardown.
//
// Idempotent on NotFound (Bug 56 sibling): CSI spec § DeleteVolume
// mandates idempotence at the volume layer, and an RD whose last
// child finished its finalizer drain may already be gone by the time
// a retry arrives. Folding the missing RD into a 200 + warn-mask
// envelope keeps the retry loop short and matches the same upstream
// "WARNING: … not found." exit 0 shape applied to resource delete.
func (s *Server) handleRDDelete(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("rd")

	// Scenario 4.W11: refuse the delete if any Snapshot still hangs
	// off this RD. Upstream LINSTOR's CtrlRscDfnDeleteApiCallHandler.
	// ensureNoSnapDfns raises FAIL_EXISTS_SNAPSHOT_DFN on the same
	// input with `"Cannot delete <rd> because it has snapshots."`;
	// the operator drops the snapshots first, then retries.
	//
	// Must run BEFORE cascadeDeleteResources — once the cascade
	// stamps DeletionTimestamp on every replica, a failed RD-delete
	// leaves the cluster half-torn-down (children gone, parent
	// kept, snapshots orphaned) which no retry can reconcile.
	if !s.rdHasNoSnapshots(w, r, name) {
		return
	}

	answer, err := s.deleteDefinitionData(r.Context(), name)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			writeJSON(w, http.StatusOK, []apiv1.APICallRc{{
				RetCode: warnRDNotFound,
				Message: "resource definition already absent: " + name,
			}})

			return
		}

		writeStoreError(w, err)

		return
	}

	writeJSON(w, http.StatusOK, answer)
}

// deleteDefinitionData deletes a resource definition whose snapshots the
// caller has already ruled out: its replicas, then the definition, then
// what a racing snapshot or the definition's own clone left behind. It
// answers the response entries, or an error wrapping store.ErrNotFound
// when the definition is already gone.
func (s *Server) deleteDefinitionData(ctx context.Context, name string) ([]apiv1.APICallRc, error) {
	// Read before the delete, used after it: the definition's own props
	// are the only record of the internal snapshot a clone left on its
	// source.
	clonedFrom, err := store.OwnedCloneSnapshot(ctx, s.Store, name)
	if err != nil {
		return nil, errors.Wrapf(err, "read the clone snapshot %s holds", name)
	}

	// Cascade the delete to all child Resource replicas BEFORE
	// dropping the RD itself. Without this, child Resources are
	// orphaned: no DeletionTimestamp is ever stamped on them, the
	// satellite reconciler's finalizer chain never fires, and
	// `drbdadm down` never runs — leaving DRBD kernel state
	// (minors, ports, peer entries) live on every satellite. The
	// next RD-create with the same name then collides with a
	// stale port (.res) or sees a half-configured peer.
	//
	// Upstream LINSTOR does this server-side too: deleting an RD
	// flags the RD with DELETE, then walks Resources and stamps
	// DELETE on each. The satellite drives the teardown from
	// there. Our equivalent is: the RD is flagged DELETE first
	// (store.MarkDefinitionDeleting, which keeps the tiebreaker
	// reconciler off it and lifts the mid-sync replica guard), then
	// per-child Resources().Delete() stamps DeletionTimestamp on the
	// CRD; the satellite's
	// existing `blockstor.org/satellite-resource`
	// finalizer then drains DRBD before the apiserver removes
	// the object.
	err = s.markAndCascadeRDDelete(ctx, name)
	if err != nil {
		return nil, err
	}

	err = s.Store.ResourceDefinitions().Delete(ctx, name)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			// Bug 124: even on the idempotent-no-op branch, drain the
			// local cache. A retry-of-a-prior-success path can land
			// here on a sibling replica whose informer cache still
			// has the RD; the user expects the follow-up `r l` to
			// reflect the (already-committed) deletion.
			s.waitForRDDeletionVisible(ctx, name)
		}

		//nolint:wrapcheck // the caller tells ErrNotFound from the rest
		return nil, err
	}

	// Bug 180 post-Delete snapshot sweep — symmetric close of the
	// snap-create / rd-delete TOCTOU window. The pre-walk
	// refused on a non-empty snapshot set, but the walk and the
	// final Delete are not atomic: a concurrent
	// `linstor s c <rd> <snap>` can slip between the snapshot
	// pre-walk and the RD-Delete and land its Snapshots().Create()
	// in the window. The snap-create side's post-write re-Get
	// closes one half of the race (it sees the now-deleted RD and
	// rolls back its own row); this sweep closes the other half
	// where the snap-c's re-Get observed the RD still alive
	// (rd-d's Delete hadn't fired yet). After our own Delete
	// committed, mop up any snapshot rows that slipped through the
	// pre-walk so no orphan survives. Mirrors Bug 174's two-sided
	// close: either ordering yields a clean cluster.
	s.sweepOrphanSnapshotsAfterRDDelete(ctx, name)

	// And the internal snapshot the clone of this definition took on its
	// SOURCE. Nothing else reaps it: the operator-facing snapshot doors
	// and the auto-snapshot reaper are all driven by a name or a label
	// this one never carries, so it outlived the target it was taken for
	// and left the source undeletable through this very handler, which
	// refuses a definition that has snapshots.
	reaped := reapClonedSnapshot(ctx, s.Store, name, clonedFrom)

	// Bug 124: block the response until the local informer cache has
	// observed the RD + child Resource deletions. Without this gate,
	// `linstor rd d <rd>` returns SUCCESS and the very next
	// `linstor r l` shows phantom rows for 5–30 s until the cache
	// catches up on its watch stream. See pkg/rest/cache_invalidation.go.
	// Before that, the reachable satellites tear their replicas down, as
	// LINSTOR waits for them, so a create of the same name that follows
	// is not refused over them (waitForOnlineReplicasDrained).
	converged := s.waitForRDTeardown(ctx, name)

	answer := []apiv1.APICallRc{{
		RetCode: maskInfo,
		Message: "resource definition deleted: " + name,
	}}
	if !converged {
		if pending := s.replicasStillDeleting(ctx, name); len(pending) > 0 {
			answer = append(answer, deleteInProgress(name, pending))
		}
	}

	if reaped != nil {
		answer = append(answer, *reaped)
	}

	return answer, nil
}

// rdHasNoSnapshots is handleRDDelete's pre-walk: it refuses, and answers
// false, while any Snapshot still hangs off the definition.
func (s *Server) rdHasNoSnapshots(w http.ResponseWriter, r *http.Request, name string) bool {
	// Uncached: a snapshot that raced the delete and has not reached the
	// informer is exactly the one this refusal exists for.
	snaps, err := s.Store.Snapshots().ListByDefinitionUncached(r.Context(), name)
	if err != nil && !errors.Is(err, store.ErrNotFound) {
		writeStoreError(w, err)

		return false
	}

	if len(snaps) > 0 {
		refusal := apiv1.APICallRc{
			RetCode: apiCallRcError | apiCallRcFailExistsSnapshotDfn,
			Message: "Cannot delete resource definition '" + name + "' because it has snapshots.",
			ObjRefs: map[string]string{
				objRefRscDfn: name,
			},
		}

		// A snapshot a clone took for itself outlives the clone when its
		// reap was skipped or failed, and a repeated delete of the clone
		// cannot re-run it: the clone is already gone. This refusal is the
		// one place that still sees it, so it names it.
		left, leftErr := store.CloneSnapshotsLeftBehind(r.Context(), s.Store, snaps)
		if leftErr != nil {
			log.FromContext(r.Context()).V(1).Info("could not tell which snapshots clones left behind",
				"resourceDefinition", name, "error", leftErr.Error())
		} else if !left.Empty() {
			refusal.Cause, refusal.Correc = left.Explain(name)
		}

		writeJSON(w, http.StatusConflict, []apiv1.APICallRc{refusal})

		return false
	}

	return true
}

// reapClonedSnapshot drops the internal snapshot the deleted definition was
// cloned from, when the clone path stamped it as that definition's own; see
// store.ReapClonedSnapshot. It runs after the definition is deleted and
// before the answer goes out, bounded by the reap's own 30s budget.
//
// The delete stands whatever the reap does. A snapshot kept because another
// definition was restored from it, or one whose delete failed, stays visible
// in `linstor s l`, and the refusal a later delete of the source meets names
// it; the answer to this delete carries it as a warning, which is returned
// here, so the operator learns of it now rather than at that refusal.
func reapClonedSnapshot(ctx context.Context, st store.Store, rdName string, ref store.ClonedSnapshotRef) *apiv1.APICallRc {
	err := store.ReapClonedSnapshot(ctx, st, ref)
	if err == nil {
		return nil
	}

	log.FromContext(ctx).Info("internal clone snapshot kept",
		"resourceDefinition", rdName, "source", ref.Source, "snapshot", ref.Snapshot, "reason", err.Error())

	return &apiv1.APICallRc{
		RetCode: maskWarn,
		Message: "internal clone snapshot " + ref.Snapshot + " of " + ref.Source + " was kept: " +
			scrubImplDetails(err.Error()),
		Correc: "a later delete of " + ref.Source + " names what is still to be done about it",
	}
}

// sweepOrphanSnapshotsAfterRDDelete drops any Snapshot rows that
// raced past the pre-Delete `ensureNoSnapDfns` walk in handleRDDelete.
// Bug 180: a concurrent `linstor s c <rd> <snap>` can slip between
// the pre-walk and the final `ResourceDefinitions().Delete()` — the
// pre-walk sees an empty snapshot set, the racing snap-c persists
// its row, then we drop the RD. Without a sweep the snapshot
// survives as a Bug-180 orphan (parent RD gone, satellite can't
// address it).
//
// Best-effort: per-Snapshot Delete errors are logged but don't fail
// the rd-d response — the operator already saw the RD-delete success
// and a follow-up snapshot-not-found is the only observable
// anomaly. Mirrors Bug 174's post-Delete re-walk pattern (see
// rollbackNodeDeleteIfRaced / rollbackRGDeleteIfRaced) but in the
// "delete the racing dependent" direction rather than "restore the
// primary": there's no RD to restore (rd-d's success was a deliberate
// caller intent), so the right action is to mop up the orphan.
func (s *Server) sweepOrphanSnapshotsAfterRDDelete(ctx context.Context, rdName string) {
	leftovers, err := s.Store.Snapshots().ListByDefinitionUncached(ctx, rdName)
	if err != nil {
		// The sweep is best-effort, but silence here is not: the read that
		// failed is the one that finds the orphan, so a transient failure
		// leaves exactly the row this function exists to clear, and the
		// operator has already been told the delete succeeded. Whether the
		// mop-up ran is the one thing that would make them look.
		log.FromContext(ctx).WithName("rest").
			Error(err, "orphan-snapshot sweep skipped: a snapshot that raced the delete may survive",
				"resourceDefinition", rdName)

		return
	}

	if len(leftovers) == 0 {
		return
	}

	for i := range leftovers {
		_ = s.Store.Snapshots().Delete(ctx, rdName, leftovers[i].Name)
	}
}

// cascadeDeleteResources enumerates every Resource replica under the
// named RD and deletes them so the satellite's finalizer can drain
// DRBD state per-node. ErrNotFound from a per-child Delete is
// swallowed — a Resource that already vanished (race with another
// controller, or a previous partial cascade) shouldn't fail the
// whole RD-delete.
//
// Returns the first non-NotFound error so the caller can surface it
// via writeStoreError. A NotFound from the parent RD lookup is
// treated as "no children to cascade" (idempotent: re-running an
// RD-delete that already cleared its replicas must still let the
// final Store.ResourceDefinitions().Delete see its own NotFound and
// produce the right HTTP code).
//
// Bug 130: the simple single-pass enumerate-then-delete races the RD
// reconciler's auto-tiebreaker path. The reconciler takes its own
// snapshot of children via the Store and, on seeing 2 diskful + 0
// witness, Creates a fresh TIE_BREAKER Resource on a third node.
// If that Create lands between our List and the per-child Delete
// loop (or even AFTER the loop but BEFORE we drop the RD itself),
// the new witness is a phantom — its parent RD vanishes from under
// it and no follow-up reconcile can reap it (the reconciler's
// `Get(rd)` returns NotFound, so its enumerate-and-clean path bails).
//
// The mitigation is a bounded retry-until-empty loop: re-list after
// each pass, delete any newcomers, repeat until the list returns
// empty or the iteration cap fires. Combined with the controller-
// side `rdIsDeleting` guard (internal/controller/resourcedefinition_
// controller.go::ensureTiebreaker), this closes the race from both
// ends — the controller skips witness creation when the RD is being
// deleted, and the cascade reaps anything that slips through.
//
// The cap is intentionally low: every extra pass costs an apiserver
// round-trip, and a healthy controller stamps at most one witness per
// RD. Five passes covers the pathological case of every pass
// observing one late-landing row while still bounding the worst-
// case latency.
func (s *Server) cascadeDeleteResources(ctx context.Context, rdName string) error {
	//nolint:wrapcheck // surfaced via writeStoreError
	return store.CascadeDeleteResources(ctx, s.Store, rdName)
}
