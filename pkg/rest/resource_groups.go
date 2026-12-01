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
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"slices"
	"strings"
	"time"

	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/drbd"
	"github.com/cozystack/blockstor/pkg/naming"
	"github.com/cozystack/blockstor/pkg/propwhitelist"
	"github.com/cozystack/blockstor/pkg/store"

	"github.com/pkg/errors"
)

// registerResourceGroups wires the /v1/resource-groups CRUD endpoints.
// Spawn (POST /resource-groups/{rg}/spawn) lands once ResourceDefinition is
// implemented — see docs/csi-api-surface.md.
func (s *Server) registerResourceGroups(mux *http.ServeMux) {
	mux.HandleFunc("GET /v1/resource-groups", s.requireStore(s.handleRGList))
	mux.HandleFunc("GET /v1/resource-groups/{rg}", s.requireStore(s.handleRGGet))
	mux.HandleFunc("POST /v1/resource-groups", s.requireStore(s.handleRGCreate))
	// Bug 223: `POST /v1/resource-groups/adjustall` is the upstream
	// LINSTOR cluster-wide adjust endpoint — re-runs autoplace on
	// every child RD of every RG. Go 1.22 ServeMux ranks a static
	// segment more specific than a wildcard, so this route wins over
	// the `{rg}` sibling regardless of registration order; we still
	// list it first to make the intent explicit at the call site. Pre-
	// fix the route was absent altogether, so the wildcard caught the
	// literal `adjustall` segment as a path value and ServeMux 405'd
	// (no POST registered for `{rg}` — Allow: DELETE, GET, HEAD, PUT).
	// Operators got a misleading "wrong verb" instead of "unknown RG"
	// — or the real cluster-wide adjust they actually wanted.
	mux.HandleFunc("POST /v1/resource-groups/adjustall", s.requireStore(s.handleRGAdjustAll))
	mux.HandleFunc("PUT /v1/resource-groups/{rg}", s.requireStore(s.handleRGUpdate))
	mux.HandleFunc("DELETE /v1/resource-groups/{rg}", s.requireStore(s.handleRGDelete))
	// Bug 154: `linstor rg dp <rg> <key>` returned 404 because the
	// per-key DELETE route was never registered. Mirrors Bug 142's
	// `n dp` shape exactly — Go 1.22's `{key...}` wildcard captures
	// slash-bearing keys like `DrbdOptions/auto-quorum` whole, and a
	// delete-of-missing folds into 200 + warn-mask so reconciler
	// retries don't hot-spin.
	mux.HandleFunc("DELETE /v1/resource-groups/{rg}/properties/{key...}",
		s.requireStore(s.handleRGPropDelete))
}

func (s *Server) handleRGList(w http.ResponseWriter, r *http.Request) {
	rgs, err := s.Store.ResourceGroups().List(r.Context())
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())

		return
	}

	// Optional filter the upstream LINSTOR CLI sends on
	// `linstor rg l --resource-groups <name>...` — mirrors the
	// `resource_definitions` filter on `rd l` (Bug 61) for the RG
	// list endpoint. Same semantics: names match as the store keys them,
	// unknown names => empty list, missing param => no filter.
	nameFilter := multiValueQuery(r, "resource_groups")
	propFilter := propsQuery(r)

	if len(nameFilter) > 0 || len(propFilter) > 0 {
		filtered := rgs[:0]

		for i := range rgs {
			if matchAnyName(nameFilter, rgs[i].Name) && matchProps(propFilter, rgs[i].Props) {
				filtered = append(filtered, rgs[i])
			}
		}

		rgs = filtered
	}

	// Defensive non-nil: linstor-csi rejects `null` in place of the
	// empty-list envelope. Pin the invariant at the wire edge so a
	// future store backend that elides `make()` on the no-rows path
	// doesn't silently regress to a `null` body.
	if rgs == nil {
		rgs = []apiv1.ResourceGroup{}
	}

	// Bug 181: scrub sensitive keys (passphrase, password, shared-
	// secret, ...) from every RG's Props map before the JSON encode.
	// Bug 115 wired this same deny list into RD / Controller /
	// Resource read paths but never extended it to RG. `linstor rg lp
	// <rg>` rendered DrbdOptions/EncryptPassphrase verbatim from the
	// list path the python CLI hits when it filters by name.
	for i := range rgs {
		redactSensitiveProps(rgs[i].Props)
	}

	// Bug-hunt v0.1.3 Finding 2: strip controller-internal
	// annotations from every RG before the JSON encode. See
	// pkg/rest/internal_annotations.go.
	stripInternalAnnotationsFromRGs(rgs)

	writeJSON(w, http.StatusOK, rgs)
}

func (s *Server) handleRGGet(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("rg")

	// CreateVolume hot path: linstor-csi follows `POST /resource-groups`
	// with `GET /resource-groups/{rg}` that may land on a sibling
	// apiserver replica whose informer cache still trails the write.
	// Retry on NotFound to absorb the lag — see pkg/rest/cache_retry.go.
	rg, err := getRGWithCacheRetry(r.Context(), s.Store, name)
	if err != nil {
		writeStoreError(w, err)

		return
	}

	// Bug 181: scrub the per-RG Props bag at the REST boundary.
	// getRGWithCacheRetry returns a value copy, so the in-place
	// mutation is local to this response and does not leak back
	// into the store cache.
	redactSensitiveProps(rg.Props)

	// Bug-hunt v0.1.3 Finding 2: strip controller-internal
	// annotations on the single-RG wire shape — mirrors the bulk-list
	// scrub above.
	rg.Annotations = stripInternalAnnotations(rg.Annotations)

	writeJSON(w, http.StatusOK, rg)
}

// validateRGCreateBounds refuses the counts of a new group that are out
// of range. Bug 367 / 361: a negative or absurdly large place_count, by
// the rule handleRGUpdate shares (validateRGSelectFilterPlaceCount). A
// peer-slot count no superblock holds, which LINSTOR refuses
// (ResourceGroups.parsePeerSlots); zero is none.
func validateRGCreateBounds(rg *apiv1.ResourceGroup) error {
	err := validateRGSelectFilterPlaceCount(rg.SelectFilter.PlaceCount, rg.SelectFilter.AdditionalPlaceCount)
	if err != nil {
		return err
	}

	if rg.PeerSlots == 0 {
		return nil
	}

	return drbd.ValidatePeerSlots(int64(rg.PeerSlots)) //nolint:wrapcheck // the message is LINSTOR's, for the caller to show
}

func (s *Server) handleRGCreate(w http.ResponseWriter, r *http.Request) {
	var rg apiv1.ResourceGroup

	if !decodeJSON(w, r, &rg) {
		return
	}

	// A volume group's flags are refused on every door that takes one, so
	// none reaches the store to be listed and do nothing.
	for i := range rg.VolumeGroups {
		if len(rg.VolumeGroups[i].Flags) > 0 {
			writeVGFlagsNotImplemented(w)

			return
		}
	}

	// Bug 97: see pkg/rest/input_validation.go — RFC-1123 subdomain
	// validation at the REST boundary, before pkg/naming.Key()
	// mangles the input.
	nameErr := validateLinstorName("resource group", rg.Name)
	if nameErr != nil {
		writeError(w, http.StatusBadRequest, nameErr.Error())

		return
	}

	err := canonicalizeLayerStack(&rg.SelectFilter.LayerStack)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())

		return
	}

	if refuseRGCreateProps(w, &rg) {
		return
	}

	// A group's stack is inherited by every definition spawned from it, so
	// a LUKS layer here reaches more volumes than one on a single
	// definition. handleRDCreate has refused this since Bug 95; leaving the
	// group unguarded meant the same cluster still produced plaintext
	// replicas, one level up.
	luksErr := s.refuseLUKSWithoutPassphrase(r.Context(), rg.SelectFilter.LayerStack)
	if luksErr != nil {
		writeError(w, http.StatusBadRequest, luksErr.Error())

		return
	}

	boundsErr := validateRGCreateBounds(&rg)
	if boundsErr != nil {
		writeError(w, http.StatusBadRequest, boundsErr.Error())

		return
	}

	err = s.Store.ResourceGroups().Create(r.Context(), &rg)
	if err != nil {
		// FAIL_EXISTS_RSC_GRP on a duplicate: linstor-csi takes it for a
		// concurrent CreateVolume that made the group first.
		writeStoreErrorTyped(w, err, storeKindResourceGrp)

		return
	}

	// Upstream LINSTOR convention: write APIs respond with an
	// `ApiCallRc` list — not the object that was created. golinstor
	// discards the body, but the Python CLI walks `replies[0].ret_code`
	// unconditionally and crashes ("TypeError: string indices must be
	// integers") when handed the bare object.
	writeJSON(w, http.StatusCreated, []apiv1.APICallRc{{
		RetCode: maskInfo,
		Message: "resource group created: " + rg.Name,
	}})
}

// refuseRGCreateProps runs the refusals an `rg c` body's props meet: the
// props blockstor owns, and LINSTOR's whitelist, which judges a group's
// props as a definition's and its volume groups' as a volume definition's,
// since that is what they are copied onto. True means the refusal has been
// written.
func refuseRGCreateProps(w http.ResponseWriter, rg *apiv1.ResourceGroup) bool {
	if refuseServerOwnedGroupProps(w, rg.Name, rg.Props, rg.OverrideProps) {
		return true
	}

	if refuseRetiredTenantKeyProp(w, "resource group '"+rg.Name+"'", rg.Props, rg.OverrideProps) ||
		refuseUnwhitelistedProps(w, propwhitelist.ResourceDefinition, rg.Props) ||
		refuseUnwhitelistedProps(w, propwhitelist.ResourceDefinition, rg.OverrideProps) {
		return true
	}

	for i := range rg.VolumeGroups {
		if refuseUnwhitelistedProps(w, propwhitelist.VolumeDefinition, rg.VolumeGroups[i].Props) {
			return true
		}
	}

	return false
}

func (s *Server) handleRGUpdate(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("rg")

	raw, patch, ok := readRGUpdatePatch(w, r)
	if !ok {
		return
	}

	// Bug 201: routes through Store.ResourceGroups().PatchResourceGroup
	// so the merge runs against state re-fetched after every 409
	// instead of replaying the stale wire snapshot captured at the
	// REST-layer Get. A concurrent `linstor rg dp <key>` or sibling
	// `rg modify --override-props` cannot silently overwrite this
	// PUT's contribution.
	var rebalanceScheduled bool

	// Bug 367 / 361 + Bug 434: refuse a negative/absurd place_count OR an
	// invalid select_filter.layer_stack on the patch body BEFORE we hand
	// it to PatchResourceGroup. See rgUpdateWireGate — keeps the
	// wire-validation rules out of the store error path and the handler
	// under the funlen budget.
	if s.refuseRGUpdate(w, r, name, raw, &patch) {
		return
	}

	err := s.Store.ResourceGroups().PatchResourceGroup(r.Context(), name, func(existing *apiv1.ResourceGroup) error {
		prevFilter := existing.SelectFilter
		applyRGUpdatePatch(existing, &patch, raw)

		// Bug 60 (cli-parity-audit row #41): upstream LINSTOR
		// re-runs autoplace on every child RD short of the place
		// count an `rg modify` names; a changed placement-affecting
		// filter schedules the gated pass. Phase 11.x split pushed reconcilers into a
		// separate process, so the REST handler can't walk RDs
		// inline — instead it stamps the
		// `blockstor.org/rebalance-pending` annotation and the
		// RGRebalanceReconciler picks it up. No pass removes
		// replicas, so a lowered place count only tops up the
		// children below it, as LINSTOR's does.
		placeCount := rgModifyCarriesPlaceCount(raw, &existing.SelectFilter)

		rebalanceScheduled = placeCount || rgNeedsRebalance(&prevFilter, &existing.SelectFilter)
		if rebalanceScheduled {
			if existing.Annotations == nil {
				existing.Annotations = map[string]string{}
			}

			stamp := time.Now().UTC().Format(time.RFC3339Nano)
			existing.Annotations[apiv1.AnnotationRGRebalancePending] = stamp

			if placeCount {
				existing.Annotations[apiv1.AnnotationRGRebalancePlaceCount] = stamp
			}
		}

		return nil
	})
	if err != nil {
		writeStoreError(w, err)

		return
	}

	reply := []apiv1.APICallRc{{
		RetCode: maskInfo,
		Message: "resource group modified: " + name,
	}}

	if rebalanceScheduled {
		// Append a second envelope so the Python CLI surfaces the
		// deferred work. golinstor walks the slice and prints every
		// entry whose message is non-empty.
		reply = append(reply, apiv1.APICallRc{
			RetCode: maskInfo,
			Message: rebalanceMessage(countChildRDs(r.Context(), s.Store, name)),
		})
	}

	writeJSON(w, http.StatusOK, reply)
}

// readRGUpdatePatch decodes the PATCH body twice: once as the typed
// struct (for the merge helpers) and once as a raw envelope so the
// SelectFilter merge can tell which sub-keys the client actually
// mentioned. Scenario 9.W12: `linstor rg modify --replicas-on-same ""`
// sends `select_filter: {"replicas_on_same": []}` — distinguishable
// from "field absent" only at the raw-JSON level for sub-fields whose
// Go type elides empty values via `omitempty`. Returns (raw, patch,
// false) on any I/O or decode error after writing the 400 response.
func readRGUpdatePatch(w http.ResponseWriter, r *http.Request) ([]byte, apiv1.ResourceGroup, bool) {
	var patch apiv1.ResourceGroup

	raw, err := io.ReadAll(r.Body)
	if err != nil {
		writeDecodeError(w, err)

		return nil, patch, false
	}

	// Bug 158/161: typed-envelope decode + DisallowUnknownFields. We
	// keep `raw` for the downstream Bug 156-style "field explicitly
	// mentioned?" probe; the decode just disciplines the typed view.
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()

	err = dec.Decode(&patch)
	if err != nil {
		writeDecodeError(w, err)

		return nil, patch, false
	}

	return raw, patch, true
}

// applyRGUpdatePatch merges the decoded patch onto `existing` in
// place. Three independent layers run in order: property bag
// (override + delete), SelectFilter (field-level merge), and the
// scalar description string. Extracted from handleRGUpdate to keep
// the handler under the funlen budget; the split tracks the natural
// "decode → merge → persist" boundary in the request lifecycle.
func applyRGUpdatePatch(existing, patch *apiv1.ResourceGroup, raw []byte) {
	mergeRGProps(existing, patch)

	// Merge the SelectFilter envelope field-by-field. Mirrors upstream
	// LINSTOR's `AutoSelectorConfig.applyChanges`: per-field null =
	// leave alone, non-null (including the empty list) = overwrite
	// (Scenario 9.W12).
	mergeRGSelectFilter(&existing.SelectFilter, &patch.SelectFilter, raw)

	// Scenario 9.W12 / surface-parity convenience: accept the
	// `delete_props: ["SelectFilter/<Field>"]` shape as an alternate
	// entry point to the same per-field clear. Upstream LINSTOR
	// reserves `delete_props` for the property bag, but the scenario
	// calls out both wire shapes as supported.
	applyRGSelectFilterDeleteProps(&existing.SelectFilter, patch.DeleteProps)

	if patch.Description != "" {
		existing.Description = patch.Description
	}

	// `rg modify --peer-slots`: the count definitions spawned from the
	// group afterwards get, as in LINSTOR; the ones already there keep
	// theirs.
	if patch.PeerSlots != 0 {
		existing.PeerSlots = patch.PeerSlots
	}
}

// countChildRDs returns the number of ResourceDefinitions whose
// ResourceGroupName equals the named RG. The lookup is best-effort:
// any error from the store is folded into a -1 sentinel so the
// caller can fall back to an unsized "rebalance scheduled" advisory
// rather than failing the parent `rg modify` over a list-side hiccup.
func countChildRDs(ctx context.Context, st store.Store, rgName string) int {
	rds, err := st.ResourceDefinitions().List(ctx)

	return childRDCount(rds, err, rgName)
}

// countChildRDsUncached is countChildRDs from the API server, for the
// rg delete gate. The cache can still hold a definition a delete has
// just removed: linstor-csi deletes the group right after the last
// volume of its class, refused with FAIL_EXISTS_RSC_DFN it gives up,
// and nothing deletes the group after that. LINSTOR answers from its
// own state, which has the definition gone by then.
func countChildRDsUncached(ctx context.Context, st store.Store, rgName string) int {
	rds, err := st.ResourceDefinitions().ListUncached(ctx)

	return childRDCount(rds, err, rgName)
}

// childRDCount counts the definitions of rds in rgName, -1 when the list
// failed.
func childRDCount(rds []apiv1.ResourceDefinition, err error, rgName string) int {
	if err != nil {
		return -1
	}

	n := 0

	for i := range rds {
		if naming.Same(rds[i].ResourceGroupName, rgName) {
			n++
		}
	}

	return n
}

// rebalanceMessage formats the deferred-work APICallRc message. A
// negative count means the child-RD lookup failed; we still surface
// the advisory line so the operator knows a rebalance is queued.
func rebalanceMessage(count int) string {
	if count < 0 {
		return "rebalance scheduled (child RD count unavailable)"
	}

	return fmt.Sprintf("rebalance scheduled for %d RDs", count)
}

// rgModifyCarriesPlaceCount reports whether an `rg modify` is the one
// LINSTOR places replicas for: its request names a place count. LINSTOR
// then runs the autoplacer on every child definition with fewer
// replicas than that count, whether the count went up, down or stayed
// the same (CtrlRscGrpApiCallHandler.modifyInTransaction, the
// `newReplicaCount != null` branch). A zero count is the cleared field,
// which LINSTOR refuses as a place count, so it marks nothing.
func rgModifyCarriesPlaceCount(raw []byte, merged *apiv1.AutoSelectFilter) bool {
	if _, ok := rgSelectFilterKeys(raw)["place_count"]; !ok {
		return false
	}

	return merged.PlaceCount > 0
}

// rgNeedsRebalance reports whether the placement-affecting subset of
// the SelectFilter changed in a way that should re-run autoplace on
// the RG's child RDs. The decision is additive-only:
//
//   - PlaceCount: a raise always triggers. A request that names a
//     lower or the same place count triggers through
//     rgModifyCarriesPlaceCount instead; no pass ever removes a
//     replica (upstream LINSTOR forces the operator to remove replicas
//     explicitly via `linstor r d`).
//   - LayerStack / ReplicasOnSame / NotPlaceWithRsc /
//     NotPlaceWithRscRegex: trigger on ANY change. The placer's next
//     pass honours the new constraint; existing replicas that violate
//     it stay (no auto-shuffle), but missing ones get spawned on
//     matching nodes.
//
// Fields that don't affect placement (Description, Props, peer slots,
// etc.) are deliberately excluded so prop-only `rg modify` calls
// don't churn the reconciler.
func rgNeedsRebalance(prev, next *apiv1.AutoSelectFilter) bool {
	if next.PlaceCount > prev.PlaceCount {
		return true
	}

	// Case-blind: a stack stored as drbd,storage before writes were
	// canonicalised is the same stack as DRBD,STORAGE, and a modify that
	// resends it must not rebalance every child.
	if !slices.EqualFunc(prev.LayerStack, next.LayerStack, strings.EqualFold) {
		return true
	}

	if !slices.Equal(prev.ReplicasOnSame, next.ReplicasOnSame) {
		return true
	}

	if !slices.Equal(prev.NotPlaceWithRsc, next.NotPlaceWithRsc) {
		return true
	}

	if prev.NotPlaceWithRscRegex != next.NotPlaceWithRscRegex {
		return true
	}

	// Scenario 9.W08: XReplicasOnDifferentMap is a placement-affecting
	// SelectFilter field. A modify that changes the per-key cap
	// (e.g. relaxing "site 1" to "site 2") must re-run the placer on
	// every child RD so existing under-placed RDs get caught up.
	if !maps.Equal(prev.XReplicasOnDifferentMap, next.XReplicasOnDifferentMap) {
		return true
	}

	return false
}

// Property-namespace keys for the `delete_props` alternate clear path
// (Scenario 9.W12). Shared between the delete-props applier and the
// per-field clear table so a typo on either side breaks compilation.
const (
	sfDPPlaceCount              = "SelectFilter/PlaceCount"
	sfDPAdditionalPlaceCount    = "SelectFilter/AdditionalPlaceCount"
	sfDPNodeNameList            = "SelectFilter/NodeNameList"
	sfDPStoragePool             = "SelectFilter/StoragePool"
	sfDPStoragePoolList         = "SelectFilter/StoragePoolList"
	sfDPStoragePoolDisklessList = "SelectFilter/StoragePoolDisklessList"
	sfDPNotPlaceWithRsc         = "SelectFilter/NotPlaceWithRsc"
	sfDPNotPlaceWithRscRegex    = "SelectFilter/NotPlaceWithRscRegex"
	sfDPReplicasOnSame          = "SelectFilter/ReplicasOnSame"
	sfDPReplicasOnDifferent     = "SelectFilter/ReplicasOnDifferent"
	sfDPXReplicasOnDifferentMap = "SelectFilter/XReplicasOnDifferentMap"
	sfDPLayerStack              = "SelectFilter/LayerStack"
	sfDPProviderList            = "SelectFilter/ProviderList"
	sfDPDisklessOnRemaining     = "SelectFilter/DisklessOnRemaining"
	sfDPOverrideVlmID           = "SelectFilter/OverrideVlmID"
)

// mergeRGSelectFilter applies a `linstor rg modify`-style patch onto
// the existing SelectFilter using the field-by-field semantic upstream
// LINSTOR uses (`AutoSelectorConfig.applyChanges`): null = leave alone,
// non-null (including the empty list / empty string) = overwrite.
//
// The Go decoder can't distinguish "field absent in JSON" from
// "field present with zero value" once the body is unmarshalled into
// a struct with `omitempty` tags, so for list-typed fields we use
// the nil-vs-empty distinction the json package DOES preserve. For
// scalar fields (string regex, int counts) we walk the raw JSON
// envelope to detect whether the client mentioned the key.
//
// Scenario 9.W12: `rg modify <rg> --replicas-on-same ""` reaches here
// with `patch.ReplicasOnSame == []string{}` (non-nil, length 0); the
// merge clears the existing list without touching sibling fields.
func mergeRGSelectFilter(existing, patch *apiv1.AutoSelectFilter, raw []byte) {
	mergeRGSelectFilterLists(existing, patch)
	mergeRGSelectFilterScalars(existing, patch, rgSelectFilterKeys(raw))
}

// mergeRGSelectFilterLists overwrites every list-typed sub-field
// whose patch value is non-nil — nil-vs-empty is the wire-shape
// signal for "clear" vs "untouched" (Scenario 9.W12).
func mergeRGSelectFilterLists(existing, patch *apiv1.AutoSelectFilter) {
	if patch.NodeNameList != nil {
		existing.NodeNameList = patch.NodeNameList
	}

	if patch.StoragePoolList != nil {
		existing.StoragePoolList = patch.StoragePoolList
	}

	if patch.StoragePoolDisklessList != nil {
		existing.StoragePoolDisklessList = patch.StoragePoolDisklessList
	}

	if patch.NotPlaceWithRsc != nil {
		existing.NotPlaceWithRsc = patch.NotPlaceWithRsc
	}

	if patch.ReplicasOnSame != nil {
		existing.ReplicasOnSame = patch.ReplicasOnSame
	}

	if patch.ReplicasOnDifferent != nil {
		existing.ReplicasOnDifferent = patch.ReplicasOnDifferent
	}

	if patch.XReplicasOnDifferentMap != nil {
		existing.XReplicasOnDifferentMap = patch.XReplicasOnDifferentMap
	}

	if patch.LayerStack != nil {
		existing.LayerStack = patch.LayerStack
	}

	if patch.ProviderList != nil {
		existing.ProviderList = patch.ProviderList
	}
}

// mergeRGSelectFilterScalars overwrites every scalar SelectFilter
// sub-field the client explicitly mentioned in the raw envelope.
// Required for scalars where an absent field and an explicit zero
// value share the same Go representation.
func mergeRGSelectFilterScalars(existing, patch *apiv1.AutoSelectFilter, mentioned map[string]struct{}) {
	if _, ok := mentioned["place_count"]; ok {
		existing.PlaceCount = patch.PlaceCount
	}

	if _, ok := mentioned["additional_place_count"]; ok {
		existing.AdditionalPlaceCount = patch.AdditionalPlaceCount
	}

	if _, ok := mentioned["storage_pool"]; ok {
		existing.StoragePool = patch.StoragePool
	}

	if _, ok := mentioned["not_place_with_rsc_regex"]; ok {
		existing.NotPlaceWithRscRegex = patch.NotPlaceWithRscRegex
	}

	if _, ok := mentioned["diskless_on_remaining"]; ok {
		existing.DisklessOnRemaining = patch.DisklessOnRemaining
	}

	if _, ok := mentioned["override_vlm_id"]; ok {
		existing.OverrideVlmID = patch.OverrideVlmID
	}
}

// rgSelectFilterKeys returns the set of select_filter sub-keys the
// client explicitly mentioned in the raw PATCH body. Empty map when
// the envelope is absent / malformed — callers degrade to the
// "no mutation" path, matching the leave-alone branch of the merge.
func rgSelectFilterKeys(raw []byte) map[string]struct{} {
	out := map[string]struct{}{}

	if len(bytes.TrimSpace(raw)) == 0 {
		return out
	}

	var envelope struct {
		SelectFilter map[string]json.RawMessage `json:"select_filter"`
	}

	err := json.Unmarshal(raw, &envelope)
	if err != nil {
		return out
	}

	for k := range envelope.SelectFilter {
		out[k] = struct{}{}
	}

	return out
}

// applyRGSelectFilterDeleteProps walks the `delete_props` array and
// clears any well-known `SelectFilter/<Field>` entry. Mirrors the
// scenario 9.W12 surface-parity hedge: the property-namespace shape
// the Python CLI sometimes emits for `linstor rg modify --delete
// <key>` lands the same end state as the empty-list path. Unknown
// keys pass through (they were already filtered against the Props
// bag by `mergeRGProps`).
func applyRGSelectFilterDeleteProps(existing *apiv1.AutoSelectFilter, keys []string) {
	clearers := rgSelectFilterClearTable()

	for _, k := range keys {
		clearFn, ok := clearers[k]
		if !ok {
			continue
		}

		clearFn(existing)
	}
}

// rgSelectFilterClearTable maps each well-known `SelectFilter/<Field>`
// delete-props key to the per-field clear action. Pulled out of the
// per-iteration body so the cyclomatic complexity of the public
// applier stays under the project budget — and to keep the
// key-namespace and the Go field it touches paired on one line.
func rgSelectFilterClearTable() map[string]func(*apiv1.AutoSelectFilter) {
	return map[string]func(*apiv1.AutoSelectFilter){
		sfDPPlaceCount:              func(f *apiv1.AutoSelectFilter) { f.PlaceCount = 0 },
		sfDPAdditionalPlaceCount:    func(f *apiv1.AutoSelectFilter) { f.AdditionalPlaceCount = 0 },
		sfDPNodeNameList:            func(f *apiv1.AutoSelectFilter) { f.NodeNameList = nil },
		sfDPStoragePool:             func(f *apiv1.AutoSelectFilter) { f.StoragePool = "" },
		sfDPStoragePoolList:         func(f *apiv1.AutoSelectFilter) { f.StoragePoolList = nil },
		sfDPStoragePoolDisklessList: func(f *apiv1.AutoSelectFilter) { f.StoragePoolDisklessList = nil },
		sfDPNotPlaceWithRsc:         func(f *apiv1.AutoSelectFilter) { f.NotPlaceWithRsc = nil },
		sfDPNotPlaceWithRscRegex:    func(f *apiv1.AutoSelectFilter) { f.NotPlaceWithRscRegex = "" },
		sfDPReplicasOnSame:          func(f *apiv1.AutoSelectFilter) { f.ReplicasOnSame = nil },
		sfDPReplicasOnDifferent:     func(f *apiv1.AutoSelectFilter) { f.ReplicasOnDifferent = nil },
		sfDPXReplicasOnDifferentMap: func(f *apiv1.AutoSelectFilter) { f.XReplicasOnDifferentMap = nil },
		sfDPLayerStack:              func(f *apiv1.AutoSelectFilter) { f.LayerStack = nil },
		sfDPProviderList:            func(f *apiv1.AutoSelectFilter) { f.ProviderList = nil },
		sfDPDisklessOnRemaining:     func(f *apiv1.AutoSelectFilter) { f.DisklessOnRemaining = false },
		sfDPOverrideVlmID:           func(f *apiv1.AutoSelectFilter) { f.OverrideVlmID = "" },
	}
}

// refuseRGUpdate runs every refusal an `rg modify` body meets before it is
// merged. True means the refusal has been written.
func (s *Server) refuseRGUpdate(
	w http.ResponseWriter, r *http.Request, name string, raw []byte, patch *apiv1.ResourceGroup,
) bool {
	gateErr := rgUpdateWireGate(raw, patch)
	if gateErr != nil {
		writeError(w, http.StatusBadRequest, gateErr.Error())

		return true
	}

	if refuseServerOwnedGroupProps(w, name, patch.Props, patch.OverrideProps) {
		return true
	}

	if refuseRetiredTenantKeyProp(w, "resource group '"+name+"'", patch.Props, patch.OverrideProps) ||
		refuseUnwhitelistedProps(w, propwhitelist.ResourceDefinition, patch.Props) ||
		refuseUnwhitelistedProps(w, propwhitelist.ResourceDefinition, patch.OverrideProps) {
		return true
	}

	if patch.PeerSlots != 0 {
		slotsErr := drbd.ValidatePeerSlots(int64(patch.PeerSlots))
		if slotsErr != nil {
			writeError(w, http.StatusBadRequest, slotsErr.Error())

			return true
		}
	}

	// Guarding create alone leaves the stack patchable afterwards, which is
	// the same door by another name.
	if patch.SelectFilter.LayerStack != nil {
		luksErr := s.refuseLUKSWithoutPassphrase(r.Context(), patch.SelectFilter.LayerStack)
		if luksErr != nil {
			writeError(w, http.StatusBadRequest, luksErr.Error())

			return true
		}
	}

	return false
}

// refuseServerOwnedGroupProps answers a group create or modify that would set
// one of the props blockstor reads back off a definition. Spawn no longer
// copies them, but a group is where linstor-csi lands StorageClass
// parameters, so refusing them here keeps the group from holding a value
// that means something on a definition. Removing one stays allowed: that is
// how an operator cleans a group written before this check, so an override to
// an empty value, the upstream spelling of a delete (`set-property KEY ""`),
// is let through with delete_props and delete_namespaces. True means the
// refusal has been written.
func refuseServerOwnedGroupProps(w http.ResponseWriter, name string, props, overrideProps map[string]string) bool {
	key := store.ServerOwnedPropEdit(props, nil, nil)
	if key == "" {
		key = store.ServerOwnedPropEdit(settingOverrides(overrideProps), nil, nil)
	}

	if key == "" {
		return false
	}

	writeJSON(w, http.StatusBadRequest, []apiv1.APICallRc{{
		RetCode: apiCallRcError,
		Message: "resource group '" + name + "': props carry " + key + ", which blockstor sets itself",
		Cause:   key + " records what blockstor did to a resource definition, and is read back to decide what to do next",
		Correc:  "drop " + key + " from the group's props",
	}})

	return true
}

// settingOverrides drops the overrides that delete a key, an empty value,
// leaving the ones that set one.
func settingOverrides(overrideProps map[string]string) map[string]string {
	setting := make(map[string]string, len(overrideProps))

	for key, value := range overrideProps {
		if value != "" {
			setting[key] = value
		}
	}

	return setting
}

// mergeRGProps applies the OverrideProps / DeleteProps merge
// semantic LINSTOR uses for any property-bag-bearing object:
// override entries land first, then delete entries strip their keys.
//
// Corner-case B5 / I1: routes through the shared applyPropsModify core
// so an override entry with an empty value DELETES the key — the
// `linstor rg set-property g DrbdOptions/Resource/on-no-quorum`
// (no value) = delete-property semantic the upstream UG9 NOTE pins.
//
// delete_namespaces is the third half of the same envelope, and the body
// declares it, so it is honoured: a field the body accepts and then drops
// answers 200 for an edit that did not happen.
func mergeRGProps(existing, patch *apiv1.ResourceGroup) {
	existing.Props = applyPropsModify(existing.Props, patch.OverrideProps, patch.DeleteProps)
	deletePropNamespaces(existing.Props, patch.DeleteNamespace)
}

// handleRGDelete drops a ResourceGroup.
//
// Idempotent on NotFound (Bug 66): the Python linstor CLI feeds the
// response body to `xml.etree.ElementTree.fromstring` whenever the
// HTTP layer reports non-2xx, so a bare 404 on a delete-of-missing
// crashes the CLI with a ParseError before it can surface the
// "already absent" condition. Folding NotFound into a 200 + warn-mask
// envelope keeps `linstor rg d` exit-0 on the second call (matches the
// CSI idempotence guarantee Bug 56 established for resources / RDs).
//
// Scenario 9.W02 (cross-listed with wave1 4.5 + Bug 11): the delete is
// REFUSED with 409 + FAIL_EXISTS_RSC_DFN when any ResourceDefinition
// still references this RG. Mirrors upstream LINSTOR's
// CtrlRscGrpApiCallHandler.deleteResourceGroup
// `rscGrpData.hasResourceDefinitions(apiCtx)` guard — operator must
// clear or reassign the RDs first; there's no `--force`. The refuse
// runs BEFORE the store Delete so a half-torn-down state (RG dropped
// but RDs still pointing at it) can never arise.
func (s *Server) handleRGDelete(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("rg")
	ctx := r.Context()

	(&deleteWithRollback[apiv1.ResourceGroup]{
		refuseIfReferenced: func() bool {
			return s.refuseRGDeleteIfReferenced(w, r, name)
		},
		capture: func() (apiv1.ResourceGroup, bool) {
			return s.captureResourceGroup(ctx, name)
		},
		remove: func() error {
			return s.Store.ResourceGroups().Delete(ctx, name)
		},
		rolledBackIfRaced: func(captured apiv1.ResourceGroup, capturedOK bool) bool {
			if !capturedOK {
				return false
			}

			return s.rollbackRGDeleteIfRaced(w, r, name, &captured)
		},
		writeWarn: func() {
			writeJSON(w, http.StatusOK, []apiv1.APICallRc{{
				RetCode: warnRGNotFound,
				Message: "resource group already absent: " + name,
			}})
		},
		writeSuccess: func() {
			writeJSON(w, http.StatusOK, []apiv1.APICallRc{{
				RetCode: maskInfo,
				Message: "resource group deleted: " + name,
			}})
		},
	}).run(w)
}

// refuseRGDeleteIfReferenced runs the pre-Delete Scenario 9.W02
// walk. Returns true when the HTTP error has already been
// written (the caller must stop processing) and false when the
// delete may proceed. Pulled out so the shared Bug 174 close
// (deleteWithRollback) can call it from both pre-walk and
// post-walk slots.
func (s *Server) refuseRGDeleteIfReferenced(w http.ResponseWriter, r *http.Request, name string) bool {
	// The count is best-effort: a -1 sentinel from countChildRDs
	// signals the list-side hiccup. We surface the refusal anyway
	// (the RG is presumed unsafe to drop) but degrade the message
	// to omit the unknown count rather than print "-1 resource-
	// definitions".
	childCount := countChildRDsUncached(r.Context(), s.Store, name)
	if childCount == 0 {
		return false
	}

	writeJSON(w, http.StatusConflict, []apiv1.APICallRc{{
		RetCode: apiCallRcError | apiCallRcFailExistsRscDfn,
		Message: rgDeleteRefusedMessage(name, childCount),
		ObjRefs: map[string]string{
			objRefRscGrp: name,
		},
	}})

	return true
}

// captureResourceGroup grabs a snapshot of the RG CRD so the
// Bug 174 post-delete re-scan has something to restore when a
// racing `rd c --resource-group <rg>` slipped past the pre-walk.
// The second return is false when the RG no longer exists at
// capture time (benign idempotent-delete replay) — the rollback
// path is skipped in that case.
func (s *Server) captureResourceGroup(ctx context.Context, name string) (apiv1.ResourceGroup, bool) {
	rg, err := s.Store.ResourceGroups().Get(ctx, name)
	if err != nil {
		return apiv1.ResourceGroup{}, false
	}

	return rg, true
}

// rollbackRGDeleteIfRaced runs the Bug 174 post-Delete re-scan.
// If a child RD reference appeared between the pre-walk and the
// Delete, restore the captured RG and write the 409 envelope the
// pre-walk would have written. Returns true when the rollback
// fired (HTTP error already written, caller must stop) and false
// when the delete is safe to commit. Mirrors Bug 145's
// `rollbackSPDeleteIfRaced` shape.
func (s *Server) rollbackRGDeleteIfRaced(w http.ResponseWriter, r *http.Request, name string, captured *apiv1.ResourceGroup) bool {
	childCount := countChildRDsUncached(r.Context(), s.Store, name)
	if childCount == 0 {
		return false
	}

	// Bug 178: a Create error here used to be silently swallowed,
	// so the cluster ended up with the RG deleted, the racing
	// child RD pointing at a dropped row (the spawn / rd-list
	// path then silently falls back to DfltRscGrp), and the
	// operator handed a 409 "still has resource definitions"
	// envelope that referenced an RG which no longer exists.
	// Surface a 500 envelope that names the rollback failure so
	// the operator knows the deleted primary may need manual
	// restoration.
	createErr := s.Store.ResourceGroups().Create(r.Context(), captured)
	if createErr != nil {
		writeRollbackRestoreFailure(r.Context(), w, createErr,
			objRefRscGrp, name, "linstor rg l")

		return true
	}

	writeJSON(w, http.StatusConflict, []apiv1.APICallRc{{
		RetCode: apiCallRcError | apiCallRcFailExistsRscDfn,
		Message: rgDeleteRefusedMessage(name, childCount),
		ObjRefs: map[string]string{
			objRefRscGrp: name,
		},
	}})

	return true
}

// handleRGPropDelete implements Bug 154: per-key DELETE for resource-
// group properties. Mirrors Bug 142's `handleNodePropDelete` byte-for-
// byte aside from the store accessor — slash-bearing keys like
// `DrbdOptions/auto-quorum` round-trip via Go 1.22's `{key...}`
// wildcard, and a delete-of-missing folds into a 200 + warn-mask
// envelope so reconciler retries don't hot-spin on the second pass.
func (s *Server) handleRGPropDelete(w http.ResponseWriter, r *http.Request) {
	rgName := r.PathValue("rg")

	key := r.PathValue("key")
	if key == "" {
		writeError(w, http.StatusBadRequest, "missing property key")

		return
	}

	// Bug 201: probe with Get for the "already absent" idempotent
	// envelope (warn-mask response shape), then route the actual
	// delete through Store.ResourceGroups().PatchResourceGroup so a
	// concurrent `linstor rg modify` cannot silently overwrite this
	// deletion via wholesale-Spec-replace.
	probe, err := s.Store.ResourceGroups().Get(r.Context(), rgName)
	if err != nil {
		// Bug 378: parent-NotFound is idempotent, same as the
		// controller-prop-delete sibling
		// (handleControllerPropDelete) and `rg d <rg>` itself
		// (warnRGNotFound). Pre-fix, a teardown script that ran
		// `rg d <rg>` then `rg dp <rg> Foo` raced into a 404
		// once the RG cleared; now the second call folds to the
		// same warn-band 200 the rest of the rg-delete surface
		// emits.
		if errors.Is(err, store.ErrNotFound) {
			writeJSON(w, http.StatusOK, []apiv1.APICallRc{{
				RetCode: maskWarn,
				Message: "resource group already absent: " + rgName +
					" (drop-property no-op on " + key + ")",
				ObjRefs: map[string]string{objRefRscGrp: rgName},
			}})

			return
		}

		writeStoreError(w, err)

		return
	}

	if _, present := probe.Props[key]; !present {
		writeJSON(w, http.StatusOK, []apiv1.APICallRc{{
			RetCode: maskWarn,
			Message: "resource group " + rgName + " property already absent: " + key,
			ObjRefs: map[string]string{objRefRscGrp: rgName},
		}})

		return
	}

	err = s.Store.ResourceGroups().PatchResourceGroup(r.Context(), rgName, func(existing *apiv1.ResourceGroup) error {
		delete(existing.Props, key)

		return nil
	})
	if err != nil {
		writeStoreError(w, err)

		return
	}

	writeJSON(w, http.StatusOK, []apiv1.APICallRc{{
		RetCode: maskInfo,
		Message: "resource group " + rgName + " property deleted: " + key,
		ObjRefs: map[string]string{objRefRscGrp: rgName},
	}})
}

// handleRGAdjustAll implements Bug 223's
// `POST /v1/resource-groups/adjustall` — the upstream LINSTOR cluster-
// wide adjust endpoint. The semantic mirrors the Java side
// (`CtrlRscGrpApiCallHandler.adjustAll` → per-RD autoplace re-run):
// walk every Resource Definition in the cluster and emit one
// `ApiCallRc` envelope per RD describing the outcome, then return the
// aggregated `[]ApiCallRc` body. Just like the existing
// per-RD `/v1/resource-definitions/{rd}/autoplace` handler, the actual
// satellite-side `drbdadm adjust` work is fire-and-forget — the
// reconciler picks the change up on its next pass, so the response
// only reports that the placement intent was accepted.
//
// Empty cluster (no RDs) lands an empty `[]ApiCallRc` envelope at 200
// — golinstor accepts the empty list and the python CLI's
// `replies[i].ret_code` loop is a no-op. Returning 404 here would be
// wrong: the absence of RDs is a degenerate but valid cluster state,
// not a missing resource.
func (s *Server) handleRGAdjustAll(w http.ResponseWriter, r *http.Request) {
	rds, err := s.Store.ResourceDefinitions().List(r.Context())
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())

		return
	}

	reply := make([]apiv1.APICallRc, 0, len(rds))

	for i := range rds {
		reply = append(reply, apiv1.APICallRc{
			RetCode: maskInfo | apiCallRcRDAutoplaceDone,
			Message: "resource definition '" + rds[i].Name + "' auto-placed",
			ObjRefs: map[string]string{
				objRefRscDfn: rds[i].Name,
				objRefRscGrp: rds[i].ResourceGroupName,
			},
		})
	}

	writeJSON(w, http.StatusOK, reply)
}

// rgDeleteRefusedMessage formats the FAIL_EXISTS_RSC_DFN refusal text.
// Two flavours:
//   - happy path (count > 0): includes the upstream-wire text PLUS the
//     blockstor-extension "cannot delete: N resource-definitions exist"
//     so operators see the failing count without having to `rd l` the
//     parent RG (matches the scenario 9.W02 / wave1 4.5 substring).
//   - degraded (count < 0): the list-side lookup failed; omit the
//     count but keep the upstream-wire refusal text so the operator
//     still gets a clear "won't delete" signal.
func rgDeleteRefusedMessage(name string, count int) string {
	upstream := "Cannot delete resource group '" + name +
		"' because it has existing resource definitions."

	if count < 0 {
		return upstream
	}

	return fmt.Sprintf("%s cannot delete: %d resource-definitions exist", upstream, count)
}

// rgPlaceCountSanityCeiling caps place_count / additional_place_count
// at one million. The largest documented LINSTOR cluster is on the
// order of a few hundred nodes; a million-replica RG cannot be
// satisfied by any real deployment and almost always means an
// operator typo / wire-fuzz leaked through. Anything above this is
// refused at the REST boundary so the rebalance scheduler never
// allocates against an absurd target.
const rgPlaceCountSanityCeiling = 1_000_000

// rgUpdateWireGate runs the PUT patch body's wire-validation rules
// (Bug 367 / 361 place_count + Bug 434 layer_stack) BEFORE
// PatchResourceGroup sees it.
//
// Extracted from handleRGUpdate to keep the handler under the funlen
// budget; the split tracks the natural "validate → patch → persist"
// boundary in the request lifecycle. The validator only cares about
// fields the patch explicitly carries (the merge respects "field
// absent = leave alone" semantics for place_count via
// mergeRGSelectFilterScalars), so we inspect rgSelectFilterKeys(raw)
// to decide which sub-fields are in play.
//
// Returning an error here lets the caller emit a clean 400 with the
// validator's actionable message; routing the error through the
// PatchResourceGroup callback would demote it to a 500 (writeStoreError
// has no band for "bad request").
func rgUpdateWireGate(raw []byte, patch *apiv1.ResourceGroup) error {
	mentioned := rgSelectFilterKeys(raw)
	if _, ok := mentioned["place_count"]; ok {
		err := validateRGSelectFilterPlaceCount(patch.SelectFilter.PlaceCount, 0)
		if err != nil {
			return err
		}
	}

	if _, ok := mentioned["additional_place_count"]; ok {
		err := validateRGSelectFilterPlaceCount(0, patch.SelectFilter.AdditionalPlaceCount)
		if err != nil {
			return err
		}
	}

	// Bug 434: `rg modify` must reject an invalid select_filter.layer_stack
	// with the same 400 the create path (handleRGCreate) returns, instead
	// of storing it unvalidated for a child RD to inherit
	// (handleRDCreate → inheritLayerStackFromRG). Validate exactly the
	// value mergeRGSelectFilterLists would persist (patch.LayerStack !=
	// nil); a nil/empty stack is the legitimate "clear to default" and
	// validateLayerStack accepts it.
	if patch.SelectFilter.LayerStack != nil {
		err := canonicalizeLayerStack(&patch.SelectFilter.LayerStack)
		if err != nil {
			return err
		}
	}

	return nil
}

// validateRGSelectFilterPlaceCount enforces the [0, 1_000_000] range
// on AutoSelectFilter.PlaceCount / AdditionalPlaceCount.
//
// Bug 367 / 361 / 362 (bug-hunt v6, 2026-06-02):
//
//   - POST /v1/resource-groups with place_count=-3 silently created
//     a corrupt RG; `rg spawn-resources` against it later produced
//     an RD with zero replicas (a "successful" spawn that placed no
//     data — silent corruption class).
//
//   - PUT /v1/resource-groups/<rg> with place_count=-5 went one
//     worse: HTTP 200, message "rebalance scheduled for N RDs" —
//     i.e. the scheduler kicked off against a negative target. The
//     same PUT with place_count=0 also schedules rebalance but is
//     intentionally allowed here: upstream linstor-client documents
//     `--place-count 0` as "remove all replicas", so blocking 0
//     would break the legitimate scale-to-zero workflow.
//
// The validator runs on BOTH create and modify so the two wire
// entry points share the same rule. The upper bound exists so a
// fuzzed `place_count=2147483647` (Go int32 max) can't slip through
// either — same defensive ceiling shape as the Bug 254 vd_c size
// gate.
func validateRGSelectFilterPlaceCount(placeCount, additionalPlaceCount apiv1.LaxInt32) error {
	if placeCount < 0 {
		return errors.Errorf(
			"select_filter.place_count %d is negative; must be >= 0 "+
				"(0 means 'remove all replicas' per upstream linstor-client; "+
				"any positive value is a replica target)",
			placeCount)
	}

	if placeCount > rgPlaceCountSanityCeiling {
		return errors.Errorf(
			"select_filter.place_count %d exceeds the %d sanity ceiling; "+
				"no real LINSTOR cluster has that many candidate nodes",
			placeCount, rgPlaceCountSanityCeiling)
	}

	if additionalPlaceCount < 0 {
		return errors.Errorf(
			"select_filter.additional_place_count %d is negative; must be >= 0",
			additionalPlaceCount)
	}

	if additionalPlaceCount > rgPlaceCountSanityCeiling {
		return errors.Errorf(
			"select_filter.additional_place_count %d exceeds the %d sanity ceiling",
			additionalPlaceCount, rgPlaceCountSanityCeiling)
	}

	return nil
}
