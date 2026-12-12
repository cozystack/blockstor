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
	"net/http"
	"slices"
	"strconv"
	"strings"

	"github.com/cockroachdb/errors"

	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/propwhitelist"
	"github.com/cozystack/blockstor/pkg/store"
	"github.com/cozystack/blockstor/pkg/validate"
)

// registerStoragePools wires endpoints serving golinstor's StoragePool calls.
//
// linstor-csi calls /v1/view/storage-pools in its node-registration loop and
// /v1/nodes/{node}/storage-pools[/{pool}] for per-node operations. The POST
// path on /v1/nodes/{node}/storage-pools is hit by satellite Hello/heartbeat
// loops (and piraeus's operator) to register a pool — without it the
// satellite retry loop spins forever against a 405 (Bug 31).
func (s *Server) registerStoragePools(mux *http.ServeMux) {
	mux.HandleFunc("GET /v1/view/storage-pools", s.requireStore(s.handleStoragePoolsView))
	mux.HandleFunc("GET /v1/nodes/{node}/storage-pools", s.requireStore(s.handleNodeStoragePoolsList))
	mux.HandleFunc("POST /v1/nodes/{node}/storage-pools", s.requireStore(s.handleNodeStoragePoolCreate))
	mux.HandleFunc("GET /v1/nodes/{node}/storage-pools/{pool}", s.requireStore(s.handleNodeStoragePoolGet))
	mux.HandleFunc("PUT /v1/nodes/{node}/storage-pools/{pool}", s.requireStore(s.handleNodeStoragePoolModify))
	mux.HandleFunc("DELETE /v1/nodes/{node}/storage-pools/{pool}", s.requireStore(s.handleNodeStoragePoolDelete))
}

// handleNodeStoragePoolModify serves PUT /v1/nodes/{node}/storage-pools/{pool}.
//
// Wire shape mirrors upstream's `StoragePoolDefinitionModify` —
// `{override_props, delete_props, delete_namespaces}` — the same
// GenericPropsModify envelope golinstor's StoragePoolService.Modify
// and python-linstor-client's `linstor sp set-property` send. Without
// this route the CLI gets a bare 405 from Go's default mux, which
// trips the python parser's xml.etree fallback (Bug 85).
//
// Semantics: load the existing StoragePool, merge override_props on
// top, drop delete_props / delete_namespaces, persist via the store.
// Behaviour mirrors handleNodeUpdate's GenericPropsModify path so a
// CLI typist gets the same wire-shape contract across n/r/rg/rd/sp
// modify endpoints.
func (s *Server) handleNodeStoragePoolModify(w http.ResponseWriter, r *http.Request) {
	node := r.PathValue("node")
	pool := r.PathValue("pool")

	// Bug 163: decode into the full StoragePoolModify shape (which
	// embeds GenericPropsModify and adds the read-side keys the GET
	// response emits — free_space_mgr_name, state, uuid, etc.) so
	// operators can `curl GET | jq | curl PUT` without tripping
	// Bug 161's DisallowUnknownFields.
	var body apiv1.StoragePoolModify

	if !decodeJSON(w, r, &body) {
		return
	}

	// docs/shared-lun.md D6: GET always shows external_locking false, so
	// a round-tripped body never sends true; a body that does asks for a
	// mode blockstor does not have.
	if body.ExternalLocking {
		writeError(w, http.StatusBadRequest, validate.ErrExternalLocking.Error())

		return
	}

	patch := body.GenericPropsModify

	// Bug 373 (P1 data-availability): refuse any patch that touches
	// the backing-driver identity props (StorDriver/ZPool[Thin],
	// LvmVg, ThinPool, FileDir, StorPoolName). These keys are
	// effectively immutable — they pin a StoragePool to a specific
	// VG / zpool / directory on the host, and the satellite's
	// NewProviderFromKind reads them once at registration. Letting
	// a PUT override them silently flips the pool to a different /
	// non-existent backend, leaves every active replica still
	// UpToDate (the kernel-side DRBD device is already open) but
	// breaks every subsequent placement / autoplace / resize.
	// Refused HERE rather than at the store boundary so the wire
	// envelope carries the LINSTOR-standard 552 sub-code and points
	// at the right escape path (drop + recreate the pool, never
	// mutate the backing key on the live row).
	if msg, refused := refuseSPDriverPropMutation(&patch); refused {
		writeSPDriverPropMutationRefusal(w, node, pool, msg)

		return
	}

	if refuseUnwhitelistedProps(w, propwhitelist.StoragePool, patch.OverrideProps) {
		return
	}

	// Bug 204b: route through PatchStoragePoolSpec so the override /
	// delete delta is re-applied to the freshly-fetched StoragePool on
	// every retry. The previous `Get → mutate → Update` path used the
	// wholesale, un-retried StoragePool Update, so concurrent satellite
	// Status pushes / piraeus-operator Hello loops could silently
	// clobber the prop mutation.
	err := s.Store.StoragePools().PatchStoragePoolSpec(r.Context(), node, pool, func(sp *apiv1.StoragePool) error {
		if sp.Props == nil && (len(patch.OverrideProps) > 0 ||
			len(patch.DeleteProps) > 0 || len(patch.DeleteNamespace) > 0) {
			sp.Props = map[string]string{}
		}

		// I1: empty override value deletes the key (set-property KEY "").
		applyPropsModify(sp.Props, patch.OverrideProps, patch.DeleteProps)

		// DeleteNamespace: drop every key under the given namespace
		// prefix. Mirrors upstream LINSTOR's `delete_namespaces`
		// behaviour — the namespace separator is '/' and the prefix
		// is matched literally (no glob). An entry "Aux" drops every
		// "Aux/..." key.
		deletePropNamespaces(sp.Props, patch.DeleteNamespace)

		return nil
	})
	if err != nil {
		writeStoreError(w, err)

		return
	}

	writeJSON(w, http.StatusOK, []apiv1.APICallRc{{
		RetCode: maskInfo,
		Message: "storage pool modified: " + pool + " on " + node,
	}})
}

// handleNodeStoragePoolDelete serves DELETE /v1/nodes/{node}/storage-pools/{pool}.
//
// Idempotent: removing a pool that's already absent folds into a 200
// success envelope. Python linstor-client's `_handle_response_error`
// path tries JSON then XML to decode error responses; a bare 405 from
// Go's default mux (the previous shape with no handler registered)
// trips its `xml.etree` parser and crashes the CLI. Returning a
// proper ApiCallRc envelope on every code path keeps both
// golinstor and the Python CLI happy.
//
// Semantics: this is REGISTRY-ONLY. The store-level Delete deregisters
// the StoragePool CRD from blockstor's pool map (and the satellite
// finalizer in pkg/satellite/controllers/storagepool.go releases the
// in-memory provider). The underlying disk-level pool (LVM VG, ZFS
// zpool, file directory) stays intact — on-disk teardown is an
// out-of-band operator concern. blockstor refuses to `vgremove` /
// `zpool destroy` to avoid surprising data loss.
//
// Per-key (node, pool) resolution goes through the store's
// Spec-based resolver (Bug 55), so operator-managed CRDs whose
// metadata.name doesn't follow blockstor's canonical "<node>.<pool>"
// shape (e.g. piraeus's `zfs-thin-w3` created via `kubectl apply -f`)
// are still deletable through this endpoint. Without the resolver,
// `linstor sp d` would optimistically report "already absent" while
// the CRD lived on and List() kept showing the pool.
//
// Scenario 6.W06: refuses with 409 + FAIL_IN_USE if any Resource
// replica on `(node, pool)` still references the pool (via a Volume
// whose `StoragePool` matches). The operator must drop the
// referencing replicas first — blockstor never cascades a pool-delete
// into replica-deletes, matching upstream LINSTOR's
// `CtrlStorPoolApiCallHandler` refusal pattern. The check runs BEFORE
// the store-level Delete so a refused call leaves the pool's CRD in
// place.
func (s *Server) handleNodeStoragePoolDelete(w http.ResponseWriter, r *http.Request) {
	node := r.PathValue("node")
	pool := r.PathValue("pool")
	force := isForce(r)
	ctx := r.Context()

	var deleted apiv1.StoragePool

	(&deleteWithRollback[apiv1.StoragePool]{
		refuseIfReferenced: func() bool {
			// Bug 152 escape hatch (mirrors Bug 92 node delete,
			// Bug 111 single-node evacuate, W13 VD shrink):
			// `?force=true` skips the still-referenced refusal
			// so an operator can reclaim a pool on a dead node
			// whose Resource CRDs are already tombstoned. The
			// referencing replicas are left as-is for out-of-
			// band cleanup. Without this knob the only escape
			// path is dropping every replica by hand first,
			// which races the satellite reconciler.
			if force {
				return false
			}

			return s.refuseSPDeleteIfReferenced(w, r, node, pool)
		},
		capture: func() (apiv1.StoragePool, bool) {
			captured, ok := s.captureStoragePool(ctx, node, pool)
			deleted = captured

			return captured, ok
		},
		remove: func() error {
			return s.Store.StoragePools().Delete(ctx, node, pool)
		},
		rolledBackIfRaced: func(captured apiv1.StoragePool, capturedOK bool) bool {
			// `?force=true` callers opt past this check too.
			if force || !capturedOK {
				return false
			}

			return s.rollbackSPDeleteIfRaced(w, r, node, pool, &captured)
		},
		writeWarn: func() {
			// Promote the "already absent" path to the warn band
			// (Bug 66 alignment): the original Bug 52 fix used
			// maskInfo for both outcomes, hiding the no-op
			// replay from audit-log greppers. All other delete
			// handlers fold NotFound into the warn band
			// (warnRGNotFound, warnVDNotFound, warnVGNotFound,
			// warnNodeNotFound) — keeping this one in step makes
			// `grep WARN` reliably surface every no-op replay
			// across the entire delete surface.
			writeJSON(w, http.StatusOK, []apiv1.APICallRc{{
				RetCode: warnStoragePoolNotFound,
				Message: "storage pool already absent: " + pool + " on " + node,
			}})
		},
		writeSuccess: func() {
			// docs/shared-lun.md D26: the node property goes with the
			// node's last pool of the space.
			err := s.dropSharedNodeProp(ctx, &deleted)
			if err != nil {
				writeError(w, http.StatusInternalServerError, "storage pool deleted, "+err.Error())

				return
			}

			writeJSON(w, http.StatusOK, []apiv1.APICallRc{{
				RetCode: maskInfo,
				Message: "storage pool deleted: " + pool + " on " + node,
			}})
		},
	}).run(w)
}

// refuseSPDeleteIfReferenced runs the pre-Delete Bug 152 refusal
// walk. Returns true when the HTTP error has already been
// written (the caller must stop processing) and false when the
// delete may proceed.
func (s *Server) refuseSPDeleteIfReferenced(w http.ResponseWriter, r *http.Request, node, pool string) bool {
	// Refuse if any Resource replica on this node still references
	// the pool. We scan the full Resource list rather than per-RD
	// because the store has no (pool → resources) reverse index;
	// the cost is bounded by the cluster-wide replica count, which
	// is well below the typical Resource-list path latency budget.
	refs, err := s.referencingResources(r.Context(), node, pool)
	if err != nil {
		writeStoreError(w, err)

		return true
	}

	// A snapshot's copy can only be deleted through the pool that holds
	// it; with the pool gone the node's hold on the Snapshot is never
	// released.
	snapRefs, err := store.SnapshotsInPool(r.Context(), s.Store, node, pool)
	if err != nil {
		writeStoreError(w, err)

		return true
	}

	// docs/shared-lun.md D61: the last pool of a shared space ends the
	// space; a volume still on its LUN would be left with no coordinator
	// to remove its LV.
	sharedRefs, err := store.SharedVolumesOfLastPool(r.Context(), s.Store, node, pool)
	if err != nil {
		writeStoreError(w, err)

		return true
	}

	refs = append(refs, sharedRefs...)

	if len(refs) == 0 && len(snapRefs) == 0 {
		return false
	}

	var details []string

	if len(refs) > 0 {
		details = append(details, "Volumes that are still using the storage pool: "+strings.Join(refs, ", "))
	}

	if len(snapRefs) > 0 {
		details = append(details, "Snapshots that may have a copy in the storage pool: "+strings.Join(snapRefs, ", "))
	}

	writeJSON(w, http.StatusConflict, []apiv1.APICallRc{{
		RetCode: apiCallRcError | apiCallRcFailInUse,
		Message: "The specified storage pool '" + pool +
			"' on node '" + node + "' can not be deleted as " +
			"volumes / snapshot-volumes are still using it.",
		Details: strings.Join(details, "; "),
		Correc: "Delete the listed volumes and snapshots first, or pass " +
			"`?force=true` to bypass the refusal and accept " +
			"the orphan replicas.",
		ObjRefs: map[string]string{
			objRefNode:     node,
			objRefStorPool: pool,
		},
	}})

	return true
}

// captureStoragePool grabs a snapshot of the (node, pool) SP CRD
// so the Bug 145 post-delete re-scan has something to restore
// when a racing `r c -s <pool>` slipped past the pre-walk. The
// second return is false when the pool no longer exists at
// capture time (a benign idempotent-delete replay) — the
// rollback path is skipped in that case.
func (s *Server) captureStoragePool(ctx context.Context, node, pool string) (apiv1.StoragePool, bool) {
	sp, err := s.Store.StoragePools().Get(ctx, node, pool)
	if err != nil {
		return apiv1.StoragePool{}, false
	}

	return sp, true
}

// rollbackSPDeleteIfRaced runs the Bug 145 post-Delete re-scan.
// If a Resource reference appeared between the pre-walk and the
// Delete, restore the captured SP and write the 409 envelope the
// pre-walk would have written. Returns true when the rollback
// fired (HTTP error already written, caller must stop) and false
// when the delete is safe to commit.
func (s *Server) rollbackSPDeleteIfRaced(w http.ResponseWriter, r *http.Request, node, pool string, captured *apiv1.StoragePool) bool {
	refs, err := s.referencingResources(r.Context(), node, pool)
	if err != nil {
		writeStoreError(w, err)

		return true
	}

	if len(refs) == 0 {
		return false
	}

	// Bug 178: a Create error here used to be silently swallowed,
	// so the cluster ended up with the SP deleted, the racing
	// replica's `Props["StorPoolName"]` pointing at a dropped row,
	// and the operator handed a 409 "still in use" envelope that
	// referenced a pool which no longer exists. Surface a 500
	// envelope that names the rollback failure so the operator
	// knows the deleted primary may need manual restoration.
	createErr := s.Store.StoragePools().Create(r.Context(), captured)
	if createErr != nil {
		writeRollbackRestoreFailure(r.Context(), w, createErr,
			objRefStorPool, node+"/"+pool, "linstor sp l")

		return true
	}

	writeJSON(w, http.StatusConflict, []apiv1.APICallRc{{
		RetCode: apiCallRcError | apiCallRcFailInUse,
		Message: "The specified storage pool '" + pool +
			"' on node '" + node + "' can not be deleted as " +
			"volumes / snapshot-volumes are still using it.",
		Details: "Volumes that are still using the storage pool: " +
			strings.Join(refs, ", "),
		Correc: "Delete the listed volumes first, or pass " +
			"`?force=true` to bypass the refusal and accept " +
			"the orphan replicas.",
		ObjRefs: map[string]string{
			objRefNode:     node,
			objRefStorPool: pool,
		},
	}})

	return true
}

// referencingResources returns the `<rd>/<vol_nr>` keys of every
// Volume on `node` whose `StoragePool` matches `pool`. Used by the
// storage-pool delete refusal path (scenario 6.W06).
//
// Resources whose satellite hasn't reported Volumes yet (no
// per-replica observation) but already carry a pinned
// `Props["StorPoolName"]` reference (Bug 145: a `r c -s <pool>`
// that just persisted in the same window as the racing `sp d`)
// MUST count as "using" the pool too — without this carve-out
// the TOCTOU race window between `r c` and `sp d` would leak
// orphan Resource CRDs through the post-delete re-scan. The
// `<rd>/spec` key shape disambiguates these "spec-only" refs
// from the satellite-observed `<rd>/<vol_nr>` refs.
//
// Resources whose satellite hasn't reported Volumes AND have no
// pinned `Props["StorPoolName"]` still do NOT count — without
// either signal we can't prove the replica is bound to this
// specific pool, and refusing on a not-yet-observed replica
// would block legitimate pool removal on a freshly-restored
// cluster. Matches upstream LINSTOR, which iterates
// `VlmProviderObject`s on the pool — a replica that has not yet
// been materialized has no provider objects bound to the pool
// either.
func (s *Server) referencingResources(ctx context.Context, node, pool string) ([]string, error) {
	//nolint:wrapcheck // surfaced via writeStoreError
	return store.ReplicasInPool(ctx, s.Store, node, pool)
}

func (s *Server) handleStoragePoolsView(w http.ResponseWriter, r *http.Request) {
	// Optional filters golinstor sends: ?nodes=a,b&storage_pools=p1,p2.
	// Java LINSTOR honours both as case-insensitive set-membership;
	// we match that so /v1/view/storage-pools?nodes=X — the call
	// linstor-csi makes on every NodeRegister — does not return the
	// whole cluster's pools when only one node is asked about.
	out, err := s.listFilteredStoragePools(r.Context(),
		multiValueQuery(r, "nodes"),
		multiValueQuery(r, "storage_pools"),
		propsQuery(r))
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())

		return
	}

	// Bug 184: scrub sensitive keys from every pool's Props bag
	// before emit. Mirrors Bug 115's RD-side redaction — `linstor sp
	// lp` and `linstor sp l` both surface controller-side props
	// (StorDriver/EncryptPassphrase + Aux/* secrets) that must not
	// cross the read boundary.
	redactStoragePoolsInPlace(out)

	writeJSON(w, http.StatusOK, out)
}

// handleNodeStoragePoolsList serves GET /v1/nodes/{node}/storage-pools.
//
// Implementation note: we deliberately go through the same List()+filter
// pipeline that /v1/view/storage-pools uses rather than the store's
// ListByNode shortcut. Java LINSTOR matches node names case-insensitively on
// both paths, and ListByNode compares the stored spelling (see
// pkg/store/k8s/spellings.go), so routing the per-node handler through the same
// matchAnyName filter is what keeps the two endpoints in lockstep — a parity
// invariant the storage_pools_test.go MatchesViewFiltering test pins.
//
// This used to give a second reason, that ListByNode ran a label selector a
// hand-applied pool would not match. It selects on spec.nodeName now, which
// every pool carries whoever wrote it, so that reason no longer holds.
func (s *Server) handleNodeStoragePoolsList(w http.ResponseWriter, r *http.Request) {
	node := r.PathValue("node")

	out, err := s.listFilteredStoragePools(r.Context(), []string{node}, nil, propsQuery(r))
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())

		return
	}

	// Bug 184: same redaction as the cluster-wide view path. The
	// per-node list is the surface linstor-csi hits on every
	// NodeRegister, so a leak here surfaces on every node bootstrap.
	redactStoragePoolsInPlace(out)

	writeJSON(w, http.StatusOK, out)
}

// redactStoragePoolsInPlace walks every StoragePool's Props map and
// scrubs deny-listed keys. Centralised so the per-node + cluster-
// wide + per-pool GET paths share the same wire-edge invariant.
// Idempotent: a second pass is a no-op.
func redactStoragePoolsInPlace(pools []apiv1.StoragePool) {
	for i := range pools {
		redactSensitiveProps(pools[i].Props)
	}
}

// listFilteredStoragePools returns the wire-shape pool slice after applying
// the node / pool filters Java LINSTOR uses, matching names as the store keys
// them (naming.Same). Empty filters
// mean "no constraint on this dimension". The slice is always non-nil so
// JSON encoding yields [] instead of null — linstor-csi rejects null bodies.
func (s *Server) listFilteredStoragePools(ctx context.Context, nodeFilter, poolFilter, propFilter []string) ([]apiv1.StoragePool, error) {
	pools, err := s.Store.StoragePools().List(ctx)
	if err != nil {
		return nil, errors.Wrap(err, "list storage pools")
	}

	out := make([]apiv1.StoragePool, 0, len(pools))

	for i := range pools {
		if !matchAnyName(nodeFilter, pools[i].NodeName) {
			continue
		}

		if !matchAnyName(poolFilter, pools[i].StoragePoolName) {
			continue
		}

		// Matched against the props the caller is shown, so a filter
		// cannot probe a secret's value.
		if len(propFilter) > 0 && !matchProps(propFilter, redactedProps(pools[i].Props)) {
			continue
		}

		out = append(out, pools[i])
	}

	store.DecorateSharedPools(ctx, s.Store, out)

	return out, nil
}

func (s *Server) handleNodeStoragePoolGet(w http.ResponseWriter, r *http.Request) {
	node := r.PathValue("node")
	pool := r.PathValue("pool")

	// Pool-create hot path: `linstor sp c` / the CDP one-shot create
	// the pool and piraeus-operator / GetCapacity read it back
	// immediately, while the local informer cache may still trail the
	// write — see pkg/rest/cache_retry.go.
	sp, err := getStoragePoolWithCacheRetry(r.Context(), s.Store, node, pool)
	if err != nil {
		writeStoreError(w, err)

		return
	}

	// Bug 184: redact sensitive Props at the REST boundary. The
	// Get() returns a value copy so the mutation is local to this
	// response — the store cache stays un-redacted.
	redactSensitiveProps(sp.Props)

	pools := []apiv1.StoragePool{sp}
	store.DecorateSharedPools(r.Context(), s.Store, pools)

	writeJSON(w, http.StatusOK, pools[0])
}

// isKnownStoragePoolKind mirrors the set of apiv1.StoragePoolKind*
// constants we support on the satellite side, minus the two upstream
// kinds (OPENFLEX_TARGET, REMOTE_SPDK) we deliberately stub as
// out-of-scope. Validating here gives the satellite an immediate 400
// instead of letting a garbage CRD land in the store and surface as
// a downstream NPE.
func isKnownStoragePoolKind(kind string) bool {
	switch kind {
	case apiv1.StoragePoolKindLVM,
		apiv1.StoragePoolKindLVMThin,
		apiv1.StoragePoolKindZFS,
		apiv1.StoragePoolKindZFSThin,
		apiv1.StoragePoolKindFile,
		apiv1.StoragePoolKindFileThin,
		apiv1.StoragePoolKindDiskless,
		apiv1.StoragePoolKindSharedLVM,
		apiv1.StoragePoolKindSharedLVMQcow2:
		return true
	default:
		return false
	}
}

// handleNodeStoragePoolCreate serves POST /v1/nodes/{node}/storage-pools.
//
// Body shape mirrors upstream's `JsonGenTypes.StoragePool` (the same struct
// GET emits). The path's {node} wins over any node_name in the body so we
// can't end up creating a pool on a different node than the URL claims —
// piraeus assumes that invariant when it iterates over per-node SPs in
// its reconcile loop.
//
// Duplicate-create contract (Bug-hunt v0.1.3 Finding 1): a re-POST
// against an existing (node, pool) returns 409 + (MASK_ERROR | 508
// = FAIL_EXISTS_STOR_POOL) and does NOT mutate the live row. The
// pre-fix handler silently overwrote `Props` / `ProviderKind` /
// `FreeSpaceMgrName` from the POST body and returned 201 — a
// data-plane-impacting footgun: a retrying CSI driver or a mistaken
// `linstor sp c` repeat could wipe `StorDriver/ZPool`, flip
// `provider_kind`, etc. Mutation now lives behind PUT
// (`storage-pool modify` / `storage-pool set-property`). This
// matches upstream LINSTOR's behaviour on the same input.
func (s *Server) handleNodeStoragePoolCreate(w http.ResponseWriter, r *http.Request) {
	node := r.PathValue("node")

	body, ok := decodeStoragePoolCreate(w, r, node)
	if !ok {
		return
	}

	// Bug 63: linstor-client's `sp c <node> <pool> --pool-name <name>`
	// emits the provider-kind-agnostic `StorDriver/StorPoolName` key
	// rather than the kind-specific `StorDriver/LvmVg` / `ZPool` /
	// `ZPoolThin` / `FileDir` keys the satellite's NewProviderFromKind
	// reads. Without normalization the CRD lands in the store but
	// the satellite refuses to register the provider on its next
	// ApplyStoragePools tick — the pool shows up in `sp l` yet every
	// volume placement against it fails with `requires "StorDriver/..."
	// in props`. Expand the alias here so CLI-created pools are
	// usable end-to-end; the original key is retained because some
	// upstream clients read it back from `sp l` output.
	expandStorPoolNameAlias(&body)

	// Reject pools on ghost nodes with a clean 404. Without this the
	// store-level create would succeed (the StoragePoolStore key is
	// (node, pool) and doesn't FK to NodeStore) and the satellite
	// would learn about a pool on a node the controller doesn't
	// know — a permanent orphan from the controller's POV.
	//
	// Node-register hot path: piraeus-operator registers the node and
	// creates its pools in the same reconcile pass; the local informer
	// cache may still trail the registration write, so retry the
	// NotFound under the standard budget before refusing — see
	// pkg/rest/cache_retry.go.
	nodeObj, nodeErr := getNodeWithCacheRetry(r.Context(), s.Store, node)
	if nodeErr != nil {
		if errors.Is(nodeErr, store.ErrNotFound) {
			writeError(w, http.StatusNotFound, "node not found: "+node)

			return
		}

		writeError(w, http.StatusInternalServerError, nodeErr.Error())

		return
	}

	// Bug 135: refuse pools whose backing VG / zpool isn't in the
	// satellite's stamped discovery set. Mirrors the Bug 89 shape
	// (busy-device refusal): the source of truth is the satellite,
	// which advertises its enumerated VGs/zpools as `Aux/DiscoveredVGs`
	// / `Aux/DiscoveredZPools` on the Node CRD. Pre-flight here
	// keeps a garbage CRD out of the store; without it the create
	// 201s, the pool surfaces State=Ok in `sp l`, and the satellite
	// fails silently on the first volume placement (the v3 report's
	// exact symptom). Permissive when the satellite hasn't published
	// a discovery list yet — mid-bootstrap or older-build satellites
	// MUST NOT deadlock fresh clusters.
	if apiv1.IsSharedPoolKind(body.ProviderKind) {
		s.createSharedStoragePool(r.Context(), w, &nodeObj, &body)

		return
	}

	if refusalMsg, refused := refuseUnknownBackingStorage(&nodeObj, &body); refused {
		writeJSON(w, http.StatusBadRequest, []apiv1.APICallRc{{
			RetCode: apiCallRcError | apiCallRcFailInvldStorPoolName,
			Message: refusalMsg,
			Correc: "Apply the backing VG / zpool on the node first " +
				"(e.g. `linstor physical-storage create-device-pool`), " +
				"or check `kubectl get node.blockstor " + node +
				" -o jsonpath='{.spec.props}'` for the discovery list.",
			ObjRefs: map[string]string{
				objRefNode:     node,
				objRefStorPool: body.StoragePoolName,
			},
		}})

		return
	}

	s.writeStoragePoolCreate(w, &body, node, s.Store.StoragePools().Create(r.Context(), &body))
}

// writeStoragePoolCreate answers a storage-pool create by its outcome.
func (s *Server) writeStoragePoolCreate(w http.ResponseWriter, body *apiv1.StoragePool, node string, createErr error) {
	switch {
	case createErr == nil:
		writeJSON(w, http.StatusCreated, []apiv1.APICallRc{{
			RetCode: maskInfo,
			Message: "storage pool created: " + body.StoragePoolName + " on " + node,
		}})
	case errors.Is(createErr, store.ErrAlreadyExists):
		s.refuseDuplicateStoragePool(w, body, node)
	default:
		writeStoreError(w, createErr)
	}
}

// decodeStoragePoolCreate parses the POST body, normalises NodeName
// from the URL path, and validates the mandatory fields. Writes the
// 400 response itself and returns ok=false if anything is off.
func decodeStoragePoolCreate(w http.ResponseWriter, r *http.Request, node string) (apiv1.StoragePool, bool) {
	var body apiv1.StoragePool

	if !decodeJSON(w, r, &body) {
		return apiv1.StoragePool{}, false
	}

	body.NodeName = node

	// Bug 97: REST-boundary identifier validation runs before any
	// store call so a whitespace-only / RFC-1123-illegal pool name
	// fails fast with a LINSTOR envelope (rather than leaking the
	// k8s "metadata.name is invalid: <hex>-" error after Name()
	// mangling). See pkg/rest/input_validation.go.
	poolNameErr := validateLinstorName("storage pool", body.StoragePoolName)
	if poolNameErr != nil {
		writeError(w, http.StatusBadRequest, poolNameErr.Error())

		return apiv1.StoragePool{}, false
	}

	if body.ProviderKind == "" {
		writeError(w, http.StatusBadRequest, "provider_kind is required")

		return apiv1.StoragePool{}, false
	}

	// Scenario 6.W02: the python-linstor-client emits provider names
	// in the lowercase compressed form (`lvmthin`, `zfsthin`, `filethin`)
	// — exactly what `sp create lvmthin <node> <pool> <vg>/<thinpool>`
	// puts on the wire. The StoragePool CRD enum and the satellite's
	// NewProviderFromKind switch only accept the upstream-canonical
	// uppercase tokens, so we normalise here in one shared place.
	// Mirrors the same normalisation `physical-storage create-device-pool`
	// already applies (Bug 73 parity); both endpoints must stay in
	// lockstep so a CLI-typed name lands canonical regardless of which
	// path created it. The legacy `lvm-thin` hyphenated form is NOT
	// accepted — see TestSPCreateLVMThinHyphenRejected for the rationale.
	normalized, ok := normalizeStoragePoolKind(body.ProviderKind)
	if !ok {
		writeError(w, http.StatusBadRequest, "unknown provider_kind: "+body.ProviderKind)

		return apiv1.StoragePool{}, false
	}

	body.ProviderKind = normalized

	if !isKnownStoragePoolKind(body.ProviderKind) {
		writeError(w, http.StatusBadRequest, "unknown provider_kind: "+body.ProviderKind)

		return apiv1.StoragePool{}, false
	}

	// docs/shared-lun.md D6 and 4.1: external_locking is refused on every
	// kind, and the shared kinds need a shared space id. `LVM` / `LVM_THIN`
	// with shared_space keep today's meaning, an anti-affinity label; they
	// are not mapped to the shared kinds (N1 is not decided).
	sharedErr := validate.StoragePoolCreate(body.ProviderKind, body.SharedSpaceID, body.ExternalLocking)
	if sharedErr != nil {
		writeError(w, http.StatusBadRequest, sharedErr.Error())

		return apiv1.StoragePool{}, false
	}

	return body, true
}

// normalizeStoragePoolKind is normalizeProviderKind plus the shared kinds,
// which only a storage-pool create names: `ps cdp` initialises a device
// and does not take them (a shared LUN is initialised by the coordinator,
// docs/shared-lun.md 4.3).
func normalizeStoragePoolKind(raw string) (string, bool) {
	upper := strings.ToUpper(strings.TrimSpace(raw))
	if apiv1.IsSharedPoolKind(upper) {
		return upper, true
	}

	return normalizeProviderKind(raw)
}

// refuseDuplicateStoragePool rejects a POST against an SP that already
// exists with the upstream-LINSTOR-shaped 409 + FAIL_EXISTS_STOR_POOL
// envelope. Bug-hunt v0.1.3 Finding 1: the pre-fix handler silently
// mutated the live row's Props / ProviderKind / FreeSpaceMgrName from
// the POST body and returned 201 with "storage pool already present,
// updated in place" — a retrying CSI driver or a mistaken `linstor sp
// c` repeat could wipe `StorDriver/ZPool`, flip `provider_kind`, or
// otherwise corrupt the live row without any 4xx surface.
//
// New contract: POST is CREATE-only. Mutation lives behind
// `PUT /v1/nodes/{node}/storage-pools/{pool}` (storage-pool modify).
// The wire shape is byte-identical to upstream's `linstor sp c`
// duplicate reply: 409 + (MASK_ERROR | 508) + the existing /
// requested object refs.
func (s *Server) refuseDuplicateStoragePool(w http.ResponseWriter, body *apiv1.StoragePool, node string) {
	writeJSON(w, http.StatusConflict, []apiv1.APICallRc{{
		RetCode: apiCallRcError | apiCallRcFailExistsStorPool,
		Message: "storage pool '" + body.StoragePoolName + "' on node '" + node + "' already exists",
		Cause: "POST /v1/nodes/{node}/storage-pools is CREATE-only; the requested " +
			"(node, pool) is already registered.",
		Correc: "To change provider_kind / props / free_space_mgr_name on an " +
			"existing pool use `PUT /v1/nodes/" + node + "/storage-pools/" +
			body.StoragePoolName + "` (`linstor storage-pool set-property` / " +
			"`linstor storage-pool modify`).",
		ObjRefs: map[string]string{
			objRefNode:     node,
			objRefStorPool: body.StoragePoolName,
		},
	}})
}

// Upstream-LINSTOR property keys used to configure each provider
// kind. Duplicated from pkg/satellite/factory.go (the canonical
// declarations) to avoid an import cycle — the satellite package
// already depends on pkg/rest types indirectly through pkg/store.
// If the satellite list changes, this list must follow.
const (
	propStorPoolName = "StorDriver/StorPoolName"
	propLvmVG        = "StorDriver/LvmVg"
	propThinPool     = "StorDriver/ThinPool"
	propZPool        = "StorDriver/ZPool"
	propZPoolThin    = "StorDriver/ZPoolThin"
	propFileDir      = "StorDriver/FileDir"
)

// immutableSPDriverProps returns the StoragePool prop keys that pin
// the pool to a specific backing VG / zpool / directory on the host.
// Mutating any of these on a live StoragePool row silently flips the
// pool to a different (or non-existent) backend without re-running the
// satellite's NewProviderFromKind, which leaves every active replica
// still UpToDate at the kernel-DRBD layer but breaks every subsequent
// placement / autoplace / resize call against the pool — a P1 data-
// availability footgun. Bug 373: refuse the mutation at the REST
// boundary; the only safe path is "drop + recreate the pool with the
// new backing key".
//
// `StorDriver/StorPoolName` is in the list too because Bug 63's
// expandStorPoolNameAlias derives the kind-specific keys from it on
// the create path — letting a PUT clobber it would re-trigger the
// same alias-rewrite path against the live row and silently mutate
// the kind-specific key downstream.
//
// Returned as a function (not a package-level var) so the lint
// `gochecknoglobals` budget stays clean; the slice is tiny and the
// validator is hit once per PUT.
func immutableSPDriverProps() []string {
	return validate.ImmutableStoragePoolProps()
}

// refuseSPDriverPropMutation walks the GenericPropsModify patch and
// returns a (joined-prop-list, true) tuple when any of the immutable
// backing-driver keys would be touched. Three flanks are checked:
//
//   - override_props: an explicit value for any immutable key.
//   - delete_props: an explicit key in the immutable set.
//   - delete_namespaces: a namespace that covers any immutable key, read
//     the way the delete reads it (store.NamespaceCovers), so every
//     spelling the delete honours is refused here too. The shared
//     "StorDriver" namespace would wipe the pool's backing identity
//     wholesale.
//
// Returns ("", false) when the patch is clean (no immutable keys
// touched). The caller writes the typed-envelope error on refuse.
func refuseSPDriverPropMutation(patch *apiv1.GenericPropsModify) (string, bool) {
	if patch == nil {
		return "", false
	}

	keys := immutableSPDriverProps()
	hit := make([]string, 0, len(keys))

	for _, key := range keys {
		if _, ok := patch.OverrideProps[key]; ok {
			hit = append(hit, key)

			continue
		}

		if slices.Contains(patch.DeleteProps, key) {
			hit = append(hit, key)
		}
	}

	// delete_namespaces: a single "StorDriver" entry (or any prefix
	// that catches the immutable keys' shared "StorDriver/" namespace)
	// would otherwise nuke the backing identity wholesale. Flag the
	// whole namespace so the operator sees the actionable name.
	for _, ns := range patch.DeleteNamespace {
		for _, key := range keys {
			if store.NamespaceCovers(ns, key) {
				hit = append(hit, "delete_namespaces:"+ns)

				break
			}
		}
	}

	if len(hit) == 0 {
		return "", false
	}

	return strings.Join(hit, ", "), true
}

// writeSPDriverPropMutationRefusal emits the Bug 373 typed-envelope
// 400 response: LINSTOR sub-code 552 (FAIL_INVLD_STOR_POOL_NAME),
// operator-facing cause + correction text, and obj_refs pinning the
// (node, pool) pair so audit-log greppers can correlate against the
// originating PUT. Extracted out of handleNodeStoragePoolModify to
// keep the handler under the funlen budget.
func writeSPDriverPropMutationRefusal(w http.ResponseWriter, node, pool, msg string) {
	writeJSON(w, http.StatusBadRequest, []apiv1.APICallRc{{
		RetCode: apiCallRcError | apiCallRcFailInvldStorPoolName,
		Message: "storage pool '" + pool + "' on node '" + node +
			"': refusing to mutate backing-driver identity prop(s): " + msg,
		Cause: "the requested override_props / delete_props / " +
			"delete_namespaces touches a StorDriver/* key that pins " +
			"this StoragePool to its backing VG / zpool / directory. " +
			"These keys are read once at satellite registration; " +
			"changing them on a live pool silently desyncs the row " +
			"from the actual backend and breaks every subsequent " +
			"placement, autoplace, and resize call against the pool.",
		Correc: "drop the storage pool (`linstor sp d`) and recreate " +
			"it with the desired backing key, OR target the prop " +
			"on a freshly-created StoragePool — never mutate the " +
			"backing key on the live row.",
		ObjRefs: map[string]string{
			objRefNode:     node,
			objRefStorPool: pool,
		},
	}})
}

// expandStorPoolNameAlias normalises a pool's Spec.Props for Bug 63.
//
// Python linstor-client's `sp c <node> <pool> --pool-name <vg-or-zpool>`
// writes the provider-kind-agnostic `StorDriver/StorPoolName` prop and
// does NOT set the kind-specific key the satellite's NewProviderFromKind
// reads (`StorDriver/LvmVg`, `ZPool`, `ZPoolThin`, `FileDir`, plus
// `ThinPool` for LVM_THIN). The result was a pool that registered in
// the CRD store but failed every provider lookup on the satellite,
// with a misleading `requires "StorDriver/<key>" in props` error.
//
// Behaviour:
//
//   - If the kind-specific key for the body's ProviderKind is already
//     set, the explicit value wins and the alias is ignored (matches
//     upstream LINSTOR's "explicit > implicit" precedence).
//   - If only StorPoolName is set, copy its value into the canonical
//     kind-specific key(s). For LVM_THIN the alias is parsed as
//     `<vg>/<thin>` (the format `linstor sp c lvmthin ...` emits) and
//     each half lands in `LvmVg` / `ThinPool` respectively. A bare
//     value with no slash for LVM_THIN copies into `LvmVg` only and
//     leaves `ThinPool` empty — the satellite will surface a clear
//     "requires ThinPool" error rather than silently using the wrong
//     volume.
//   - The original `StorDriver/StorPoolName` is retained because
//     `linstor sp l` echoes it back and some operator tooling
//     compares against it.
//   - DISKLESS / unknown kinds are no-ops — DISKLESS has no underlying
//     storage and unknown kinds already 400 in decodeStoragePoolCreate.
func expandStorPoolNameAlias(body *apiv1.StoragePool) {
	if body.Props == nil {
		return
	}

	alias := body.Props[propStorPoolName]
	if alias == "" {
		return
	}

	switch body.ProviderKind {
	case apiv1.StoragePoolKindLVM, apiv1.StoragePoolKindSharedLVM, apiv1.StoragePoolKindSharedLVMQcow2:
		// A shared thin pool names the bare VG: its thin volumes are
		// qcow2 images on plain LVs, there is no thin pool LV.
		setPropIfEmpty(body.Props, propLvmVG, alias)
	case apiv1.StoragePoolKindLVMThin:
		expandLVMThinAlias(body.Props, alias)
	case apiv1.StoragePoolKindZFS:
		setPropIfEmpty(body.Props, propZPool, alias)
	case apiv1.StoragePoolKindZFSThin:
		setPropIfEmpty(body.Props, propZPoolThin, alias)
	case apiv1.StoragePoolKindFile, apiv1.StoragePoolKindFileThin:
		setPropIfEmpty(body.Props, propFileDir, alias)
	}
}

// setPropIfEmpty writes value at key only when key is currently empty.
// Mirrors the "explicit > implicit" precedence: a pre-set kind-specific
// key beats any alias we'd derive from StorPoolName.
func setPropIfEmpty(props map[string]string, key, value string) {
	if props[key] == "" {
		props[key] = value
	}
}

// expandLVMThinAlias splits the linstor-client LVM_THIN alias into its
// (VG, ThinPool) halves and writes whichever halves are still empty.
//
// linstor-client emits `<vg>/<thin>` for LVM_THIN aliases. Split on
// the first '/' so VG names containing additional slashes (unusual
// but legal in some lvm.conf setups) round-trip into LvmVg unmodified;
// the thin pool half is whatever remains. A bare alias with no slash
// lands in LvmVg only — ThinPool stays empty and the satellite will
// surface a clear "requires ThinPool" error on registration.
func expandLVMThinAlias(props map[string]string, alias string) {
	vg, thin, hasSlash := strings.Cut(alias, "/")
	if hasSlash {
		setPropIfEmpty(props, propLvmVG, vg)
		setPropIfEmpty(props, propThinPool, thin)

		return
	}

	setPropIfEmpty(props, propLvmVG, alias)
}

// Bug 135 — discovery-list pre-flight for storage-pool create.
//
// The satellite's discovery loop enumerates the host's VGs (via
// `vgs --noheadings -o vg_name`) and zpools (via `zpool list -H -o
// name`) on every tick and stamps them onto the Node CRD's Spec.Props
// under the LINSTOR `Aux/` namespace. Two keys:
//
//   - `Aux/DiscoveredVGs="vg1,vg2"`    — populated on every satellite
//     tick where `vgs` exits zero, even if the list is empty (then
//     the key holds "" — which still counts as "advertised").
//   - `Aux/DiscoveredZPools="zp1,zp2"` — same shape for `zpool list`.
//
// The two keys are distinct: a host without ZFS leaves
// `Aux/DiscoveredZPools` unset (vs. set-and-empty). The validator
// treats unset as "satellite hasn't advertised, fall through
// permissive"; an explicitly empty value counts as "advertised,
// nothing matches" → refusal.
//
// FILE / FILE_THIN / DISKLESS providers have no VG/zpool to validate
// against. They short-circuit out of the function before the lookup.
const (
	nodePropDiscoveredVGs    = "Aux/DiscoveredVGs"
	nodePropDiscoveredZPools = "Aux/DiscoveredZPools"
)

// refuseUnknownBackingStorage runs the Bug 135 pre-flight check on a
// pool create. Returns `(msg, true)` to refuse the create, or
// `("", false)` to let it proceed.
//
// Branching follows the apiv1 provider-kind constants:
//
//   - LVM      → check Props["StorDriver/LvmVg"]    against discovered VGs.
//   - LVM_THIN → same; ThinPool check is delegated to the satellite's
//     NewProviderFromKind on registration (the validator only
//     pins existence of the VG, not the thin LV inside it).
//   - ZFS      → check Props["StorDriver/ZPool"]     against discovered zpools.
//   - ZFS_THIN → check Props["StorDriver/ZPoolThin"] against discovered zpools.
//   - FILE / FILE_THIN / DISKLESS → no validation.
//
// The validator stays permissive when the satellite hasn't published
// the corresponding `Aux/Discovered*` key (mid-bootstrap, older
// satellite build). Without this carve-out a freshly-bootstrapped
// cluster would deadlock waiting for the first discovery tick.
// Mirrors the Bug 89 nil-Free fall-through.
func refuseUnknownBackingStorage(nodeObj *apiv1.Node, body *apiv1.StoragePool) (string, bool) {
	switch body.ProviderKind {
	case apiv1.StoragePoolKindLVM, apiv1.StoragePoolKindLVMThin,
		apiv1.StoragePoolKindSharedLVM, apiv1.StoragePoolKindSharedLVMQcow2:
		return checkAdvertised(nodeObj, nodePropDiscoveredVGs,
			body.Props[propLvmVG], "VG", body.ProviderKind)
	case apiv1.StoragePoolKindZFS:
		return checkAdvertised(nodeObj, nodePropDiscoveredZPools,
			body.Props[propZPool], "ZPool", body.ProviderKind)
	case apiv1.StoragePoolKindZFSThin:
		return checkAdvertised(nodeObj, nodePropDiscoveredZPools,
			body.Props[propZPoolThin], "ZPool", body.ProviderKind)
	}

	// FILE / FILE_THIN / DISKLESS: no backing VG/zpool to validate.
	return "", false
}

// checkAdvertised looks up the comma-separated discovery list on the
// node's Props bag and reports whether `want` is in the set. Returns
// `("", false)` (no refusal) when:
//
//   - The discovery key is absent entirely (satellite hasn't stamped
//     it yet — bootstrap path, see refuseUnknownBackingStorage doc).
//   - `want` is present in the advertised set.
//
// Returns `(refusalMsg, true)` when:
//
//   - The kind-specific key is empty (e.g. Bug 63's `expandLVMThinAlias`
//     decomposed `/no/such/path` into VG="" + ThinPool="no/such/path"
//     because the alias starts with `/`) AND the satellite has spoken.
//     A garbage `--pool-name` value still has to be refused even when
//     the alias expander produced a syntactically empty VG slot — the
//     v3 report's `linstor sp c lvmthin <node> <pool> /total/garbage/path`
//     case lands here.
//   - The kind-specific key is non-empty but isn't in the advertised
//     set (the headline Bug 135 case).
func checkAdvertised(nodeObj *apiv1.Node, propKey, want, label, kind string) (string, bool) {
	raw, advertised := nodeObj.Props[propKey]
	if !advertised {
		// Satellite hasn't published a discovery list yet (mid-bootstrap
		// or older build). Permissive fall-through, matches the Bug 89
		// nil-Free fall-through.
		return "", false
	}

	if want == "" {
		// Discovery list is present but the caller didn't supply a
		// backing-storage identifier — e.g. Bug 63's alias decomposed
		// `/garbage` into VG="" because the path starts with `/`, or
		// the operator hand-rolled a body with no StorDriver/* key.
		// Refuse rather than fall through to the satellite — without
		// this carve-out the v3 report's garbage-path case still slips
		// past the pre-flight.
		return "missing " + label + " in props (provider kind " + kind +
			") — satellite advertised " + label + "s: " + strconv.Quote(raw), true
	}

	for candidate := range strings.SplitSeq(raw, ",") {
		if strings.TrimSpace(candidate) == want {
			return "", false
		}
	}

	return "no " + label + " named " + strconv.Quote(want) +
		" on node " + strconv.Quote(nodeObj.Name) +
		" — satellite advertised " + label + "s: " + strconv.Quote(raw) +
		" (provider kind " + kind + ")", true
}
