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
	"net/http"

	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
)

// registerAdjust wires the adjust nudges. Both endpoints are
// fire-and-forget: they verify the target exists and return 200; the
// per-replica work (`drbdadm adjust`) happens out-of-band via the
// satellite reconcile loop, which already runs adjust on every Apply.
//
// Upstream LINSTOR runs `drbdadm adjust` synchronously here. We
// intentionally don't — synchronous adjust blocks the REST handler on
// kernel I/O and surfaces flaky timeouts. The reconciler's next pass
// picks up the change idempotently.
func (s *Server) registerAdjust(mux *http.ServeMux) {
	mux.HandleFunc("POST /v1/resource-definitions/{rd}/adjust",
		s.requireStore(s.handleAdjustAll))
	mux.HandleFunc("POST /v1/resource-definitions/{rd}/resources/{node}/adjust",
		s.requireStore(s.handleAdjustOne))
}

// handleAdjustAll verifies the RD exists, then returns 200. A real
// implementation would bump a generation token the satellite watches,
// but until WatchResources lands the reconciler polls.
//
// Bug 374 (P2, hunt-caught 2026-06-02): emit an `[]ApiCallRc` envelope
// on 200 instead of a bare WriteHeader. golinstor's response parser
// (Bug 45) and python-linstor 1.27.1 (Bug 129) unconditionally json-
// decode every non-204 2xx response, so an empty body crashes the CLI
// with "Unable to parse REST json data: Expecting value: line 1
// column 1 (char 0)". Sibling write-side endpoints
// (`mutateResourceFlag`, autoplace, handleControllerPropsModify) all
// emit MASK_INFO envelopes for the same reason.
func (s *Server) handleAdjustAll(w http.ResponseWriter, r *http.Request) {
	rdName := r.PathValue("rd")

	_, err := s.Store.ResourceDefinitions().Get(r.Context(), rdName)
	if err != nil {
		writeStoreError(w, err)

		return
	}

	writeJSON(w, http.StatusOK, []apiv1.APICallRc{{
		RetCode: maskInfo,
		Message: "resource definition adjusted: " + rdName,
		ObjRefs: map[string]string{
			objRefRscDfn: rdName,
		},
	}})
}

// handleAdjustOne is the per-replica counterpart. Same Bug 374 wire-
// shape contract as handleAdjustAll.
func (s *Server) handleAdjustOne(w http.ResponseWriter, r *http.Request) {
	rdName := r.PathValue("rd")
	node := r.PathValue("node")

	_, err := s.Store.Resources().Get(r.Context(), rdName, node)
	if err != nil {
		writeStoreError(w, err)

		return
	}

	writeJSON(w, http.StatusOK, []apiv1.APICallRc{{
		RetCode: maskInfo,
		Message: "resource adjusted: " + rdName + " on " + node,
		ObjRefs: map[string]string{
			objRefRscDfn: rdName,
			objRefNode:   node,
		},
	}})
}

// registerResourceLifecycle wires activate/deactivate. Upstream LINSTOR
// uses these for piraeus-operator's node-maintenance workflow:
// deactivate brings the kernel resource down without deleting the
// .res file or storage; activate brings it back up. We implement both
// as a flag toggle on Resource.Spec.Flags; the satellite reconciler
// reads INACTIVE and switches drbdadm up↔down accordingly.
func (s *Server) registerResourceLifecycle(mux *http.ServeMux) {
	mux.HandleFunc("POST /v1/resource-definitions/{rd}/resources/{node}/activate",
		s.requireStore(s.handleResourceActivate))
	mux.HandleFunc("POST /v1/resource-definitions/{rd}/resources/{node}/deactivate",
		s.requireStore(s.handleResourceDeactivate))
}

// handleResourceActivate clears the INACTIVE flag on the named replica.
// Idempotent: removing an already-absent flag is a no-op. The satellite
// brings the kernel resource back up on its next reconcile.
//
// Optional query parameter `?reallocate-port=true` additionally clears
// Status.DRBDPort so the controller's allocator picks a fresh free
// port on the next reconcile. This is the supported recovery for a
// TCP-port collision (Bug 46): the documented deact + act recipe
// preserves port + node-id by default, which makes it ineffective
// against a collision. Operators opt in only when they actively want
// the port to be reshuffled.
func (s *Server) handleResourceActivate(w http.ResponseWriter, r *http.Request) {
	// docs/shared-lun.md 6.1: on a shared pool activate is make-available,
	// so every door to a mapping meets the same gate.
	if s.sharedMakeAvailable(w, r, r.PathValue("rd"), r.PathValue("node"), false) {
		return
	}

	if queryFlag(r, "reallocate-port") {
		rdName := r.PathValue("rd")
		node := r.PathValue("node")

		err := s.Store.Resources().ClearDRBDPort(r.Context(), rdName, node)
		if err != nil {
			writeStoreError(w, err)

			return
		}
	}

	mutateResourceFlag(w, r, s, "INACTIVE", false, "resource activated")
}

// handleResourceDeactivate sets the INACTIVE flag. Storage stays;
// drbdadm down runs on the satellite. The Resource CRD is intact so
// activate flips it back without losing port/node-id allocations.
func (s *Server) handleResourceDeactivate(w http.ResponseWriter, r *http.Request) {
	if s.sharedUnmakeAvailable(w, r, r.PathValue("rd"), r.PathValue("node")) {
		return
	}

	mutateResourceFlag(w, r, s, "INACTIVE", true, "resource deactivated")
}

// mutateResourceFlag is the shared add/remove path for activate +
// deactivate. set=true adds the flag; set=false removes every
// occurrence. Idempotent.
//
// Routed through PatchResourceSpec (Bug 204b shape) so a controller
// reconciler writing the same Resource CRD between the read and the
// write cannot surface a 409 to the operator: the store re-fetches
// the live object and re-applies the flag mutation under
// RetryOnConflict with backoff. Upstream LINSTOR never returns 409
// on activate/deactivate and the Python CLI does not retry it — the
// pre-fix Get → mutate → Update shape leaked the optimistic-lock
// conflict straight onto the wire (release-gate
// TestGroupFRActivateDeactivate flake).
//
// Responds with an `[]ApiCallRc` envelope (Bug 45): golinstor's
// response parser calls `json.Unmarshal` against this shape
// unconditionally and fails with "Unable to parse REST json data:
// Expecting value" on empty 200 bodies. The Python CLI also
// dereferences `replies[0].ret_code` the same way every other write
// endpoint does — see the comment on handleRGCreate.
func mutateResourceFlag(w http.ResponseWriter, r *http.Request, s *Server, flag string, set bool, action string) {
	rdName := r.PathValue("rd")
	node := r.PathValue("node")

	err := s.Store.Resources().PatchResourceSpec(r.Context(), rdName, node,
		func(res *apiv1.Resource) error {
			res.Flags = applyFlagMutation(res.Flags, flag, set)

			return nil
		})
	if err != nil {
		writeStoreError(w, err)

		return
	}

	writeJSON(w, http.StatusOK, []apiv1.APICallRc{{
		RetCode: maskInfo,
		Message: action + ": " + rdName + " on " + node,
	}})
}

// applyFlagMutation adds or removes flag depending on set. Used by the
// activate/deactivate handlers; kept distinct from the Node-level
// addFlag/removeFlag helpers because those are consumed via mutator
// closures in node_lifecycle.go.
func applyFlagMutation(flags []string, flag string, set bool) []string {
	out := flags[:0]
	seen := false

	for _, existing := range flags {
		if existing == flag {
			seen = true

			if !set {
				continue
			}
		}

		out = append(out, existing)
	}

	if set && !seen {
		out = append(out, flag)
	}

	return out
}
