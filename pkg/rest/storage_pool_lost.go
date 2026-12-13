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
	"strings"

	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/poollost"
)

// registerStoragePoolLost wires `sp lost`: DELETE, as upstream's `node
// lost`, and POST on the same path (docs/storage-pool-lost.md 3).
func (s *Server) registerStoragePoolLost(mux *http.ServeMux) {
	mux.HandleFunc("DELETE /v1/nodes/{node}/storage-pools/{pool}/lost", s.requireStore(s.handleStoragePoolLost))
	mux.HandleFunc("POST /v1/nodes/{node}/storage-pools/{pool}/lost", s.requireStore(s.handleStoragePoolLost))
}

// handleStoragePoolLost serves `sp lost`: it writes a request on the
// pool for the caller, waits for the controller's answer and gives it as
// an ApiCallRc, 200 when the storage is lost and 409 when the request is
// refused (docs/storage-pool-lost.md 3). The checks are the
// controller's; the call makes none itself.
func (s *Server) handleStoragePoolLost(w http.ResponseWriter, r *http.Request) {
	node, pool := r.PathValue("node"), r.PathValue("pool")

	answer, sp, err := poollost.Request(r.Context(), s.Store, node, pool, requester(r), s.LostAnswerWait)
	if err != nil {
		writeStoreError(w, err)

		return
	}

	// The object refs name the pool as the store spells it.
	entry, refused := poollost.APICallRc(sp.NodeName, sp.StoragePoolName, answer)

	status := http.StatusOK
	if refused {
		status = http.StatusConflict
	}

	writeJSON(w, status, []apiv1.APICallRc{entry})
}

// requester names who made the call: the subject of its client
// certificate on the TLS port, or the address on the debug port.
func requester(r *http.Request) string {
	if r.TLS != nil && len(r.TLS.PeerCertificates) > 0 {
		return "CN=" + r.TLS.PeerCertificates[0].Subject.CommonName
	}

	who := "unauthenticated client at " + r.RemoteAddr

	hint := requesterHint(r.Header.Get(apiv1.HeaderRequesterHint))
	if hint != "" {
		who += " (client-supplied, unverified: " + hint + ")"
	}

	return who
}

// maxRequesterHint bounds the client's hint in the record.
const maxRequesterHint = 128

// requesterHint keeps the printable ASCII of a client's hint, bounded.
func requesterHint(raw string) string {
	var hint strings.Builder

	for _, char := range raw {
		if hint.Len() >= maxRequesterHint {
			break
		}

		if char >= ' ' && char <= '~' {
			hint.WriteRune(char)
		}
	}

	return strings.TrimSpace(hint.String())
}
