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
	"fmt"
	"net/http"
	"time"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/store"
)

// sharedSpaceLost reads the record of an `sp lost` of space, nil for a
// space that is not lost or not known here.
func (s *Server) sharedSpaceLost(ctx context.Context, space string) (*crdv1alpha1.StorageLost, error) {
	shared, ok := s.Store.(store.SharedStore)
	if !ok || space == "" {
		return nil, nil //nolint:nilnil // no record is the answer
	}

	obj, err := shared.SharedSpaces().Get(ctx, space)
	if errors.Is(err, store.ErrNotFound) {
		return nil, nil //nolint:nilnil // no record is the answer
	}

	if err != nil {
		return nil, fmt.Errorf("read shared space %s: %w", space, err)
	}

	return obj.Spec.Lost, nil
}

// lostSharedRc answers what with the StorageLost reason: the snapshot's
// layers are on a LUN declared lost, so nothing reads them again
// (docs/shared-lun-snapshots.md, the lost space).
func lostSharedRc(what, space string, lost *crdv1alpha1.StorageLost) *apiv1.APICallRc {
	return &apiv1.APICallRc{
		RetCode: apiCallRcError | apiv1.APICallRcMaskStorPool | apiv1.APICallRcFailStorPoolConfigurationError,
		Message: what + " refused: StorageLost: shared space " + space + " was declared lost at " +
			lost.At.UTC().Format(time.RFC3339) + " (" + lost.Pool + ")",
		Cause: "`sp lost` declared the space's LUN gone; its snapshots cannot be read, only deleted.",
		Correc: "Delete the snapshot; restore the data from a backup into a pool on working storage " +
			"(docs/storage-pool-lost.md).",
	}
}

// refuseLostShared answers 409 with the StorageLost reason when space is
// lost; true means an answer has been written.
func (s *Server) refuseLostShared(w http.ResponseWriter, r *http.Request, space, rd, what string) bool {
	lost, err := s.sharedSpaceLost(r.Context(), space)
	if err != nil {
		writeStoreError(w, err)

		return true
	}

	if lost == nil {
		return false
	}

	rc := lostSharedRc(what, space, lost)
	rc.ObjRefs = map[string]string{objRefRscDfn: rd}
	writeJSON(w, http.StatusConflict, []apiv1.APICallRc{*rc})

	return true
}
