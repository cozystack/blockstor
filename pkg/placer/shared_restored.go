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

package placer

import (
	"context"

	"github.com/cockroachdb/errors"

	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/store"
	"github.com/cozystack/blockstor/pkg/validate"
)

// keepSharedVolumePools drops the candidate pools that cannot hold the
// shared volumes the definition already has: a restore creates them
// before any replica (docs/shared-lun-snapshots.md S10), so no replica
// pins the space yet, and every replica must go into a pool of their
// space and format. A definition without shared volumes keeps every
// candidate.
func (p *Placer) keepSharedVolumePools(ctx context.Context, rdName string,
	candidates []apiv1.StoragePool,
) ([]apiv1.StoragePool, error) {
	vols, err := store.DefinitionSharedVolumes(ctx, p.store, rdName)
	if err != nil {
		return nil, errors.Wrapf(err, "read the shared volumes of %s", rdName)
	}

	if len(vols) == 0 {
		return candidates, nil
	}

	kept := candidates[:0:0]

	for i := range candidates {
		if validate.SharedVolumesInPool(&candidates[i], vols) == nil {
			kept = append(kept, candidates[i])
		}
	}

	return kept, nil
}
