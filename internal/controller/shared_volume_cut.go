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

package controller

import (
	"context"
	"fmt"
	"time"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
)

// sharedCutGrace is how long past its deadline a cut stays on a volume's
// record: the take it belongs to fails by then and clears it itself.
const sharedCutGrace = time.Minute

// sweepCut takes a cut off the volume's record once it is past its
// deadline and the grace (docs/shared-lun-snapshots.md S24): the cut of
// a snapshot deleted or a controller stopped mid-take, which no take
// clears. It returns how long until the cut is due, zero when none is.
func (r *SharedVolumeReconciler) sweepCut(ctx context.Context, vol *blockstoriov1alpha1.SharedVolume) (time.Duration, error) {
	cut := vol.Spec.Cut
	if cut == nil {
		return 0, nil
	}

	left := cut.Deadline.Add(sharedCutGrace).Sub(r.now())
	if left > 0 {
		return left, nil
	}

	vol.Spec.Cut = nil

	err := r.Update(ctx, vol)
	if err != nil {
		return 0, fmt.Errorf("sweep the cut %s of %s: %w", cut.ID, vol.Name, err)
	}

	return 0, nil
}

func (r *SharedVolumeReconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}

	return time.Now()
}
