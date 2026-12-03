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

package thin

import (
	"time"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/qsd/supervisor"
)

// PolicyOf is the growth policy of a qcow2 volume whose cap is
// maxPhysical, in a volume group with the given extent size, under the
// space's spec.qcow2. A field left zero, which the API's defaults rule
// out, takes the supervisor's default.
func PolicyOf(spec *crdv1alpha1.SharedSpaceQcow2, maxPhysical, extent int64) supervisor.Policy {
	pol := supervisor.DefaultPolicy(maxPhysical, extent)

	setMiB(&pol.ExtendBelow, spec.ExtendBelowMiB)
	setMiB(&pol.SuspendBelow, spec.SuspendBelowMiB)
	setMiB(&pol.MinExtendStep, spec.MinExtendStepMiB)
	setMiB(&pol.MaxExtendStep, spec.MaxExtendStepMiB)

	if spec.ExtendHorizonSeconds > 0 {
		pol.Horizon = time.Duration(spec.ExtendHorizonSeconds) * time.Second
	}

	return pol
}

func setMiB(dst *int64, mib int64) {
	if mib > 0 {
		*dst = mib * supervisor.MiB
	}
}
