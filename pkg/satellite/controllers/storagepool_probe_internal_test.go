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

package controllers

import (
	"context"
	"testing"
	"time"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
)

// A probe that returned frees its key before its answer is taken: the
// pools of a space share the key, and the request on the next pool,
// which the pool worker takes right after the answer to the first, is
// probed afresh and never told that a probe is still in flight.
func TestAProbeFreesItsKeyBeforeItAnswers(t *testing.T) {
	t.Parallel()

	var runs probeRuns

	answer := func(context.Context) blockstoriov1alpha1.PoolProbe {
		return blockstoriov1alpha1.PoolProbe{BackingPresent: true}
	}

	for n := range 5000 {
		got := runs.run(t.Context(), "shared space san-a", "shared space san-a", time.Minute, answer)
		if !got.BackingPresent || got.Unknown != "" {
			t.Fatalf("run %d right after one that returned: %+v", n, got)
		}
	}
}
