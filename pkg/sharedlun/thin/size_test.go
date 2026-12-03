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

package thin_test

import (
	"testing"

	"github.com/cozystack/blockstor/pkg/sharedlun/thin"
)

const (
	mib = int64(1) << 20
	gib = int64(1) << 30
	tib = int64(1) << 40
)

// docs/shared-lun-qcow2.md 4.3: what qemu-img measure printed for a
// fully allocated image of these sizes.
func TestMeasureMatchesQemuImg(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct{ virtual, want int64 }{
		{10 * gib, 10_739_318_784},
		{100 * gib, 107_390_828_544},
		{tib, 1_099_679_662_080},
		{10 * tib, 10_996_794_392_576},
	} {
		if got := thin.Measure(tc.virtual); got != tc.want {
			t.Errorf("measure %d: %d, qemu-img says %d", tc.virtual, got, tc.want)
		}
	}
}

// Q3: the headroom for leaked clusters is 1 % of the virtual size, at
// least suspendBelow, so that the final mark always leaves suspendBelow
// for what is in flight, and the cap is a whole number of extents.
func TestCap(t *testing.T) {
	t.Parallel()

	const extent = 4 * mib

	for _, tc := range []struct {
		virtual, suspend, headroom int64
	}{
		{10 * gib, 0, gib}, // the default suspendBelow
		{10 * gib, 512 * mib, 512 * mib},
		{100 * gib, 0, gib}, // 1 % and suspendBelow meet
		{100 * gib, 2 * gib, 2 * gib},
		{tib, 0, tib / 100},
	} {
		got := thin.Cap(tc.virtual, extent, tc.suspend)
		measured := thin.Measure(tc.virtual)

		if got%extent != 0 || got < measured+tc.headroom || got >= measured+tc.headroom+extent {
			t.Errorf("cap of %d: %d, want %d+%d rounded up to %d", tc.virtual, got, measured, tc.headroom, extent)
		}
	}
}
