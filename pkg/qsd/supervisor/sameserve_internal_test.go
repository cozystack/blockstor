// SPDX-License-Identifier: Apache-2.0

package supervisor

import "testing"

// A spec that differs only in what the satellite read last (the seeds
// of the growth loops, the layers' generations) serves the volume
// alike: the watcher keeps running, and a generation matters only when
// a commit starts (S25).
func TestSameServeIgnoresWhatTheSatelliteReadLast(t *testing.T) {
	t.Parallel()

	one := VolumeSpec{DMName: "dm", Allocated: 1, MergeAllocated: 1, Generations: map[string]int64{"0000000a": 1}}
	other := one
	other.Allocated, other.MergeAllocated, other.Generations = 2, 2, map[string]int64{"0000000a": 2}

	if !sameServe(&one, &other) {
		t.Fatal("the seeds or the generations made two specs serve differently")
	}

	other.DMName = "dm2"
	if sameServe(&one, &other) {
		t.Fatal("another device served alike")
	}
}
