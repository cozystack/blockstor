// SPDX-License-Identifier: Apache-2.0

package supervisor

import (
	"testing"
	"time"

	"github.com/cozystack/blockstor/pkg/qsd/holders"
)

// inc1: the history a restarted pod reads back applies only to the same
// device number and to a process it recorded.
func TestRecordedHolderHistoryApplies(t *testing.T) {
	t.Parallel()

	since := time.Unix(1000, 0)
	rec := HolderHistory{Rdev: 7, PIDs: []int{100}, Since: since, AnyLock: true, HadWrite: true}

	for _, tc := range []struct {
		name  string
		rdev  uint64
		pid   int
		apply bool
	}{
		{"the same process on the same device", 7, 100, true},
		{"another device number", 8, 100, false},
		{"another process", 7, 200, false},
	} {
		recorded := rec
		track := &holderTrack{rdev: tc.rdev, recorded: &recorded}
		track.resume([]holders.FD{{PID: tc.pid, FD: 3}})

		if track.hadWrite != tc.apply || track.anyLock != tc.apply || track.since.Equal(since) != tc.apply {
			t.Errorf("%s: %+v", tc.name, track)
		}

		if track.recorded != nil {
			t.Errorf("%s: the recorded history is kept for a later pass", tc.name)
		}
	}
}
