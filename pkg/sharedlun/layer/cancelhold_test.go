// SPDX-License-Identifier: Apache-2.0

package layer_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/sharedlun/layer"
	"github.com/cozystack/blockstor/pkg/store"
)

// waitingForExtension takes a commit's records and leaves it waiting for
// its base's extension: the writer reports no estimate.
func waitingForExtension(t *testing.T, mem *store.InMemory) *layer.Merge {
	t.Helper()

	merge := takeCommit(t, mem)

	step(t, mem, observed(3, 0), merge, layer.MergeRechecked)
	layerStatus(t, mem, "0000000a", func(s *crdv1alpha1.SharedLayerStatus) { s.Permission = crdv1alpha1.SharedLayerPermissionReadWrite })
	step(t, mem, estimated(3, "0000000a", 0), merge, layer.MergeWaitingForExtension)

	return merge
}

// worldOf is the planner's world as the store holds it.
func worldOf(t *testing.T, mem *store.InMemory) *layer.World {
	t.Helper()

	w := planWorld()

	layers, err := mem.SharedLayers().List(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	w.Layers = layers

	return w
}

// Review r2 N2, S25: a cancel for a snapshot or a join reaches a commit
// that waits for its base's extension: the cancel holds merges off its
// layers, and the flow closes the records rather than wait on.
func TestACancelBeforeTheStartClosesTheRecords(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	mem := mergeStore(t)
	merge := waitingForExtension(t, mem)

	held, err := layer.CancelFor(ctx, mem, "vm-a-0001", layer.MergeHoldJoinPending, mergeNow())
	if err != nil || !held {
		t.Fatalf("records: %v, %v", held, err)
	}

	if hold := spec(t, mem, "0000000a").MergeHold; hold == nil || hold.Reason != layer.MergeHoldJoinPending ||
		!hold.Until.Time.Equal(mergeNow().Add(layer.CancelHoldFor)) {
		t.Fatalf("hold %+v", hold)
	}

	step(t, mem, estimated(3, "0000000a", 0), merge, layer.MergeClosingGrowth)
	layerStatus(t, mem, "0000000a", func(s *crdv1alpha1.SharedLayerStatus) { s.GrowthClosedEpoch = 3 })
	step(t, mem, estimated(3, "0000000a", 0), merge, layer.MergeCleared)

	held, err = layer.CancelFor(ctx, mem, "vm-a-0001", layer.MergeHoldJoinPending, mergeNow())
	if err != nil || held {
		t.Fatalf("records left: %v, %v", held, err)
	}
}

// Review r2 N3, S23, 8.2: once a take's cancel cleared a merge's
// records, the planner does not take the same merge again while the
// take goes on.
func TestThePlannerDoesNotRetakeAMergeATakeCancelled(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	mem := mergeStore(t)
	merge := takeCommit(t, mem)

	held, err := layer.CancelFor(ctx, mem, "vm-a-0001", layer.MergeHoldTakePending, mergeNow())
	if err != nil || !held {
		t.Fatalf("records: %v, %v", held, err)
	}

	step(t, mem, observed(3, 0), merge, layer.MergeClosingGrowth)
	layerStatus(t, mem, "0000000a", func(s *crdv1alpha1.SharedLayerStatus) { s.GrowthClosedEpoch = 3 })
	step(t, mem, observed(3, 0), merge, layer.MergeCleared)

	got, err := layer.ScheduleMerge(ctx, mem, worldOf(t, mem), name("0000000a"), mergeNow())

	var wait *layer.WaitError
	if got != nil || !errors.As(err, &wait) || wait.Reason != layer.MergeHoldTakePending {
		t.Fatalf("scheduled %+v, %v", got, err)
	}

	if recordOf(t, mem, "0000000a") != nil {
		t.Fatalf("record %+v", recordOf(t, mem, "0000000a"))
	}
}

// Review r2 N2: a hold still in force is not written again on every poll
// of a take or a join.
func TestACancelKeepsAHoldInForce(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	mem := mergeStore(t)
	takeCommit(t, mem)

	_, err := layer.CancelFor(ctx, mem, "vm-a-0001", layer.MergeHoldTakePending, mergeNow())
	if err != nil {
		t.Fatal(err)
	}

	first := spec(t, mem, "0000000a").MergeHold

	_, err = layer.CancelFor(ctx, mem, "vm-a-0001", layer.MergeHoldTakePending, mergeNow().Add(layer.CancelHoldFor/2))
	if err != nil {
		t.Fatal(err)
	}

	if again := spec(t, mem, "0000000a").MergeHold; !again.Until.Equal(&first.Until) {
		t.Fatalf("the hold was written again: %+v, then %+v", first, again)
	}

	_, err = layer.CancelFor(ctx, mem, "vm-a-0001", layer.MergeHoldTakePending, mergeNow().Add(layer.CancelHoldFor))
	if err != nil {
		t.Fatal(err)
	}

	if again := spec(t, mem, "0000000a").MergeHold; again.Until.Equal(&first.Until) {
		t.Fatalf("an expired hold was kept: %+v", again)
	}
}

// Review r2 N2, 8.2: a commit's wait for its base's extension is
// bounded; leaving the wait starts the bound again.
func TestTheWaitForAnExtensionIsBounded(t *testing.T) {
	t.Parallel()

	var waits layer.ExtensionWaits

	m := commitAB()
	now := mergeNow()

	if waits.Expired(m, layer.MergeWaitingForExtension, now) ||
		waits.Expired(m, layer.MergeWaitingForExtension, now.Add(layer.ExtensionWait-1)) {
		t.Fatal("expired before the bound")
	}

	if !waits.Expired(m, layer.MergeWaitingForExtension, now.Add(layer.ExtensionWait)) {
		t.Fatal("not expired at the bound")
	}

	if waits.Expired(m, layer.MergeStarted, now.Add(layer.ExtensionWait)) ||
		waits.Expired(m, layer.MergeWaitingForExtension, now.Add(layer.ExtensionWait+1)) {
		t.Fatal("a merge that left the wait kept its start")
	}

	other := *m
	other.Epoch++

	if waits.Expired(&other, layer.MergeWaitingForExtension, now.Add(2*layer.ExtensionWait)) {
		t.Fatal("another merge took the start of the first")
	}
}

// timedOut is a timeout of m's wait at now, held off: the hold it gets
// and which timeout in a row it is.
func timedOut(waits *layer.ExtensionWaits, m *layer.Merge, now time.Time) (time.Duration, int) {
	hold, count := waits.HoldFor(m)
	waits.TimedOut(m, now)

	return hold, count
}

// Review r3 MINOR 2: a commit whose base keeps missing its extension is
// held off longer after each timeout in a row, up to a cap; one that
// got past the wait starts again from the shortest hold, and another
// layer's count is its own. A hold not written is not counted (review
// r4 MINOR 8).
func TestTheHoldAfterAnExtensionTimeoutGrows(t *testing.T) {
	t.Parallel()

	var waits layer.ExtensionWaits

	m := commitAB()
	now := mergeNow()

	if got, count := waits.HoldFor(m); got != layer.ExtensionHoldFor || count != 1 {
		t.Fatalf("before any timeout: %s (count %d)", got, count)
	}

	for i, want := range []time.Duration{
		layer.ExtensionHoldFor, 2 * layer.ExtensionHoldFor, 4 * layer.ExtensionHoldFor,
	} {
		if got, count := timedOut(&waits, m, now); got != want || count != i+1 {
			t.Fatalf("timeout %d: held for %s (count %d), want %s", i+1, got, count, want)
		}
	}

	other := *m
	other.Layer = layer.ObjectName(space, "0000000c")

	if got, _ := timedOut(&waits, &other, now); got != layer.ExtensionHoldFor {
		t.Fatalf("another layer took the count: %s", got)
	}

	for range 10 {
		timedOut(&waits, m, now)
	}

	if got, _ := waits.HoldFor(m); got != layer.ExtensionHoldMax {
		t.Fatalf("past the cap: %s", got)
	}

	waits.Expired(m, layer.MergeStarted, now)

	if got, count := waits.HoldFor(m); got != layer.ExtensionHoldFor || count != 1 {
		t.Fatalf("after a start: %s (count %d)", got, count)
	}

	timedOut(&waits, m, now)

	later := now.Add(2*(layer.ExtensionWait+layer.ExtensionHoldMax) + time.Second)
	waits.Expired(m, layer.MergeWaitingForExtension, later)

	if got, count := waits.HoldFor(m); got != layer.ExtensionHoldFor || count != 1 {
		t.Fatalf("after a long quiet: %s (count %d)", got, count)
	}
}

// Review r4 MINOR 8: every step past the wait clears the count, and the
// count is the volume's and the layer's, whatever the case of their
// names.
func TestTheTimeoutsOfALayerAreClearedPastTheWait(t *testing.T) {
	t.Parallel()

	now := mergeNow()

	for _, step := range []layer.MergeStep{layer.MergeStarted, layer.MergeRunning, layer.MergeRecorded} {
		var waits layer.ExtensionWaits

		m := commitAB()
		timedOut(&waits, m, now)
		waits.Expired(m, step, now)

		if _, count := waits.HoldFor(m); count != 1 {
			t.Fatalf("after %v: the next timeout is number %d", step, count)
		}
	}

	var waits layer.ExtensionWaits

	m := commitAB()
	timedOut(&waits, m, now)

	upper := *m
	upper.Volume, upper.Layer = strings.ToUpper(m.Volume), strings.ToUpper(m.Layer)

	if _, count := waits.HoldFor(&upper); count != 2 {
		t.Fatalf("the same volume and layer under other case: timeout number %d", count)
	}
}
