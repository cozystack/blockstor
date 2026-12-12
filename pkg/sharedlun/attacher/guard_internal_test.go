// SPDX-License-Identifier: Apache-2.0

package attacher

import (
	"context"
	"testing"
	"time"
)

// shareWithin reports whether a sync takes the space's guard at once.
func shareWithin(g *Guards, spaceID string) bool {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	release, err := g.share(ctx, spaceID)
	if err != nil {
		return false
	}

	release()

	return true
}

// mustShare holds the space's guard for a sync.
func mustShare(t *testing.T, g *Guards, spaceID string) func() {
	t.Helper()

	release, err := g.share(t.Context(), spaceID)
	if err != nil {
		t.Fatal(err)
	}

	return release
}

// waiting reports whether a sweep waits for the space's guard.
func waiting(g *Guards, spaceID string) bool {
	guard := g.of(spaceID)

	guard.mu.Lock()
	defer guard.mu.Unlock()

	return guard.wanted
}

// D23, review r2 N1: a space's guard leaves the other spaces alone, and
// syncs share it.
func TestGuardsAreOneASpace(t *testing.T) {
	t.Parallel()

	g := &Guards{}

	release, ok := g.take(t.Context(), "san-a", time.Second)
	if !ok {
		t.Fatal("a free guard")
	}

	if !shareWithin(g, "san-b") {
		t.Fatal("a sweep of one space holds the syncs of another")
	}

	if _, ok := g.take(t.Context(), "SAN-A", 10*time.Millisecond); ok {
		t.Fatal("a held guard taken again under another case")
	}

	release()

	unshare := mustShare(t, g, "san-a")

	if !shareWithin(g, "san-a") {
		t.Fatal("a sync held behind another")
	}

	unshare()

	var none *Guards

	mustShare(t, none, "san-a")()

	if _, ok := none.take(t.Context(), "san-a", 0); !ok {
		t.Fatal("nil guards order nothing")
	}
}

// Review r3 M1: a sweep that finds syncs running holds new ones back and
// takes the guard once the running ones leave, so the syncs of a busy
// space cannot starve it.
func TestASweepGoesBeforeNewSyncs(t *testing.T) {
	t.Parallel()

	g := &Guards{}
	running := mustShare(t, g, "san-a")

	taken := make(chan func(), 1)

	go func() {
		release, ok := g.take(t.Context(), "san-a", time.Minute)
		if !ok {
			release = nil
		}

		taken <- release
	}()

	deadline := time.Now().Add(5 * time.Second)
	for !waiting(g, "san-a") {
		if time.Now().After(deadline) {
			t.Fatal("the sweep does not wait")
		}

		time.Sleep(time.Millisecond)
	}

	if shareWithin(g, "san-a") {
		t.Fatal("a new sync went before a waiting sweep")
	}

	running()

	var release func()

	select {
	case release = <-taken:
	case <-time.After(5 * time.Second):
		t.Fatal("the sweep did not take the guard its syncs left")
	}

	if release == nil {
		t.Fatal("the sweep gave up on a guard its syncs left")
	}

	if shareWithin(g, "san-a") {
		t.Fatal("a sync inside a sweep")
	}

	release()

	if !shareWithin(g, "san-a") {
		t.Fatal("a sync held after the sweep")
	}
}

// Review r3 M1: a sync that does not leave costs the space's other
// syncs at most the sweep's wait; the sweep then gives up.
func TestASweepGivesUpAfterItsWait(t *testing.T) {
	t.Parallel()

	g := &Guards{}
	running := mustShare(t, g, "san-a")

	defer running()

	if _, ok := g.take(t.Context(), "san-a", 50*time.Millisecond); ok {
		t.Fatal("a sweep inside a sync")
	}

	if !shareWithin(g, "san-a") {
		t.Fatal("a sync held after the sweep gave up")
	}
}

// shortSyncs runs short syncs of the space one after another until stop
// closes, and returns how long they waited in all once they are done.
func shortSyncs(g *Guards, spaceID string, stop <-chan struct{}) <-chan time.Duration {
	total := make(chan time.Duration, 1)

	go func() {
		var waited time.Duration

		defer func() { total <- waited }()

		for {
			select {
			case <-stop:
				return
			default:
			}

			start := time.Now()

			release, err := g.share(context.Background(), spaceID)
			if err != nil {
				return
			}

			waited += time.Since(start)

			time.Sleep(time.Millisecond)
			release()
		}
	}()

	return total
}

// Review r4 M1: a sync a sweep gave up on holds the space's other syncs
// back for that one wait only. The next sweeps, while it stays in, take
// the guard only when it is free; once it leaves, a sweep goes before
// new syncs again.
func TestASweepDoesNotHoldSyncsBackForASyncItGaveUpOn(t *testing.T) {
	t.Parallel()

	const wait = 100 * time.Millisecond

	g := &Guards{}
	stuck := mustShare(t, g, "san-a")

	stop := make(chan struct{})
	total := shortSyncs(g, "san-a", stop)
	start := time.Now()

	// Sweep ticks, each given the wait.
	for range 8 {
		if _, ok := g.take(t.Context(), "san-a", wait); ok {
			t.Fatal("a sweep inside a sync")
		}

		time.Sleep(wait / 2)
	}

	close(stop)

	waited := <-total
	t.Logf("the syncs waited %s of %s", waited, time.Since(start))

	// One wait, with room for a slow runner; each sweep that held them
	// back would add another.
	if waited > 3*wait {
		t.Errorf("the syncs waited %s, more than the one wait of %s", waited, wait)
	}

	later := mustShare(t, g, "san-a")

	stuck()

	taken := make(chan func(), 1)

	go func() {
		release, ok := g.take(t.Context(), "san-a", time.Minute)
		if !ok {
			release = nil
		}

		taken <- release
	}()

	deadline := time.Now().Add(5 * time.Second)
	for !waiting(g, "san-a") {
		if time.Now().After(deadline) {
			t.Fatal("no sweep goes before new syncs once the sync it gave up on left")
		}

		time.Sleep(time.Millisecond)
	}

	later()

	release := <-taken
	if release == nil {
		t.Fatal("the sweep gave up on a guard its syncs left")
	}

	release()
}

// holdsBack reports whether a sweep of the space, given a minute, waits
// for its syncs rather than give up at once.
func holdsBack(t *testing.T, g *Guards, spaceID string) bool {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	defer cancel()

	start := time.Now()

	release, ok := g.take(ctx, spaceID, time.Minute)
	if ok {
		release()
		t.Fatal("a sweep inside a sync")
	}

	return time.Since(start) >= 100*time.Millisecond
}

// Review r4 M1: a sweep gave up on every sync in at the time; the next
// ones hold new syncs back again only once all of those left.
func TestASweepWaitsAgainOnceAllItGaveUpOnLeft(t *testing.T) {
	t.Parallel()

	for name, olderFirst := range map[string]bool{"the older leaves first": true, "the newer leaves first": false} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			g := &Guards{}
			older, newer := mustShare(t, g, "san-a"), mustShare(t, g, "san-a")

			if _, ok := g.take(t.Context(), "san-a", 10*time.Millisecond); ok {
				t.Fatal("a sweep inside a sync")
			}

			after := mustShare(t, g, "san-a")

			defer after()

			first, second := newer, older
			if olderFirst {
				first, second = older, newer
			}

			first()

			if holdsBack(t, g, "san-a") {
				t.Fatal("a sweep held syncs back for a sync it gave up on")
			}

			second()

			if !holdsBack(t, g, "san-a") {
				t.Fatal("a sweep did not hold syncs back once the syncs it gave up on left")
			}
		})
	}
}
