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
