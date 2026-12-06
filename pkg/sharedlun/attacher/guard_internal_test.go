// SPDX-License-Identifier: Apache-2.0

package attacher

import (
	"testing"
	"time"
)

// shareWithin reports whether a sync takes the space's guard at once.
func shareWithin(g *Guards, spaceID string) bool {
	done := make(chan func(), 1)

	go func() { done <- g.share(spaceID) }()

	select {
	case release := <-done:
		release()

		return true
	case <-time.After(time.Second):
		return false
	}
}

// D23, review r2 N1: a space's guard leaves the other spaces alone, a
// sweep only tries it, and a sync is never held behind a sweep that
// waits.
func TestGuardsAreOneASpace(t *testing.T) {
	t.Parallel()

	g := &Guards{}

	release, ok := g.try("san-a")
	if !ok {
		t.Fatal("a free guard")
	}

	if !shareWithin(g, "san-b") {
		t.Fatal("a sweep of one space holds the syncs of another")
	}

	if _, ok := g.try("SAN-A"); ok {
		t.Fatal("a held guard taken again under another case")
	}

	release()

	unshare := g.share("san-a")

	if _, ok := g.try("san-a"); ok {
		t.Fatal("a sweep inside a sync")
	}

	if !shareWithin(g, "san-a") {
		t.Fatal("a sync held behind another")
	}

	unshare()

	var none *Guards

	none.share("san-a")()

	if _, ok := none.try("san-a"); !ok {
		t.Fatal("nil guards order nothing")
	}
}
