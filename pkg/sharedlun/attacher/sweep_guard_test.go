// SPDX-License-Identifier: Apache-2.0

package attacher_test

import (
	"context"
	"sync"
	"testing"
	"time"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/sharedlun/attacher"
	"github.com/cozystack/blockstor/pkg/sharedlun/vg"
)

// killGate holds every kill until released, and counts the LV listings
// made while a kill is held.
type killGate struct {
	vg.LVM

	killing, release chan struct{}

	mu      sync.Mutex
	held    bool
	listed  int
	started bool
}

func (g *killGate) LVKill(ctx context.Context, vgName string, devs []string, name string) error {
	g.mu.Lock()
	g.held = true

	if !g.started {
		g.started = true
		close(g.killing)
	}
	g.mu.Unlock()

	<-g.release

	g.mu.Lock()
	g.held = false
	g.mu.Unlock()

	return g.LVM.LVKill(ctx, vgName, devs, name) //nolint:wrapcheck // the fake's error
}

func (g *killGate) LVs(ctx context.Context, vgName string, devs []string) ([]vg.LVInfo, error) {
	g.mu.Lock()
	if g.held {
		g.listed++
	}
	g.mu.Unlock()

	return g.LVM.LVs(ctx, vgName, devs) //nolint:wrapcheck // the fake's error
}

func (g *killGate) listedWhileKilling() int {
	g.mu.Lock()
	defer g.mu.Unlock()

	return g.listed
}

// D23, review r1 MINOR 17: no sync of this node runs between the sweep's
// decision to kill a layer and the kill, so a grant a sync maps cannot
// fall in between and see its layer killed under it.
func TestNoSyncRunsInsideASweep(t *testing.T) {
	t.Parallel()

	e, _ := newThinEnv(t, crdv1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{self}, WriterNode: self})
	chained(t, e)
	dropped(e, false)

	gate := &killGate{LVM: e.att.LVM, killing: make(chan struct{}), release: make(chan struct{})}
	e.att.LVM = gate
	e.att.Guards = &attacher.Guards{}
	res := e.replica(t, self)

	swept := make(chan error, 1)

	go func() { swept <- e.att.Sweep(t.Context(), "san-a") }()

	<-gate.killing

	synced := make(chan error, 1)

	go func() {
		_, err := e.att.Sync(t.Context(), res)
		synced <- err
	}()

	select {
	case err := <-synced:
		t.Fatalf("a sync ran inside the sweep: %v", err)
	case <-time.After(100 * time.Millisecond):
	}

	close(gate.release)

	if err := <-swept; err != nil {
		t.Fatal(err)
	}

	if err := <-synced; err != nil {
		t.Fatal(err)
	}

	if n := gate.listedWhileKilling(); n != 0 {
		t.Fatalf("a sync listed the LVs %d times while the sweep killed", n)
	}
}
