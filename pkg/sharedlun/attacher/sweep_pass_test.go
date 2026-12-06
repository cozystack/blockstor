// SPDX-License-Identifier: Apache-2.0

package attacher_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/sharedlun/attacher"
	"github.com/cozystack/blockstor/pkg/sharedlun/layer"
	"github.com/cozystack/blockstor/pkg/sharedlun/vg"
)

// layerE is a second layer no chain lists.
const layerE = "0000000e"

// listGate holds the first LV listing until released or until its
// context ends.
type listGate struct {
	vg.LVM

	entered, release chan struct{}

	once sync.Once
}

func (g *listGate) LVs(ctx context.Context, vgName string, devs []string) ([]vg.LVInfo, error) {
	first := false
	g.once.Do(func() { first = true })

	if first {
		close(g.entered)

		select {
		case <-g.release:
		case <-ctx.Done():
			return nil, ctx.Err() //nolint:wrapcheck // the context's own error
		}
	}

	return g.LVM.LVs(ctx, vgName, devs) //nolint:wrapcheck // the fake's error
}

// D23, review r2 N1, r3 B1: a sweep whose space's sync outlasts its
// wait skips its pass, kills nothing, and says so with ErrSweepSkipped,
// so the space is not counted as swept; the sync is not held up.
func TestASweepSkipsItsPassWhileASyncOfTheSpaceRuns(t *testing.T) {
	t.Parallel()

	e, _ := newThinEnv(t, crdv1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{self}, WriterNode: self})
	chained(t, e)
	dropped(e, false)

	gate := &listGate{LVM: e.att.LVM, entered: make(chan struct{}), release: make(chan struct{})}
	e.att.LVM = gate
	e.att.Guards = &attacher.Guards{}
	e.att.SweepWait = 50 * time.Millisecond
	res := e.replica(t, self)

	synced := make(chan error, 1)

	go func() {
		_, err := e.att.Sync(t.Context(), res)
		synced <- err
	}()

	<-gate.entered

	swept := make(chan error, 1)

	go func() { swept <- e.att.Sweep(t.Context(), "san-a") }()

	select {
	case err := <-swept:
		if !errors.Is(err, attacher.ErrSweepSkipped) {
			t.Fatalf("a skipped pass answered %v", err)
		}
	case <-time.After(5 * time.Second):
		close(gate.release)
		t.Fatal("the sweep waits past its bound")
	}

	if lv, _ := e.lvm.LV(layer.LVName(layerD)); lv.Killed || !lv.Active {
		t.Fatalf("a skipped pass touched the layer: %+v", lv)
	}

	close(gate.release)

	if err := <-synced; err != nil {
		t.Fatal(err)
	}
}

// Review r3 M1: a sweep that finds a sync of its space running waits
// for it rather than skip, so the syncs of a busy space cannot starve
// the sweep, and the pass runs once the sync left.
func TestASweepWaitsForTheSyncOfItsSpace(t *testing.T) {
	t.Parallel()

	e, _ := newThinEnv(t, crdv1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{self}, WriterNode: self})
	chained(t, e)

	gate := &listGate{LVM: e.att.LVM, entered: make(chan struct{}), release: make(chan struct{})}
	e.att.LVM = gate
	e.att.Guards = &attacher.Guards{}
	e.att.SweepWait = time.Minute
	res := e.replica(t, self)

	synced := make(chan error, 1)

	go func() {
		_, err := e.att.Sync(t.Context(), res)
		synced <- err
	}()

	<-gate.entered

	swept := make(chan error, 1)

	go func() { swept <- e.att.Sweep(t.Context(), "san-a") }()

	select {
	case err := <-swept:
		t.Fatalf("the sweep went inside the sync: %v", err)
	case <-time.After(50 * time.Millisecond):
	}

	close(gate.release)

	if err := <-synced; err != nil {
		t.Fatal(err)
	}

	select {
	case err := <-swept:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the sweep did not run once the sync left")
	}
}

// Review r2 N1: a sync's pass is bounded, so a command that hangs on the
// LUN gives the space's guard back.
func TestASyncPassIsBounded(t *testing.T) {
	t.Parallel()

	e, _ := newThinEnv(t, crdv1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{self}, WriterNode: self})

	gate := &listGate{LVM: e.att.LVM, entered: make(chan struct{}), release: make(chan struct{})}
	e.att.LVM = gate
	e.att.Guards = &attacher.Guards{}
	e.att.SyncTimeout = 50 * time.Millisecond

	res := e.replica(t, self)
	synced := make(chan error, 1)

	go func() {
		_, err := e.att.Sync(t.Context(), res)
		synced <- err
	}()

	select {
	case err := <-synced:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("a hung pass: %v", err)
		}
	case <-time.After(5 * time.Second):
		close(gate.release)
		t.Fatal("the pass is not bounded")
	}

	if err := e.att.Sweep(t.Context(), "san-a"); err != nil {
		t.Fatal(err)
	}
}

// Review r4 MINOR 1: a sweep's pass is bounded like a sync's, so a read
// that hangs on the LUN gives the space's guard back.
func TestASweepPassIsBounded(t *testing.T) {
	t.Parallel()

	e, _ := newThinEnv(t, crdv1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{self}, WriterNode: self})

	gate := &listGate{LVM: e.att.LVM, entered: make(chan struct{}), release: make(chan struct{})}
	e.att.LVM = gate
	e.att.Guards = &attacher.Guards{}
	e.att.SyncTimeout = 50 * time.Millisecond

	swept := make(chan error, 1)

	go func() { swept <- e.att.Sweep(t.Context(), "san-a") }()

	select {
	case err := <-swept:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("a hung sweep: %v", err)
		}
	case <-time.After(5 * time.Second):
		close(gate.release)
		t.Fatal("the sweep is not bounded")
	}

	if _, err := e.att.Sync(t.Context(), e.replica(t, self)); err != nil {
		t.Fatal(err)
	}
}

// Review r2 N1: a sweep reads the held chains and the recorded graphs
// once a pass, not once a layer.
func TestASweepReadsWhatIsHeldOnceAPass(t *testing.T) {
	t.Parallel()

	e, fake := newThinEnv(t, crdv1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{self}, WriterNode: self})
	chained(t, e)
	dropped(e, false)
	e.lvm.SetLV(&vg.LVInfo{
		Name: layer.LVName(layerE), SizeKib: 4096, Active: true, ReadOnly: true,
		Tags: layer.FrozenTags("san-a", layerE, layerD),
	})

	if err := e.att.Sweep(t.Context(), "san-a"); err != nil {
		t.Fatal(err)
	}

	if fake.recordsRead != 1 {
		t.Fatalf("the recorded graphs were read %d times", fake.recordsRead)
	}

	for _, name := range []string{layer.LVName(layerD), layer.LVName(layerE)} {
		if lv, _ := e.lvm.LV(name); !lv.Killed && lv.Active {
			t.Fatalf("%s is still mapped: %+v", name, lv)
		}
	}
}
