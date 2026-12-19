// SPDX-License-Identifier: Apache-2.0

package attacher_test

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/sharedlun/layer"
	"github.com/cozystack/blockstor/pkg/sharedlun/vg"
)

// outlast is longer than the pass's deadline in these tests.
const outlast = 200 * time.Millisecond

// seenCtx is what a command found of its context once it had outlasted
// the pass's deadline.
type seenCtx struct {
	mu      sync.Mutex
	ran     bool
	err     error
	bounded bool
}

func (s *seenCtx) record(ctx context.Context) {
	time.Sleep(outlast)

	_, bounded := ctx.Deadline()

	s.mu.Lock()
	defer s.mu.Unlock()

	s.ran, s.err, s.bounded = true, ctx.Err(), bounded
}

func (s *seenCtx) check(t *testing.T, what string) {
	t.Helper()

	s.mu.Lock()
	defer s.mu.Unlock()

	if !s.ran {
		t.Fatalf("no %s ran", what)
	}

	if s.err != nil {
		t.Fatalf("the pass's deadline cancelled %s: %v", what, s.err)
	}

	if !s.bounded {
		t.Fatalf("%s runs unbounded", what)
	}
}

// slowMkfs is a shell whose mkfs outlasts the pass.
type slowMkfs struct {
	*shell

	seen *seenCtx
}

func (s slowMkfs) Run(ctx context.Context, name string, args ...string) ([]byte, error) {
	if strings.HasPrefix(name, "mkfs.") {
		s.seen.record(ctx)
	}

	return s.shell.Run(ctx, name, args...)
}

// slowActivate is an LVM whose activation outlasts the pass.
type slowActivate struct {
	vg.LVM

	seen *seenCtx
}

func (s slowActivate) LVActivate(ctx context.Context, vgName string, devs []string, name string) error {
	s.seen.record(ctx)

	return s.LVM.LVActivate(ctx, vgName, devs, name) //nolint:wrapcheck // the fake's error
}

// Review r3 M4: the pass's deadline does not kill a mkfs; a mkfs killed
// midway leaves a device the next pass formats again or refuses for good.
func TestAPassDeadlineDoesNotKillMkfs(t *testing.T) {
	t.Parallel()

	e, sh := fsEnv(t, crdv1alpha1.SharedVolumeAttach{Epoch: 1, Nodes: []string{self}}, empty)
	seen := &seenCtx{}
	e.att.Exec = slowMkfs{shell: sh, seen: seen}
	e.att.SyncTimeout = outlast / 4

	_, _ = e.att.Sync(t.Context(), e.replica(t, self))

	seen.check(t, "mkfs")
}

// Review r3 M4: the pass's deadline does not kill an lvchange, which may
// be in the middle of a suspend.
func TestAPassDeadlineDoesNotKillAnActivation(t *testing.T) {
	t.Parallel()

	e := newEnv(t, crdv1alpha1.SharedVolumeAttach{Epoch: 1, Nodes: []string{self}}, nil)
	seen := &seenCtx{}
	e.att.LVM = slowActivate{LVM: e.att.LVM, seen: seen}
	e.att.SyncTimeout = outlast / 4

	_, _ = e.att.Sync(t.Context(), e.replica(t, self))

	seen.check(t, "the activation")
}

// deadlines records, for each command that changes a mapping, how long
// its context had left.
type deadlines struct {
	vg.LVM

	mu   sync.Mutex
	left map[string]time.Duration
}

func (d *deadlines) LVActivate(ctx context.Context, vgName string, devs []string, name string) error {
	d.seen(ctx, "activate", name)

	return d.LVM.LVActivate(ctx, vgName, devs, name) //nolint:wrapcheck // the fake's error
}

func (d *deadlines) LVActivateReadOnly(ctx context.Context, vgName string, devs []string, name string) error {
	d.seen(ctx, "activate read-only", name)

	return d.LVM.LVActivateReadOnly(ctx, vgName, devs, name) //nolint:wrapcheck // the fake's error
}

func (d *deadlines) LVDeactivate(ctx context.Context, vgName string, devs []string, name string) error {
	d.seen(ctx, "deactivate", name)

	return d.LVM.LVDeactivate(ctx, vgName, devs, name) //nolint:wrapcheck // the fake's error
}

func (d *deadlines) LVKill(ctx context.Context, vgName string, devs []string, name string) error {
	d.seen(ctx, "kill", name)

	return d.LVM.LVKill(ctx, vgName, devs, name) //nolint:wrapcheck // the fake's error
}

func (d *deadlines) seen(ctx context.Context, cmd, name string) {
	left := time.Duration(-1)
	if deadline, ok := ctx.Deadline(); ok {
		left = time.Until(deadline)
	}

	d.mu.Lock()
	defer d.mu.Unlock()

	d.left[cmd+" "+name] = left
}

// Review r4 MINOR 2: the activation of a chain, its release and a
// sweep's kill run every command that changes a mapping detached from
// the pass, by the bound of a command, not of the pass.
func TestTheChainsCommandsRunDetached(t *testing.T) {
	t.Parallel()

	e, _ := newThinEnv(t, crdv1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{self}, WriterNode: self})
	chained(t, e)

	rec := &deadlines{LVM: e.att.LVM, left: map[string]time.Duration{}}
	e.att.LVM = rec
	e.att.SyncTimeout = time.Minute

	e.syncThin(t)
	releasing(t, e)

	if _, err := e.sync(t); err != nil {
		t.Fatal(err)
	}

	// An orphan layer the sweep kills.
	dropped(e, false)

	if err := e.att.Sweep(t.Context(), "san-a"); err != nil {
		t.Fatal(err)
	}

	rec.mu.Lock()
	defer rec.mu.Unlock()

	for _, cmd := range []string{
		"activate " + layer.LVName(topC), "activate read-only " + layer.LVName(layerB),
		"deactivate " + layer.LVName(topC), "deactivate " + layer.LVName(layerB),
		"kill " + layer.LVName(layerD),
	} {
		left, ran := rec.left[cmd]
		if !ran {
			t.Fatalf("no %s: %v", cmd, rec.left)
		}

		if left <= 2*time.Minute {
			t.Errorf("%s ran on the pass's deadline: %s left", cmd, left)
		}
	}
}

// Review r5 MINOR 4: the kill of a fenced node, a table swapped under a
// device that is still open, runs detached from the pass, and so does
// the deactivation once the device closed.
func TestAFencedKillRunsDetached(t *testing.T) {
	t.Parallel()

	e := newEnv(t, crdv1alpha1.SharedVolumeAttach{
		Epoch: 6, Nodes: []string{other}, Fenced: []crdv1alpha1.SharedVolumeFence{{Node: self, Epoch: 6}},
	}, nil)
	e.setLV(func(lv *vg.LVInfo) { lv.Active, lv.Open = true, true })

	rec := &deadlines{LVM: e.att.LVM, left: map[string]time.Duration{}}
	e.att.LVM = rec
	e.att.SyncTimeout = time.Minute

	_, _ = e.sync(t)

	e.setLV(func(lv *vg.LVInfo) { lv.Open = false })

	if _, err := e.sync(t); err != nil {
		t.Fatal(err)
	}

	rec.mu.Lock()
	defer rec.mu.Unlock()

	for _, cmd := range []string{"kill " + lvName, "deactivate " + lvName} {
		left, ran := rec.left[cmd]
		if !ran {
			t.Fatalf("no %s: %v", cmd, rec.left)
		}

		if left <= 2*time.Minute {
			t.Errorf("%s ran on the pass's deadline: %s left", cmd, left)
		}
	}
}
