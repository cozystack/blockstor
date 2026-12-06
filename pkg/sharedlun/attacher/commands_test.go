// SPDX-License-Identifier: Apache-2.0

package attacher_test

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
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
