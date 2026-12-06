// SPDX-License-Identifier: Apache-2.0

package attacher

import (
	"context"
	"testing"
	"time"

	"github.com/cozystack/blockstor/pkg/sharedlun/vg"
)

// seenAt is what a command found of its context as it ran.
type seenAt struct {
	err      error
	deadline time.Time
	bounded  bool
}

// ctxSeen records what each command that changes a mapping found of its
// context.
type ctxSeen struct {
	vg.LVM

	got map[string]seenAt
}

func (c *ctxSeen) LVActivate(ctx context.Context, _ string, _ []string, _ string) error {
	return c.seen(ctx, "activate")
}

func (c *ctxSeen) LVActivateReadOnly(ctx context.Context, _ string, _ []string, _ string) error {
	return c.seen(ctx, "activate read-only")
}

func (c *ctxSeen) LVDeactivate(ctx context.Context, _ string, _ []string, _ string) error {
	return c.seen(ctx, "deactivate")
}

func (c *ctxSeen) LVRefresh(ctx context.Context, _ string, _ []string, _ string) error {
	return c.seen(ctx, "refresh")
}

func (c *ctxSeen) LVKill(ctx context.Context, _ string, _ []string, _ string) error {
	return c.seen(ctx, "kill")
}

func (c *ctxSeen) seen(ctx context.Context, cmd string) error {
	deadline, bounded := ctx.Deadline()
	c.got[cmd] = seenAt{err: ctx.Err(), deadline: deadline, bounded: bounded}

	return nil
}

// Review r4 MINOR 2: every command that changes a mapping runs on a
// context its pass's end does not cancel, bounded by commandTimeout.
func TestEveryMappingCommandRunsDetached(t *testing.T) {
	t.Parallel()

	rec := &ctxSeen{got: map[string]seenAt{}}
	lvm := (&Attacher{LVM: rec}).lvm()

	pass, cancel := context.WithTimeout(t.Context(), time.Millisecond)
	cancel()

	for cmd, run := range map[string]func() error{
		"activate":           func() error { return lvm.LVActivate(pass, "vg", nil, "lv") },
		"activate read-only": func() error { return lvm.LVActivateReadOnly(pass, "vg", nil, "lv") },
		"deactivate":         func() error { return lvm.LVDeactivate(pass, "vg", nil, "lv") },
		"refresh":            func() error { return lvm.LVRefresh(pass, "vg", nil, "lv") },
		"kill":               func() error { return lvm.LVKill(pass, "vg", nil, "lv") },
	} {
		start := time.Now()

		if err := run(); err != nil {
			t.Fatalf("%s: %v", cmd, err)
		}

		got, ran := rec.got[cmd]
		if !ran {
			t.Fatalf("%s did not run", cmd)
		}

		if !got.bounded || got.deadline.Before(start.Add(commandTimeout-time.Minute)) ||
			got.deadline.After(time.Now().Add(commandTimeout)) {
			t.Errorf("%s runs bounded %v by %s, not by %s", cmd, got.bounded, time.Until(got.deadline), commandTimeout)
		}

		if got.err != nil {
			t.Errorf("%s runs on the pass's context: %v", cmd, got.err)
		}
	}
}
