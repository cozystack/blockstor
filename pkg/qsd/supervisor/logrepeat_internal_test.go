// SPDX-License-Identifier: Apache-2.0

package supervisor

import (
	"bytes"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"
)

var (
	errLoops  = errors.New("stat /rootfs.sqsh: no such file or directory")
	errDenied = errors.New("permission denied")
)

// nowClock is a Clock whose time the test sets; it has no tickers.
type nowClock struct{ now time.Time }

func (c *nowClock) Now() time.Time { return c.now }

func (c *nowClock) NewTicker(time.Duration) Ticker { panic("no tickers here") }

// The stand's qsd pod logged some 27 000 lines in 12 minutes: a poll
// that fails the same way every tick. Such a line is logged once, then
// once per LogRepeat with the count held back; a changed line, or another
// one, is logged at once.
func TestARepeatedLineIsHeldBack(t *testing.T) {
	t.Parallel()

	var out bytes.Buffer

	clock := &nowClock{now: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	s := &Supervisor{Log: slog.New(slog.NewTextHandler(&out, nil)), Clock: clock, LogRepeat: time.Minute}

	lines := func() []string {
		return strings.Split(strings.TrimSpace(out.String()), "\n")
	}

	for range 600 {
		s.logf("count the loop devices", "device", "/dev/mapper/bs-a", "err", errLoops)
		clock.now = clock.now.Add(100 * time.Millisecond)
	}

	// A minute of ticks: only the first line.
	if got := lines(); len(got) != 1 {
		t.Fatalf("logged %d lines in a minute:\n%s", len(got), out.String())
	}

	s.logf("count the loop devices", "device", "/dev/mapper/bs-a", "err", errLoops)

	// At the minute, the second, with the count of the 599 held back.
	got := lines()
	if len(got) != 2 || !strings.Contains(got[1], "repeatedSinceLast=599") {
		t.Fatalf("after the window:\n%s", out.String())
	}

	// Another device and another error are other lines.
	s.logf("count the loop devices", "device", "/dev/mapper/bs-b", "err", errLoops)
	s.logf("count the loop devices", "device", "/dev/mapper/bs-a", "err", errDenied)

	if got := lines(); len(got) != 4 || strings.Contains(got[2], "repeatedSinceLast") {
		t.Fatalf("a changed line was held back:\n%s", out.String())
	}

	// A change of state is logged every time it happens.
	for range 3 {
		s.logChange("QEMU's locks are visible again")
	}

	if got := lines(); len(got) != 7 {
		t.Fatalf("a change of state was held back:\n%s", out.String())
	}
}

// The lines remembered are bounded: past maxRepeatKeys, those whose
// window ended are forgotten.
func TestRepeatsForgetOldLines(t *testing.T) {
	t.Parallel()

	var r repeats

	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

	for i := range maxRepeatKeys {
		r.admit(now, time.Minute, "line", []any{i})
	}

	r.admit(now.Add(2*time.Minute), time.Minute, "line", []any{"new"})

	if len(r.lines) != 1 {
		t.Fatalf("%d lines remembered", len(r.lines))
	}
}
