// SPDX-License-Identifier: Apache-2.0

package supervisor_test

import (
	"errors"
	"testing"
	"time"

	"github.com/cozystack/blockstor/pkg/qsd/supervisor"
)

const (
	mib    = supervisor.MiB
	gib    = 1024 * mib
	extent = 4 * mib
)

func start() time.Time { return time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC) }

func at(highest int64, seconds float64) supervisor.Sample {
	return supervisor.Sample{Highest: highest, At: start().Add(time.Duration(seconds * float64(time.Second)))}
}

func TestInitialSize(t *testing.T) {
	big := supervisor.DefaultPolicy(100*gib, extent)
	if got := supervisor.InitialSize(&big); got != 4608*mib {
		t.Fatalf("initial = %d, want extendBelow + minStep", got)
	}

	small := supervisor.DefaultPolicy(2*gib+mib, extent)
	if got := supervisor.InitialSize(&small); got != 2*gib+mib {
		t.Fatalf("small initial = %d, want the cap", got)
	}

	equal := supervisor.DefaultPolicy(4608*mib, extent)
	if got := supervisor.InitialSize(&equal); got != 4608*mib {
		t.Fatalf("equal initial = %d", got)
	}
}

// QN2: the default policy is vdsm's, a fixed step of 2560 MiB asked for
// when less than 2048 MiB is free; the write rate changes nothing.
func TestDefaultPolicyIsVdsms(t *testing.T) {
	p := supervisor.DefaultPolicy(1024*gib, extent)

	if p.ExtendBelow != 2048*mib || p.MinExtendStep != 2560*mib || p.MaxExtendStep != 2560*mib {
		t.Fatalf("defaults %+v", p)
	}

	if got := p.Step(at(0, 0), at(100*gib, 10)); got != 2560*mib {
		t.Fatalf("a busy volume steps %d MiB", got/mib)
	}

	// Asked at the first mark, the request is one step above the LV:
	// vdsm's next size, physical + chunk.
	lv := 40 * gib
	if got, ok := p.Request(at(0, 0), at(lv-2048*mib+extent, 1), lv); !ok || got != lv+2560*mib+extent {
		t.Fatalf("request %d MiB above the LV", (got-lv)/mib)
	}
}

func TestStep(t *testing.T) {
	// A widened range: the step follows the write rate.
	p := supervisor.DefaultPolicy(1024*gib, extent)
	p.MinExtendStep, p.MaxExtendStep = 1024*mib, 32768*mib
	fixed := supervisor.DefaultPolicy(1024*gib, extent)

	cases := []struct {
		name      string
		pol       *supervisor.Policy
		prev, now supervisor.Sample
		want      int64
	}{
		{"no history", &p, supervisor.Sample{}, at(10*gib, 0), p.MinExtendStep},
		{"idle", &p, at(10*gib, 0), at(10*gib+mib, 3600), p.MinExtendStep},
		{"steady 200 MiB/s", &p, at(10*gib, 0), at(10*gib+2000*mib, 10), 12000 * mib},
		{"above the maximum", &p, at(0, 0), at(100*gib, 10), p.MaxExtendStep},
		{"no time passed", &p, at(0, 5), at(gib, 5), p.MinExtendStep},
		{"offset went back", &p, at(5*gib, 0), at(gib, 5), p.MinExtendStep},
		{"fixed step", &fixed, at(0, 0), at(100*gib, 10), 2560 * mib},
	}

	for _, tc := range cases {
		if got := tc.pol.Step(tc.prev, tc.now); got != tc.want {
			t.Errorf("%s: step = %d MiB, want %d MiB", tc.name, got/mib, tc.want/mib)
		}
	}
}

func TestRequest(t *testing.T) {
	p := supervisor.DefaultPolicy(100*gib, extent)
	p.MinExtendStep, p.MaxExtendStep = 1024*mib, 32768*mib
	attach := at(0, 0)

	cases := []struct {
		name       string
		now        supervisor.Sample
		size, want int64
		ok         bool
	}{
		{"plenty free", at(1*gib, 1), 4 * gib, 0, false},
		{"exactly at the first mark", at(2*gib, 1), 4 * gib, 0, false},
		{"past it, idle", at(2*gib+1, 3600), 4 * gib, 5*gib + extent, true},
		{"past it, busy", at(2*gib+1, 10), 4 * gib, 16388 * mib, true}, // 204.8 MiB/s for 60 s
		{"capped", at(99*gib, 1), 99*gib + mib, 100 * gib, true},
		{"at the cap", at(99*gib, 1), 100 * gib, 0, false},
	}

	for _, tc := range cases {
		got, ok := p.Request(attach, tc.now, tc.size)
		if got != tc.want || ok != tc.ok {
			t.Errorf("%s: Request = %d %v, want %d %v", tc.name, got, ok, tc.want, tc.ok)
		}

		if ok && got%extent != 0 && got != p.MaxPhysical {
			t.Errorf("%s: %d not rounded to an extent", tc.name, got)
		}
	}

	noExtent := supervisor.Policy{ExtendBelow: 10, SuspendBelow: 5, MinExtendStep: 10, MaxExtendStep: 10, MaxPhysical: 1000}
	if got, _ := noExtent.Request(supervisor.Sample{}, supervisor.Sample{Highest: 5}, 10); got != 25 {
		t.Fatalf("without extent: %d", got)
	}
}

func TestMarks(t *testing.T) {
	p := supervisor.DefaultPolicy(100*gib, extent)

	cases := []struct {
		highest, size, want int64
		ok                  bool
	}{
		{0, 4 * gib, 2 * gib, true},       // first mark
		{2 * gib, 4 * gib, 3 * gib, true}, // past the first: the second
		{3 * gib, 4 * gib, 0, false},      // past the second: suspended, nothing armed
		{0, 100 * gib, 99 * gib, true},    // at the cap: the final mark
		{99 * gib, 100 * gib, 0, false},   // past it: suspended, nothing armed
		{0, mib, 0, false},                // LV below the second mark: nothing to arm
	}

	for _, tc := range cases {
		got, ok := p.Marks(tc.highest, tc.size)
		if got != tc.want || ok != tc.ok {
			t.Errorf("Marks(%d, %d) = %d %v, want %d %v", tc.highest, tc.size, got, ok, tc.want, tc.ok)
		}
	}

	if !p.ShouldSuspend(3*gib+mib, 4*gib) || p.ShouldSuspend(3*gib, 4*gib) || !p.ShouldSuspend(100*gib, 100*gib) {
		t.Fatal("ShouldSuspend")
	}

	if p.HasRoom(3*gib+1, 4*gib) || !p.HasRoom(3*gib, 4*gib) || p.HasRoom(100*gib, 100*gib) || !p.HasRoom(98*gib, 100*gib) {
		t.Fatal("HasRoom")
	}
}

// 4.3: at the cap a volume is suspended at the final mark, SuspendBelow
// under the cap but never below the fully allocated image, so a healthy
// image never stops there and a leaking one pauses instead of failing.
func TestFinalMark(t *testing.T) {
	for name, tc := range map[string]struct {
		full, mark int64
	}{
		"headroom above suspendBelow": {95 * gib, 99 * gib},
		"headroom below suspendBelow": {99*gib + 768*mib, 99*gib + 768*mib},
		"no measurement":              {0, 99 * gib},
	} {
		p := supervisor.DefaultPolicy(100*gib, extent)
		p.FullImage = tc.full

		if got, ok := p.Marks(0, 100*gib); !ok || got != tc.mark {
			t.Errorf("%s: final mark %d, want %d", name, got, tc.mark)
		}

		if p.ShouldSuspend(tc.mark-1, 100*gib) || !p.ShouldSuspend(tc.mark, 100*gib) {
			t.Errorf("%s: suspend around %d", name, tc.mark)
		}

		if tc.full > 0 && (p.ShouldSuspend(tc.full-1, 100*gib) || p.AtFinalMark(tc.full-1, 100*gib)) {
			t.Errorf("%s: a healthy image stopped at the cap", name)
		}

		// A larger cap, after a resize, ends ImageFull: the volume grows
		// again, and an LV large enough lets it go.
		p.MaxPhysical = 200 * gib
		if p.AtFinalMark(tc.mark, 100*gib) || p.ShouldSuspend(tc.mark, 104*gib) {
			t.Errorf("%s: still held after the cap grew", name)
		}
	}
}

func TestPolicyValidate(t *testing.T) {
	good := supervisor.DefaultPolicy(100*gib, extent)
	if err := good.Validate(); err != nil {
		t.Fatal(err)
	}

	if got := good.InflightBudget(); got != 768*mib {
		t.Fatalf("budget = %d", got)
	}

	bad := []func(p *supervisor.Policy){
		func(p *supervisor.Policy) { p.MaxPhysical = 0 },
		func(p *supervisor.Policy) { p.SuspendBelow = p.ExtendBelow },
		func(p *supervisor.Policy) { p.SuspendBelow = 0 },
		func(p *supervisor.Policy) { p.MinExtendStep = 0 },
		func(p *supervisor.Policy) { p.MaxExtendStep = p.MinExtendStep - 1 },
		func(p *supervisor.Policy) { p.Horizon = -1 },
	}

	for i, mutate := range bad {
		p := good
		mutate(&p)

		if err := p.Validate(); !errors.Is(err, supervisor.ErrBadPolicy) {
			t.Errorf("case %d: err = %v", i, err)
		}
	}
}
