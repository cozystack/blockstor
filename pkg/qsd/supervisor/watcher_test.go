// SPDX-License-Identifier: Apache-2.0

package supervisor_test

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/qsd/daemon"
	"github.com/cozystack/blockstor/pkg/qsd/qmp"
	"github.com/cozystack/blockstor/pkg/qsd/supervisor"
	"github.com/cozystack/blockstor/pkg/sharedlun/thin"
)

var errQMP = errors.New("qmp down")

type fakeMonitor struct {
	mu         sync.Mutex
	highest    int64
	thresholds []int64
	fail       bool
}

func (m *fakeMonitor) QueryNodeStats(context.Context) ([]qmp.BlockStats, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.fail {
		return nil, errQMP
	}

	var proto, format qmp.BlockStats

	proto.NodeName = daemon.NodeProtocol
	proto.Stats.WrHighestOffset = m.highest
	format.NodeName = daemon.NodeFormat
	format.Stats.WrHighestOffset = 999 * gib

	return []qmp.BlockStats{format, proto}, nil
}

func (m *fakeMonitor) SetWriteThreshold(_ context.Context, node string, threshold int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if node != daemon.NodeProtocol {
		return errQMP
	}

	m.thresholds = append(m.thresholds, threshold)

	return nil
}

func (m *fakeMonitor) set(highest int64) {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.highest = highest
}

type recorder struct {
	mu       sync.Mutex
	suspends []bool
	saves    []supervisor.WatchState
}

func (r *recorder) suspend(_ context.Context, hold bool) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.suspends = append(r.suspends, hold)

	return nil
}

func (r *recorder) save(s supervisor.WatchState) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.saves = append(r.saves, s)

	return nil
}

func (r *recorder) snapshot() ([]bool, []supervisor.WatchState) {
	r.mu.Lock()
	defer r.mu.Unlock()

	return append([]bool(nil), r.suspends...), append([]supervisor.WatchState(nil), r.saves...)
}

type clock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.now
}

func (c *clock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.now = c.now.Add(d)
}

type lvSize struct {
	mu   sync.Mutex
	size int64
}

func (l *lvSize) get() (int64, error) {
	l.mu.Lock()
	defer l.mu.Unlock()

	return l.size, nil
}

func (l *lvSize) set(size int64) {
	l.mu.Lock()
	defer l.mu.Unlock()

	l.size = size
}

func newWatcher(mon *fakeMonitor, rec *recorder, lv *lvSize, clk *clock) *supervisor.Watcher {
	w := &supervisor.Watcher{
		Policy:  supervisor.DefaultPolicy(100*gib, extent),
		Monitor: mon,
		LVSize:  lv.get,
		Suspend: rec.suspend,
		Save:    rec.save,
		Now:     clk.Now,
		Poll:    time.Hour,
	}
	w.Seed(&supervisor.WatchState{}, 0)

	return w
}

func (m *fakeMonitor) armed() []int64 {
	m.mu.Lock()
	defer m.mu.Unlock()

	return append([]int64(nil), m.thresholds...)
}

func TestWatcherTwoMarks(t *testing.T) {
	mon := &fakeMonitor{}
	rec := &recorder{}
	lv := &lvSize{size: 4 * gib}
	clk := &clock{now: time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)}
	w := newWatcher(mon, rec, lv, clk)
	ctx := context.Background()

	// At rest: the first mark is armed, nothing asked.
	mon.set(gib)

	if err := w.Observe(ctx, 0); err != nil {
		t.Fatal(err)
	}

	if got := mon.armed(); len(got) != 1 || got[0] != 2*gib {
		t.Fatalf("armed = %v", got)
	}

	// Past the first mark an hour later: a request one fixed step
	// above the LV (vdsm: physical + chunk), and the second mark armed.
	clk.advance(time.Hour)
	mon.set(2*gib + 1)

	if err := w.Observe(ctx, 0); err != nil {
		t.Fatal(err)
	}

	if got := w.State().Requested; got != 6656*mib+extent {
		t.Fatalf("requested = %d", got)
	}

	if got := mon.armed(); got[len(got)-1] != 3*gib {
		t.Fatalf("armed = %v", got)
	}

	// The event of the second mark: suspended, nothing armed.
	if err := w.Observe(ctx, 3*gib+mib); err != nil {
		t.Fatal(err)
	}

	suspends, _ := rec.snapshot()
	if len(suspends) != 1 || !suspends[0] {
		t.Fatalf("suspends = %v", suspends)
	}

	if got := mon.armed(); got[len(got)-1] != 0 {
		t.Fatalf("armed past the second mark = %v", got)
	}

	// The polled offset is lower than the event's: the event counts.
	if got := w.State().Highest; got != 3*gib+mib {
		t.Fatalf("highest = %d", got)
	}

	// The LV grew: released, the first mark armed again.
	lv.set(12 * gib)

	if err := w.Observe(ctx, 0); err != nil {
		t.Fatal(err)
	}

	suspends, saves := rec.snapshot()
	if len(suspends) != 2 || suspends[1] {
		t.Fatalf("suspends = %v", suspends)
	}

	if got := mon.armed(); got[len(got)-1] != 10*gib {
		t.Fatalf("armed = %v", got)
	}

	if last := saves[len(saves)-1]; last.Suspended || last.Highest != 3*gib+mib || last.LVSize != 12*gib {
		t.Fatalf("saved = %+v", last)
	}

	mon.fail = true
	if err := w.Observe(ctx, 0); !errors.Is(err, errQMP) {
		t.Fatalf("err = %v", err)
	}
}

// 4.3: at the cap the final mark is armed, and a write past it suspends
// the device instead of letting the image run out of LV.
func TestWatcherSuspendsAtTheCap(t *testing.T) {
	mon := &fakeMonitor{}
	rec := &recorder{}
	lv := &lvSize{size: 100 * gib}
	clk := &clock{now: time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)}
	w := newWatcher(mon, rec, lv, clk)
	ctx := context.Background()

	mon.set(50 * gib)

	if err := w.Observe(ctx, 0); err != nil {
		t.Fatal(err)
	}

	if got := mon.armed(); len(got) != 1 || got[0] != 99*gib {
		t.Fatalf("armed = %v, want the final mark", got)
	}

	if err := w.Observe(ctx, 99*gib+mib); err != nil {
		t.Fatal(err)
	}

	suspends, _ := rec.snapshot()
	if len(suspends) != 1 || !suspends[0] || w.State().Requested != 0 {
		t.Fatalf("suspends %v, state %+v", suspends, w.State())
	}
}

func TestWatcherKeepsItsStateAcrossARestart(t *testing.T) {
	mon := &fakeMonitor{}
	rec := &recorder{}
	lv := &lvSize{size: 4 * gib}
	clk := &clock{now: time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)}
	w := newWatcher(mon, rec, lv, clk)

	// A new daemon polls 0; the recorded state says the device was
	// suspended at 3 GiB + 1 MiB. It stays suspended without a new
	// suspend call, and the request is not repeated smaller.
	w.Seed(&supervisor.WatchState{Highest: 3*gib + mib, Suspended: true, Requested: 9 * gib}, 0)

	if err := w.Observe(context.Background(), 0); err != nil {
		t.Fatal(err)
	}

	if suspends, _ := rec.snapshot(); len(suspends) != 0 {
		t.Fatalf("suspends = %v", suspends)
	}

	if st := w.State(); !st.Suspended || st.Requested != 9*gib || st.Highest != 3*gib+mib {
		t.Fatalf("state = %+v", st)
	}

	// After a reboot only the reported allocation is left: close to the
	// mark, it asks at once.
	w2 := newWatcher(mon, rec, lv, clk)
	w2.Seed(&supervisor.WatchState{}, 2*gib+mib)

	if err := w2.Observe(context.Background(), 0); err != nil {
		t.Fatal(err)
	}

	if w2.State().Requested == 0 {
		t.Fatal("no request from the reported allocation")
	}
}

func TestWatcherSuspendsOnTheEvent(t *testing.T) {
	mon := &fakeMonitor{highest: 2*gib + 1}
	rec := &recorder{}
	lv := &lvSize{size: 4 * gib}
	clk := &clock{now: time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)}
	w := newWatcher(mon, rec, lv, clk)

	events := make(chan qmp.Event, 4)
	other, _ := json.Marshal(qmp.WriteThresholdEvent{NodeName: daemon.NodeFormat, WriteThreshold: 3 * gib})
	data, _ := json.Marshal(qmp.WriteThresholdEvent{NodeName: daemon.NodeProtocol, WriteThreshold: 3 * gib, AmountExceeded: mib})

	done := make(chan error, 1)

	go func() { done <- w.Run(context.Background(), events) }()

	// The poll is an hour away: only the event can suspend.
	events <- qmp.Event{Name: qmp.EventShutdown}
	events <- qmp.Event{Name: qmp.EventBlockWriteThreshold, Data: other}
	events <- qmp.Event{Name: qmp.EventBlockWriteThreshold, Data: data}
	close(events)

	if err := <-done; err != nil {
		t.Fatal(err)
	}

	if suspends, _ := rec.snapshot(); len(suspends) != 1 || !suspends[0] {
		t.Fatalf("suspends = %v", suspends)
	}
}

func TestWatcherRunSurvivesErrors(t *testing.T) {
	mon := &fakeMonitor{fail: true}
	rec := &recorder{}
	lv := &lvSize{size: 4 * gib}
	clk := &clock{now: time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)}
	w := newWatcher(mon, rec, lv, clk)
	w.FastPoll = time.Millisecond

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	if err := w.Run(ctx, make(chan qmp.Event)); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v", err)
	}

	if !errors.Is(w.Err(), errQMP) {
		t.Fatalf("last error = %v", w.Err())
	}
}

// growthSteps runs a writer that allocates rate bytes a second against
// a watcher with policy pol, polled every 250 ms, and an LV that grows
// to the request latency after it is asked for; the writer stops while
// the device is suspended. Every restart, when not zero, the loop starts
// again from its recorded state, as when the satellite sends a new spec.
// It returns the step of every request: the size asked for beyond the
// first mark.
func growthSteps(t *testing.T, pol supervisor.Policy, rate int64, latency, restart, run time.Duration) []int64 {
	t.Helper()

	mon := &fakeMonitor{}
	rec := &recorder{}
	lv := &lvSize{size: supervisor.InitialSize(&pol)}
	clk := &clock{now: time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)}
	w := newWatcher(mon, rec, lv, clk)
	w.Policy = pol
	ctx := context.Background()

	const tick = 250 * time.Millisecond

	var (
		highest, pending, requested int64
		due                         time.Time
		steps                       []int64
	)

	for i := range int(run / tick) {
		clk.advance(tick)

		if restart > 0 && i > 0 && time.Duration(i)*tick%restart == 0 {
			_, saves := rec.snapshot()
			w = newWatcher(mon, rec, lv, clk)
			w.Policy = pol

			if len(saves) > 0 {
				w.Seed(&saves[len(saves)-1], highest)
			}
		}

		if !w.State().Suspended {
			highest = min(highest+rate*int64(tick)/int64(time.Second), lv.size)
			mon.set(highest)
		}

		if pending > 0 && !clk.Now().Before(due) {
			lv.set(pending)
			pending = 0
		}

		if err := w.Observe(ctx, 0); err != nil {
			t.Fatal(err)
		}

		st := w.State()
		if st.Requested != requested {
			requested = st.Requested
			steps = append(steps, st.Requested-st.Highest-pol.ExtendBelow)
		}

		if pending == 0 && st.Requested > lv.size {
			pending, due = st.Requested, clk.Now().Add(latency)
		}
	}

	return steps
}

// Q13, QN2: with the step range widened, a writer allocating 13 MiB/s
// asks for 13 MiB/s times the 60 s horizon, about 780 MiB, beyond the
// first mark, also when slow extensions pause it at the second mark;
// with the default range, a fixed 2560 MiB, it asks for the minimum
// whatever its rate, which is what vdsm does.
func TestWatcherStepFollowsTheWriteRate(t *testing.T) {
	const rate = 13 * mib

	widened := supervisor.DefaultPolicy(1000*gib, extent)
	widened.MinExtendStep, widened.MaxExtendStep = 256*mib, 4096*mib

	for name, latency := range map[string]time.Duration{"fast extensions": 5 * time.Second, "pausing extensions": 90 * time.Second} {
		steps := growthSteps(t, widened, rate, latency, 0, 20*time.Minute)
		if len(steps) < 10 {
			t.Fatalf("%s: %d requests", name, len(steps))
		}

		var near int

		for _, step := range steps {
			if step < widened.MinExtendStep || step > widened.MaxExtendStep {
				t.Fatalf("%s: step %d MiB out of range", name, step/mib)
			}

			if step >= 770*mib && step <= 790*mib {
				near++
			}
		}

		if near*10 < len(steps)*9 {
			t.Errorf("%s: %d of %d steps near 780 MiB: %v", name, near, len(steps), steps)
		}
	}

	for _, step := range growthSteps(t, supervisor.DefaultPolicy(1000*gib, extent), rate, 5*time.Second, 0, 20*time.Minute) {
		if step < 2560*mib || step >= 2560*mib+extent {
			t.Fatalf("default policy: step %d MiB, want 2560", step/mib)
		}
	}
}

// X3 on the stand: the space's spec.qcow2 had a step range of 256 to
// 1024 MiB and marks 8 MiB apart, so a writer allocating 13 MiB/s was
// suspended right after each request until the extension arrived. The
// time it was held counted in the rate, and every request took the
// minimum step. The policy goes the way the satellite sends it, through
// thin.PolicyOf and the wire, the loop restarts as specs arrive, and
// extensions take a minute: every request asks for about 780 MiB.
func TestTheStandsPolicyFollowsTheWriteRateAcrossPauses(t *testing.T) {
	pol := thin.PolicyOf(&crdv1alpha1.SharedSpaceQcow2{
		ExtendBelowMiB: 72, SuspendBelowMiB: 64, MinExtendStepMiB: 256, MaxExtendStepMiB: 1024, ExtendHorizonSeconds: 60,
	}, 1000*gib, extent)

	raw, err := json.Marshal(supervisor.VolumeSpec{Policy: pol})
	if err != nil {
		t.Fatal(err)
	}

	var sent supervisor.VolumeSpec

	err = json.Unmarshal(raw, &sent)
	if err != nil {
		t.Fatal(err)
	}

	if sent.Policy != pol || pol.Horizon != time.Minute || pol.MinExtendStep != 256*mib || pol.MaxExtendStep != 1024*mib {
		t.Fatalf("policy sent %+v from %+v", sent.Policy, pol)
	}

	for _, restart := range []time.Duration{0, 10 * time.Second} {
		steps := growthSteps(t, sent.Policy, 13*mib, time.Minute, restart, 20*time.Minute)
		if len(steps) < 10 {
			t.Fatalf("restart %v: %d requests", restart, len(steps))
		}

		for _, step := range steps {
			if step < 770*mib || step > 790*mib {
				t.Fatalf("restart %v: steps %v, want about 780 MiB each", restart, steps)
			}
		}
	}
}

// silentMonitor answers no query until its context ends, as a frozen
// daemon.
type silentMonitor struct{ fakeMonitor }

func (*silentMonitor) QueryNodeStats(ctx context.Context) ([]qmp.BlockStats, error) {
	<-ctx.Done()

	return nil, ctx.Err() //nolint:wrapcheck // test
}

// QN6: each QMP call of an observation is bounded by QMPTimeout; a
// daemon whose calls run out of it counts as unanswered from the first
// such observation, and an answer clears it. A query that fails at once
// is no silence.
func TestAWatcherCountsAnUnansweredDaemon(t *testing.T) {
	t.Parallel()

	clk := &clock{now: time.Unix(1000, 0)}
	size := &lvSize{size: gib}
	rec := &recorder{}
	w := &supervisor.Watcher{
		Policy: supervisor.DefaultPolicy(10*gib, 4<<20), Monitor: &silentMonitor{},
		LVSize: size.get, Suspend: rec.suspend, Save: rec.save, Now: clk.Now,
		QMPTimeout: time.Millisecond,
	}

	err := w.Observe(t.Context(), 0)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("observe: %v", err)
	}

	clk.advance(time.Minute)

	if !w.Unanswered(30 * time.Second) {
		t.Fatal("a daemon silent for a minute counts as answering")
	}

	w.Monitor = &fakeMonitor{}

	if err := w.Observe(t.Context(), 0); err != nil {
		t.Fatal(err)
	}

	if w.Unanswered(0) {
		t.Fatal("a daemon that answered counts as silent")
	}

	w.Monitor = &fakeMonitor{fail: true}
	_ = w.Observe(t.Context(), 0)

	clk.advance(time.Minute)

	if w.Unanswered(30 * time.Second) {
		t.Fatal("a failed query counts as silence")
	}
}
