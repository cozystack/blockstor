// SPDX-License-Identifier: Apache-2.0

package supervisor_test

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/cozystack/blockstor/pkg/qsd/daemon"
	"github.com/cozystack/blockstor/pkg/qsd/qmp"
	"github.com/cozystack/blockstor/pkg/qsd/supervisor"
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
	requests []int64
	suspends []bool
}

func (r *recorder) request(size int64) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.requests = append(r.requests, size)
}

func (r *recorder) suspend(s bool) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.suspends = append(r.suspends, s)
}

func (r *recorder) snapshot() ([]int64, []bool) {
	r.mu.Lock()
	defer r.mu.Unlock()

	return append([]int64(nil), r.requests...), append([]bool(nil), r.suspends...)
}

func newWatcher(mon *fakeMonitor, rec *recorder, size *int64) *supervisor.Watcher {
	return &supervisor.Watcher{
		Policy:        supervisor.DefaultPolicy(100*gib, extent),
		Monitor:       mon,
		LVSize:        func() int64 { return *size },
		RequestGrowth: rec.request,
		SetSuspended:  rec.suspend,
		Poll:          time.Hour,
	}
}

func TestWatcherObserve(t *testing.T) {
	mon := &fakeMonitor{}
	rec := &recorder{}
	size := 4 * gib
	w := newWatcher(mon, rec, &size)
	ctx := context.Background()

	if err := w.Arm(ctx); err != nil || len(mon.thresholds) != 1 || mon.thresholds[0] != 2*gib {
		t.Fatalf("arm: %v %v", err, mon.thresholds)
	}

	steps := []struct {
		polled, seen int64
	}{
		{1 * gib, 0},           // nothing to do; first observation reports not suspended
		{2 * gib, 0},           // at the threshold: request 8 GiB
		{2*gib + mib, 0},       // a larger request
		{2 * gib, 2*gib + mib}, // same size again, from an event: no duplicate
		{3*gib + mib, 0},       // into the suspend margin
	}

	for _, st := range steps {
		mon.set(st.polled)

		if err := w.Observe(ctx, st.seen); err != nil {
			t.Fatal(err)
		}
	}

	size = 12 * gib // extension arrived

	if err := w.Observe(ctx, 0); err != nil {
		t.Fatal(err)
	}

	requests, suspends := rec.snapshot()
	if len(requests) != 2 || requests[0] != 8*gib+extent || requests[1] != 9*gib+extent {
		t.Fatalf("requests = %v", requests)
	}

	if len(suspends) != 3 || suspends[0] || !suspends[1] || suspends[2] {
		t.Fatalf("suspends = %v", suspends)
	}

	mon.fail = true
	if err := w.Observe(ctx, 0); !errors.Is(err, errQMP) {
		t.Fatalf("err = %v", err)
	}
}

func TestWatcherRunOnEvent(t *testing.T) {
	mon := &fakeMonitor{}
	rec := &recorder{}
	size := 4 * gib
	w := newWatcher(mon, rec, &size)

	events := make(chan qmp.Event, 4)
	other, _ := json.Marshal(qmp.WriteThresholdEvent{NodeName: daemon.NodeFormat, WriteThreshold: 3 * gib})
	data, _ := json.Marshal(qmp.WriteThresholdEvent{NodeName: daemon.NodeProtocol, WriteThreshold: 2 * gib, AmountExceeded: mib})

	events <- qmp.Event{Name: qmp.EventShutdown}
	events <- qmp.Event{Name: qmp.EventBlockWriteThreshold, Data: other}
	events <- qmp.Event{Name: qmp.EventBlockWriteThreshold, Data: data}
	close(events)

	if err := w.Run(context.Background(), events); err != nil {
		t.Fatal(err)
	}

	requests, _ := rec.snapshot()
	if len(requests) != 1 || requests[0] != 8*gib+extent {
		t.Fatalf("requests = %v", requests)
	}
}

func TestWatcherRunPollsAndStops(t *testing.T) {
	mon := &fakeMonitor{highest: 3 * gib}
	rec := &recorder{}
	size := 4 * gib
	w := newWatcher(mon, rec, &size)
	w.Poll = time.Millisecond

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	if err := w.Run(ctx, make(chan qmp.Event)); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v", err)
	}

	requests, suspends := rec.snapshot()
	if len(requests) != 1 || len(suspends) != 1 || suspends[0] {
		t.Fatalf("requests = %v, suspends = %v", requests, suspends)
	}

	mon.fail = true
	w2 := newWatcher(mon, rec, &size)
	w2.Poll = time.Millisecond

	if err := w2.Run(context.Background(), make(chan qmp.Event)); !errors.Is(err, errQMP) {
		t.Fatalf("err = %v", err)
	}
}
