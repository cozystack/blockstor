// SPDX-License-Identifier: Apache-2.0

package supervisor_test

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/cozystack/blockstor/pkg/qsd/daemon"
	"github.com/cozystack/blockstor/pkg/qsd/supervisor"
)

// detaches counts the removals the rig's world was asked for.
func (w *world) detaches() int {
	n := 0

	for _, call := range w.callLog() {
		if strings.HasPrefix(call, "detach") {
			n++
		}
	}

	return n
}

func (h *fakeHandle) isDead() bool {
	select {
	case <-h.exited:
		return true
	default:
		return false
	}
}

// startedStop is a rig whose volume runs and whose permit is revoked,
// with requests in flight to its disk; stop runs the Stop in the
// background and reports its result.
func startedStop(t *testing.T, inflight int64, bound time.Duration) (*rig, func() <-chan error) {
	t.Helper()

	r := newRig(t)
	r.dmTimeout = bound
	// The stop alone acts: no retry restarts the volume or rewrites
	// its status meanwhile.
	r.retry = time.Hour
	r.stop()
	r.sup.Shutdown(context.Background())
	r.boot()
	r.grant()

	if _, err := r.sup.Put(context.Background(), &r.spec); err != nil {
		t.Fatal(err)
	}

	r.revoke()
	r.w.set(r.w.inflight, "/dev/vdz", inflight)

	return r, func() <-chan error {
		out := make(chan error, 1)

		go func() { out <- r.sup.Stop(context.Background(), name) }()

		return out
	}
}

// X8: an image daemon that does not answer its quit, as a frozen one,
// is killed, and the device is removed only behind a drain daemon and
// once nothing is in flight to it: `vdpa dev del` with requests in
// flight to a daemon that does not answer hangs, holding the vdpa
// netlink lock of the node.
func TestTheDeviceIsRemovedOnlyBehindADrainOnceDrained(t *testing.T) {
	// A bound well past the checks below, which a loaded machine slows.
	r, stop := startedStop(t, 3, 5*time.Second)
	r.w.mu.Lock()
	r.w.quitFail = daemon.KindImage
	r.w.mu.Unlock()

	done := stop()

	eventually(t, "the drain daemon", func() bool {
		return strings.Contains(strings.Join(r.w.callLog(), "|"), "quit image|kill image|attach drain")
	})
	never(t, "a removal with requests in flight", func() bool { return r.w.detaches() > 0 })

	r.w.set(r.w.inflight, "/dev/vdz", 0)

	if err := <-done; err != nil {
		t.Fatal(err)
	}

	if calls := strings.Join(r.w.callLog(), "|"); !strings.HasSuffix(calls, "kill image|attach drain|detach drain") {
		t.Fatalf("calls = %s", calls)
	}
}

// Requests that do not drain within the bound leave the device in
// place: the stop fails and says why, and nothing is removed.
func TestADeviceThatDoesNotDrainIsNotRemoved(t *testing.T) {
	r, stop := startedStop(t, 2, 50*time.Millisecond)

	if err := <-stop(); !errors.Is(err, supervisor.ErrNotDrained) {
		t.Fatalf("stop: %v", err)
	}

	if n := r.w.detaches(); n != 0 {
		t.Fatalf("%d removals with requests in flight", n)
	}

	if st := r.status(); st.Blocked != "Draining" {
		t.Fatalf("status %+v", st)
	}
}

// X8: a drain daemon that exits while the removal waits is replaced at
// once by the actor that waits, not after the removal returned: the
// removal waits for what only a daemon answers.
func TestADrainThatExitsDuringTheRemovalIsReplaced(t *testing.T) {
	r, stop := startedStop(t, 0, time.Minute)

	gate := make(chan struct{})
	release := sync.OnceFunc(func() { close(gate) })
	t.Cleanup(release)

	r.w.mu.Lock()
	r.w.detachGate = gate
	r.w.mu.Unlock()

	done := stop()

	eventually(t, "the removal", func() bool { return r.w.detaches() == 1 })

	drains := func() int {
		n := 0

		for _, k := range r.w.attachedKinds() {
			if k == daemon.KindDrain {
				n++
			}
		}

		return n
	}

	r.w.lastHandle().die()
	eventually(t, "a second drain daemon during the removal", func() bool { return drains() == 2 })

	release()

	if err := <-done; err != nil {
		t.Fatal(err)
	}

	if !r.w.lastHandle().isDead() {
		t.Fatal("the drain started during the removal still runs")
	}
}

// X8: a removal that does not return is given up after its bound: the
// volume is DeviceStuck, shows the call, and no second removal is
// started while the first waits.
func TestARemovalThatDoesNotReturnIsLeftBehind(t *testing.T) {
	r, stop := startedStop(t, 0, 20*time.Millisecond)

	gate := make(chan struct{})
	release := sync.OnceFunc(func() { close(gate) })
	t.Cleanup(release)

	r.w.mu.Lock()
	r.w.detachGate = gate
	r.w.mu.Unlock()

	if err := <-stop(); !errors.Is(err, supervisor.ErrDMStuck) {
		t.Fatalf("stop: %v", err)
	}

	st := r.status()
	if !strings.HasPrefix(st.Stuck, "vdpa del since ") || st.Blocked != "DeviceStuck" {
		t.Fatalf("status %+v", st)
	}

	if err := <-stop(); !errors.Is(err, supervisor.ErrDMStuck) {
		t.Fatalf("a second stop: %v", err)
	}

	if n := r.w.detaches(); n != 1 {
		t.Fatalf("%d removals, want the first only", n)
	}

	release()
	eventually(t, "the stuck removal returned", func() bool { return r.status().Stuck == "" })
}

// syncBuffer is a log sink the supervisor's goroutines write to.
type syncBuffer struct {
	mu  sync.Mutex
	buf strings.Builder
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	return b.buf.Write(p) //nolint:wrapcheck // a strings.Builder does not fail
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()

	return b.buf.String()
}

// X8: a daemon's exit and its start are logged at Info, so a restart
// and a drain daemon that took over are visible in the pod's log.
func TestDaemonExitsAndStartsAreLogged(t *testing.T) {
	r := newRig(t)

	var out syncBuffer

	r.log = slog.New(slog.NewTextHandler(&out, nil))
	r.stop()
	r.sup.Shutdown(context.Background())
	r.boot()
	r.grant()

	if _, err := r.sup.Put(context.Background(), &r.spec); err != nil {
		t.Fatal(err)
	}

	r.w.lastHandle().die()

	eventually(t, "the exit and the start logged", func() bool {
		log := out.String()

		return strings.Contains(log, `level=INFO msg="daemon exited" volume=`+name+" kind=image") &&
			strings.Count(log, `level=INFO msg="daemon started" volume=`+name+" kind=image") >= 2
	})
}

// X8: the drain daemon that stood behind a removal is logged when it
// ends with its device, as its start is.
func TestTheDrainDaemonsEndIsLogged(t *testing.T) {
	r, stop := startedStop(t, 0, time.Minute)

	var out syncBuffer

	r.log = slog.New(slog.NewTextHandler(&out, nil))
	r.stop()
	r.sup.Shutdown(context.Background())
	r.boot()
	r.grant()

	if _, err := r.sup.Put(context.Background(), &r.spec); err != nil {
		t.Fatal(err)
	}

	r.revoke()

	if err := <-stop(); err != nil {
		t.Fatal(err)
	}

	log := out.String()
	if !strings.Contains(log, `level=INFO msg="daemon started" volume=`+name+" kind=drain") ||
		!strings.Contains(log, `level=INFO msg="daemon exited" volume=`+name+` kind=drain during="removal done"`) {
		t.Fatalf("log: %s", log)
	}
}
