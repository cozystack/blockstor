// SPDX-License-Identifier: Apache-2.0

/*
Copyright 2026 Cozystack contributors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

// Package supervisor runs the storage daemons of the qcow2 volumes on a
// node and owns their local data path: the daemons, the vDPA bus, the
// consumer's device-mapper device, the growth marks and the suspend
// (docs/shared-lun-qcow2.md 5.2, Q6). It has no access to the Kubernetes
// API and no knowledge of the volume lock: it serves what the satellite
// asked for, and opens an image only while the satellite's permit for
// it exists (Q18).
package supervisor

import (
	"context"
	"io"
	"log/slog"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cockroachdb/errors"

	"github.com/cozystack/blockstor/pkg/qsd/daemon"
	"github.com/cozystack/blockstor/pkg/qsd/dm"
	"github.com/cozystack/blockstor/pkg/qsd/owner"
	"github.com/cozystack/blockstor/pkg/qsd/permit"
	"github.com/cozystack/blockstor/pkg/qsd/vdpa"
)

// DefaultStall is how long the supervisor's own work may stop before it
// counts as hung (QN6): the stall check not having run, or a watcher
// still observing that long after its daemon was killed. Far longer than
// a QMP call, a device-size read and a suspend take.
const DefaultStall = 30 * time.Second

// DefaultDaemonStall is how long a daemon may leave its watcher without
// an answer before the supervisor kills that daemon alone (QN6): well
// inside the liveness window, so that a frozen daemon costs its own
// volume a restart and no other volume anything.
const DefaultDaemonStall = 10 * time.Second

// stallChecks is how many times the stall check runs within
// DaemonStall.
const stallChecks = 5

// DefaultArmPoll is how often the open count of a refusing standby
// device is read, and DefaultArmAfter how long an opener other than the
// kubelet's loop devices must hold it before the device is armed
// (docs/shared-lun-qcow2.md 9.2). KubeVirt's check and a udev probe
// open and close within milliseconds; QEMU opens and stays.
const (
	DefaultArmPoll  = 20 * time.Millisecond
	DefaultArmAfter = 100 * time.Millisecond
)

// DefaultDisarmAfter is how long an armed standby device stays armed
// with no opener but loop devices before it refuses again (9.2, R2).
const DefaultDisarmAfter = 200 * time.Millisecond

// DefaultRetry is how often a volume that could not be brought to what
// was asked for is tried again, and the shortest time between two
// starts of a daemon that keeps dying.
const DefaultRetry = time.Second

// Errors of the socket API.
var (
	// ErrNotFound: the supervisor does not know the volume.
	ErrNotFound = errors.New("qsd: no such volume")
	// ErrInUse: the consumer's device is open.
	ErrInUse = errors.New("qsd: the device is in use")

	// ErrForeignDevice: a consumer's device of the volume's name exists
	// with the dm UUID of another LV, as one a lost space left behind.
	// It is not taken over (docs/storage-pool-lost.md 4.2).
	ErrForeignDevice = errors.New("qsd: the consumer's device of this name serves another LV")
	// ErrNoPermit: the volume's permit does not exist, so no daemon is
	// started on its image (Q18).
	ErrNoPermit = errors.New("qsd: no permit to open the image")
	// ErrNoRoom: requests wait on the device and the LV has less than
	// the second mark free; the daemon starts when it has grown (9.2).
	ErrNoRoom = errors.New("qsd: waiting for the LV to grow")
	// ErrTearingDown: the volume was killed and is being torn down.
	ErrTearingDown = errors.New("qsd: the volume is being torn down")
	// ErrShrink: a smaller virtual size was asked for.
	ErrShrink = errors.New("qsd: a volume does not shrink")
	// ErrStopped: the supervisor is shutting down.
	ErrStopped = errors.New("qsd: the supervisor is stopping")
	// ErrHeldByPeer: another supervisor of the node serves the volume
	// and has not handed it over.
	ErrHeldByPeer = errors.New("qsd: another supervisor serves the volume")
	// ErrHung: the supervisor no longer does its work; the liveness
	// probe restarts the container (QN6).
	ErrHung = errors.New("qsd: the supervisor is hung")
	// ErrLogNotDrained: a daemon killed while it gave the image up left
	// requests that the drain daemon has not failed yet; the release is
	// not answered, so the other node does not take the image (9.2).
	ErrLogNotDrained = errors.New("qsd: the requests of a killed daemon are not drained yet")
	// ErrWriteLocked: the device is held with QEMU's write lock, and is
	// not turned back to refusing (Refuse).
	ErrWriteLocked = errors.New("qsd: the device is held with QEMU's write lock")
	// ErrNotNewer: a handover was asked for by a supervisor that is not
	// newer than this one; volumes move only to a newer pod.
	ErrNotNewer = errors.New("qsd: volumes are handed only to a newer supervisor")
	// ErrRetired: the supervisor hands its volumes to a newer one and
	// takes no new volume.
	ErrRetired = errors.New("qsd: the supervisor is handing its volumes over")

	// ErrUnserved: no daemon runs behind the disk, and the consumer's
	// device is not suspended or given a new table, which would wait for
	// requests that nothing answers (Q5).
	ErrUnserved = errors.New("qsd: no daemon serves the disk; the consumer's device is left as it is")

	// errGone: the actor ended before it took the request.
	errGone = errors.New("qsd: the volume's actor ended")

	// errNotExited: a daemon asked to quit has not exited yet.
	errNotExited = errors.New("qsd: the daemon has not exited")
)

// Volume kinds as GET /v1/daemons shows them.
const (
	KindImage    = "image"
	KindTeardown = "teardown"
	KindStandby  = "standby"
)

// BlockedImageFull is Status.Blocked of a volume suspended at the final
// mark of its cap (4.3): leaked clusters took the headroom, and it stays
// suspended until its cap grows or a repair frees them.
const BlockedImageFull = "ImageFull"

// Supervisor serves the volumes of one node.
type Supervisor struct {
	Store   Store
	Permits permit.Dir
	Daemons Daemons
	Host    Host
	DM      Mapper
	// Layout validates the specs.
	Layout daemon.Layout
	// Retry overrides DefaultRetry.
	Retry time.Duration
	// Poll and FastPoll override the watcher's polls.
	Poll, FastPoll time.Duration
	// Stall overrides DefaultStall.
	Stall time.Duration
	// DaemonStall overrides DefaultDaemonStall.
	DaemonStall time.Duration
	// QMPTimeout overrides the watcher's DefaultQMPTimeout.
	QMPTimeout time.Duration
	// Log receives what goes wrong in the background; nil discards it.
	Log *slog.Logger
	// Owners is the ownership of the volumes among the supervisors of
	// the node (5.6): a daemon starts on an image only with the permit
	// and the ownership both. Nil when this is the only supervisor.
	Owners Owners
	// Peers asks the other supervisors of the node to hand a volume
	// over; nil asks none.
	Peers Peers
	// Generation orders the pods of the node: a pod's is larger than
	// every pod's before it and stays across restarts of its container.
	// Volumes are handed only to a larger generation.
	Generation int64
	// Retired says that this pod handed volumes to a newer one, or that
	// a newer one runs: it serves nothing and takes nothing from a peer.
	Retired bool
	// OnRetire records the retirement durably; it is called before the
	// first volume is handed out.
	OnRetire func() error
	// ArmAtStart creates every standby device armed, with no refusing
	// state and no arming rule: the fallback of 9.2. Every request that
	// waits then asks for the image, as before QN8: the holder state is
	// not kept.
	ArmAtStart bool
	// ArmPoll and ArmAfter override DefaultArmPoll and DefaultArmAfter,
	// DisarmAfter DefaultDisarmAfter.
	ArmPoll, ArmAfter, DisarmAfter time.Duration
	// Locks reads who holds the consumers' devices and QEMU's image
	// locks on them (9.2, QN8); nil leaves Status.Holder empty.
	Locks Locks
	// LogDrainWait overrides DefaultLogDrainWait.
	LogDrainWait time.Duration
	// HolderPoll, HolderScan, LocklessAfter and HolderConfirm override
	// DefaultHolderPoll, DefaultHolderScan, DefaultLocklessAfter and
	// DefaultHolderConfirm.
	HolderPoll, HolderScan, LocklessAfter, HolderConfirm time.Duration
	// Clock is the time of the arming rule, the holder watch and the
	// drain of a log; nil is the wall clock.
	Clock Clock
	// LogRepeat overrides DefaultLogRepeat.
	LogRepeat time.Duration
	// DMTimeout overrides DefaultDMTimeout.
	DMTimeout time.Duration
	// HandoverWait overrides DefaultHandoverWait.
	HandoverWait time.Duration
	// CutHold and CutPoll override DefaultCutHold and DefaultCutPoll.
	CutHold, CutPoll time.Duration

	// repeats holds back log lines that repeat unchanged.
	repeats repeats
	// stuck are the device-mapper calls that did not return in time.
	stuck stuckCalls
	// feed counts the changes the satellite waits for (Changes).
	feed changes
	// marks are the holder state and the waiting time of each volume.
	marks marks
	// health is whether the locks and the flushes can be read.
	health  lockHealth
	flushes flushHealth

	// handing are the handovers this supervisor asked for: one at a
	// time, so that each volume pauses alone, and bounded.
	handing handovers
	// cuts are the cuts of group snapshots (docs/shared-lun-snapshots.md
	// S24); holds the suspend reasons of the consumers' devices.
	cuts     cutBook
	holds    deviceHolds
	mu       sync.Mutex
	retired  bool
	ctx      context.Context //nolint:containedctx // the life of the volumes' actors
	volumes  map[string]*volume
	stopping bool
	actors   sync.WaitGroup
	// checkedAt is when the stall check last ran, in Unix nanoseconds.
	checkedAt atomic.Int64
	// actorEnded, nil outside tests, runs between the end of a volume's
	// actor and the removal of the volume.
	actorEnded func()
}

// Start loads the recorded volumes and brings each up concurrently: an
// image daemon where its permit exists, a teardown where a kill was
// recorded (5.5). The volumes' actors live until ctx ends or Shutdown.
func (s *Supervisor) Start(ctx context.Context) error {
	// The counter starts above 0, so a waiter that knows nothing yet
	// returns at once.
	s.changed()

	records, err := s.Store.Load()
	if err != nil {
		return err
	}

	err = s.loadCuts(records)
	if err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	s.ctx = ctx
	s.volumes = map[string]*volume{}
	s.retired = s.Retired

	if s.readsLocks() {
		go s.watchHolders(ctx)
	}

	s.checkedAt.Store(time.Now().UnixNano())

	go s.watchStalls(ctx)

	// A retired pod restarted with its daemons gone: the newer pod
	// takes those volumes over by the revive path.
	if s.retired {
		return nil
	}

	for i := range records {
		s.spawn(&records[i]).post(request{op: opConverge})
	}

	s.startCuts(ctx)

	return nil
}

// Put asks for spec to be served, or for an attached volume to grow to
// a larger virtual size, and returns the consumer's device path once it
// exists.
func (s *Supervisor) Put(ctx context.Context, spec *VolumeSpec) (string, error) {
	err := spec.Validate(s.Layout)
	if err != nil {
		return "", err
	}

	res := s.ask(ctx, spec.Name, request{op: opPut, spec: spec})

	return res.path, res.err
}

// Standby asks for a standby device of spec (9.2): the consumer's device
// without the image, for a node that is attached to a volume another
// node has. A new device refuses requests until it is armed. On a
// volume this node serves it is the giving up of 9.2, step 2: the kind
// is recorded first, the image daemon quits and the device stays, armed,
// with its requests waiting. It answers with the device path once no
// daemon has the image open. No permit is needed.
func (s *Supervisor) Standby(ctx context.Context, spec *VolumeSpec) (string, error) {
	err := spec.Validate(s.Layout)
	if err != nil {
		return "", err
	}

	res := s.ask(ctx, spec.Name, request{op: opStandby, spec: spec})

	return res.path, res.err
}

// Refuse turns the armed standby device of name back to refusing: what
// waits on it fails, and the arming rule arms it again once its holder
// is still there (9.2). The satellite asks for it when a request has
// waited too long without a holder that may write: a probe that would
// otherwise hang until a switchover that may never come.
func (s *Supervisor) Refuse(ctx context.Context, name string) error {
	vol, err := s.volume(name, false)
	if err != nil {
		return err
	}

	return vol.call(ctx, request{op: opRefuse}).err
}

// Stop tears the volume down in order: the consumer's device, the bus,
// the export, quit. It answers only when no daemon has the image open.
func (s *Supervisor) Stop(ctx context.Context, name string) error {
	vol, err := s.volume(name, false)
	if errors.Is(err, ErrNotFound) {
		return nil
	}

	if err != nil {
		return err
	}

	return gone(vol.call(ctx, request{op: opStop}).err)
}

// Kill takes the image away at once: SIGKILL to the daemon, a drain
// daemon behind the device, the error target for the consumer; the rest
// of the teardown follows when the consumer closes the device (8.4). It
// answers once no daemon has the image open.
func (s *Supervisor) Kill(ctx context.Context, name string) error {
	vol, err := s.volume(name, false)
	if errors.Is(err, ErrNotFound) {
		return nil
	}

	if err != nil {
		return err
	}

	return gone(vol.call(ctx, request{op: opKill}).err)
}

// Shutdown quits every daemon in parallel and waits: a planned restart
// leaks no clusters and leaves nothing in flight; the kernel devices
// stay and the next supervisor reattaches (Q7). The recorded set stays.
func (s *Supervisor) Shutdown(ctx context.Context) {
	s.mu.Lock()
	s.stopping = true
	vols := make([]*volume, 0, len(s.volumes))

	for _, vol := range s.volumes {
		vols = append(vols, vol)
	}
	s.mu.Unlock()

	var wg sync.WaitGroup

	for _, vol := range vols {
		wg.Go(func() { vol.call(ctx, request{op: opShutdown}) })
	}

	wg.Wait()

	// A quit that hangs does not hold the process past ctx: the
	// container's end kills what is left.
	done := make(chan struct{})

	go func() {
		s.actors.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-ctx.Done():
	}
}

// HandOut gives name to the supervisor of generation from that asks for
// it (5.6), if that one is newer: the watcher stops with its state on
// disk, the daemon quits cleanly and leaves its kernel device and the
// consumer's device in place, with the requests that arrive meanwhile
// waiting in the device, and only then is the ownership given up. From
// the first handover on this supervisor takes no new volume. A volume
// it does not serve is no error.
func (s *Supervisor) HandOut(ctx context.Context, name string, from int64) error {
	if from <= s.Generation {
		return errors.Wrapf(ErrNotNewer, "generation %d asked generation %d", from, s.Generation)
	}

	err := s.retire()
	if err != nil {
		return err
	}

	vol, err := s.volume(name, false)
	if errors.Is(err, ErrNotFound) {
		return nil
	}

	if err != nil {
		return err
	}

	return gone(vol.call(ctx, request{op: opHandOut}).err)
}

// gone maps the end of an actor to success: a volume no longer served
// needs no stop, kill or handover.
func gone(err error) error {
	if errors.Is(err, errGone) {
		return nil
	}

	return err
}

// Ready reports whether this supervisor serves every volume it knows:
// none waits for a peer to hand it over. A newer pod is ready once all
// the volumes are its own, which is when the DaemonSet deletes the
// older one (5.6).
func (s *Supervisor) Ready() bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.ctx == nil || s.stopping {
		return false
	}

	for _, vol := range s.volumes {
		vol.mu.Lock()
		waiting := vol.snap.known && !vol.snap.owned
		vol.mu.Unlock()

		if waiting {
			return false
		}
	}

	return true
}

// Live reports ErrHung when the supervisor itself no longer does its
// work (QN6): its state cannot be read within ctx, its stall check has
// not run for Stall, or a watcher still observes Stall after its daemon
// was killed. A daemon that does not answer its watcher fails nothing
// here: the stall check kills that daemon alone (watchStalls). A hung
// watcher is the one case where a full LV would fail a write instead of
// pausing it (7.4); the liveness probe then restarts the container, and
// the new supervisor revives every volume on its device (5.5).
func (s *Supervisor) Live(ctx context.Context) error {
	answer := make(chan error, 1)

	go func() { answer <- s.stalled() }()

	select {
	case err := <-answer:
		return err
	case <-ctx.Done():
		return errors.Wrap(ErrHung, "its state cannot be read")
	}
}

// Statuses reports every volume, sorted by name.
func (s *Supervisor) Statuses(ctx context.Context) []Status {
	s.mu.Lock()
	vols := make([]*volume, 0, len(s.volumes))

	for _, vol := range s.volumes {
		vols = append(vols, vol)
	}
	s.mu.Unlock()

	out := make([]Status, 0, len(vols))
	for _, vol := range vols {
		out = append(out, vol.status(ctx))
	}

	slices.SortFunc(out, func(a, b Status) int { return strings.Compare(a.Name, b.Name) })

	return out
}

// ask runs req on the actor of name, creating one if needed. An actor
// that ended between the lookup and the call (its volume was stopped or
// handed out) is replaced by a new one.
func (s *Supervisor) ask(ctx context.Context, name string, req request) result {
	for {
		vol, err := s.volume(name, true)
		if err != nil {
			return result{err: err}
		}

		res := vol.call(ctx, req)
		if !errors.Is(res.err, errGone) {
			return res
		}
	}
}

func (s *Supervisor) retire() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.retired {
		return nil
	}

	if s.OnRetire != nil {
		err := s.OnRetire()
		if err != nil {
			return errors.Wrap(err, "qsd: record the retirement")
		}
	}

	s.retired = true

	return nil
}

// stalled finds the supervisor's own work stopped: the stall check not
// run for Stall, or a watcher that still observes Stall after its daemon
// was killed.
func (s *Supervisor) stalled() error {
	stall := orDefault(s.Stall, DefaultStall)

	checked := s.checkedAt.Load()
	if since := time.Since(time.Unix(0, checked)); checked != 0 && since > stall+s.daemonStall() {
		return errors.Wrapf(ErrHung, "the stall check has not run for %s", since.Round(time.Second))
	}

	for _, vol := range s.allVolumes() {
		vol.mu.Lock()
		w, name := vol.snap.watcher, vol.snap.rec.Spec.Name
		vol.mu.Unlock()

		if w != nil && w.stuckAfterKill(stall) {
			return errors.Wrapf(ErrHung, "the watcher of %s still observes %s after its daemon was killed", name, stall)
		}
	}

	return nil
}

// allVolumes are the actors of the supervisor.
func (s *Supervisor) allVolumes() []*volume {
	s.mu.Lock()
	defer s.mu.Unlock()

	vols := make([]*volume, 0, len(s.volumes))
	for _, vol := range s.volumes {
		vols = append(vols, vol)
	}

	return vols
}

func (s *Supervisor) daemonStall() time.Duration {
	return orDefault(s.DaemonStall, DefaultDaemonStall)
}

// watchStalls kills, on its own, each daemon that has left its watcher
// without an answer for DaemonStall (QN6), a frozen one: what it holds
// in flight waits for ever, and nothing would suspend its device when
// the LV runs short. The kill ends it like any crash, so the volume's
// actor takes the usual path: a new image daemon while the permit
// exists, and a drain daemon otherwise. No other volume is touched, and
// the liveness probe is not failed for it.
func (s *Supervisor) watchStalls(ctx context.Context) {
	period := max(s.daemonStall()/stallChecks, time.Millisecond)

	ticker := time.NewTicker(period)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}

		for _, vol := range s.allVolumes() {
			vol.killIfUnanswered()
		}

		s.checkedAt.Store(time.Now().UnixNano())
	}
}

// volume returns the actor of name, creating one when create is set.
func (s *Supervisor) volume(name string, create bool) (*volume, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.stopping || s.ctx == nil {
		return nil, ErrStopped
	}

	vol := s.volumes[name]
	if vol != nil {
		return vol, nil
	}

	if !create {
		return nil, errors.Wrap(ErrNotFound, name)
	}

	if s.retired {
		return nil, errors.Wrap(ErrRetired, name)
	}

	return s.spawn(&Record{Spec: VolumeSpec{Spec: daemon.Spec{Name: name}}}), nil
}

// spawn starts the actor of rec; called with mu held.
func (s *Supervisor) spawn(rec *Record) *volume {
	vol := &volume{sup: s, rec: *rec, known: rec.Spec.Size > 0, reqs: make(chan request), gone: make(chan struct{})}
	s.volumes[rec.Spec.Name] = vol
	vol.publish()

	s.actors.Go(func() {
		last := vol.run(s.ctx)

		if s.actorEnded != nil {
			s.actorEnded()
		}

		s.mu.Lock()
		if s.volumes[rec.Spec.Name] == vol {
			delete(s.volumes, rec.Spec.Name)
		}
		s.mu.Unlock()

		// The request that ended the actor is answered once the volume
		// is gone: a handover's caller then finds it in no status.
		if last != nil {
			last()
		}

		// After the removal, so that a caller that sees it finds a
		// new actor.
		close(vol.gone)
	})

	return vol
}

func (s *Supervisor) armPoll() time.Duration {
	if s.ArmPoll > 0 {
		return s.ArmPoll
	}

	return DefaultArmPoll
}

func (s *Supervisor) armAfter() time.Duration {
	if s.ArmAfter > 0 {
		return s.ArmAfter
	}

	return DefaultArmAfter
}

func (s *Supervisor) disarmAfter() time.Duration {
	if s.DisarmAfter > 0 {
		return s.DisarmAfter
	}

	return DefaultDisarmAfter
}

func (s *Supervisor) retry() time.Duration {
	if s.Retry > 0 {
		return s.Retry
	}

	return DefaultRetry
}

// logChange logs a change of state, which the caller logs only when it
// happens: never held back.
func (s *Supervisor) logChange(msg string, args ...any) {
	if s.Log != nil {
		s.Log.Warn(msg, args...)
	}
}

// logInfo logs an event of a daemon's life, such as its exit or start.
func (s *Supervisor) logInfo(msg string, args ...any) {
	if s.Log != nil {
		s.Log.Info(msg, args...)
	}
}

// logf logs a background problem; one that repeats unchanged is logged
// once per LogRepeat, with the count of the times it was held back.
func (s *Supervisor) logf(msg string, args ...any) {
	if s.Log == nil {
		return
	}

	window := s.LogRepeat
	if window <= 0 {
		window = DefaultLogRepeat
	}

	ok, held := s.repeats.admit(s.clock().Now(), window, msg, args)
	if !ok {
		return
	}

	if held > 0 {
		args = append(slices.Clone(args), "repeatedSinceLast", held)
	}

	s.Log.Warn(msg, args...)
}

// Status is a volume as GET /v1/daemons shows it.
type Status struct {
	Name string `json:"name"`
	// Kind is KindImage, KindStandby or KindTeardown.
	Kind string `json:"kind"`
	// Image is the volume's LV: the satellite tells by it which shared
	// space a volume belongs to (docs/shared-lun.md D61).
	Image string `json:"image,omitempty"`
	// Standby is the state of a standby device.
	Standby Standby `json:"standby,omitempty"`
	// Waiting: requests wait on an armed device, which asks for the
	// image (9.2, step 1).
	Waiting bool `json:"waiting,omitempty"`
	// WaitingSince is when requests started to wait, while they do.
	WaitingSince *time.Time `json:"waitingSince,omitempty"`
	// Holder is what the holders of the consumer's device hold on it
	// (QN8); empty when the supervisor does not read the locks.
	Holder   Holder `json:"holder,omitempty"`
	Running  bool   `json:"running"`
	Restarts int    `json:"restarts"`
	// StallKills counts the daemons of the volume killed for not
	// answering their watcher (QN6).
	StallKills int `json:"stallKills,omitempty"`
	// DevicePath is the consumer's device once it exists.
	DevicePath string `json:"devicePath,omitempty"`
	Disk       string `json:"disk,omitempty"`
	OpenCount  int    `json:"openCount"`
	// LVSize, Highest and Requested are the growth loop's view, in
	// bytes: the LV now, the highest written offset (the allocation)
	// and the LV size asked for.
	LVSize    int64 `json:"lvSize"`
	Highest   int64 `json:"highest"`
	Requested int64 `json:"requested"`
	Suspended bool  `json:"suspended"`
	Permit    bool  `json:"permit"`
	// Inflight is the number of requests below the device; with no
	// daemon running they wait for one.
	Inflight int64 `json:"inflight"`
	// Blocked says why no daemon runs although one is asked for.
	Blocked string `json:"blocked,omitempty"`
	// Stuck is a device-mapper call on the consumer's device that has
	// not returned within DMTimeout and its cancellation (Q5): the call
	// and since when.
	Stuck string `json:"stuck,omitempty"`
	Error string `json:"error,omitempty"`
	// Graph is the image daemon's graph against the record; every
	// status of this version carries it (docs/shared-lun-snapshots.md
	// S23).
	Graph *Graph `json:"graph,omitempty"`
	// Recorded is the images of the frozen layers of the recorded
	// graph, bottom to top: what a revive opens, so the node keeps them
	// mapped (docs/shared-lun-snapshots.md C4, C5). Empty for a standby
	// or a teardown, which no revive brings back on the image.
	Recorded []string `json:"recorded,omitempty"`
	// Cut is the cut of the volume's switch, staged or recorded
	// (docs/shared-lun-snapshots.md S24); nil when it has none.
	Cut *CutStatus `json:"cut,omitempty"`
	// Merge is the merge job of the running image daemon (8.2).
	Merge *MergeStatus `json:"merge,omitempty"`
	// Layers is the growth of the frozen layers the daemon writes: the
	// base of a commit (8.2).
	Layers []LayerGrowth `json:"layers,omitempty"`
}

type op int

const (
	opConverge op = iota
	opPut
	opStop
	opKill
	opShutdown
	opHandOut
	opStandby
	opArm
	opDisarm
	opRefuse
	opCutCommit
	opCutEnded
)

type request struct {
	op    op
	spec  *VolumeSpec
	reply chan result
	// cut is the cut of opCutCommit and opCutEnded.
	cut string
}

type result struct {
	path string
	err  error
}

// volume is the actor of one volume. Its permit checks, starts, stops
// and kills run one after the other on its own goroutine, so that a
// permit cannot be removed between the check and the start of a request
// that a stop then would not see (5.3).
type volume struct {
	sup   *Supervisor
	reqs  chan request
	gone  chan struct{} // closed once the actor ended and left the map
	rec   Record
	known bool // rec.Spec came from the satellite or the store

	owner    io.Closer // held while this supervisor serves the volume
	handle   Handle
	disk     string
	ready    bool // the consumer's device is in place
	started  time.Time
	restarts int
	watcher  *Watcher
	stopW    func()
	stopA    func() // ends the arming monitor
	done     bool
	// exitedUnserved: the image daemon exited or was killed and none
	// has started since; without the permit the device then gets a
	// drain daemon (drainUnpermitted). drainedOnExit: it has one.
	exitedUnserved, drainedOnExit bool
	// graph is the graph of the running image daemon (live).
	graph liveGraph
	// merge is the merge job of the running image daemon.
	merge *mergeRun
	// jobs are the reasons the merge job is paused for, set by the
	// watchers; base is the growth loop of a commit's base.
	jobs jobHolds
	base *baseWatch

	// mu guards what the status reads from other goroutines: the
	// snapshot the actor publishes after every step, and the note.
	mu      sync.Mutex
	snap    snapshot
	blocked string
	lastErr error
	// stallKills counts the daemons killed for not answering.
	stallKills int
}

// snapshot is the actor's state as status reads it.
type snapshot struct {
	known    bool
	owned    bool
	rec      Record
	handle   Handle
	disk     string
	restarts int
	watcher  *Watcher
	graph    *Graph
	merge    *MergeStatus
	base     *baseWatch
}

// publish makes the actor's state visible to status.
func (v *volume) publish() {
	v.mu.Lock()
	defer v.mu.Unlock()

	prev := v.snap
	v.snap = snapshot{
		known: v.known, owned: v.owner != nil || v.sup.Owners == nil,
		rec: v.rec, handle: v.handle, disk: v.disk, restarts: v.restarts, watcher: v.watcher,
		graph: v.liveStatus(), merge: v.mergeStatus(), base: v.base,
	}

	if prev.known != v.snap.known || prev.rec.Standby != v.snap.rec.Standby || prev.rec.kind() != v.snap.rec.kind() ||
		prev.rec.Teardown != v.snap.rec.Teardown || (prev.handle == nil) != (v.snap.handle == nil) {
		v.sup.changed()
	}
}

// post queues a request without waiting for the answer.
func (v *volume) post(req request) {
	go func() {
		select {
		case v.reqs <- req:
		case <-v.gone:
		}
	}()
}

// call runs a request on the actor and waits for its answer.
func (v *volume) call(ctx context.Context, req request) result {
	req.reply = make(chan result, 1)

	select {
	case v.reqs <- req:
	case <-v.gone:
		return result{err: errGone}
	case <-ctx.Done():
		return result{err: errors.WithStack(ctx.Err())}
	case <-v.sup.ctx.Done():
		return result{err: ErrStopped}
	}

	select {
	case res := <-req.reply:
		return res
	case <-ctx.Done():
		return result{err: errors.WithStack(ctx.Err())}
	}
}

// run is the actor's loop. It returns the answer to the request that
// ended it, for spawn to send once the volume is removed.
func (v *volume) run(ctx context.Context) func() {
	defer v.disown()
	defer v.stopWatcher()
	defer v.stopBaseGrowth(context.WithoutCancel(ctx))
	defer v.stopArming()

	v.adopt()

	var last func()

	for !v.done {
		var exited <-chan struct{}
		if v.handle != nil {
			exited = v.handle.Exited()
		}

		var retry <-chan time.Time
		if v.wantsRetry() {
			retry = time.After(v.sup.retry())
		}

		select {
		case <-ctx.Done():
			return nil
		case req := <-v.reqs:
			res := v.handleRequest(ctx, &req)
			v.publish()

			switch {
			case req.reply == nil:
			case v.done:
				last = func() { req.reply <- res }
			default:
				req.reply <- res
			}
		case <-exited:
			v.exited(ctx)
		case <-retry:
			_ = v.converge(ctx)
		}

		v.publish()
	}

	return last
}

func (v *volume) handleRequest(ctx context.Context, req *request) result {
	switch req.op {
	case opConverge:
		// What is left is noted and retried.
		_ = v.converge(ctx)

		return result{}
	case opPut:
		return v.put(ctx, req.spec)
	case opStop:
		return result{err: v.note(v.stop(ctx))}
	case opKill:
		return result{err: v.kill(ctx)}
	case opShutdown:
		v.shutdown(ctx)

		return result{}
	case opHandOut:
		v.handOut(ctx)

		return result{}
	case opStandby:
		return v.standby(ctx, req.spec)
	case opArm:
		return result{err: v.arm(ctx)}
	case opDisarm:
		return result{err: v.disarm(ctx)}
	case opRefuse:
		return result{err: v.refuse(ctx)}
	case opCutCommit:
		return result{err: v.commitCut(ctx, req.cut)}
	case opCutEnded:
		return result{err: v.note(v.cutEnded(ctx, req.cut))}
	}

	return result{}
}

// wantsRetry reports whether the volume is not yet what was asked for.
func (v *volume) wantsRetry() bool {
	if !v.known {
		return false
	}

	if v.rec.Standby == StandbyArmed {
		return !v.ready
	}

	return v.rec.Teardown || v.handle == nil || !v.ready || v.mergePending()
}

// put records the spec and brings the volume up, or resizes it.
func (v *volume) put(ctx context.Context, spec *VolumeSpec) result {
	err := v.own(ctx)
	if err != nil {
		return result{err: v.note(err)}
	}

	err = v.refusePut(spec)
	if err != nil {
		return result{err: err}
	}

	// A switch into a cut waits, staged, for the cut (S24).
	staged, err := v.stageCut(ctx, spec)
	if err != nil || staged {
		return result{path: v.rec.Spec.DevicePath(), err: err}
	}

	next := Record{Spec: *spec}

	if v.known && v.rec.Standby != "" {
		// The node takes the image (9.2, step 5): the device stays, and
		// the image daemon goes behind it with the growth loop. The page
		// cache goes first, while the record still says standby: a
		// flush that fails or does not return leaves the volume a
		// standby, and the next request flushes again, so the image is
		// never opened over a cache that was not dropped.
		v.stopArming()
		v.ready = false

		err = v.flushBuffers(ctx)
		if err != nil {
			return result{err: v.note(err)}
		}
	}

	err = v.stampWatch(&next.Spec)
	if err != nil {
		return result{err: err}
	}

	// The graph is on disk before the daemon is asked to follow it, so
	// that a revive never opens an older one (5.2, C11).
	err = v.sup.Store.Put(&next)
	if err != nil {
		return result{err: err}
	}

	changed := v.known && !sameServe(&next.Spec, &v.rec.Spec)
	v.rec, v.known = next, true

	if changed && v.handle != nil {
		// A larger virtual size or a new policy: the watcher stops
		// first, its state on disk, and the device is brought to the
		// spec with nothing else suspending or resuming it.
		v.stopWatcher()
		v.ready = false
	}

	err = v.converge(ctx)
	if err != nil {
		return result{err: err}
	}

	return result{path: v.rec.Spec.DevicePath()}
}

// refusePut refuses a put on a volume being torn down, and a smaller
// virtual size.
func (v *volume) refusePut(spec *VolumeSpec) error {
	if v.rec.Teardown {
		return ErrTearingDown
	}

	if v.known && spec.Size < v.rec.Spec.Size {
		return errors.Wrapf(ErrShrink, "%d to %d", v.rec.Spec.Size, spec.Size)
	}

	return nil
}

// sameServe reports whether two specs serve the volume alike. The
// allocation is only the seed of a growth loop that starts, and the
// satellite sends a new one with nearly every request: a loop that runs
// keeps its own state, and restarting it for that would only lose the
// observation under way.
func sameServe(one, other *VolumeSpec) bool {
	left, right := *one, *other
	left.Allocated, right.Allocated = 0, 0
	left.MergeAllocated, right.MergeAllocated = 0, 0
	left.Generations, right.Generations = nil, nil
	left.Cut, right.Cut = nil, nil
	left.Merge, right.Merge = nil, nil
	same := one.Same(&other.Spec)
	left.Spec, right.Spec = daemon.Spec{}, daemon.Spec{}

	return same && reflect.DeepEqual(left, right)
}

// converge brings the volume one step towards what was asked for and
// returns why it is not there yet.
func (v *volume) converge(ctx context.Context) error {
	if !v.known {
		return nil
	}

	err := v.own(ctx)
	if err != nil {
		return v.note(err)
	}

	// The peer it came from stopped it: nothing left to serve.
	if !v.known {
		v.disown()
		v.done = true

		return nil
	}

	if v.rec.Teardown {
		return v.note(v.teardown(ctx))
	}

	if v.rec.Standby != "" {
		return v.note(v.convergeStandby(ctx))
	}

	if v.handle != nil && isDrain(v.handle) {
		err = v.leaveDrain(ctx)
		if err != nil {
			return v.note(err)
		}
	}

	v.followRecord(ctx)

	if v.handle == nil {
		err = v.startImage(ctx)
		if errors.Is(err, ErrNoPermit) && v.exitedUnserved {
			err = errors.Join(err, v.drainUnpermitted(ctx))
		}

		if err != nil {
			return v.note(err)
		}

		v.exitedUnserved, v.drainedOnExit = false, false
	}

	if !v.ready {
		err = v.prepare(ctx)
		if err != nil {
			return v.note(err)
		}

		v.ready = true
		v.startWatcher(ctx)
	}

	v.serveMerge(ctx)

	return v.note(nil)
}

// leaveDrain quits the drain daemon on the device before the image daemon
// starts: a refusing standby that is to serve, or a drained device whose
// permit is back; the drain daemon never opened the image. A device
// drained after its daemon ended without the permit keeps its drain
// daemon, and ErrNoPermit, until the permit is back.
func (v *volume) leaveDrain(ctx context.Context) error {
	if v.drainedOnExit {
		held, err := v.sup.Permits.Held(v.rec.Spec.Name)
		if err != nil || !held {
			return errors.Join(errors.Wrap(ErrNoPermit, v.rec.Spec.Name), errors.WithStack(err))
		}
	}

	v.quit(ctx)

	return nil
}

// drainUnpermitted serves the volume's kernel device by a drain daemon
// when its daemon exited or was killed and the permit is gone: what is in flight then fails with EIO instead of
// waiting, in the kernel, for a daemon that never comes, which is what a
// later `vdpa dev del` would hang on (Q19); and without the permit
// nothing may write anyway. A device that does not exist needs none.
func (v *volume) drainUnpermitted(ctx context.Context) error {
	exists, err := v.sup.Host.VDUSEExists(v.rec.Spec.Name)
	if err != nil || !exists {
		return errors.WithStack(err)
	}

	v.sup.logInfo("no permit; a drain daemon serves the device", "volume", v.rec.Spec.Name)

	err = v.startDrain(ctx)
	if err != nil {
		return err
	}

	v.drainedOnExit = true

	return nil
}

// adopt notes, for a recorded image volume this actor takes over from
// an earlier pod, that the earlier pod's image daemon is gone: what it
// left in flight is resubmitted by the next daemon on the device.
func (v *volume) adopt() {
	if v.known && v.handle == nil && v.rec.Standby == "" && !v.rec.Teardown && v.stranded() {
		v.exitedUnserved = true
	}
}

// stranded reports whether requests are in flight on the existing
// device of the volume while no daemon of this actor serves it. When
// the image daemon of this pod or of an earlier one ended there
// (exitedUnserved), they are in its reconnect log or in the virtqueue,
// and the next daemon on the device resubmits them: without the permit
// a drain daemon fails them first. A count that cannot be read counts
// as some.
func (v *volume) stranded() bool {
	if v.handle != nil {
		return false
	}

	exists, err := v.sup.Host.VDUSEExists(v.rec.Spec.Name)
	if err != nil {
		return true
	}

	if !exists {
		return false
	}

	if v.disk == "" {
		disk, err := v.sup.Host.Disk(v.rec.Spec.Name)
		if err != nil {
			return true
		}

		v.disk = disk
	}

	return v.inFlight()
}

// startImage starts the image daemon if the permit and the room allow.
func (v *volume) startImage(ctx context.Context) error {
	name := v.rec.Spec.Name

	held, err := v.sup.Permits.Held(name)
	if err != nil {
		return errors.WithStack(err)
	}

	if !held {
		return errors.Wrap(ErrNoPermit, name)
	}

	err = v.room()
	if err != nil {
		return err
	}

	handle, disk, err := v.sup.Daemons.Attach(ctx, &v.rec.Spec.Spec)
	if err != nil {
		return errors.Wrapf(err, "qsd: start %s", name)
	}

	v.handle, v.disk, v.ready, v.started = handle, disk, false, time.Now()
	v.startedGraph()
	v.sup.logInfo("daemon started", "volume", name, "kind", "image", "restarts", v.restarts)

	return nil
}

// room is the start rule of 9.2: an image daemon does not start on a
// device with requests waiting while the LV has less than the second
// mark free above the allocation. Those requests are below the
// device-mapper device, where no suspend holds them, and a daemon would
// write them past the end of the LV. A growth request is recorded
// instead, and the start is tried again.
func (v *volume) room() error {
	spec := &v.rec.Spec

	exists, err := v.sup.Host.VDUSEExists(spec.Name)
	if err != nil || !exists {
		return errors.WithStack(err)
	}

	disk, err := v.sup.Host.Disk(spec.Name)
	if errors.Is(err, vdpa.ErrNoDisk) {
		return nil
	}

	if err != nil {
		return errors.WithStack(err)
	}

	waiting, err := v.sup.Host.Inflight(disk)
	if err != nil || waiting == 0 {
		return errors.WithStack(err)
	}

	lvSize, err := v.sup.Host.DeviceBytes(spec.Image)
	if err != nil {
		return errors.WithStack(err)
	}

	st, err := v.watchState()
	if err != nil {
		return err
	}

	allocated := max(st.Highest, spec.Allocated)
	if spec.Policy.HasRoom(allocated, lvSize) {
		return nil
	}

	now := Sample{Highest: allocated, At: time.Now()}
	if st.Last.At.IsZero() {
		st.Last = now
	}

	want, ask := spec.Policy.Request(st.Last, now, lvSize)
	if ask && want > st.Requested {
		st.Requested, st.Last = want, now
	}

	st.Highest, st.LVSize = allocated, lvSize

	err = v.sup.Store.SaveWatch(spec.Name, &st)
	if err != nil {
		return err
	}

	return errors.Wrapf(ErrNoRoom, "%s: %d requests wait, %d of %d bytes allocated", spec.Name, waiting,
		allocated, lvSize)
}

// prepare puts the consumer's device in place over the running daemon:
// the request size limit, the image's virtual size, the device-mapper
// device and the recorded suspend.
func (v *volume) prepare(ctx context.Context) error {
	spec := &v.rec.Spec

	err := v.limitRequests()
	if err != nil {
		return err
	}

	size, err := v.sup.Host.DiskBytes(v.disk)
	if err != nil {
		return errors.WithStack(err)
	}

	if size < spec.Size {
		err = v.handle.QMP().BlockResize(ctx, v.topFormat(), spec.Size)
		if err != nil {
			return errors.Wrapf(err, "qsd: resize the image of %s", spec.Name)
		}
	}

	st, err := v.watchState()
	if err != nil {
		return err
	}

	err = v.mapConsumer(ctx, st.Suspended || v.sup.holds.snapshotHeld(spec.DMName))
	if err != nil {
		return err
	}

	return v.syncSuspend(ctx, st.Suspended)
}

// limitRequests lowers the largest request of the disk so that what
// can be below the device after a suspend fits into three quarters of
// the second mark (7.4). The limit is set before the device-mapper
// device is created, which inherits it.
func (v *volume) limitRequests() error {
	limit, err := v.rec.Spec.requestLimitKiB()
	if err != nil {
		return err
	}

	current, err := v.sup.Host.MaxSectorsKiB(v.disk)
	if err != nil || current <= limit {
		return errors.WithStack(err)
	}

	return errors.WithStack(v.sup.Host.SetMaxSectorsKiB(v.disk, limit))
}

// mapConsumer creates the dm-linear over the disk, or grows it to the
// virtual size. A device held for growth keeps the new table loaded and
// stays suspended.
//
// A reload is resumed, and the resume is a suspend, which waits for
// every request below the device: with no daemon behind the disk
// nothing ever answers them, and the call hangs with the volume's actor
// in it (Q5). The table therefore changes only while a daemon serves
// the disk; without one the call fails with ErrUnserved and the device
// stays as it is.
func (v *volume) mapConsumer(ctx context.Context, held bool) error {
	spec := &v.rec.Spec

	table, current, err := v.placeConsumer(ctx)
	if err != nil || current == "" || current == table {
		return err
	}

	if !v.served() {
		return errors.Wrapf(ErrUnserved, "%s: %q to %q", spec.DMName, current, table)
	}

	err = v.dm().Reload(ctx, spec.DMName, table)
	if err != nil || held {
		return errors.WithStack(err)
	}

	return errors.WithStack(v.dm().Resume(ctx, spec.DMName))
}

// placeConsumer creates the consumer's device over the disk if it does
// not exist. It returns the table the device is to have and the table
// it has, which is empty for a device it created.
//
// The table names the disk by its device number, which is how the
// kernel prints it back, so that a device already in place compares
// equal to it.
func (v *volume) placeConsumer(ctx context.Context) (string, string, error) {
	spec := &v.rec.Spec

	devnum, err := v.sup.DM.DeviceNumber(v.disk)
	if err != nil {
		return "", "", errors.WithStack(err)
	}

	table := dm.LinearTable(devnum, spec.Size)

	info, err := v.dm().Info(ctx, spec.DMName)
	if errors.Is(err, dm.ErrNotFound) {
		err = v.dm().Create(ctx, spec.DMName, table)
		if err != nil {
			return "", "", errors.WithStack(err)
		}

		return table, "", v.claimConsumer(ctx, "")
	}

	if err != nil {
		return "", "", errors.WithStack(err)
	}

	err = v.claimConsumer(ctx, info.UUID)
	if err != nil {
		return "", "", err
	}

	current, err := v.dm().Table(ctx, spec.DMName)
	if err != nil {
		return "", "", errors.WithStack(err)
	}

	return table, current, nil
}

// claimConsumer makes the consumer's device carry the volume's dm UUID.
// A device without one gets it; one whose UUID names another LV is
// refused, so a name that collides is never a shared device.
func (v *volume) claimConsumer(ctx context.Context, current string) error {
	spec := &v.rec.Spec

	switch {
	case spec.DMUUID == "" || current == spec.DMUUID:
		return nil
	case current != "":
		return errors.Wrapf(ErrForeignDevice, "%s has uuid %s, want %s", spec.DMName, current, spec.DMUUID)
	}

	return errors.WithStack(v.dm().SetUUID(ctx, spec.DMName, spec.DMUUID))
}

// served reports whether a daemon runs behind the disk and answers what
// is below the consumer's device.
func (v *volume) served() bool {
	return running(v.handle)
}

// running reports whether handle is a daemon that has not exited.
func running(handle Handle) bool {
	if handle == nil {
		return false
	}

	select {
	case <-handle.Exited():
		return false
	default:
		return true
	}
}

// syncSuspend makes the device's state the recorded one: a suspend
// survives the daemon and the supervisor in the kernel, and a device
// that was recorded as held for growth stays held (5.4), as does one a
// cut holds (S24).
func (v *volume) syncSuspend(ctx context.Context, growth bool) error {
	return v.sup.holds.sync(v.rec.Spec.DMName, growth, func(held bool) error { return v.applySuspend(ctx, held) })
}

// applySuspend suspends or resumes the device to match held.
func (v *volume) applySuspend(ctx context.Context, held bool) error {
	info, err := v.dm().Info(ctx, v.rec.Spec.DMName)
	if err != nil {
		return errors.WithStack(err)
	}

	switch {
	case held && !info.Suspended && !v.served():
		err = errors.Wrapf(ErrUnserved, "%s: no hold", v.rec.Spec.DMName)
	case held && !info.Suspended:
		err = v.dm().Suspend(ctx, v.rec.Spec.DMName)
	case !held && info.Suspended:
		err = v.dm().Resume(ctx, v.rec.Spec.DMName)
	}

	return errors.WithStack(err)
}

// startWatcher runs the growth loop for the running image daemon.
func (v *volume) startWatcher(ctx context.Context) {
	v.stopWatcher()

	spec := v.rec.Spec

	st, err := v.watchState()
	if err != nil {
		v.sup.logf("read the watch state", "volume", spec.Name, "err", err)
	}

	w := &Watcher{
		Policy:     spec.Policy,
		Monitor:    v.handle.QMP(),
		Node:       v.topProtocol(),
		LVSize:     func() (int64, error) { return v.sup.Host.DeviceBytes(spec.Image) },
		Suspend:    v.suspendFunc(spec.DMName, v.handle),
		Save:       func(st WatchState) error { return v.sup.Store.SaveWatch(spec.Name, &st) },
		Poll:       v.sup.Poll,
		FastPoll:   v.sup.FastPoll,
		QMPTimeout: v.sup.QMPTimeout,
	}
	w.Seed(&st, spec.Allocated)

	// A device a former supervisor held for growth holds the job too.
	v.jobs.set(jobHoldDevice, st.Suspended && (st.Image == "" || st.Image == spec.Image))

	wctx, cancel := context.WithCancel(ctx)
	events, unsubscribe := v.handle.Subscribe()

	done := make(chan struct{})

	go func() {
		defer close(done)
		defer unsubscribe()

		_ = w.Run(wctx, events)
	}()

	// The stop waits for the loop, so that no save of the watch state
	// lands after the volume was forgotten.
	v.watcher = w
	v.stopW = func() {
		cancel()
		<-done
	}
}

// suspendFunc is the watcher's hold of the device. A hold waits for
// the requests below the device, which only the daemon handle completes:
// once it is gone the watcher is being stopped, and the hold is refused
// instead of waiting for ever (Q5).
func (v *volume) suspendFunc(dmName string, handle Handle) func(context.Context, bool) error {
	return func(ctx context.Context, hold bool) error {
		if hold && !running(handle) {
			return errors.Wrapf(ErrUnserved, "%s: no hold", dmName)
		}

		// A merge job is not held by the device, which sits above the
		// daemon: it is paused while the device is held for growth and
		// resumed with it (docs/shared-lun-snapshots.md 8.2).
		if hold {
			v.holdJob(ctx, handle, jobHoldDevice, true)
		}

		err := v.sup.holds.set(ctx, v.sup.servedBy(handle), dmName, holdGrowth, hold)

		// The watcher retries a hold that failed; the job follows the
		// device's state, not the attempt.
		if hold != (err == nil) {
			v.holdJob(ctx, handle, jobHoldDevice, false)
		}

		return err
	}
}

func (v *volume) stopWatcher() {
	if v.stopW != nil {
		v.stopW()
	}

	v.stopW = nil
}

// killIfUnanswered kills the volume's daemon when it has not answered
// its watcher for DaemonStall, once per daemon. The kill runs apart, so
// that one that does not return holds up no other volume.
func (v *volume) killIfUnanswered() {
	v.mu.Lock()
	w, handle, name := v.snap.watcher, v.snap.handle, v.snap.rec.Spec.Name
	v.mu.Unlock()

	stall := v.sup.daemonStall()
	if w == nil || handle == nil || !w.Unanswered(stall) || !w.markKilled() {
		return
	}

	v.mu.Lock()
	v.stallKills++
	kills := v.stallKills
	v.mu.Unlock()

	v.sup.logInfo("daemon does not answer; killed", "volume", name, "after", stall, "stallKills", kills)

	go v.sup.Daemons.Kill(handle)
}

// exited handles the end of the running daemon: an image daemon is
// started again at once, under the same name and TMPDIR, if the permit
// still exists (5.4); one that died within the retry interval of its
// start waits for the next retry.
func (v *volume) exited(ctx context.Context) {
	kind := "image"
	if isDrain(v.handle) {
		kind = "drain"
	}

	v.sup.logInfo("daemon exited", "volume", v.rec.Spec.Name, "kind", kind, "restarts", v.restarts+1,
		"teardown", v.rec.Teardown)

	drained := isDrain(v.handle)

	v.stopWatcher()
	v.handle, v.ready = nil, false
	v.restarts++
	v.exitedUnserved = !v.rec.Teardown && !drained

	if v.rec.Teardown || time.Since(v.started) < v.sup.retry() {
		return
	}

	_ = v.converge(ctx)
}

// stop is the orderly teardown of 8.3, step 2.
func (v *volume) stop(ctx context.Context) error {
	err := v.own(ctx)
	if err != nil {
		return err
	}

	if !v.known {
		return nil
	}

	if v.rec.Teardown {
		return v.teardown(ctx)
	}

	spec := &v.rec.Spec

	info, err := v.dm().Info(ctx, spec.DMName)
	found := err == nil

	if err != nil && !errors.Is(err, dm.ErrNotFound) {
		return errors.WithStack(err)
	}

	if found && info.OpenCount > 0 {
		return errors.Wrapf(ErrInUse, "%s is open %d times", spec.DMName, info.OpenCount)
	}

	v.stopWatcher()

	if found {
		// Nothing has the device open, so nothing waits behind a
		// growth suspend.
		if info.Suspended {
			err = v.dm().Resume(ctx, spec.DMName)
			if err != nil {
				return errors.WithStack(err)
			}
		}

		v.sup.holds.forget(spec.DMName)

		err = v.dm().Remove(ctx, spec.DMName)
		if err != nil {
			return errors.WithStack(err)
		}
	}

	err = v.release(ctx)
	if err != nil {
		return err
	}

	return v.forget()
}

func (v *volume) forget() error {
	v.stopArming()

	err := v.sup.Store.Remove(v.rec.Spec.Name)
	if err != nil {
		return err
	}

	v.done = true

	return nil
}

// kill is 8.4, steps 3 to 5: the kind change is on disk before the
// signal, the image daemon dies without a flush, and a drain daemon
// fails what was in flight so that the error swap and the teardown can
// complete. The answer is given once the image daemon is gone; the
// teardown goes on in the background until the consumer closes.
func (v *volume) kill(ctx context.Context) error {
	err := v.own(ctx)
	if err != nil {
		return err
	}

	if !v.known {
		return nil
	}

	v.stopArming()

	if !v.rec.Teardown {
		next := v.rec
		next.Teardown = true

		err = v.sup.Store.Put(&next)
		if err != nil {
			return err
		}

		v.rec = next
	}

	v.stopWatcher()

	if v.handle != nil && !isDrain(v.handle) {
		v.sup.Daemons.Kill(v.handle)
		v.handle, v.ready = nil, false
	}

	err = v.teardown(ctx)
	if err != nil {
		// The image is closed; what is left is retried.
		v.sup.logf("tear down a killed volume", "volume", v.rec.Spec.Name, "err", err)
		_ = v.note(err)
	}

	return nil
}

// drainHandle marks a handle of a drain daemon.
type drainHandle struct {
	Handle
}

// Unwrap returns the handle the Daemons gave.
func (d drainHandle) Unwrap() Handle { return d.Handle }

func isDrain(h Handle) bool {
	_, ok := h.(drainHandle)

	return ok
}

// startDrain puts a drain daemon behind the existing device.
func (v *volume) startDrain(ctx context.Context) error {
	drain := v.rec.Spec.Drain()

	handle, disk, err := v.sup.Daemons.Attach(ctx, &drain)
	if err != nil {
		return errors.Wrapf(err, "qsd: start the drain daemon of %s", drain.Name)
	}

	v.handle, v.disk = drainHandle{handle}, disk
	v.sup.logInfo("daemon started", "volume", drain.Name, "kind", "drain")

	return nil
}

// teardown takes one step of the teardown after a kill: a drain daemon
// behind the device, the error target for the consumer, and once the
// consumer closed it, the device-mapper device and the kernel device
// removed in order.
func (v *volume) teardown(ctx context.Context) error {
	spec := &v.rec.Spec

	exists, err := v.sup.Host.VDUSEExists(spec.Name)
	if err != nil {
		return errors.WithStack(err)
	}

	if exists && v.handle == nil {
		err = v.startDrain(ctx)
		if err != nil {
			return err
		}
	}

	err = v.failConsumer(ctx)
	if err != nil {
		return err
	}

	if v.handle != nil {
		err = v.release(ctx)
		if err != nil {
			return err
		}
	}

	return v.forget()
}

// failConsumer puts the error target under the consumer's device and
// removes the device once the consumer has closed it.
func (v *volume) failConsumer(ctx context.Context) error {
	name := v.rec.Spec.DMName

	info, err := v.dm().Info(ctx, name)
	if errors.Is(err, dm.ErrNotFound) {
		return nil
	}

	if err != nil {
		return errors.WithStack(err)
	}

	table, err := v.dm().Table(ctx, name)
	if err != nil {
		return errors.WithStack(err)
	}

	if !strings.HasSuffix(table, " error") {
		err = v.dm().ReplaceWithError(ctx, name)
		if err != nil {
			return errors.WithStack(err)
		}
	}

	if info.OpenCount > 0 {
		return errors.Wrapf(ErrInUse, "%s is open %d times", name, info.OpenCount)
	}

	return errors.WithStack(v.dm().Remove(ctx, name))
}

// shutdown quits the running daemon and keeps its kernel device and the
// recorded state, for the next supervisor.
func (v *volume) shutdown(ctx context.Context) {
	v.stopWatcher()
	v.quit(ctx)
	v.disown()

	v.done = true
}

// quit stops the daemon and keeps the kernel device. A daemon that does
// not quit is killed: the image must be closed before the ownership
// goes, or two daemons could have it open.
func (v *volume) quit(ctx context.Context) {
	v.quitOrKill(ctx)
}

// quitOrKill is quit, and reports whether the daemon ended without
// completing its requests: then those it had in flight are left in its
// reconnect log, and the next daemon on the device resubmits them. That
// is a daemon killed here because it did not quit, and also one that
// died by other means while or before it was asked to quit: the stall
// check's kill, the OOM killer, a crash. A quit that meets such a dead
// daemon ends in a closed connection, which the quit takes for success,
// so the daemon's exit decides, not the quit's answer, and not the order
// in which the exit and the quit came.
func (v *volume) quitOrKill(ctx context.Context) bool {
	if v.handle == nil {
		return false
	}

	killed := false

	err := v.sup.Daemons.Quit(ctx, v.handle)
	if err != nil {
		v.sup.logf("quit", "volume", v.rec.Spec.Name, "err", err)
		v.sup.Daemons.Kill(v.handle)

		killed = true
	}

	exit := exitOf(v.handle)
	if !killed && exit != nil {
		v.sup.logInfo("the daemon did not end by its quit", "volume", v.rec.Spec.Name, "exit", exit)

		killed = true
	}

	v.handle, v.ready = nil, false

	return killed
}

// exitOf is how a daemon that was asked to quit ended; one that has not
// ended yet counts as not ended by its quit.
func exitOf(h Handle) error {
	select {
	case <-h.Exited():
		return h.ExitErr() //nolint:wrapcheck // reported as it is
	default:
		return errNotExited
	}
}

// handOut gives the volume to the peer that asked for it (5.6): the
// daemon quits, the kernel device and the consumer's device stay with
// the requests waiting in them, and the ownership goes last.
func (v *volume) handOut(ctx context.Context) {
	v.stopWatcher()
	v.quit(ctx)
	v.disown()

	v.done = true
}

// own takes the ownership of the volume before anything is done to it
// (5.6): at once when it is free, after a peer handed it over when a
// peer holds it. A volume taken over is read from the store again, as
// the peer left it.
func (v *volume) own(ctx context.Context) error {
	if v.owner != nil || v.sup.Owners == nil {
		return nil
	}

	name := v.rec.Spec.Name

	lock, err := v.sup.Owners.TryLock(name)
	if errors.Is(err, owner.ErrHeld) {
		var asked bool

		asked, err = v.sup.pull(ctx, name)
		if err != nil {
			return err
		}

		err = owner.ErrHeld
		if asked {
			lock, err = v.sup.Owners.TryLock(name)
		}
	}

	if errors.Is(err, owner.ErrHeld) {
		return errors.Wrap(ErrHeldByPeer, name)
	}

	if err != nil {
		return errors.WithStack(err)
	}

	v.owner = lock

	rec, found, err := v.sup.Store.Get(name)
	if err != nil {
		return err
	}

	switch {
	case found:
		v.rec, v.known = rec, true
		v.adopt()
	case v.known:
		// Stopped by the peer before it was handed over.
		v.known = false
	}

	return nil
}

// disown gives the ownership up.
func (v *volume) disown() {
	if v.owner == nil {
		return
	}

	err := v.owner.Close()
	if err != nil {
		v.sup.logf("give the ownership up", "volume", v.rec.Spec.Name, "err", err)
	}

	v.owner = nil
}

// note records why the volume is not what was asked for, and returns
// err.
func (v *volume) note(err error) error {
	v.mu.Lock()
	defer v.mu.Unlock()

	v.lastErr, v.blocked = err, ""

	switch {
	case errors.Is(err, ErrNoPermit):
		v.blocked = "NoPermit"
	case errors.Is(err, ErrNoRoom):
		v.blocked = "WaitingForSpace"
	case errors.Is(err, ErrInUse):
		v.blocked = "InUse"
	case errors.Is(err, ErrHandoverStuck):
		v.blocked = "HandoverStuck"
	case errors.Is(err, ErrDMStuck):
		v.blocked = "DeviceStuck"
	case errors.Is(err, ErrNotDrained):
		v.blocked = "Draining"
	case errors.Is(err, ErrHeldByPeer):
		v.blocked = "HeldByPeer"
	}

	if err != nil && v.blocked == "" {
		v.sup.logf("volume", "name", v.rec.Spec.Name, "err", err)
	}

	return err
}

// status reads the volume's state; the device's open count and what
// waits below it are read live.
// waiting reports whether requests wait on an armed device for the
// image (9.2, step 1). A flush counts (R3). Only a request with an
// opener behind it, other than the kubelet's loop devices, asks for the
// image (R2): read-ahead that completes after its reader closed, or a
// read through a loop device, would take the image from the VM for a
// reader that is gone.
func (s *Supervisor) waiting(ctx context.Context, spec *VolumeSpec, disk string, inflight int64) bool {
	if disk == "" {
		return false
	}

	requests := inflight

	flushes, err := s.Host.Flushes(disk)
	s.noteFlushes(err)

	if err == nil {
		requests += flushes
	}

	return requests > 0 && s.opened(ctx, spec.DMName, spec.DevicePath())
}

func (v *volume) status(ctx context.Context) Status {
	v.mu.Lock()
	snap := v.snap
	spec, rec, handle, disk, w := snap.rec.Spec, snap.rec, snap.handle, snap.disk, snap.watcher
	st := Status{
		Name: spec.Name, Image: spec.Image, Standby: rec.Standby, Restarts: snap.restarts, Disk: disk,
		Blocked: v.blocked, StallKills: v.stallKills,
	}

	if v.lastErr != nil {
		st.Error = v.lastErr.Error()
	}
	v.mu.Unlock()

	st.Kind, st.Graph, st.Cut, st.Merge = rec.kind(), orNoGraph(snap.graph), v.sup.cutOfRecord(&rec), snap.merge
	st.Layers, st.Recorded = snap.base.growth(), rec.recorded()

	if handle != nil {
		select {
		case <-handle.Exited():
		default:
			st.Running = true
		}
	}

	st.Permit, _ = v.sup.Permits.Held(spec.Name)

	var watch WatchState
	if w != nil {
		watch = w.State()
	} else {
		watch, _ = v.sup.Store.Watch(spec.Name)
		if watch.Image != "" && watch.Image != spec.Image {
			watch = WatchState{}
		}
	}

	st.LVSize, st.Highest, st.Requested, st.Suspended = watch.LVSize, watch.Highest, watch.Requested,
		watch.Suspended

	if st.Blocked == "" && watch.Suspended && spec.Policy.AtFinalMark(watch.Highest, watch.LVSize) {
		st.Blocked = BlockedImageFull
	}

	if spec.DMName != "" {
		v.sup.deviceStatus(ctx, &spec, &st)
	}

	if disk == "" {
		disk, _ = v.sup.Host.Disk(spec.Name)
	}

	if disk != "" {
		st.Inflight, _ = v.sup.Host.Inflight(disk)
	}

	st.Waiting = rec.Standby == StandbyArmed && v.sup.waiting(ctx, &spec, disk, st.Inflight)
	v.sup.markStatus(&st)

	return st
}

// deviceStatus adds the consumer's device of spec to st: its path and
// open count once it exists, and a call on it that does not return.
func (s *Supervisor) deviceStatus(ctx context.Context, spec *VolumeSpec, st *Status) {
	info, err := s.dm().Info(ctx, spec.DMName)
	if err == nil {
		st.DevicePath, st.OpenCount = spec.DevicePath(), info.OpenCount
	}

	if call, ok := s.stuck.get(spec.DMName); ok {
		st.Stuck = call.op + " since " + call.since.UTC().Format(time.RFC3339)
	}
}

// markStatus adds the holder state and the waiting time to st.
func (s *Supervisor) markStatus(st *Status) {
	holder, since := s.marks.get(st.Name)
	if holder == "" && s.readsLocks() && !s.locksInvisible() {
		holder = HolderPending
	}

	st.Holder = holder

	if st.Waiting && !since.IsZero() {
		st.WaitingSince = &since
	}
}
