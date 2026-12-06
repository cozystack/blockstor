// SPDX-License-Identifier: Apache-2.0

package supervisor

import (
	"context"
	"slices"
	"sync"
	"time"

	"github.com/cockroachdb/errors"

	"github.com/cozystack/blockstor/pkg/qsd/holders"
	"github.com/cozystack/blockstor/pkg/qsd/vdpa"
)

// Holder is what the processes that hold a volume's consumer device
// hold on it, by QEMU's image locks (docs/shared-lun-qcow2.md 9.2, QN8).
// The takeover is decided on it: a member asks for the image only while
// its holder has the write lock, and a writer whose holder dropped the
// lock gives the image up before the switchover.
type Holder string

const (
	// HolderNone: no process holds the device.
	HolderNone Holder = "NoHolder"
	// HolderWriteLocked: a holder has QEMU's write-permission lock: a
	// QEMU that runs the guest, or a target after the switchover.
	HolderWriteLocked Holder = "WriteLocked"
	// HolderWriteReleased: the holder had the write lock and dropped it
	// while it keeps the device open: a migration source that flushed
	// and stopped writing (X9, F5).
	HolderWriteReleased Holder = "WriteReleased"
	// HolderUnlocked: the device is held without the write lock: an
	// incoming migration target before the switchover, or a probe.
	HolderUnlocked Holder = "Unlocked"
	// HolderNoLocks: the device has been held for LocklessAfter and no
	// holder ever held a lock on it: QEMU with locking=off, or a
	// consumer that is not QEMU. The locks say nothing there, and the
	// takeover falls back to the waiting requests alone.
	HolderNoLocks Holder = "NoLocksSeen"
	// HolderUnknown: the holders or their locks of this device could not
	// be read on a node that sees them otherwise: a read failed. Never
	// taken for "no locks". A node that cannot see the holders at all
	// (no host PID namespace) reports no state instead.
	HolderUnknown Holder = "Unknown"
	// HolderPending: the locks are read, but not yet for this device.
	HolderPending Holder = "Pending"
)

// Locks reads the holders of devices and their locks (pkg/qsd/holders).
type Locks interface {
	Rdev(path string) (uint64, error)
	// OthersVisible fails when the holders of other pods are not
	// visible.
	OthersVisible() error
	Scan(rdevs map[uint64]bool) (holders.Scanned, error)
	Refresh(rdev uint64, known []holders.FD) []holders.FD
}

// ProcLocks is Locks on the host's procfs.
type ProcLocks struct {
	holders.Proc
}

// Rdev implements Locks.
func (ProcLocks) Rdev(path string) (uint64, error) {
	return holders.Rdev(path) //nolint:wrapcheck // holders wraps it
}

// Defaults of the holder watch. The locks of known holders are read
// every DefaultHolderPoll; every process is walked when a standby
// device's open count changes, when a known holder goes or loses its
// write lock, and every DefaultHolderScan otherwise. A device held this
// long without any lock is taken for locking=off. A state that leaves
// WriteLocked is published only once it held DefaultHolderConfirm: QEMU
// swaps its descriptor when its permissions change, and a gap between
// the two must not look like the end of a guest.
const (
	DefaultHolderPoll    = 20 * time.Millisecond
	DefaultHolderScan    = 5 * time.Second
	DefaultLocklessAfter = 5 * time.Second
	DefaultHolderConfirm = 60 * time.Millisecond
)

// HolderHistory is what the holders of a device did that their locks
// of the moment do not show: a write lock they dropped (a migration
// source after its inactivation is WriteReleased, not Unlocked) and any
// lock at all (a holder that took one is never taken for locking=off).
// It is kept in the state directory, so that a restarted pod reads the
// same state for the same processes (inc1); it applies only while one
// of PIDs still holds the device with the same device number.
type HolderHistory struct {
	Rdev     uint64    `json:"rdev"`
	PIDs     []int     `json:"pids"`
	Since    time.Time `json:"since"`
	AnyLock  bool      `json:"anyLock"`
	HadWrite bool      `json:"hadWrite"`
}

// holderTrack is the history of one device's holders: the state needs
// more than the locks of the moment.
type holderTrack struct {
	rdev     uint64
	dmName   string
	open     int
	fds      []holders.FD
	since    time.Time
	anyLock  bool
	hadWrite bool
	state    Holder
	// recorded is the history read back at the start of the pod, until
	// the first holders are seen; saved is the history last written.
	recorded *HolderHistory
	saved    *HolderHistory
	// leaving is when the state first read as something other than
	// WriteLocked while WriteLocked is published.
	leaving time.Time
}

// classify is the state of the holders of now, without confirmation.
func (h *holderTrack) classify(now time.Time, fds []holders.FD, unknown bool, lockless time.Duration) Holder {
	for i := range fds {
		unknown = unknown || fds[i].Unreadable
	}

	if unknown {
		return HolderUnknown
	}

	if len(fds) == 0 {
		return HolderNone
	}

	h.resume(fds)

	if h.since.IsZero() {
		h.since = now
	}

	write := false

	for i := range fds {
		write = write || fds[i].WriteLocked()
		h.anyLock = h.anyLock || fds[i].Locked()
	}

	h.hadWrite = h.hadWrite || write

	switch {
	case write:
		return HolderWriteLocked
	case h.hadWrite:
		return HolderWriteReleased
	case !h.anyLock && now.Sub(h.since) >= lockless:
		return HolderNoLocks
	default:
		return HolderUnlocked
	}
}

// resume takes the recorded history over when one of its processes
// still holds the device: the same QEMU, seen by a restarted pod.
func (h *holderTrack) resume(fds []holders.FD) {
	rec := h.recorded
	if rec == nil {
		return
	}

	h.recorded = nil

	if rec.Rdev != h.rdev || !slices.ContainsFunc(fds, func(fd holders.FD) bool { return slices.Contains(rec.PIDs, fd.PID) }) {
		return
	}

	h.since, h.anyLock, h.hadWrite = rec.Since, rec.AnyLock, rec.HadWrite
}

// history is the history to keep for the track, nil when there is none
// worth keeping.
func (h *holderTrack) history() *HolderHistory {
	if !h.anyLock && !h.hadWrite {
		return nil
	}

	pids := []int{}

	for i := range h.fds {
		if !slices.Contains(pids, h.fds[i].PID) {
			pids = append(pids, h.fds[i].PID)
		}
	}

	slices.Sort(pids)

	return &HolderHistory{Rdev: h.rdev, PIDs: pids, Since: h.since, AnyLock: h.anyLock, HadWrite: h.hadWrite}
}

// observe folds the holders of now into the track and returns the state
// to publish. unknown says the walk could not read every process.
func (h *holderTrack) observe(now time.Time, fds []holders.FD, unknown bool, lockless, confirm time.Duration) Holder {
	h.fds = fds
	next := h.classify(now, fds, unknown, lockless)

	if h.state == HolderWriteLocked && next != HolderWriteLocked {
		if h.leaving.IsZero() {
			h.leaving = now
		}

		if now.Sub(h.leaving) < confirm {
			return h.state
		}
	}

	h.leaving = time.Time{}
	h.state = next

	if next == HolderNone {
		h.since, h.anyLock, h.hadWrite = time.Time{}, false, false
	}

	return h.state
}

// marks is what the satellite reads beside a volume's record: the state
// of its holders and since when requests wait on it; and the open count
// of standby devices, which the arming watch reads anyway.
type marks struct {
	mu      sync.Mutex
	holder  map[string]Holder
	waiting map[string]time.Time
	open    map[string]int
}

func (m *marks) setHolder(name string, state Holder) bool {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.holder == nil {
		m.holder = map[string]Holder{}
	}

	if m.holder[name] == state {
		return false
	}

	m.holder[name] = state

	return true
}

func (m *marks) dropHolder(name string) {
	m.mu.Lock()
	defer m.mu.Unlock()

	delete(m.holder, name)
}

func (m *marks) setWaiting(name string, waiting bool, now time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.waiting == nil {
		m.waiting = map[string]time.Time{}
	}

	if !waiting {
		delete(m.waiting, name)

		return
	}

	if _, ok := m.waiting[name]; !ok {
		m.waiting[name] = now
	}
}

func (m *marks) setOpen(dmName string, count int) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.open == nil {
		m.open = map[string]int{}
	}

	m.open[dmName] = count
}

func (m *marks) openCount(dmName string) int {
	m.mu.Lock()
	defer m.mu.Unlock()

	return m.open[dmName]
}

func (m *marks) get(name string) (Holder, time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()

	return m.holder[name], m.waiting[name]
}

// LockHealth is whether this pod can read the holders' locks at all.
type LockHealth struct {
	// Visible: the holders of other pods and their locks can be read.
	Visible bool `json:"visible"`
	// Reason says why not.
	Reason string `json:"reason,omitempty"`
	// Unknown counts the volumes whose holder state is Unknown now.
	Unknown int `json:"unknown"`
	// Unreadable counts the walks and reads that failed since start.
	Unreadable int64 `json:"unreadable"`
}

// lockHealth is LockHealth as the holder watch keeps it.
type lockHealth struct {
	mu         sync.Mutex
	checked    bool
	visible    error
	unknown    map[string]bool
	unreadable int64
}

func (s *Supervisor) holderPoll() time.Duration {
	if s.HolderPoll > 0 {
		return s.HolderPoll
	}

	return DefaultHolderPoll
}

func (s *Supervisor) holderScan() time.Duration {
	if s.HolderScan > 0 {
		return s.HolderScan
	}

	return DefaultHolderScan
}

func (s *Supervisor) locklessAfter() time.Duration {
	if s.LocklessAfter > 0 {
		return s.LocklessAfter
	}

	return DefaultLocklessAfter
}

func (s *Supervisor) holderConfirm() time.Duration {
	if s.HolderConfirm > 0 {
		return s.HolderConfirm
	}

	return DefaultHolderConfirm
}

// readsLocks reports whether the holder state is kept at all: not
// without Locks, and not with ArmAtStart, where every waiting request
// asks for the image as before QN8 (9.2).
func (s *Supervisor) readsLocks() bool {
	return s.Locks != nil && !s.ArmAtStart
}

// device is what the holder watch needs of a volume's consumer device.
type device struct {
	path   string
	dmName string
}

// devices returns the consumer's device of every volume that has one,
// by name.
func (s *Supervisor) devices() map[string]device {
	s.mu.Lock()
	defer s.mu.Unlock()

	out := make(map[string]device, len(s.volumes))

	for name, vol := range s.volumes {
		vol.mu.Lock()
		rec := vol.snap.rec
		vol.mu.Unlock()

		if rec.Spec.DMName != "" && !rec.Teardown {
			out[name] = device{path: rec.Spec.DevicePath(), dmName: rec.Spec.DMName}
		}
	}

	return out
}

// holderWatch is the state of watchHolders between its passes.
type holderWatch struct {
	tracks     map[string]*holderTrack
	lastScan   time.Time
	unreadable bool
}

// watchHolders keeps the holder state of every volume until ctx ends,
// and tells the satellite at once when one changes (9.3).
func (s *Supervisor) watchHolders(ctx context.Context) {
	clock := s.clock()

	ticker := clock.NewTicker(s.holderPoll())
	defer ticker.Stop()

	watch := &holderWatch{tracks: map[string]*holderTrack{}}

	for {
		s.observeHolders(clock.Now(), watch)

		select {
		case <-ctx.Done():
			return
		case <-ticker.C():
		}
	}
}

// observeHolders is one pass of watchHolders.
func (s *Supervisor) observeHolders(now time.Time, watch *holderWatch) {
	devices := s.devices()
	full := now.Sub(watch.lastScan) >= s.holderScan()

	if full {
		s.checkVisible()
	}

	for name := range watch.tracks {
		if _, ok := devices[name]; !ok {
			delete(watch.tracks, name)
			s.marks.dropHolder(name)
			s.setUnknown(name, false)
		}
	}

	rdevs := map[uint64]bool{}

	for name, dev := range devices {
		if s.trackDevice(watch, name, dev) {
			full = true
		}

		track := watch.tracks[name]
		if track.rdev != 0 {
			rdevs[track.rdev] = true
		}

		// A state that leaves WriteLocked is confirmed by walks: a
		// descriptor QEMU swapped in is found only by one.
		if !track.leaving.IsZero() {
			full = true
		}
	}

	if len(rdevs) == 0 {
		return
	}

	fresh := map[string][]holders.FD{}

	if !full {
		for name, track := range watch.tracks {
			fds := s.Locks.Refresh(track.rdev, track.fds)
			if lost(track.fds, fds) {
				full = true

				break
			}

			fresh[name] = fds
		}
	}

	if full {
		s.scan(now, watch, rdevs, fresh)
	}

	s.publish(now, watch, fresh)
}

// trackDevice brings the track of name up to its device and reports
// whether every process has to be walked for it: a new device, a new
// device number, or a new open count of a standby device.
func (s *Supervisor) trackDevice(watch *holderWatch, name string, dev device) bool {
	track := watch.tracks[name]
	full := false

	fresh := track == nil
	if fresh {
		track = &holderTrack{}
		watch.tracks[name] = track
		full = true
	}

	rdev, err := s.Locks.Rdev(dev.path)
	if err != nil {
		rdev = 0
	}

	if track.rdev != rdev || track.dmName != dev.dmName {
		*track = holderTrack{rdev: rdev, dmName: dev.dmName, state: track.state, saved: track.saved}
		full = true
	}

	if fresh {
		// What the file says until the holders are seen; saved too, so
		// that a history that no longer applies is rewritten or removed.
		track.recorded = s.recordedHolders(name)
		track.saved = track.recorded
	}

	if open := s.marks.openCount(dev.dmName); open != track.open {
		track.open = open
		full = true
	}

	return full
}

// recordedHolders reads the holders' history of name kept by an earlier
// pod; one that cannot be read is none.
func (s *Supervisor) recordedHolders(name string) *HolderHistory {
	hist, ok, err := s.Store.Holders(name)
	if err != nil {
		s.logf("read the holders' history", "volume", name, "err", err)

		return nil
	}

	if !ok {
		return nil
	}

	return &hist
}

// keepHistory writes the track's history when it changed, so that a
// restarted pod reads the same state for the same holders.
func (s *Supervisor) keepHistory(name string, track *holderTrack) {
	// A walk that failed says nothing about the history.
	if track.state == HolderUnknown {
		return
	}

	next := track.history()
	if sameHistory(next, track.saved) {
		return
	}

	err := s.Store.SaveHolders(name, next)
	if err != nil {
		s.logf("keep the holders' history", "volume", name, "err", err)

		return
	}

	track.saved = next
}

func sameHistory(next, saved *HolderHistory) bool {
	if next == nil || saved == nil {
		return next == saved
	}

	return next.Rdev == saved.Rdev && slices.Equal(next.PIDs, saved.PIDs) && next.Since.Equal(saved.Since) &&
		next.AnyLock == saved.AnyLock && next.HadWrite == saved.HadWrite
}

// scan walks every process and fills fresh. A walk that fails makes
// every state Unknown.
func (s *Supervisor) scan(now time.Time, watch *holderWatch, rdevs map[uint64]bool,
	fresh map[string][]holders.FD,
) {
	watch.lastScan = now

	found, err := s.Locks.Scan(rdevs)
	if err != nil {
		s.logf("walk the processes for the holders of the devices", "err", err)

		found.Unreadable = true
	}

	watch.unreadable = found.Unreadable
	if found.Unreadable {
		s.countUnreadable()
	}

	for name, track := range watch.tracks {
		fresh[name] = found.FDs[track.rdev]
	}
}

// publish folds fresh into the tracks and tells the satellite of every
// state that changed.
func (s *Supervisor) publish(now time.Time, watch *holderWatch, fresh map[string][]holders.FD) {
	invisible := s.locksInvisible()

	for name, track := range watch.tracks {
		fds := fresh[name]
		if track.rdev == 0 {
			fds = nil
		}

		state := track.observe(now, fds, watch.unreadable, s.locklessAfter(), s.holderConfirm())

		// A node that cannot see the holders at all reports no holder
		// state: the takeover falls back to the waiting requests, as
		// before QN8, instead of failing every migration through the
		// node. It is degraded, not stuck; the pool condition says so.
		if invisible {
			*track = holderTrack{rdev: track.rdev, dmName: track.dmName, open: track.open}
			state = ""
		}

		if !invisible {
			s.keepHistory(name, track)
		}

		s.setUnknown(name, state == HolderUnknown)

		if s.marks.setHolder(name, state) {
			s.changed()
		}
	}
}

// lost reports whether a refresh lost a known descriptor, or one lost
// its write lock: a descriptor swap or a closing holder, which the next
// full walk tells apart.
func lost(before, after []holders.FD) bool {
	if len(after) < len(before) {
		return true
	}

	for i := range before {
		if !before[i].WriteLocked() {
			continue
		}

		for j := range after {
			if after[j].PID == before[i].PID && after[j].FD == before[i].FD && !after[j].WriteLocked() {
				return true
			}
		}
	}

	return false
}

// checkVisible checks, at start and on every safety walk, that the
// holders of other pods can be seen at all, and logs a change of it.
func (s *Supervisor) checkVisible() {
	err := s.Locks.OthersVisible()

	s.health.mu.Lock()
	was, checked := s.health.visible, s.health.checked
	s.health.visible, s.health.checked = err, true
	s.health.mu.Unlock()

	switch {
	case err != nil && (!checked || was == nil):
		s.logChange("QEMU's locks are not visible: the takeover falls back to waiting requests (hostPID, CAP_SYS_PTRACE)", "err", err)
	case err == nil && was != nil:
		s.logChange("QEMU's locks are visible again")
	}
}

// locksInvisible reports whether the node was checked and cannot see the
// holders of other pods at all.
func (s *Supervisor) locksInvisible() bool {
	s.health.mu.Lock()
	defer s.health.mu.Unlock()

	return s.health.checked && s.health.visible != nil
}

func (s *Supervisor) countUnreadable() {
	s.health.mu.Lock()
	defer s.health.mu.Unlock()

	s.health.unreadable++
}

// setUnknown records whether the holder state of name is Unknown, and
// logs when it becomes so.
func (s *Supervisor) setUnknown(name string, unknown bool) {
	s.health.mu.Lock()
	defer s.health.mu.Unlock()

	if s.health.unknown == nil {
		s.health.unknown = map[string]bool{}
	}

	if unknown == s.health.unknown[name] {
		return
	}

	if unknown {
		s.health.unknown[name] = true

		if s.Log != nil {
			s.Log.Warn("the holders of a device cannot be read: its holder state is Unknown", "volume", name)
		}

		return
	}

	delete(s.health.unknown, name)
}

// LockHealth reports whether the holders' locks can be read on this
// node (GET /v1/health).
func (s *Supervisor) LockHealth() LockHealth {
	if !s.readsLocks() {
		return LockHealth{Visible: false, Reason: "the pod does not read QEMU's locks", Unknown: 0, Unreadable: 0}
	}

	s.health.mu.Lock()
	defer s.health.mu.Unlock()

	out := LockHealth{
		Visible: s.health.checked && s.health.visible == nil, Reason: "",
		Unknown: len(s.health.unknown), Unreadable: s.health.unreadable,
	}

	switch {
	case !s.health.checked:
		out.Reason = "not checked yet"
	case s.health.visible != nil:
		out.Reason = s.health.visible.Error()
	}

	return out
}

// FlushHealth is whether flushes that wait on a standby device are
// counted (9.2, R3): from debugfs, which has to be mounted into the pod.
type FlushHealth struct {
	// Counted: the last read of a disk's flushes worked, or none was
	// needed yet.
	Counted bool `json:"counted"`
	// Reason says why not.
	Reason string `json:"reason,omitempty"`
}

// flushHealth is FlushHealth as the arming watch keeps it.
type flushHealth struct {
	mu  sync.Mutex
	err error
}

// noteFlushes records the result of a read of a disk's flushes, and
// logs when they stop or start being counted.
func (s *Supervisor) noteFlushes(err error) {
	if err != nil && !errors.Is(err, vdpa.ErrNoDebugfs) {
		return
	}

	s.flushes.mu.Lock()
	was := s.flushes.err
	s.flushes.err = err
	s.flushes.mu.Unlock()

	switch {
	case err != nil && was == nil:
		s.logChange("flushes on standby devices are not counted: a flush alone waits on an armed device (R3)", "err", err)
	case err == nil && was != nil:
		s.logChange("flushes on standby devices are counted again")
	}
}

// Visibility is what GET /v1/visibility answers: whether this pod sees
// the signals the takeover rests on, and the volumes an older pod does
// not hand over (5.6).
type Visibility struct {
	Locks   LockHealth  `json:"locks"`
	Flushes FlushHealth `json:"flushes"`
	// StuckHandovers are the volumes an older pod of the node has not
	// handed over within HandoverWait. This pod waits for them, and
	// only for them, until the older pod is gone.
	StuckHandovers []StuckHandover `json:"stuckHandovers,omitempty"`
}

// Visibility reports whether this pod sees QEMU's locks and counts
// flushes, and which handovers are stuck.
func (s *Supervisor) Visibility() Visibility {
	s.flushes.mu.Lock()
	flushes := FlushHealth{Counted: s.flushes.err == nil, Reason: ""}

	if s.flushes.err != nil {
		flushes.Reason = s.flushes.err.Error()
	}

	s.flushes.mu.Unlock()

	return Visibility{Locks: s.LockHealth(), Flushes: flushes, StuckHandovers: s.handing.stuck()}
}
