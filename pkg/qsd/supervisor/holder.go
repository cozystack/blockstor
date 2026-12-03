// SPDX-License-Identifier: Apache-2.0

package supervisor

import (
	"context"
	"sync"
	"time"

	"github.com/cozystack/blockstor/pkg/qsd/holders"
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
)

// Locks reads the holders of devices and their locks (pkg/qsd/holders).
type Locks interface {
	Rdev(path string) (uint64, error)
	Scan(rdevs map[uint64]bool) (map[uint64][]holders.FD, error)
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

// Defaults of the holder watch: the locks of known holders are read
// every DefaultHolderPoll, all processes walked every DefaultHolderScan;
// a device held this long without any lock is taken for locking=off.
const (
	DefaultHolderPoll    = 20 * time.Millisecond
	DefaultHolderScan    = 250 * time.Millisecond
	DefaultLocklessAfter = 5 * time.Second
)

// holderTrack is the history of one device's holders: the state needs
// more than the locks of the moment.
type holderTrack struct {
	rdev     uint64
	fds      []holders.FD
	since    time.Time
	anyLock  bool
	hadWrite bool
	state    Holder
}

// observe folds the holders of now into the track and returns the state.
func (h *holderTrack) observe(now time.Time, fds []holders.FD, lockless time.Duration) Holder {
	h.fds = fds
	if len(fds) == 0 {
		*h = holderTrack{rdev: h.rdev, state: HolderNone}

		return h.state
	}

	if h.since.IsZero() {
		h.since = now
	}

	write := false

	for i := range fds {
		write = write || fds[i].WriteLocked()
		h.anyLock = h.anyLock || len(fds[i].Locks) > 0
	}

	h.hadWrite = h.hadWrite || write

	switch {
	case write:
		h.state = HolderWriteLocked
	case h.hadWrite:
		h.state = HolderWriteReleased
	case !h.anyLock && now.Sub(h.since) >= lockless:
		h.state = HolderNoLocks
	default:
		h.state = HolderUnlocked
	}

	return h.state
}

// marks is what the satellite reads beside a volume's record: the state
// of its holders and since when requests wait on it.
type marks struct {
	mu      sync.Mutex
	holder  map[string]Holder
	waiting map[string]time.Time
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

func (m *marks) get(name string) (Holder, time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()

	return m.holder[name], m.waiting[name]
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

// devices returns the consumer's device path of every volume that has
// one, by name.
func (s *Supervisor) devices() map[string]string {
	s.mu.Lock()
	defer s.mu.Unlock()

	out := make(map[string]string, len(s.volumes))

	for name, vol := range s.volumes {
		vol.mu.Lock()
		rec := vol.snap.rec
		vol.mu.Unlock()

		if rec.Spec.DMName != "" && !rec.Teardown {
			out[name] = rec.Spec.DevicePath()
		}
	}

	return out
}

// watchHolders keeps the holder state of every volume until ctx ends,
// and tells the satellite at once when one changes (9.3).
func (s *Supervisor) watchHolders(ctx context.Context) {
	ticker := time.NewTicker(s.holderPoll())
	defer ticker.Stop()

	tracks := map[string]*holderTrack{}

	var lastScan time.Time

	for {
		now := time.Now()
		full := now.Sub(lastScan) >= s.holderScan()

		if full {
			lastScan = now
		}

		s.observeHolders(now, tracks, full)

		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// observeHolders is one pass of watchHolders: with full, every process
// is walked; otherwise only the locks of known holders are read again.
func (s *Supervisor) observeHolders(now time.Time, tracks map[string]*holderTrack, full bool) {
	devices := s.devices()

	for name := range tracks {
		if _, ok := devices[name]; !ok {
			delete(tracks, name)
		}
	}

	rdevs := map[uint64]bool{}

	for name, path := range devices {
		track := tracks[name]
		if track == nil {
			track = &holderTrack{}
			tracks[name] = track
			full = true
		}

		rdev, err := s.Locks.Rdev(path)
		if err != nil {
			track.rdev = 0

			continue
		}

		if track.rdev != rdev {
			*track = holderTrack{rdev: rdev}
			full = true
		}

		rdevs[rdev] = true
	}

	var found map[uint64][]holders.FD

	if full {
		var err error

		found, err = s.Locks.Scan(rdevs)
		if err != nil {
			s.logf("walk the processes for the holders of the devices", "err", err)

			return
		}
	}

	for name, track := range tracks {
		fds := found[track.rdev]
		if !full {
			fds = s.Locks.Refresh(track.rdev, track.fds)
		}

		if track.rdev == 0 {
			fds = nil
		}

		if s.marks.setHolder(name, track.observe(now, fds, s.locklessAfter())) {
			s.changed()
		}
	}
}
