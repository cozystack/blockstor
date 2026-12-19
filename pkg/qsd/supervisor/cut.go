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

package supervisor

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/cockroachdb/errors"

	"github.com/cozystack/blockstor/pkg/qsd/daemon"
)

// A cut is one instant across several volumes of this node
// (docs/shared-lun-snapshots.md S24): each volume's switch to its new top
// is staged, the old graph running, until every volume of the cut is
// staged; then the consumers' devices are suspended, the volumes switched
// one at a time, each read back, and the devices resumed. A deadline
// counted from the first suspend bounds the suspend; past it the
// supervisor resumes the devices by itself and the cut fails. A cut is
// recorded before its first suspend and after every switch, so that a
// restarted supervisor ends it from the record and never switches a
// volume of it twice.

// DefaultCutHold bounds how long a cut keeps its devices suspended.
const DefaultCutHold = 10 * time.Second

// DefaultCutPoll is how often the deadlines of a cut are checked.
const DefaultCutPoll = 50 * time.Millisecond

// Results of a cut.
const (
	// CutTaken: every volume switched while all were suspended, and
	// each reads back the recorded graph.
	CutTaken = "Taken"
	// CutFailed: the cut did not run, or did not finish by its
	// deadline; each volume left switches alone.
	CutFailed = "Failed"
)

const (
	cutDir = "cuts"
	// maxCutID is the longest cut id taken; it names a file.
	maxCutID = 64
	// minCutVolumes is the fewest volumes a cut has: one alone is
	// its own switch.
	minCutVolumes = 2
	// maxCutVolumes is the most volumes a cut has.
	maxCutVolumes = 64
)

// ErrCutFailed: the cut did not take; the message says why.
var ErrCutFailed = errors.New("qsd: the cut failed")

// CutSpec puts a volume's switch to its new top into a cut.
type CutSpec struct {
	// ID names the cut.
	ID string `json:"id"`
	// Volumes are the names of the cut's volumes, this one among them.
	Volumes []string `json:"volumes"`
	// Expires: a cut whose volumes are not all staged by then does not
	// run, and each switches alone.
	Expires time.Time `json:"expires"`
}

// validate checks a cut of the volume name.
func (c *CutSpec) validate(name string) error {
	switch {
	case c.ID == "" || len(c.ID) > maxCutID || strings.ContainsAny(c.ID, "/.\x00 \n"):
		return errors.Wrapf(daemon.ErrInvalidSpec, "cut id %q", c.ID)
	case len(c.Volumes) < minCutVolumes || len(c.Volumes) > maxCutVolumes:
		return errors.Wrapf(daemon.ErrInvalidSpec, "a cut has %d to %d volumes, not %d", minCutVolumes, maxCutVolumes,
			len(c.Volumes))
	case !slices.Contains(c.Volumes, name):
		return errors.Wrapf(daemon.ErrInvalidSpec, "the cut %s does not list %s", c.ID, name)
	case c.Expires.IsZero():
		return errors.Wrapf(daemon.ErrInvalidSpec, "the cut %s has no deadline", c.ID)
	}

	return nil
}

// CutStatus is how the cut of a volume's spec stands.
type CutStatus struct {
	ID string `json:"id"`
	// Result is CutTaken or CutFailed once the cut ended, empty before.
	Result  string `json:"result,omitempty"`
	Message string `json:"message,omitempty"`
}

// CutRecord is a cut as the store keeps it.
type CutRecord struct {
	ID      string    `json:"id"`
	Volumes []string  `json:"volumes"`
	Expires time.Time `json:"expires"`
	// Deadline is set before the first suspend: the devices are resumed
	// by then.
	Deadline time.Time `json:"deadline,omitzero"`
	// Switched are the volumes switched under the suspend.
	Switched []string `json:"switched,omitempty"`
	// Result is CutTaken or CutFailed once the cut ended.
	Result  string `json:"result,omitempty"`
	Message string `json:"message,omitempty"`
}

// SaveCut records a cut durably.
func (s Store) SaveCut(rec *CutRecord) error {
	return writeJSON(s.path(cutDir, rec.ID), rec)
}

// Cuts returns every recorded cut.
func (s Store) Cuts() ([]CutRecord, error) {
	entries, err := os.ReadDir(filepath.Join(s.Root, cutDir))
	if os.IsNotExist(err) {
		return nil, nil
	}

	if err != nil {
		return nil, errors.Wrap(err, "qsd: read the cuts")
	}

	var out []CutRecord

	for _, entry := range entries {
		cutID, ok := strings.CutSuffix(entry.Name(), ".json")
		if entry.IsDir() || !ok {
			continue
		}

		var rec CutRecord

		err = readJSON(s.path(cutDir, cutID), &rec)
		if err != nil {
			return nil, err
		}

		out = append(out, rec)
	}

	return out, nil
}

// RemoveCut forgets a cut.
func (s Store) RemoveCut(cutID string) error {
	err := os.Remove(s.path(cutDir, cutID))
	if err != nil && !os.IsNotExist(err) {
		return errors.Wrapf(err, "qsd: forget the cut %s", cutID)
	}

	return nil
}

// cutBook is the cuts the supervisor knows.
type cutBook struct {
	mu   sync.Mutex
	cuts map[string]*cutEntry
}

// cutEntry is one cut: its record, the volumes staged for it, and the
// end of its run.
type cutEntry struct {
	rec     CutRecord
	staged  map[string]bool
	running bool
	// stop cancels the run once the deadline passed.
	stop context.CancelFunc
	// done is closed when the cut ended.
	done chan struct{}
}

func (e *cutEntry) ended() bool { return e.rec.Result != "" }

func newCutEntry(rec *CutRecord) *cutEntry {
	entry := &cutEntry{rec: *rec, staged: map[string]bool{}, done: make(chan struct{})}
	if entry.ended() {
		close(entry.done)
	}

	return entry
}

func (s *Supervisor) cutHold() time.Duration {
	if s.CutHold > 0 {
		return s.CutHold
	}

	return DefaultCutHold
}

func (s *Supervisor) cutPoll() time.Duration {
	if s.CutPoll > 0 {
		return s.CutPoll
	}

	return DefaultCutPoll
}

// loadCuts reads the recorded cuts before the volumes start. A cut that
// suspended its devices is ended from the record: taken when every
// volume of it switched, failed otherwise; the devices of its volumes
// are resumed as they start, no reason holding them. A cut that has not
// suspended yet goes on, its volumes staged as recorded. An ended cut
// that no volume names any more is forgotten.
func (s *Supervisor) loadCuts(records []Record) error {
	recs, err := s.Store.Cuts()
	if err != nil {
		return err
	}

	named := map[string]bool{}

	for i := range records {
		for _, cut := range []*CutSpec{records[i].Spec.Cut, stagedCut(&records[i])} {
			if cut != nil {
				named[cut.ID] = true
			}
		}
	}

	s.cuts.mu.Lock()
	defer s.cuts.mu.Unlock()

	s.cuts.cuts = map[string]*cutEntry{}

	for i := range recs {
		rec := &recs[i]

		if rec.Result == "" && !rec.Deadline.IsZero() {
			endFromRecord(rec)

			err = s.Store.SaveCut(rec)
			if err != nil {
				return err
			}
		}

		if rec.Result != "" && !named[rec.ID] {
			err = s.Store.RemoveCut(rec.ID)
			if err != nil {
				return err
			}

			continue
		}

		entry := newCutEntry(rec)
		s.cuts.cuts[rec.ID] = entry

		for j := range records {
			if cut := stagedCut(&records[j]); cut != nil && cut.ID == rec.ID {
				entry.staged[records[j].Spec.Name] = true
			}
		}
	}

	return nil
}

// endFromRecord ends a cut that a restart interrupted under its suspend.
func endFromRecord(rec *CutRecord) {
	switched := slices.Clone(rec.Switched)
	slices.Sort(switched)

	volumes := slices.Clone(rec.Volumes)
	slices.Sort(volumes)

	if slices.Equal(slices.Compact(switched), volumes) {
		rec.Result = CutTaken

		return
	}

	rec.Result, rec.Message = CutFailed, "the supervisor restarted during the cut"
}

// startCuts runs what the loaded cuts need once the volumes' actors
// exist, called with mu held: a volume staged for a cut that ended
// switches alone; a cut that has not ended gets its deadline watch, and
// runs if its volumes are all staged.
func (s *Supervisor) startCuts(ctx context.Context) {
	s.cuts.mu.Lock()
	defer s.cuts.mu.Unlock()

	for cutID, entry := range s.cuts.cuts {
		if entry.ended() {
			for name := range entry.staged {
				if vol := s.volumes[name]; vol != nil {
					vol.post(request{op: opCutEnded, cut: cutID})
				}
			}

			continue
		}

		go s.watchCut(ctx, cutID, entry)

		s.runIfStagedLocked(ctx, cutID, entry)
	}
}

func stagedCut(rec *Record) *CutSpec {
	if rec.Staged == nil {
		return nil
	}

	return rec.Staged.Cut
}

// stage records spec as the volume name's staged switch, through
// persist, and counts it for its cut. It reports false, persisting
// nothing, for a cut that ended: the switch then runs alone.
func (s *Supervisor) stage(ctx context.Context, cut *CutSpec, name string, persist func() error) (bool, error) {
	s.cuts.mu.Lock()
	defer s.cuts.mu.Unlock()

	if s.cuts.cuts == nil {
		s.cuts.cuts = map[string]*cutEntry{}
	}

	entry := s.cuts.cuts[cut.ID]
	if entry == nil {
		rec := CutRecord{ID: cut.ID, Volumes: slices.Clone(cut.Volumes), Expires: cut.Expires}
		slices.Sort(rec.Volumes)

		err := s.Store.SaveCut(&rec)
		if err != nil {
			return false, err
		}

		entry = newCutEntry(&rec)
		s.cuts.cuts[cut.ID] = entry

		go s.watchCut(context.WithoutCancel(ctx), cut.ID, entry)
	}

	if entry.ended() || !entry.rec.Deadline.IsZero() {
		return false, nil
	}

	err := persist()
	if err != nil {
		return false, err
	}

	entry.staged[name] = true
	s.runIfStagedLocked(ctx, cut.ID, entry)

	return true, nil
}

// restage records, through persist, a put of the switch the volume name
// has staged for the cut id already, the same graph with the rest of its
// spec as put now: the volume stays staged, whether or not the cut runs.
// It reports false, persisting nothing, when the cut ended or does not
// count the volume as staged.
func (s *Supervisor) restage(cutID, name string, persist func() error) (bool, error) {
	s.cuts.mu.Lock()
	defer s.cuts.mu.Unlock()

	entry := s.cuts.cuts[cutID]
	if entry == nil || entry.ended() || !entry.staged[name] {
		return false, nil
	}

	err := persist()
	if err != nil {
		return false, err
	}

	return true, nil
}

// unstage drops name from the volumes staged for the cut id, which can
// then no longer take: a cut that has not run yet fails at once.
func (s *Supervisor) unstage(ctx context.Context, cutID, name string) {
	s.cuts.mu.Lock()

	entry := s.cuts.cuts[cutID]
	pending := entry != nil && !entry.running && !entry.ended()

	if entry != nil {
		delete(entry.staged, name)
	}

	s.cuts.mu.Unlock()

	if pending {
		s.endCut(ctx, cutID, CutFailed, name+" left the cut before it ran")
	}
}

// runIfStagedLocked starts the run of a cut whose volumes are all
// staged; called with the book's lock held.
func (s *Supervisor) runIfStagedLocked(ctx context.Context, cutID string, entry *cutEntry) {
	if entry.running || entry.ended() || !entry.rec.Deadline.IsZero() {
		return
	}

	for _, name := range entry.rec.Volumes {
		if !entry.staged[name] {
			return
		}
	}

	// The run outlives the request that staged its last volume.
	ctx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	entry.running, entry.stop = true, cancel

	go s.runCut(ctx, cancel, cutID)
}

// cutOfRecord is how the cut of rec stands: its staged switch's, or
// its spec's; nil when it has none.
func (s *Supervisor) cutOfRecord(rec *Record) *CutStatus {
	if cut := stagedCut(rec); cut != nil {
		return s.cutStatus(cut.ID)
	}

	if rec.Spec.Cut != nil {
		return s.cutStatus(rec.Spec.Cut.ID)
	}

	return nil
}

// cutStatus is how the cut id stands, nil for a cut not known.
func (s *Supervisor) cutStatus(cutID string) *CutStatus {
	s.cuts.mu.Lock()
	defer s.cuts.mu.Unlock()

	entry := s.cuts.cuts[cutID]
	if entry == nil {
		return nil
	}

	return &CutStatus{ID: cutID, Result: entry.rec.Result, Message: entry.rec.Message}
}

// runCut suspends every device of the cut, switches each volume, and
// resumes them. A step that fails ends the cut failed; the end resumes
// the devices whatever the run is doing.
func (s *Supervisor) runCut(ctx context.Context, cancel context.CancelFunc, cutID string) {
	defer cancel()

	volumes, err := s.servedCut(ctx, cutID)
	if err == nil {
		err = s.suspendCut(ctx, cutID, volumes)
	}

	if err == nil {
		err = s.switchCut(ctx, cutID, volumes)
	}

	if s.ctx.Err() != nil {
		// A restart ends the cut from its record.
		return
	}

	if err != nil {
		s.endCut(ctx, cutID, CutFailed, err.Error())

		return
	}

	s.endCut(ctx, cutID, CutTaken, "")
}

// servedCut waits, nothing suspended yet, until a daemon serves every
// volume of the cut: after a restart, or after a daemon died, the
// daemons start apart from the puts that stage the cut. The cut's
// expiry bounds the wait (watchCut).
func (s *Supervisor) servedCut(ctx context.Context, cutID string) ([]*volume, error) {
	s.cuts.mu.Lock()
	names := slices.Clone(s.cuts.cuts[cutID].rec.Volumes)
	s.cuts.mu.Unlock()

	volumes := make([]*volume, 0, len(names))

	for _, name := range names {
		vol, err := s.volume(name, false)
		if err != nil {
			return nil, errors.Wrapf(err, "the volume %s of the cut", name)
		}

		volumes = append(volumes, vol)
	}

	// A daemon replaced by another changes no counter, so a poll backs
	// the wake.
	ticker := s.clock().NewTicker(s.cutPoll())
	defer ticker.Stop()

	for {
		_, wake := s.feed.current()

		if allServed(volumes) {
			return volumes, nil
		}

		select {
		case <-ctx.Done():
			return nil, errors.Wrap(ErrCutFailed, "the cut ended while its volumes waited for their daemons")
		case <-wake:
		case <-ticker.C():
		}
	}
}

func allServed(volumes []*volume) bool {
	for _, vol := range volumes {
		vol.mu.Lock()
		handle := vol.snap.handle
		vol.mu.Unlock()

		if !running(handle) {
			return false
		}
	}

	return true
}

// suspendCut records the deadline, then holds every device of the cut
// for the snapshot.
func (s *Supervisor) suspendCut(ctx context.Context, cutID string, volumes []*volume) error {
	s.cuts.mu.Lock()
	entry := s.cuts.cuts[cutID]
	entry.rec.Deadline = s.clock().Now().Add(s.cutHold())
	rec := entry.rec
	s.cuts.mu.Unlock()

	err := s.Store.SaveCut(&rec)
	if err != nil {
		return err
	}

	for _, vol := range volumes {
		err = s.holdForCut(ctx, vol, cutID)
		if err != nil {
			return err
		}
	}

	return nil
}

// holdForCut holds the device of vol for the snapshot: a volume staged
// for the cut, served by a running daemon.
func (s *Supervisor) holdForCut(ctx context.Context, vol *volume, cutID string) error {
	vol.mu.Lock()
	rec, handle := vol.snap.rec, vol.snap.handle
	vol.mu.Unlock()

	name := rec.Spec.Name

	if cut := stagedCut(&rec); cut == nil || cut.ID != cutID {
		return errors.Wrapf(ErrCutFailed, "%s is not staged for the cut", name)
	}

	if !running(handle) {
		return errors.Wrapf(ErrUnserved, "%s: no daemon serves the device", name)
	}

	ctx, cancel := context.WithTimeout(ctx, s.cutHold())
	defer cancel()

	err := s.holds.setCut(ctx, s.servedBy(handle), rec.Spec.DMName, cutID, true)
	if err != nil {
		return errors.Wrapf(err, "suspend %s for the cut", name)
	}

	return nil
}

// switchCut switches each volume of the cut on its actor and records
// it; the cut takes only when every switch read back.
func (s *Supervisor) switchCut(ctx context.Context, cutID string, volumes []*volume) error {
	for _, vol := range volumes {
		res := vol.call(ctx, request{op: opCutCommit, cut: cutID})
		if res.err != nil {
			return res.err
		}

		s.cuts.mu.Lock()
		entry := s.cuts.cuts[cutID]

		if entry.ended() {
			s.cuts.mu.Unlock()

			return errors.Wrap(ErrCutFailed, entry.rec.Message)
		}

		entry.rec.Switched = append(entry.rec.Switched, vol.name())
		rec := entry.rec
		s.cuts.mu.Unlock()

		err := s.Store.SaveCut(&rec)
		if err != nil {
			return err
		}
	}

	return nil
}

// endCut records how the cut id ended, resumes the devices it holds and
// tells every volume of it: one still staged then switches alone. The
// first end wins.
func (s *Supervisor) endCut(ctx context.Context, cutID, result, message string) {
	s.cuts.mu.Lock()

	entry := s.cuts.cuts[cutID]
	if entry == nil || entry.ended() {
		s.cuts.mu.Unlock()

		return
	}

	entry.rec.Result, entry.rec.Message = result, message
	rec := entry.rec

	if entry.stop != nil {
		entry.stop()
	}

	close(entry.done)
	s.cuts.mu.Unlock()

	err := s.Store.SaveCut(&rec)
	if err != nil {
		s.logf("record the end of a cut", "cut", cutID, "err", err)
	}

	s.logInfo("cut ended", "cut", cutID, "result", result, "message", message, "switched", len(rec.Switched))

	for _, name := range rec.Volumes {
		vol, err := s.volume(name, false)
		if err != nil {
			continue
		}

		s.releaseForCut(ctx, vol, cutID)
		vol.post(request{op: opCutEnded, cut: cutID})
	}

	s.changed()
}

// releaseForCut drops the cut's snapshot hold of vol's device, resuming
// it unless the watcher holds it for growth. It runs apart from the
// volume's actor, which may be inside a switch that does not return. A
// resume that fails is tried again until it takes, or until the hold is
// no longer this cut's (S24: the device is resumed on every exit path).
func (s *Supervisor) releaseForCut(ctx context.Context, vol *volume, cutID string) {
	vol.mu.Lock()
	dmName, handle := vol.snap.rec.Spec.DMName, vol.snap.handle
	vol.mu.Unlock()

	// The run's context ends with the cut; the resume does not.
	ctx = context.WithoutCancel(ctx)

	if s.resumeAfterCut(ctx, handle, dmName, cutID) {
		return
	}

	go func() {
		ticker := s.clock().NewTicker(s.retry())
		defer ticker.Stop()

		for {
			select {
			case <-s.ctx.Done():
				return
			case <-ticker.C():
			}

			if s.resumeAfterCut(ctx, handle, dmName, cutID) {
				s.changed()

				return
			}
		}
	}()
}

// resumeAfterCut releases the cut's hold of dmName, true once it holds
// it no more.
func (s *Supervisor) resumeAfterCut(ctx context.Context, handle Handle, dmName, cutID string) bool {
	if !s.holds.cutHolds(dmName, cutID) {
		return true
	}

	ctx, cancel := context.WithTimeout(ctx, s.dmTimeout())
	defer cancel()

	err := s.holds.setCut(ctx, s.servedBy(handle), dmName, cutID, false)
	if err != nil {
		s.logf("resume a device after a cut", "device", dmName, "cut", cutID, "err", err)

		return false
	}

	return true
}

// watchCut fails the cut id when its volumes are not all staged by its
// expiry, or when its devices are still suspended at its deadline.
func (s *Supervisor) watchCut(ctx context.Context, cutID string, entry *cutEntry) {
	ticker := s.clock().NewTicker(s.cutPoll())
	defer ticker.Stop()

	for {
		select {
		case <-s.ctx.Done():
			return
		case <-entry.done:
			return
		case <-ticker.C():
		}

		now := s.clock().Now()

		s.cuts.mu.Lock()
		expires, deadline := entry.rec.Expires, entry.rec.Deadline
		s.cuts.mu.Unlock()

		switch {
		case deadline.IsZero() && now.After(expires):
			s.endCut(ctx, cutID, CutFailed, "not every volume of the cut was staged by its deadline")
		case !deadline.IsZero() && now.After(deadline):
			s.endCut(ctx, cutID, CutFailed, fmt.Sprintf("the devices were suspended for %s without every volume switched",
				s.cutHold()))
		}
	}
}

// commitCut makes the volume's staged switch its record and switches the
// running daemon in place; it fails unless the same daemon then runs the
// record, read back.
func (v *volume) commitCut(ctx context.Context, cutID string) error {
	staged := v.rec.Staged
	if staged == nil || staged.Cut == nil || staged.Cut.ID != cutID {
		return errors.Wrapf(ErrCutFailed, "%s is no longer staged for the cut", v.rec.Spec.Name)
	}

	running := v.live()
	if running == nil || !sameGraph(&running.spec, &v.rec.Spec.Spec) {
		return errors.Wrapf(ErrCutFailed, "%s: the daemon does not run the graph the cut switches from", v.rec.Spec.Name)
	}

	handle := v.handle

	err := v.record(staged)
	if err != nil {
		return err
	}

	v.stopWatcher()
	v.ready = false

	err = v.converge(ctx)
	if err != nil {
		return err
	}

	if v.handle != handle || !v.liveStatus().Live {
		return errors.Wrapf(ErrCutFailed, "%s: the daemon did not switch in place", v.rec.Spec.Name)
	}

	return nil
}

// cutEnded handles the end of the cut id on the volume: a switch still
// staged for it is recorded and runs alone.
func (v *volume) cutEnded(ctx context.Context, cutID string) error {
	staged := v.rec.Staged
	if staged == nil || staged.Cut == nil || staged.Cut.ID != cutID {
		return nil
	}

	err := v.record(staged)
	if err != nil {
		return err
	}

	v.stopWatcher()
	v.ready = false

	return v.converge(ctx)
}

// record makes spec the volume's record, the staged switch dropped, on
// disk before the daemon follows it (C11).
func (v *volume) record(spec *VolumeSpec) error {
	next := Record{Spec: *spec}

	err := v.stampWatch(&next.Spec)
	if err != nil {
		return err
	}

	err = v.sup.Store.Put(&next)
	if err != nil {
		return err
	}

	v.rec = next

	return nil
}

// stageCut keeps spec, a switch of the running volume into a cut, staged
// with the old graph running. It reports false when spec is not such a
// switch, or its cut ended: the put then serves it as any spec.
func (v *volume) stageCut(ctx context.Context, spec *VolumeSpec) (bool, error) {
	if prev := stagedCut(&v.rec); prev != nil && (spec.Cut == nil || spec.Cut.ID != prev.ID) {
		v.sup.unstage(ctx, prev.ID, v.rec.Spec.Name)
	}

	cut := spec.Cut
	if cut == nil || !v.known || v.rec.Standby != "" || !forwardStep(&v.rec.Spec.Spec, &spec.Spec) {
		return false, nil
	}

	persist := func() error {
		next := v.rec
		next.Staged = spec

		err := v.sup.Store.Put(&next)
		if err != nil {
			return err
		}

		v.rec = next

		return nil
	}

	// The satellite puts the volume's spec again on every pass, the cut
	// still on it: while the cut runs, the same switch stays staged.
	if staged := v.rec.Staged; staged != nil && staged.Cut != nil && staged.Cut.ID == cut.ID &&
		sameGraph(&staged.Spec, &spec.Spec) {
		restaged, err := v.sup.restage(cut.ID, v.rec.Spec.Name, persist)
		if err != nil || restaged {
			return restaged, err
		}
	}

	return v.sup.stage(ctx, cut, v.rec.Spec.Name, persist)
}

// name is the volume's name as its actor last published it.
func (v *volume) name() string {
	v.mu.Lock()
	defer v.mu.Unlock()

	return v.snap.rec.Spec.Name
}
