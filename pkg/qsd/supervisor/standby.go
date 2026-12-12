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
	"time"

	"github.com/cockroachdb/errors"

	"github.com/cozystack/blockstor/pkg/qsd/dm"
	"github.com/cozystack/blockstor/pkg/qsd/vdpa"
)

// standby records spec as a standby device and brings it there. A
// volume this node serves is given up: the kind is on disk before the
// daemon is asked to quit, the growth suspend is lifted so that what it
// held waits in the virtqueue instead, and the answer comes once no
// daemon has the image open (9.2, step 2).
func (v *volume) standby(ctx context.Context, spec *VolumeSpec) result {
	err := v.own(ctx)
	if err != nil {
		return result{err: v.note(err)}
	}

	if v.rec.Teardown {
		return result{err: ErrTearingDown}
	}

	if v.known && spec.Size < v.rec.Spec.Size {
		return result{err: errors.Wrapf(ErrShrink, "%d to %d", v.rec.Spec.Size, spec.Size)}
	}

	next := Record{Spec: *spec, Standby: v.rec.Standby}

	switch {
	case !v.known && v.sup.ArmAtStart:
		next.Standby = StandbyArmed
	case !v.known:
		next.Standby = StandbyRefusing
	case v.rec.Standby == "":
		// Given up: whatever comes next on this device asks for the
		// image back.
		next.Standby = StandbyArmed
	}

	giving := v.known && v.rec.Standby == ""

	err = v.sup.Store.Put(&next)
	if err != nil {
		return result{err: err}
	}

	v.rec, v.known = next, true

	if giving {
		err = v.giveUp(ctx)
		if err != nil {
			return result{err: v.note(err)}
		}
	}

	err = v.convergeStandby(ctx)
	if err != nil {
		return result{err: v.note(err)}
	}

	_ = v.note(nil)

	return result{path: v.rec.Spec.DevicePath()}
}

// DefaultLogDrainWait bounds the wait for a drain daemon to fail what a
// daemon killed during a give-up left in its reconnect log.
const DefaultLogDrainWait = 5 * time.Second

// giveUp closes the image and keeps the device: the watcher stops, the
// daemon quits or is killed, and a growth suspend is lifted. A daemon
// that had to be killed left its requests in flight in its reconnect
// log, which the next daemon on the device would resubmit, perhaps after
// the other node wrote: a drain daemon fails them first. So does a
// device whose image daemon ended with requests in flight and was not
// started again, in this pod or an earlier one (stranded). A drain
// daemon already behind such a device, started for want of the permit
// (drainUnpermitted), counts the same: the give-up answers only once a
// drain found nothing in flight, never on the quit of a drain daemon
// that may not have failed it all yet.
func (v *volume) giveUp(ctx context.Context) error {
	v.stopWatcher()
	draining := v.drainedOnExit && v.handle != nil && isDrain(v.handle)
	stranded := v.exitedUnserved && (draining || v.stranded())
	killed := v.quitOrKill(ctx)
	v.ready, v.watcher = false, nil

	if killed || stranded {
		err := v.drainLog(ctx)
		if err != nil {
			return err
		}
	}

	spec := &v.rec.Spec

	st, err := v.sup.Store.Watch(spec.Name)
	if err != nil {
		return err
	}

	if st.Suspended {
		st.Suspended = false

		err = v.sup.Store.SaveWatch(spec.Name, &st)
		if err != nil {
			return err
		}
	}

	info, err := v.dm().Info(ctx, spec.DMName)
	if errors.Is(err, dm.ErrNotFound) {
		return nil
	}

	if err != nil || !info.Suspended {
		return errors.WithStack(err)
	}

	v.sup.holds.forget(spec.DMName)

	return errors.WithStack(v.dm().Resume(ctx, spec.DMName))
}

// drainLog puts a drain daemon behind the device until nothing is in
// flight on it, and quits it. A drain daemon that does not quit, or
// requests that stay, fail the give-up.
func (v *volume) drainLog(ctx context.Context) error {
	err := v.startDrain(ctx)
	if err != nil {
		return err
	}

	wait := v.sup.LogDrainWait
	if wait <= 0 {
		wait = DefaultLogDrainWait
	}

	clock := v.sup.clock()
	deadline := clock.Now().Add(wait)

	ticker := clock.NewTicker(v.sup.armPoll())
	defer ticker.Stop()

	for v.inFlight() {
		if clock.Now().After(deadline) {
			return errors.Wrapf(ErrLogNotDrained, "%s", v.rec.Spec.Name)
		}

		select {
		case <-ctx.Done():
			return errors.WithStack(ctx.Err())
		case <-ticker.C():
		}
	}

	if v.quitOrKill(ctx) {
		return errors.Wrapf(ErrLogNotDrained, "%s: the drain daemon was killed", v.rec.Spec.Name)
	}

	return nil
}

// inFlight reports whether requests are in flight on the volume's disk;
// a count that cannot be read counts as some.
func (v *volume) inFlight() bool {
	if v.disk == "" {
		return false
	}

	n, err := v.sup.Host.Inflight(v.disk)
	if err != nil {
		return true
	}

	flushes, err := v.sup.Host.Flushes(v.disk)
	if err == nil {
		n += flushes
	}

	return n > 0
}

// convergeStandby brings a standby device one step towards its state.
// The device is created behind a drain daemon, which answers the
// driver's bind and the kernel's partition scan; an armed device that
// exists gets no daemon at all, because a drain daemon would fail the
// requests that wait in it.
func (v *volume) convergeStandby(ctx context.Context) error {
	if !v.ready {
		err := v.mapStandby(ctx)
		if err != nil {
			return err
		}

		v.ready = true
	}

	switch v.rec.Standby {
	case StandbyRefusing:
		if v.handle == nil {
			err := v.startDrain(ctx)
			if err != nil {
				return err
			}
		}
	case StandbyArmed:
		if v.handle != nil {
			// Arming: the drain daemon quits, the kernel device stays.
			v.quit(ctx)
		}
	}

	v.startArming(ctx)

	return nil
}

// mapStandby makes the kernel device exist and puts the consumer's
// device over it, or leaves the one that is there.
func (v *volume) mapStandby(ctx context.Context) error {
	spec := &v.rec.Spec

	exists, err := v.sup.Host.VDUSEExists(spec.Name)
	if err != nil {
		return errors.WithStack(err)
	}

	if !exists && v.handle == nil {
		err = v.startDrain(ctx)
		if err != nil {
			return err
		}
	}

	if v.disk == "" {
		v.disk, err = v.sup.Host.Disk(spec.Name)
		if err != nil {
			return errors.WithStack(err)
		}
	}

	err = v.limitRequests()
	if err != nil {
		return err
	}

	// A device that exists keeps its table. Its disk has the size the
	// first daemon gave it, which only the image daemon grows (prepare,
	// which then reloads the table), and a reload without a daemon
	// would wait for ever for requests that nothing answers (Q5).
	table, current, err := v.placeConsumer(ctx)
	if err == nil && current != "" && current != table {
		v.sup.logf("a standby device keeps its table until the image daemon serves it", "volume", spec.Name,
			"table", current, "wanted", table)
	}

	return err
}

// flushBuffers drops the page cache of the consumer's device and of the
// VDUSE disk before the node gets the image (9.2, step 5): blocks this
// node cached while it last had the image are stale once another node
// wrote it. A request that reads while the image daemon starts waits
// for it and does not fill the cache from before.
//
// BLKFLSBUF writes the device's dirty pages back first, and on a device
// with no daemon behind it nothing completes them: the flush is bounded
// like a changing device-mapper call (Q5). One that does not return is
// left behind, the volume reports it as Stuck and DeviceStuck, and the
// takeover waits; the next request flushes again once it has returned.
func (v *volume) flushBuffers(ctx context.Context) error {
	spec := &v.rec.Spec

	_, err := v.dm().Info(ctx, spec.DMName)
	if err == nil {
		err = v.flush(ctx, spec.DevicePath())
	}

	if err != nil && !errors.Is(err, dm.ErrNotFound) {
		return errors.WithStack(err)
	}

	disk, err := v.sup.Host.Disk(spec.Name)
	if err == nil {
		err = v.flush(ctx, disk)
	}

	if err != nil && !errors.Is(err, vdpa.ErrNoDisk) {
		return errors.WithStack(err)
	}

	return nil
}

// arm turns a refusing device into an armed one: the kind is recorded,
// then the drain daemon quits. The opener is looked at again, because
// the request that asks for it may have waited.
func (v *volume) arm(ctx context.Context) error {
	if !v.known || v.rec.Teardown || v.rec.Standby != StandbyRefusing ||
		!v.sup.opened(ctx, v.rec.Spec.DMName, v.rec.Spec.DevicePath()) {
		return nil
	}

	return v.turn(ctx, StandbyArmed)
}

// disarm turns an armed device without an opener back into a refusing
// one (9.2, R2): the kind is recorded, then a drain daemon fails what
// waits on the device. Nothing that holds the device is refused (R4):
// the opener is looked at again here, and a count of loop devices that
// cannot be read counts as one. What waits on a device nobody holds is
// a probe's read-ahead or a read through the kubelet's loop device;
// left waiting, it would take the image at the next handover.
func (v *volume) disarm(ctx context.Context) error {
	if !v.known || v.rec.Teardown || v.rec.Standby != StandbyArmed || v.sup.ArmAtStart ||
		v.sup.opened(ctx, v.rec.Spec.DMName, v.rec.Spec.DevicePath()) {
		return nil
	}

	return v.turn(ctx, StandbyRefusing)
}

// turn records the standby kind to, then brings the device there.
func (v *volume) turn(ctx context.Context, to Standby) error {
	v.stopArming()

	next := v.rec
	next.Standby = to

	err := v.sup.Store.Put(&next)
	if err != nil {
		return err
	}

	v.rec = next

	return v.note(v.convergeStandby(ctx))
}

// startArming runs, once, the rule of the device's standby kind: a
// refusing device is armed once an opener holds it, an armed one goes
// back to refusing once nothing holds it, unless it is armed from the
// start (ArmAtStart). On an armed device the same watch tells the
// satellite at once when requests start or stop waiting (9.3).
func (v *volume) startArming(ctx context.Context) {
	if v.stopA != nil {
		return
	}

	mctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	spec := v.rec.Spec
	rule := watchRule{held: true, fire: true}
	next := opArm

	if v.rec.Standby == StandbyArmed {
		rule = watchRule{held: false, fire: !v.sup.ArmAtStart, tick: v.sup.waitingWatch(&spec, v.disk)}
		next = opDisarm
	}

	go func() {
		defer close(done)

		if v.sup.waitForOpener(mctx, spec.DMName, spec.DevicePath(), rule) {
			v.post(request{op: next})
		}
	}()

	v.stopA = func() {
		cancel()
		<-done
	}
}

func (v *volume) stopArming() {
	if v.stopA != nil {
		v.stopA()
	}

	v.stopA = nil
	v.sup.marks.setWaiting(v.rec.Spec.Name, false, time.Time{})
}

// refuse turns an armed device back to refusing even while it is held:
// the satellite's bound on a request that waits without a holder that
// may write (Supervisor.Refuse).
//
// The satellite decided on a report that may be a few passes old; the
// write lock is read again here, by a walk of the processes, and a
// device whose holder has it is left armed: its requests are a guest's
// after the switchover (m2 of the implementation review).
func (v *volume) refuse(ctx context.Context) error {
	if !v.known || v.rec.Teardown || v.rec.Standby != StandbyArmed {
		return nil
	}

	if v.writeLocked() {
		return errors.Wrapf(ErrWriteLocked, "%s", v.rec.Spec.Name)
	}

	return v.turn(ctx, StandbyRefusing)
}

// writeLocked reports whether a holder of the volume's device has QEMU's
// write lock now, by a walk of the processes.
func (v *volume) writeLocked() bool {
	if !v.sup.readsLocks() {
		return false
	}

	rdev, err := v.sup.Locks.Rdev(v.rec.Spec.DevicePath())
	if err != nil {
		return false
	}

	found, err := v.sup.Locks.Scan(map[uint64]bool{rdev: true})
	if err != nil {
		return false
	}

	for _, fd := range found.FDs[rdev] {
		if fd.WriteLocked() {
			return true
		}
	}

	return false
}

// watchRule is what waitForOpener waits for: held, an opener for
// ArmAfter, or not held, no opener for DisarmAfter. Without fire it
// never returns before ctx ends. tick runs on every poll.
type watchRule struct {
	held bool
	fire bool
	tick func(ctx context.Context)
}

// waitingWatch returns a tick that tells the waiters of Changes when
// requests start or stop waiting on the armed device of spec (9.3).
func (s *Supervisor) waitingWatch(spec *VolumeSpec, disk string) func(ctx context.Context) {
	last := false

	return func(ctx context.Context) {
		if disk == "" {
			got, err := s.Host.Disk(spec.Name)
			if err != nil {
				return
			}

			disk = got
		}

		inflight, _ := s.Host.Inflight(disk)

		now := s.waiting(ctx, spec, disk, inflight)
		s.marks.setWaiting(spec.Name, now, s.clock().Now())

		if now != last {
			last = now

			s.changed()
		}
	}
}

// waitForOpener is the arming rule of 9.2: with rule.held it returns
// true once an opener other than the kubelet's loop devices has held
// the device for ArmAfter without a break; without, once no such opener
// has held it for DisarmAfter. It returns false when ctx ends. A count
// of loop devices that cannot be read counts as an opener: arming too
// early costs a stall of the source, arming too late a paused VM, and
// refusing a held device fails a VM's request.
func (s *Supervisor) waitForOpener(ctx context.Context, dmName, path string, rule watchRule) bool {
	after := s.armAfter()
	if !rule.held {
		after = s.disarmAfter()
	}

	ticker := s.clock().NewTicker(s.armPoll())
	defer ticker.Stop()

	var since time.Time

	for {
		select {
		case <-ctx.Done():
			return false
		case now := <-ticker.C():
			if rule.tick != nil {
				rule.tick(ctx)
			}

			if !rule.fire || s.opened(ctx, dmName, path) != rule.held {
				since = time.Time{}

				continue
			}

			if since.IsZero() {
				since = now
			}

			if now.Sub(since) >= after {
				return true
			}
		}
	}
}

// opened reports whether something other than a loop device has the
// device open.
func (s *Supervisor) opened(ctx context.Context, dmName, path string) bool {
	info, err := s.dm().Info(ctx, dmName)
	if err != nil {
		return false
	}

	// The holder watch walks the processes again when this changes.
	s.marks.setOpen(dmName, info.OpenCount)

	if info.OpenCount == 0 {
		return false
	}

	loops, err := s.Host.Loops(path)
	if err != nil {
		s.logf("count the loop devices", "device", path, "err", err)

		return true
	}

	return info.OpenCount > loops
}

// flush drops the page cache of the block device path, under the bound
// and the stuck record of the volume's device-mapper device.
func (v *volume) flush(ctx context.Context, path string) error {
	host := v.sup.Host

	return v.sup.dm().change(ctx, v.rec.Spec.DMName, "flush "+path, func(context.Context) error {
		return errors.WithStack(host.FlushBuffers(path))
	})
}
