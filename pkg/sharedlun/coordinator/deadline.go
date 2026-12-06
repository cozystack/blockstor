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

package coordinator

import (
	"context"
	"sync"
	"time"

	"k8s.io/client-go/tools/leaderelection/resourcelock"
)

// Timings are the numbers of D10. Tests shorten them.
type Timings struct {
	// LeaseDuration is how long a candidate waits after it last saw a
	// renewal before it acquires.
	LeaseDuration time.Duration
	// RenewDeadline is client-go's: how long the holder keeps trying to
	// renew before it gives up the role.
	RenewDeadline time.Duration
	// RetryPeriod is how often candidates try and the holder renews.
	RetryPeriod time.Duration
	// HolderDeadline is the holder's own timer, measured from the start
	// of its last successful renewal by the monotonic clock. A metadata
	// command starts only when at least CommandTimeout of it remains.
	HolderDeadline time.Duration
	// CommandTimeout bounds every metadata command.
	CommandTimeout time.Duration
	// Resync is how often the coordinator reconciles its space.
	Resync time.Duration
	// StepDownAfter is how long a coordinator stays in its term while it
	// is unfit to coordinate (M1 of review r4); zero is two Lease
	// durations, the few passes a fresh registration needs.
	StepDownAfter time.Duration
	// HoldOff is how long a node that stepped down for being unfit does
	// not stand again, so another node takes the Lease; zero is three
	// Lease durations.
	HoldOff time.Duration
	// SettleAfter is how long a verified preempt waits before the fence
	// is recorded (D52): the keys are read again then, and a key of the
	// node that came back is preempted again and the wait restarts.
	// Zero is DefaultSettleAfter. It is the floor: a node on a
	// multipath map that reported its command bound waits that bound
	// plus SettleMargin when it is longer (M1 of review r6).
	SettleAfter time.Duration
	// SettleUnknown is the settle of a fence of a node whose command
	// bound is not known. Zero is DefaultSettleUnknown.
	SettleUnknown time.Duration
	// TargetDrain is the least every fence settles, whatever the node's
	// device (D57): a target may still complete writes of the fenced
	// node that it accepted before the preempt. Zero is
	// DefaultTargetDrain; a space's spec.targetDrainSeconds overrides it.
	TargetDrain time.Duration
}

// DefaultSettleAfter is longer than the time a node may take from its
// direct read of its member to a path register landing on the target
// with no transport outage: member.PathAddDeadline (5 s), plus the
// register's own timeout (reservation.PathRegisterTimeout, 5 s) and a
// 10 s error handler, plus one 10-second pass of the satellite, which
// also runs at once on a reservation conflict in the kernel log.
const DefaultSettleAfter = 45 * time.Second

// DefaultSettleUnknown is the settle of a fence of a node whose command
// bound is not known (no report, or a path whose transport is not
// iSCSI, FC or SRP): iSCSI's default recovery_tmo of 120 s, the register's
// 5 s, libiscsi's default task management timeouts (10, 15 and 30 s) and
// SettleMargin, rounded up (m3 of review r8).
const DefaultSettleUnknown = 200 * time.Second

// DefaultTargetDrain is the wait of D57 after a verified preempt for the
// writes the target accepted before it: the Linux initiator's default
// SCSI command timeout (sd's 30 s), the longest an initiator itself waits
// for a write before it takes the target for broken. LIO answers PREEMPT
// AND ABORT GOOD without waiting for the preempted nexus's commands in
// its backstore (E12a: 16 writes held by a 3 s backstore delay landed
// 2.9 s after the GOOD); a target that holds an accepted write longer
// than the drain is outside it.
const DefaultTargetDrain = 30 * time.Second

// SettleMargin is added to a node's reported command bound: the node's
// member.PathAddDeadline (5 s) from its read of the member to the
// register, and one 10-second satellite pass.
const SettleMargin = 15 * time.Second

func (t *Timings) settleUnknown() time.Duration {
	if t.SettleUnknown > 0 {
		return t.SettleUnknown
	}

	return DefaultSettleUnknown
}

func (t *Timings) targetDrain() time.Duration {
	if t.TargetDrain > 0 {
		return t.TargetDrain
	}

	return DefaultTargetDrain
}

func (t *Timings) settleAfter() time.Duration {
	if t.SettleAfter > 0 {
		return t.SettleAfter
	}

	return DefaultSettleAfter
}

func (t *Timings) stepDownAfter() time.Duration {
	if t.StepDownAfter > 0 {
		return t.StepDownAfter
	}

	return 2 * t.LeaseDuration
}

func (t *Timings) holdOff() time.Duration {
	if t.HoldOff > 0 {
		return t.HoldOff
	}

	return 3 * t.LeaseDuration //nolint:mnd // documented above
}

// DefaultTimings are D10's: lease 30 s, retry 4 s, the holder's own
// deadline 20 s, command timeout 8 s.
func DefaultTimings() Timings {
	return Timings{
		LeaseDuration:  30 * time.Second, //nolint:mnd // D10
		RenewDeadline:  20 * time.Second, //nolint:mnd // D10
		RetryPeriod:    4 * time.Second,  //nolint:mnd // D10
		HolderDeadline: 20 * time.Second, //nolint:mnd // D10
		CommandTimeout: 8 * time.Second,  //nolint:mnd // D10
		Resync:         10 * time.Second,
		SettleAfter:    DefaultSettleAfter,
		SettleUnknown:  DefaultSettleUnknown,
		TargetDrain:    DefaultTargetDrain,
	}
}

// Deadline is the holder's timer of 5.2. client-go's renewDeadline window
// restarts at each renewal attempt and can run a retry period longer, so
// the coordinator keeps its own: the time the last successful renewal was
// sent, read by the monotonic clock that time.Now carries.
type Deadline struct {
	mu   sync.Mutex
	last time.Time
	hold time.Duration
	now  func() time.Time
}

// NewDeadline returns a timer that allows nothing until the first renewal.
func NewDeadline(hold time.Duration) *Deadline {
	return &Deadline{hold: hold, now: time.Now}
}

// Allows reports whether a command of length cmd can start: it would end
// before the holder's deadline.
func (d *Deadline) Allows(cmd time.Duration) bool {
	d.mu.Lock()
	defer d.mu.Unlock()

	if d.last.IsZero() {
		return false
	}

	return d.now().Sub(d.last)+cmd <= d.hold
}

// renewed records a successful renewal whose request was sent at sent.
// The time it was sent, not the time the answer came, since other
// candidates count the lease from what they read, which can be no earlier.
func (d *Deadline) renewed(sent time.Time) {
	d.mu.Lock()
	defer d.mu.Unlock()

	if sent.After(d.last) {
		d.last = sent
	}
}

// won reports whether any renewal, the acquisition included, succeeded.
func (d *Deadline) won() bool {
	d.mu.Lock()
	defer d.mu.Unlock()

	return !d.last.IsZero()
}

// trackingLock is the Lease lock with the holder's renewals recorded on a
// Deadline. client-go acquires and renews through Create and Update; a
// write that names this candidate as the holder and succeeds is a renewal.
type trackingLock struct {
	resourcelock.Interface

	deadline *Deadline
}

//nolint:gocritic // hugeParam: the signature is resourcelock.Interface's
func (l *trackingLock) Create(ctx context.Context, ler resourcelock.LeaderElectionRecord) error {
	sent := time.Now()

	err := l.Interface.Create(ctx, ler)
	if err == nil && ler.HolderIdentity == l.Identity() {
		l.deadline.renewed(sent)
	}

	return err //nolint:wrapcheck // the lock's own error, for client-go
}

//nolint:gocritic // hugeParam: the signature is resourcelock.Interface's
func (l *trackingLock) Update(ctx context.Context, ler resourcelock.LeaderElectionRecord) error {
	sent := time.Now()

	err := l.Interface.Update(ctx, ler)
	if err == nil && ler.HolderIdentity == l.Identity() {
		l.deadline.renewed(sent)
	}

	return err //nolint:wrapcheck // the lock's own error, for client-go
}
