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

package member

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
	"sync"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/naming"
	"github.com/cozystack/blockstor/pkg/sharedlun/attach"
	"github.com/cozystack/blockstor/pkg/sharedlun/coordinator"
	"github.com/cozystack/blockstor/pkg/sharedlun/reservation"
	"github.com/cozystack/blockstor/pkg/sharedlun/vg"
)

// Reasons this node writes into its own entry.
const (
	// ReasonKeyCollision: the hash of this node's name equals another
	// member's, so the keys could not tell them apart.
	ReasonKeyCollision = "KeyCollision: the key of this node would equal the key of node "
	// ReasonNotSupported: this node's device does not take reservation
	// commands.
	ReasonNotSupported = "NotSupported: this node's device does not take reservation commands: "
)

// errNoEntry: the space runs without reservations, was declared lost,
// or this node is no member of it yet.
var errNoEntry = errors.New("no reservation member for this node yet")

// errEpochMoved: the controller fenced this node or moved its epoch while
// it registered; the key was taken back.
var errEpochMoved = errors.New("the member changed while this node registered")

// errKeyLost: the check found this node's key of the member's epoch lost
// and reported it (RegistrationLost); the node registers again only under
// the controller's next epoch.
var errKeyLost = errors.New("the reservation key is lost")

// Swept records the spaces whose orphan sweep (D23) finished cleanly since
// this satellite started. A node registers its key only after that, so it
// never regains write access while it still maps an LV it may not hold.
// A nil Swept counts every space as swept.
type Swept struct {
	mu   sync.Mutex
	done map[string]bool
}

// Mark records a clean sweep of spaceID.
func (s *Swept) Mark(spaceID string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.done == nil {
		s.done = map[string]bool{}
	}

	s.done[spaceID] = true
}

// Done reports whether spaceID was swept cleanly since start.
func (s *Swept) Done(spaceID string) bool {
	if s == nil {
		return true
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	return s.done[spaceID]
}

// register is this node's part of the fence (D44, D51), on every pass of
// the runner. The member entry the controller wrote for this node is its
// only permission: without one, or fenced, nothing is registered. A key
// already registered is checked; one found gone is reported and never
// registered again at the same epoch. A fresh registration on a space
// whose reservation is held first kills every mapping of the space on
// this node, and is taken back if the member moved meanwhile (B4 of
// review r1). The node never unregisters by itself otherwise, not on
// shutdown either.
func (r *Runner) register(ctx context.Context, spaceID string) error {
	if r.Reservations == nil {
		return nil
	}

	space, member, err := r.ownMember(ctx, spaceID)
	if errors.Is(err, errNoEntry) {
		r.reportDevice(ctx, space)

		return err
	}

	if err != nil || member.Fenced {
		return err
	}

	devs, err := r.Devices.Resolve(ctx, space.Status.PVUUIDs)
	if err != nil || len(devs) != 1 {
		return fmt.Errorf("resolve the PV of %s: %w", spaceID, err)
	}

	r.noteDevices(spaceID, devs)

	dev, err := r.Reservations.Open(devs[0])
	if errors.Is(err, reservation.ErrDeviceMapper) {
		return r.writeEntry(ctx, spaceID, member, crdv1alpha1.SharedSpaceNodeUnregistered, reservation.DeviceReason(err))
	}

	if err != nil {
		return fmt.Errorf("open %s: %w", devs[0], err)
	}

	defer func() { _ = dev.Close() }()

	// Reported before any command of the pass: the kind and the map's
	// command bound come from sysfs, so a path whose command does not
	// return cannot delay them, and the coordinator settles a fence of
	// this node for the bound of every path, a stuck one included. A path
	// is added only on a pass after the entry said Multipath with a bound
	// that covers the map (D52), and a fresh entry is reported once
	// written, at the end of the pass.
	pending := r.reportKind(ctx, spaceID, dev)
	if pending != nil {
		ctx = context.WithValue(ctx, reportedThisPass{}, pending)
	}

	defer func() { _ = r.reportKind(ctx, spaceID, dev) }()

	return r.registerAtEpoch(ctx, space, dev, member, devs)
}

// registerAtEpoch checks the key of the member's epoch, or registers it.
// A key lost under the member's epoch waits for the controller's next
// epoch, which it gives at once (D51), and the node registers under it in
// this pass instead of a whole interval later.
func (r *Runner) registerAtEpoch(ctx context.Context, space *crdv1alpha1.SharedSpace, dev reservation.Device,
	member crdv1alpha1.SharedSpaceMember, devs []string,
) error {
	done, err := r.atEpoch(ctx, space, dev, member, devs)

	switch {
	case errors.Is(err, errKeyLost):
		space, member, err = r.nextEpoch(ctx, space.Name, member.KeyEpoch)
		if space == nil || err != nil || member.Fenced {
			return err
		}
	case done || err != nil:
		return err
	}

	rotated, err := r.rotate(ctx, space, dev, member, devs)
	if rotated || err != nil {
		return err
	}

	err = r.admit(ctx, space, dev, member, devs)
	if errors.Is(err, errKeyLost) {
		return nil // the next pass waits for the next epoch
	}

	return err
}

// rotate moves every live path from the key of the previous epoch to the
// member's, after the coordinator asked for the rotation
// (reservation.ReasonKeyRotation): a REGISTER naming the old key as the
// reservation key succeeds only on a nexus registered with it, so the
// path is never without a key and no write of the node is ever refused;
// on the nexus LIO records as the reservation's holder the reservation is
// kept (SPC-4, the REGISTER of a registered I_T nexus whose reservation
// key matches: the key changes, the persistent reservation is retained).
// No mapping is killed. Done false is any other epoch change, and a path
// that refuses: the fresh registration with its kill.
func (r *Runner) rotate(ctx context.Context, space *crdv1alpha1.SharedSpace, dev reservation.Device,
	member crdv1alpha1.SharedSpaceMember, devs []string,
) (bool, error) {
	seen, _ := attach.Observed(space, r.Node)
	if member.Fenced || seen.State != crdv1alpha1.SharedSpaceNodeRegistered ||
		seen.Reason != reservation.ReasonKeyRotation || seen.KeyEpoch != member.KeyEpoch-1 {
		return false, nil
	}

	old, key := reservation.Key(r.Node, seen.KeyEpoch), reservation.Key(r.Node, member.KeyEpoch)

	// A path moved by an earlier pass answers a conflict here and holds
	// the new key; what counts is that every live path holds it after.
	_ = dev.Register(old, key)

	err := reservation.HeldOnEveryPath(dev, key)
	if errors.Is(err, reservation.ErrPathStuck) {
		return true, fmt.Errorf("rotate the key to %s: %w", reservation.FormatKey(key), err)
	}

	if err != nil {
		r.Log.Info("a path refused the move to the next key; registering it the normal way", "space", space.Name,
			"key", reservation.FormatKey(key), "err", err)

		return false, nil
	}

	// A fence or a new epoch decided while the key moved takes it back.
	fresh, again, err := r.ownMember(ctx, space.Name)
	if err != nil || again.Fenced || again.KeyEpoch != member.KeyEpoch {
		undo := dev.Register(key, 0)
		kill := r.killMappings(ctx, fresh, devs)

		return true, errors.Join(fmt.Errorf("%w: %s unregistered", errEpochMoved, reservation.FormatKey(key)), err, undo, kill)
	}

	r.Log.Info("moved the reservation key of every live path to the next epoch", "space", space.Name,
		"from", reservation.FormatKey(old), "key", reservation.FormatKey(key))

	return true, r.writeEntry(ctx, space.Name, member, crdv1alpha1.SharedSpaceNodeRegistered, "")
}

// admit registers the key of the member's epoch afresh, unless the key
// collides with another node's, the sweep has not run, or a failed
// register is waiting out its backoff.
func (r *Runner) admit(ctx context.Context, space *crdv1alpha1.SharedSpace, dev reservation.Device,
	member crdv1alpha1.SharedSpaceMember, devs []string,
) error {
	if other := collision(space, r.Node, r.hash()); other != "" {
		return r.writeEntry(ctx, space.Name, member, crdv1alpha1.SharedSpaceNodeUnregistered, ReasonKeyCollision+other)
	}

	if !r.mayRegister(space, member) {
		return nil
	}

	return r.registerFresh(ctx, space, dev, member, devs)
}

// mayRegister: the node's sweep of the space ran, the keys the LU carried
// before the space are recorded below the member's epoch, and no wait
// after a failed register is pending.
func (r *Runner) mayRegister(space *crdv1alpha1.SharedSpace, member crdv1alpha1.SharedSpaceMember) bool {
	return r.Swept.Done(space.Name) && keyScanned(space, r.Node, member.KeyEpoch) && !r.backingOff(space.Name)
}

// keyScanned: the coordinator recorded the keys the LU carried before the
// space registered any, and the member's epoch is above the node's found
// there, so the key registered is none of a lost space's
// (docs/storage-pool-lost.md 4.2).
func keyScanned(space *crdv1alpha1.SharedSpace, node string, epoch int64) bool {
	floor, found := reservation.EpochFloor(space.Status.Reservations.KeyScan.MaxEpochByPrefix, node)

	return space.Status.Reservations.KeyScan.Done && (!found || epoch > floor) &&
		len(reservation.EpochsExhausted(space.Status.Reservations.KeyScan.MaxEpochByPrefix)) == 0
}

// NextEpochWait bounds how long a pass that found its key lost waits for
// the controller's next epoch before it leaves the registration to the
// next pass.
const NextEpochWait = 5 * time.Second

// nextEpochPoll is how often that wait reads the member again.
//
//nolint:gochecknoglobals // tunable; tests shorten it
var nextEpochPoll = 100 * time.Millisecond

// nextEpoch waits, up to NextEpochWait, for this node's member to leave
// epoch lost: a new epoch or a fence. It answers the space and the member
// read then, or a nil space when the member did not move in time or is
// gone.
func (r *Runner) nextEpoch(ctx context.Context, spaceID string, lost int64) (*crdv1alpha1.SharedSpace,
	crdv1alpha1.SharedSpaceMember, error,
) {
	wait := r.NextEpochWait
	if wait <= 0 {
		wait = NextEpochWait
	}

	deadline := time.Now().Add(wait)

	for {
		space, member, err := r.ownMember(ctx, spaceID)
		if errors.Is(err, errNoEntry) {
			return nil, member, nil
		}

		if err != nil {
			return nil, member, err
		}

		if member.Fenced || member.KeyEpoch != lost {
			return space, member, nil
		}

		if !time.Now().Add(nextEpochPoll).Before(deadline) {
			return nil, member, nil
		}

		select {
		case <-ctx.Done():
			return nil, member, fmt.Errorf("wait for the next epoch of %s: %w", spaceID, ctx.Err())
		case <-time.After(nextEpochPoll):
		}
	}
}

// RegisterBackoffMax caps the wait between a node's attempts to register
// its key after one failed.
const RegisterBackoffMax = 5 * time.Minute

// ReasonRegisterFailing is the prefix of the reason a node's Unregistered
// entry carries while its register fails; the register is tried again
// after a wait that doubles with every failure.
const ReasonRegisterFailing = "RegisterFailing: "

// registerFailed waits before the next register: from the interval,
// doubling with each failure in a row up to RegisterBackoffMax. A
// register that fails is never repeated at once, also not on a wake from
// the conflict it logged itself. The entry says why.
func (r *Runner) registerFailed(ctx context.Context, spaceID string, member crdv1alpha1.SharedSpaceMember,
	cause error,
) error {
	wait := r.backoff(spaceID, true)

	r.Log.Info("the reservation key could not be registered; trying again later", "space", spaceID,
		"retryIn", wait, "err", cause)

	return errors.Join(cause, r.writeEntry(ctx, spaceID, member, crdv1alpha1.SharedSpaceNodeUnregistered,
		ReasonRegisterFailing+cause.Error()+"; trying again in "+wait.String()))
}

// backoff counts a failed register of space and answers the wait until
// the next, or ends the count after a register that succeeded.
func (r *Runner) backoff(spaceID string, failed bool) time.Duration {
	r.checkMu.Lock()
	defer r.checkMu.Unlock()

	if !failed {
		delete(r.registerWait, spaceID)

		return 0
	}

	if r.registerWait == nil {
		r.registerWait = map[string]registerRetry{}
	}

	retry := r.registerWait[spaceID]

	wait := r.Interval
	if wait <= 0 {
		wait = time.Second
	}

	for range retry.failures {
		wait = min(2*wait, RegisterBackoffMax)
	}

	retry.failures++
	retry.next = r.clock().Add(wait)
	r.registerWait[spaceID] = retry

	return wait
}

// backingOff: a register of space failed and its wait has not passed.
func (r *Runner) backingOff(spaceID string) bool {
	r.checkMu.Lock()
	defer r.checkMu.Unlock()

	retry, ok := r.registerWait[spaceID]

	return ok && r.clock().Before(retry.next)
}

// registerRetry is when a node registers again after failures in a row.
type registerRetry struct {
	failures int
	next     time.Time
}

// atEpoch acts on what the node's entry says at its member's epoch:
// registered is checked, a lost key waits for the next epoch, a refusal
// that passed is reported again. done false goes on to a fresh
// registration.
func (r *Runner) atEpoch(ctx context.Context, space *crdv1alpha1.SharedSpace, dev reservation.Device,
	member crdv1alpha1.SharedSpaceMember, devs []string,
) (bool, error) {
	key := reservation.Key(r.Node, member.KeyEpoch)

	seen, _ := attach.Observed(space, r.Node)
	if seen.KeyEpoch != member.KeyEpoch {
		return false, nil
	}

	switch {
	case seen.State == crdv1alpha1.SharedSpaceNodeRegistered:
		return true, r.check(ctx, space.Name, dev, member, key, devs, nil)
	case seen.Reason == reservation.ReasonRegistrationLost:
		return true, errKeyLost // the controller gives the next epoch (D44)
	case seen.State == crdv1alpha1.SharedSpaceNodeUnregistered && reservation.DeviceUnsupported(seen.Reason):
		return r.backFromRefusal(ctx, space.Name, dev, member, key)
	}

	return false, nil
}

// backFromRefusal handles a node that was left out for its device or its
// multipath configuration, not for a lost key (m3 of review r6): a key
// still held on every live path, or on some of them (a path that came
// back while the node was left out, m2 of review r7), is reported
// registered again without a kill (done true), and the next pass adds
// the key to the other paths under D52's guards. A key held nowhere
// registers afresh.
func (r *Runner) backFromRefusal(ctx context.Context, spaceID string, dev reservation.Device,
	member crdv1alpha1.SharedSpaceMember, key uint64,
) (bool, error) {
	ok, err := held(dev, key)

	switch {
	case errors.Is(err, reservation.ErrPartial):
	case err != nil:
		return false, err
	case !ok:
		return false, nil
	}

	r.Log.Info("the device takes reservation commands again and the key is held", "space", spaceID)

	return true, r.writeEntry(ctx, spaceID, member, crdv1alpha1.SharedSpaceNodeRegistered, "")
}

// registerFresh registers the key of the member's epoch on the device.
func (r *Runner) registerFresh(ctx context.Context, space *crdv1alpha1.SharedSpace, dev reservation.Device,
	member crdv1alpha1.SharedSpaceMember, devs []string,
) error {
	key := reservation.Key(r.Node, member.KeyEpoch)

	// After the target lost its state, the coordinator's node registers
	// first, so the reservation is held again before the others' keys
	// let them write (M1 of review r2).
	wait, err := r.waitForCoordinator(ctx, space)
	if err != nil {
		return err
	}

	if wait {
		r.Log.Info("waiting for the coordinator's node to register again first", "space", space.Name,
			"coordinator", space.Status.Coordinator.Node)

		return nil
	}

	// A node without its key could not write while the reservation is
	// held; whatever it still maps was cut off and is killed before it
	// can write again.
	if space.Status.Reservations.State == crdv1alpha1.SharedSpaceReservationsEnabled {
		err := r.killMappings(ctx, space, devs)
		if errors.Is(err, errKillPending) {
			return errors.Join(err, r.writeEntry(ctx, space.Name, member, crdv1alpha1.SharedSpaceNodeUnregistered,
				ReasonKillPending+err.Error()))
		}

		if err != nil {
			return err
		}
	}

	err = registerKey(dev, r.Node, member.KeyEpoch)
	if errors.Is(err, reservation.ErrRefused) {
		return r.writeEntry(ctx, space.Name, member, crdv1alpha1.SharedSpaceNodeUnregistered,
			coordinator.ReasonNoPersistence+"the register (with APTPL set) was refused: "+err.Error())
	}

	if errors.Is(err, reservation.ErrNotSupported) {
		return r.writeEntry(ctx, space.Name, member, crdv1alpha1.SharedSpaceNodeUnregistered,
			ReasonNotSupported+err.Error())
	}

	if err != nil {
		return r.registerFailed(ctx, space.Name, member, fmt.Errorf("register %s: %w", reservation.FormatKey(key), err))
	}

	// Read the member again: a fence or a new epoch decided while the
	// key was registered takes it back.
	fresh, again, err := r.ownMember(ctx, space.Name)
	if err != nil || again.Fenced || again.KeyEpoch != member.KeyEpoch {
		undo := dev.Register(key, 0)
		kill := r.killMappings(ctx, fresh, devs)

		return errors.Join(fmt.Errorf("%w: %s unregistered", errEpochMoved, reservation.FormatKey(key)), err, undo, kill)
	}

	// The key is checked as every pass checks it before Registered is
	// written: a key the device listed already may be another nexus's
	// (m5 of review r3).
	return r.check(ctx, space.Name, dev, member, key, devs, func() error {
		r.Log.Info("registered the reservation key", "space", space.Name, "key", reservation.FormatKey(key))
		r.backoff(space.Name, false)

		return r.writeEntry(ctx, space.Name, member, crdv1alpha1.SharedSpaceNodeRegistered, "")
	})
}

// waitForCoordinator: on a space whose reservation is held, another
// node coordinates and has reported its own key lost, and has not
// registered again yet. A coordinator that is gone holds nobody back (M1
// of review r3): its member is fenced, there is evidence against it, its
// blockstor Node is not ONLINE, or its Lease expired. The node then
// registers, and the next registered node stands for the Lease.
func (r *Runner) waitForCoordinator(ctx context.Context, space *crdv1alpha1.SharedSpace) (bool, error) {
	coord := space.Status.Coordinator.Node
	if coord == "" || naming.Same(coord, r.Node) ||
		space.Status.Reservations.State != crdv1alpha1.SharedSpaceReservationsEnabled {
		return false, nil
	}

	seen, ok := attach.Observed(space, coord)
	if !ok || seen.State != crdv1alpha1.SharedSpaceNodeUnregistered || seen.Reason != reservation.ReasonRegistrationLost {
		return false, nil
	}

	if m, ok := attach.Member(space, coord); ok && m.Fenced {
		return false, nil
	}

	evidence, err := coordinator.Evidence(ctx, r.reader(), coord)
	if err != nil {
		return true, err //nolint:wrapcheck // wrapped where it was read
	}

	if evidence != "" {
		return false, nil
	}

	var coordNode crdv1alpha1.Node

	err = r.reader().Get(ctx, client.ObjectKey{Name: naming.Key(coord)}, &coordNode)
	if err != nil {
		return true, fmt.Errorf("read the Node %s: %w", coord, err)
	}

	if coordNode.Status.ConnectionStatus != crdv1alpha1.NodeConnectionStatusOnline {
		return false, nil
	}

	return r.leaseHeld(ctx, space.Name, coord)
}

// leaseHeld reports whether coord holds the space's coordinator Lease
// and has renewed it within its duration. Without a Lease client it
// answers true.
func (r *Runner) leaseHeld(ctx context.Context, spaceID, coord string) (bool, error) {
	if r.Leases == nil {
		return true, nil
	}

	lease, err := r.Leases.Leases(r.Namespace).Get(ctx, coordinator.LeaseName(spaceID), metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return false, nil
	}

	if err != nil {
		return true, fmt.Errorf("read the Lease of %s: %w", spaceID, err)
	}

	spec := lease.Spec
	if spec.HolderIdentity == nil || !naming.Same(*spec.HolderIdentity, coord) || spec.RenewTime == nil ||
		spec.LeaseDurationSeconds == nil {
		return false, nil
	}

	// The holder's renewTime is its clock, not this node's: as client-go
	// does, the Lease counts as renewed when its record changed, and as
	// expired once it has not changed for its duration on this node's
	// clock (m5 of review r4).
	duration := time.Duration(*spec.LeaseDurationSeconds) * time.Second
	record := fmt.Sprintf("%s %s %d", *spec.HolderIdentity, spec.RenewTime.UTC().Format(time.RFC3339Nano), *spec.LeaseDurationSeconds)

	return r.clock().Sub(r.observeLease(spaceID, record)) < duration, nil
}

// observeLease returns when this node first saw the Lease of spaceID with
// record, by its own clock.
func (r *Runner) observeLease(spaceID, record string) time.Time {
	r.leaseMu.Lock()
	defer r.leaseMu.Unlock()

	if r.leaseSeen == nil {
		r.leaseSeen = map[string]leaseObservation{}
	}

	seen, ok := r.leaseSeen[spaceID]
	if !ok || seen.record != record {
		seen = leaseObservation{record: record, at: r.clock()}
		r.leaseSeen[spaceID] = seen
	}

	return seen.at
}

func (r *Runner) clock() time.Time {
	if r.now != nil {
		return r.now()
	}

	return time.Now()
}

// ThinKiller kills the qcow2 data path of one volume: it revokes the
// permit and kills the daemon, which leaves a drain daemon behind the
// consumer's device. It reports whether that device is still open.
type ThinKiller interface {
	Kill(ctx context.Context, rdName string, vn int32) (bool, error)
}

// killMappings kills every active LV of the space on this node (D23's
// kill, for all of them). space nil kills nothing. A qcow2 LV loses its
// daemon first, as the attacher's kill does: wiping its table under a
// running daemon would leave the image open on an error target.
func (r *Runner) killMappings(ctx context.Context, space *crdv1alpha1.SharedSpace, devs []string) error {
	if space == nil {
		return nil
	}

	wait := r.KillWait
	if wait <= 0 {
		wait = KillMappingsWait
	}

	err, ok := r.kills.run(ctx, space.Name, wait, func(ctx context.Context) error {
		return r.killMappingsNow(ctx, space, devs)
	})
	if !ok {
		return fmt.Errorf("%w: not done within %v (an LVM command of the space hangs)", errKillPending, wait)
	}

	return err
}

// KillMappingsWait bounds how long a pass waits for the kill of this
// node's mappings of a space before it registers: the LVM commands read
// the LUN and can hang with it. The kill goes on alone, and the space
// gets no second one until it returned.
const KillMappingsWait = 10 * time.Second

// ReasonKillPending is the prefix of the reason of an Unregistered entry
// whose register waits for the kill of the node's mappings.
const ReasonKillPending = "KillPending: "

// errKillPending: the kill of the node's mappings has not returned within
// its wait.
var errKillPending = errors.New("the kill of this node's mappings of the space has not returned")

// killMappingsNow kills this node's active mappings of the space.
func (r *Runner) killMappingsNow(ctx context.Context, space *crdv1alpha1.SharedSpace, devs []string) error {
	lvs, err := r.LVM.LVs(ctx, space.Spec.VGName, devs)
	if err != nil {
		return fmt.Errorf("list the LVs of %s: %w", space.Spec.VGName, err)
	}

	var errs []error

	coordinating := naming.Same(space.Status.Coordinator.Node, r.Node)

	for i := range lvs {
		// An LV the coordinator on this node is creating has no consumer;
		// its activation belongs to the create, which a kill would break
		// (m3 of review r3).
		if !lvs[i].Active || coordinating && lvs[i].HasTag(vg.TagCreating) {
			continue
		}

		r.Log.Info("killing a mapping before this node registers its key", "space", space.Name, "lv", lvs[i].Name)

		err = r.killThin(ctx, &lvs[i])
		if err != nil {
			errs = append(errs, err)

			continue
		}

		// An open LV (a VM paused on its I/O errors keeps it open)
		// cannot be deactivated, but its mapping is the error target
		// once the kill got that far, which is all the registration
		// needs (M1 of review r2); D23 retries the deactivation.
		err = r.LVM.LVKill(ctx, space.Spec.VGName, devs, lvs[i].Name)
		if errors.Is(err, vg.ErrKilledButActive) {
			r.Log.Info("the mapping is killed but stays active while open", "space", space.Name, "lv", lvs[i].Name)

			continue
		}

		if err != nil {
			errs = append(errs, fmt.Errorf("kill %s/%s: %w", space.Spec.VGName, lvs[i].Name, err))
		}
	}

	return errors.Join(errs...)
}

// killThin kills the qcow2 data path of a qcow2 LV, if this node has one.
func (r *Runner) killThin(ctx context.Context, logical *vg.LVInfo) error {
	rdName, vn, ok := logical.Owner()
	if r.Thin == nil || !ok || !logical.HasTag(vg.TagQcow2) {
		return nil
	}

	_, err := r.Thin.Kill(ctx, rdName, vn)
	if err != nil {
		return fmt.Errorf("kill the thin export of %s: %w", logical.Name, err)
	}

	return nil
}

// ownMember reads the space directly and this node's member, when the
// space has reservations enabled or being enabled; otherwise, or without
// a member, it answers errNoEntry.
func (r *Runner) ownMember(ctx context.Context, spaceID string) (*crdv1alpha1.SharedSpace,
	crdv1alpha1.SharedSpaceMember, error,
) {
	var space crdv1alpha1.SharedSpace

	err := r.reader().Get(ctx, client.ObjectKey{Name: spaceID}, &space)
	if err != nil {
		return nil, crdv1alpha1.SharedSpaceMember{}, fmt.Errorf("get shared space %s: %w", spaceID, err)
	}

	// docs/storage-pool-lost.md 4.2: no command goes to a lost space's
	// LUN, a reservation command included.
	state := space.Status.Reservations.State
	if !takesReservations(&space) ||
		(state != crdv1alpha1.SharedSpaceReservationsEnabled && state != crdv1alpha1.SharedSpaceReservationsEnabling) {
		return &space, crdv1alpha1.SharedSpaceMember{}, errNoEntry
	}

	member, ok := attach.Member(&space, r.Node)
	if !ok {
		return &space, crdv1alpha1.SharedSpaceMember{}, errNoEntry
	}

	return &space, member, nil
}

// check is the registration check (D44): the key must be listed on the
// device, and a register of the key over itself, which the target
// refuses unless the initiator sending it is registered with that key,
// must succeed. The register cannot create a registration: from an
// unregistered nexus a nonzero old key is a reservation conflict, so a
// check delayed past a fence only fails. A device-mapper device never gets
// here (Route). Only a conflict or a list without the key is
// RegistrationLost (held): the key is never replaced here, the controller
// gives a new epoch, and the node is admitted again by the ordinary path
// (kill, fresh registration). Any other failure is retried.
func (r *Runner) check(ctx context.Context, spaceID string, dev reservation.Device,
	member crdv1alpha1.SharedSpaceMember, key uint64, devs []string, onHeld func() error,
) error {
	ok, err := held(dev, key)

	// A multipath map with the key on some paths: a path came back or is
	// new, and gets the key under the guards of D52.
	if mp, isMP := dev.(reservation.Multipath); isMP && errors.Is(err, reservation.ErrPartial) {
		var lost bool

		lost, err = false, reportedNow(ctx)
		if err == nil {
			lost, err = r.addPaths(ctx, spaceID, mp, member, key, devs)
		}

		ok = !lost && err == nil

		if lost {
			err = nil
		}
	}

	if err != nil {
		if onHeld == nil {
			r.noteCheck(ctx, spaceID, member, err.Error())
		}

		return err
	}

	if ok {
		if onHeld == nil {
			r.noteCheck(ctx, spaceID, member, "")

			return nil
		}

		return onHeld()
	}

	r.Log.Info("the reservation key is not registered through this node's device", "space", spaceID,
		"key", reservation.FormatKey(key))

	err = r.writeEntry(ctx, spaceID, member, crdv1alpha1.SharedSpaceNodeUnregistered, reservation.ReasonRegistrationLost)
	if err != nil {
		return err
	}

	return errKeyLost
}

// takesReservations says whether reservation commands may go to the
// space's LUN at all: reservations are not disabled, the space has one
// PV, and it was not declared lost (docs/storage-pool-lost.md 4.2).
func takesReservations(space *crdv1alpha1.SharedSpace) bool {
	return space != nil && space.Spec.Lost == nil &&
		space.Spec.Reservations != crdv1alpha1.SharedSpaceReservationsDisabled && len(space.Status.PVUUIDs) == 1
}

// reportDevice tells, on a space that registers no keys now (not probed
// yet, Unsupported), whether this node's device is one reservation
// commands are not sent through, so the coordinator can tell its own
// device from everyone's (M2 of review r4). A report that no longer holds
// is removed.
func (r *Runner) reportDevice(ctx context.Context, space *crdv1alpha1.SharedSpace) {
	if !takesReservations(space) {
		return
	}

	member, ok := attach.Member(space, r.Node)
	if !ok || member.Fenced {
		return
	}

	devs, err := r.Devices.Resolve(ctx, space.Status.PVUUIDs)
	if err != nil || len(devs) != 1 {
		return
	}

	dev, err := r.Reservations.Open(devs[0])
	if errors.Is(err, reservation.ErrDeviceMapper) {
		err = r.writeEntry(ctx, space.Name, member, crdv1alpha1.SharedSpaceNodeUnregistered, reservation.DeviceReason(err))
		if err != nil {
			r.Log.Info("report the device kind", "space", space.Name, "err", err)
		}

		return
	}

	if err != nil {
		return
	}

	_ = dev.Close()

	if seen, ok := attach.Observed(space, r.Node); ok && reservation.DeviceUnsupported(seen.Reason) {
		err = r.updateSpace(ctx, space.Name, func(s *crdv1alpha1.SharedSpaceStatus) {
			s.Reservations.Nodes = slices.DeleteFunc(s.Reservations.Nodes, func(e crdv1alpha1.SharedSpaceNodeReservation) bool {
				return naming.Same(e.Node, r.Node) && reservation.DeviceUnsupported(e.Reason)
			})
		})
		if err != nil {
			r.Log.Info("withdraw the device report", "space", space.Name, "err", err)
		}
	}
}

// CheckFailingAfter is how many checks in a row must reach no decision
// before the entry says so (m2 of review r5): one path blip is not news.
const CheckFailingAfter = 3

// CheckStuckAfter is how many such checks in a row make the entry
// checkStuck: the registration is still kept, but no new volume of the
// space is placed on the node.
const CheckStuckAfter = 30

// streak counts a check of space that failed, or ends the count, and
// answers the count.
func (r *Runner) streak(spaceID string, failed bool) int {
	r.checkMu.Lock()
	defer r.checkMu.Unlock()

	if !failed {
		delete(r.checkStreak, spaceID)

		return 0
	}

	if r.checkStreak == nil {
		r.checkStreak = map[string]int{}
	}

	r.checkStreak[spaceID]++

	return r.checkStreak[spaceID]
}

// noteCheck records in this node's Registered entry why its check reached
// no decision, or clears it.
func (r *Runner) noteCheck(ctx context.Context, spaceID string, member crdv1alpha1.SharedSpaceMember, failing string) {
	const most = 1024
	if len(failing) > most {
		failing = failing[:most]
	}

	n := r.streak(spaceID, failing != "")
	if n > 0 && n < CheckFailingAfter {
		return
	}

	stuck := n >= CheckStuckAfter

	var space crdv1alpha1.SharedSpace

	err := r.Client.Get(ctx, client.ObjectKey{Name: spaceID}, &space)
	if err != nil {
		return
	}

	if cur, ok := attach.Observed(&space, r.Node); !ok || (cur.CheckFailing == failing && cur.CheckStuck == stuck) {
		return
	}

	err = r.updateSpace(ctx, spaceID, func(s *crdv1alpha1.SharedSpaceStatus) {
		for i := range s.Reservations.Nodes {
			e := &s.Reservations.Nodes[i]
			if naming.Same(e.Node, r.Node) && e.State == crdv1alpha1.SharedSpaceNodeRegistered && e.KeyEpoch == member.KeyEpoch {
				e.CheckFailing, e.CheckStuck = failing, stuck
			}
		}
	})
	if err != nil {
		r.Log.Info("record the registration check", "space", spaceID, "err", err)
	}
}

// PathAddDeadline bounds the time from the direct read of the member to
// the register of a path (D52): a node slower than that registers
// nothing and tries on the next pass. The coordinator's settle interval
// (coordinator.Timings.SettleAfter) is longer than this plus a command's
// timeout, so a register that lands after a fence is found before the
// fence is recorded.
const PathAddDeadline = 5 * time.Second

// errPathAddLate: the deadline passed before a path was registered.
var errPathAddLate = errors.New("the member was read too long ago to register a path")

// maxReportedBound caps the reported command bound at the API field's
// maximum.
const maxReportedBound = 24 * time.Hour

// errNotReportedMultipath: the node's entry does not say Multipath yet,
// so the coordinator would not settle a fence of it; the path is added
// once the report is in, a pass later.
var errNotReportedMultipath = errors.New("the entry does not report a multipath device yet; the path is added on a later pass")

// errBoundNotReported: the bound in the node's entry does not cover the
// map as it is now (a new path with a longer recovery joined it), so the
// coordinator would settle a fence of it for too short a time; the path
// is added once the report is in, a pass later (m1 of review r7).
var errBoundNotReported = errors.New("the entry does not report the command bound of the map yet; the path is added on a later pass")

// reportedBound is the command bound of the map as the entry carries it:
// whole seconds, rounded up, capped at a day; 0 when it is unknown.
func reportedBound(mpath reservation.Multipath) int32 {
	bound := min(mpath.CommandBound(), maxReportedBound)

	return int32((bound + time.Second - 1) / time.Second) //nolint:gosec // capped at a day
}

// boundCovers says whether the bound in the entry covers the map's: a
// known bound at least as long, or both unknown, which the coordinator
// settles for SettleUnknown.
func boundCovers(reported, current int32) bool {
	if current == 0 {
		return reported == 0
	}

	return reported >= current
}

// addPaths registers key on the live paths of a multipath map that do
// not hold it, while another live path does (D52). The guards against a
// fence that lands meanwhile:
//   - before: the member is read directly from the API server and must be
//     neither fenced nor at another epoch, the node's entry must already
//     report its device Multipath (so a fence of it settles), and another
//     path must hold the key right now;
//   - after: the path that held the key is checked again; a conflict
//     there means the key was preempted around the register, which is
//     then taken back, and the node reports its key lost (lost true) and
//     kills its mappings of the space.
//
// The coordinator settles before it records a fence and reads the keys
// again, for a register that lands after its preempt.
func (r *Runner) addPaths(ctx context.Context, spaceID string, mpath reservation.Multipath,
	member crdv1alpha1.SharedSpaceMember, key uint64, devs []string,
) (bool, error) {
	deadline := r.clock().Add(PathAddDeadline)

	space, again, err := r.ownMember(ctx, spaceID)
	if err != nil {
		return false, err
	}

	if again.Fenced || again.KeyEpoch != member.KeyEpoch {
		return false, fmt.Errorf("%w: no path is registered", errEpochMoved)
	}

	seen, _ := attach.Observed(space, r.Node)
	if seen.Device != crdv1alpha1.SharedSpaceNodeMultipath {
		return false, errNotReportedMultipath
	}

	if !boundCovers(seen.PathCommandBoundSeconds, reportedBound(mpath)) {
		return false, errBoundNotReported
	}

	var holder *reservation.Path

	var missing []reservation.Path

	for _, path := range mpath.Paths() {
		err := path.Register(key, key)

		switch {
		case err == nil && holder == nil:
			holder = &path
		case errors.Is(err, reservation.ErrConflict):
			missing = append(missing, path)
		}
	}

	if holder == nil {
		return len(missing) > 0, nil // held on no live path: lost, unless no path answered
	}

	for _, path := range missing {
		if r.clock().After(deadline) {
			return false, errPathAddLate
		}

		lost, err := r.addPath(ctx, space, path, *holder, key, devs)
		if lost || err != nil {
			return lost, err
		}
	}

	return false, nil
}

// addPath registers key on path and checks holder again (D52). A register
// that failed other than with a conflict may still have run on the
// target (its answer lost on the transport), so it is checked and taken
// back like one that succeeded (m1 of review r8).
func (r *Runner) addPath(ctx context.Context, space *crdv1alpha1.SharedSpace, path, holder reservation.Path,
	key uint64, devs []string,
) (bool, error) {
	// Once, without the midlayer's retries, so the register lives no
	// longer than the bound the coordinator settles for (M1 of review r7);
	// ignoring the key the path's nexus may still hold, as registerKey.
	err := path.ReplaceNoRetry(key)
	if err != nil {
		err = fmt.Errorf("register %s on path %s: %w", reservation.FormatKey(key), path.Name, err)

		if errors.Is(err, reservation.ErrConflict) {
			return false, err // refused; nothing was registered
		}
	}

	post := holder.Register(key, key)
	if post == nil && err == nil {
		r.Log.Info("registered the reservation key on a path that came back", "space", space.Name,
			"path", path.Name, "key", reservation.FormatKey(key))

		return false, nil
	}

	undo := path.Register(key, 0)
	if err != nil && errors.Is(undo, reservation.ErrConflict) {
		undo = nil // the failed register did not run
	}

	if errors.Is(post, reservation.ErrConflict) {
		r.Log.Info("the reservation key was preempted while a path was registered; taken back", "space", space.Name,
			"path", path.Name, "key", reservation.FormatKey(key))

		return true, errors.Join(undo, r.killMappings(ctx, space, devs))
	}

	if post != nil {
		post = fmt.Errorf("check path %s again after a path was registered: %w", holder.Name, post)
	}

	return false, errors.Join(err, post, undo)
}

// held reports whether this node's device holds key: the device lists it,
// and REGISTER with key as both the old and the new key succeeds through
// it, which it cannot when the key belongs to another nexus. Only a list
// read without the key and RESERVATION CONFLICT answer false; any other
// failure, a path failure above all, is an error and the check is
// repeated (M3 of review r4): a lost registration kills every mapping of
// the node.
func held(dev reservation.Device, key uint64) (bool, error) {
	listed, err := reservation.Listed(dev, key)
	if err != nil {
		return false, fmt.Errorf("check the registration of %s: %w", reservation.FormatKey(key), err)
	}

	if !listed {
		return false, nil
	}

	err = dev.Register(key, key)
	if errors.Is(err, reservation.ErrConflict) {
		return false, nil
	}

	if err != nil {
		return false, fmt.Errorf("check the registration of %s: %w", reservation.FormatKey(key), err)
	}

	return true, nil
}

// registerKey registers the key of epoch on the device. A key already
// listed is accepted without a command. Otherwise the key is registered
// with REGISTER AND IGNORE EXISTING KEY: the nexus is this node's own and
// may still hold a key the target kept, of an earlier epoch or of an
// earlier space on the same LUN (a space whose storage was declared lost
// and adopted again), and a plain REGISTER from zero is refused with
// RESERVATION CONFLICT for as long as it does. Only a member with
// permission that is not fenced gets here (register), so a preempted key
// is never put back by it.
func registerKey(dev reservation.Device, node string, epoch int64) error {
	key := reservation.Key(node, epoch)

	keys, err := dev.ReadKeys()
	if err != nil {
		return err //nolint:wrapcheck // wrapped by the caller
	}

	if slices.Contains(keys, key) {
		return nil
	}

	return dev.Replace(key) //nolint:wrapcheck // wrapped by the caller
}

func (r *Runner) hash() func(string) uint32 {
	if r.keyHash != nil {
		return r.keyHash
	}

	return reservation.NodeHash
}

// collision names another member whose name hashes like node's.
func collision(space *crdv1alpha1.SharedSpace, node string, hash func(string) uint32) string {
	for _, m := range space.Spec.Members {
		if !naming.Same(m.Node, node) && hash(m.Node) == hash(node) {
			return m.Node
		}
	}

	return ""
}

// writeEntry upserts this node's entry at the member's epoch. An entry
// the coordinator wrote Fenced at that epoch is left alone.
func (r *Runner) writeEntry(ctx context.Context, spaceID string, member crdv1alpha1.SharedSpaceMember,
	state crdv1alpha1.SharedSpaceNodeReservationState, reason string,
) error {
	next := crdv1alpha1.SharedSpaceNodeReservation{
		Node: r.Node, State: state, KeyEpoch: member.KeyEpoch, Reason: reason, ConflictsUnwatched: r.conflictsUnwatched(),
	}

	var space crdv1alpha1.SharedSpace

	err := r.Client.Get(ctx, client.ObjectKey{Name: spaceID}, &space)
	if err != nil {
		return fmt.Errorf("get shared space %s: %w", spaceID, err)
	}

	cur, ok := attach.Observed(&space, r.Node)
	next.Device, next.PathCommandBoundSeconds = cur.Device, cur.PathCommandBoundSeconds

	if ok && cur == next {
		return nil
	}

	return r.updateSpace(ctx, spaceID, func(s *crdv1alpha1.SharedSpaceStatus) {
		nodes := s.Reservations.Nodes

		i := slices.IndexFunc(nodes, func(e crdv1alpha1.SharedSpaceNodeReservation) bool { return naming.Same(e.Node, r.Node) })
		if i < 0 {
			nodes = append(nodes, next)
			sort.Slice(nodes, func(a, b int) bool { return nodes[a].Node < nodes[b].Node })
			s.Reservations.Nodes = nodes

			return
		}

		if nodes[i].State == crdv1alpha1.SharedSpaceNodeFenced && nodes[i].KeyEpoch >= member.KeyEpoch {
			return
		}

		// The device report as stored, not as cached (m1 of review r6).
		next.Device, next.PathCommandBoundSeconds = nodes[i].Device, nodes[i].PathCommandBoundSeconds

		next.Node = nodes[i].Node
		nodes[i] = next
	})
}

// reportedThisPass carries, in a pass's context, why no path may be added
// in it: the pass changed the device kind or the bound in the entry.
type reportedThisPass struct{}

// reportedNow is why no path may be added in the pass of ctx, nil when
// one may.
func reportedNow(ctx context.Context) error {
	pending, _ := ctx.Value(reportedThisPass{}).(error)

	return pending
}

// reportKind writes in the node's entry, when there is one, how the node
// reaches the LUN (D52) and, on a multipath map, how long a command to
// one of its paths can still reach the target (M1 of review r6). It
// compares against a direct read and writes only those fields, so a
// stale cache neither skips nor undoes the report (m1 of review r6). It
// answers, after a write, why no path may be added in this pass:
// errNotReportedMultipath when the kind changed, errBoundNotReported when
// only the bound did; nil when nothing was written.
func (r *Runner) reportKind(ctx context.Context, spaceID string, dev reservation.Device) error {
	kind := crdv1alpha1.SharedSpaceNodeSinglePath

	var bound int32

	if mpath, isMP := dev.(reservation.Multipath); isMP {
		kind = crdv1alpha1.SharedSpaceNodeMultipath
		bound = reportedBound(mpath)
	}

	var space crdv1alpha1.SharedSpace

	err := r.reader().Get(ctx, client.ObjectKey{Name: spaceID}, &space)
	if err != nil {
		r.Log.Info("read the shared space to report the device kind", "space", spaceID, "err", err)

		return nil
	}

	seen, ok := attach.Observed(&space, r.Node)
	if !ok || (seen.Device == kind && seen.PathCommandBoundSeconds == bound) {
		return nil
	}

	err = r.updateSpace(ctx, spaceID, func(s *crdv1alpha1.SharedSpaceStatus) {
		for i := range s.Reservations.Nodes {
			if naming.Same(s.Reservations.Nodes[i].Node, r.Node) {
				s.Reservations.Nodes[i].Device = kind
				s.Reservations.Nodes[i].PathCommandBoundSeconds = bound
			}
		}
	})
	if err != nil {
		r.Log.Info("report the device kind", "space", spaceID, "err", err)

		return nil
	}

	if seen.Device != kind {
		return errNotReportedMultipath
	}

	return errBoundNotReported
}

func (r *Runner) conflictsUnwatched() string {
	if reason := r.unwatched.Load(); reason != nil {
		return *reason
	}

	return ""
}

func (r *Runner) reader() client.Reader {
	if r.Reader != nil {
		return r.Reader
	}

	return r.Client
}
