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
	"errors"
	"fmt"
	"maps"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/naming"
	"github.com/cozystack/blockstor/pkg/sharedlun/attach"
	"github.com/cozystack/blockstor/pkg/sharedlun/reservation"
)

// OutOfServiceTaint is the taint Kubernetes defines as a statement that a
// node is shut down (9.2).
const OutOfServiceTaint = "node.kubernetes.io/out-of-service"

// Reasons of the Events on the SharedSpace.
const (
	// EventNodeFenced: a node's keys were preempted (D45).
	EventNodeFenced = "NodeFenced"
	// EventReservationLost: the reservation was found gone from the LUN
	// and taken again (M4 of review r1).
	EventReservationLost = "ReservationLost"
	// EventExtendFailed, on a SharedVolume: its LV could not be grown
	// (docs/shared-lun-qcow2.md 7.4).
	EventExtendFailed = "ExtendFailed"
	// EventCreateFailed, on a SharedVolume: its LV could not be
	// created; the reason InsufficientSpace names the sizes.
	EventCreateFailed = "CreateFailed"
	// EventSpaceTaken, on a SharedVolume: its LV was created while a
	// writer of the space waits for room to extend (QN5: no space is
	// reserved for writers).
	EventSpaceTaken = "SpaceTakenFromWriters"
)

// ReasonInsufficientSpace: a volume's LV does not fit in the free
// space of its volume group.
const ReasonInsufficientSpace = "InsufficientSpace"

// Reasons of the Reservations condition.
const (
	reasonEnabled  = "Enabled"
	reasonEnabling = "Enabling"
	// ReasonProbeRetrying: the device could not be read now (M4 of
	// review r2); the state stays unset and the probe runs again. The
	// pool Warning of an unprobed space quotes the condition's message.
	ReasonProbeRetrying = crdv1alpha1.SharedSpaceReasonProbeRetrying
	reasonUnsupported   = "Unsupported"
	reasonDisabled      = "Disabled"
	reasonStateLost     = "StateLost"
	// ReasonKeyEpochExhausted: the LU carries a blockstor key at the last
	// epoch, so no key above it can be issued; nothing registers until
	// an operator clears the LU's keys (docs/storage-pool-lost.md 4.2).
	ReasonKeyEpochExhausted = "KeyEpochExhausted"
)

// ReasonNoPersistence starts the reason of a space whose target cannot
// persist reservations through a power loss: the kernel registers every
// key with APTPL set, which such a target refuses (D41).
const ReasonNoPersistence = "NoPersistence: "

// ErrFencedSelf: this node was fenced on the space, or there is evidence
// against it; it cannot coordinate (9.5).
var ErrFencedSelf = errors.New("this node is fenced on the shared space")

// errOwnKey: the coordinator's own key is not registered through its path.
var errOwnKey = errors.New("the coordinator's own key is not registered")

// errPreempt: keys of a fenced node are still on the LUN after a preempt.
var errPreempt = errors.New("the preempt did not take")

// holders are the nodes that may map an LV of the space: in nodes or
// releasing of a volume, or creating one, by naming.Key.
func (c *Coordinator) holders(ctx context.Context) (map[string]string, error) {
	var vols crdv1alpha1.SharedVolumeList

	err := c.cfg.Client.List(ctx, &vols)
	if err != nil {
		return nil, fmt.Errorf("list shared volumes: %w", err)
	}

	out := map[string]string{}

	for i := range vols.Items {
		vol := &vols.Items[i]
		if vol.Spec.SharedSpaceID != c.cfg.SpaceID {
			continue
		}

		for _, n := range attach.Holders(&vol.Spec.Attach) {
			out[naming.Key(n)] = n
		}

		if vol.Status.CreatingNode != "" {
			out[naming.Key(vol.Status.CreatingNode)] = vol.Status.CreatingNode
		}
	}

	return out, nil
}

// reservations keeps the space's persistent reservation in line with the
// API (docs/shared-lun.md 9.4 to 9.7). It runs on every pass, before the
// coordinator writes metadata. A coordinator without an opener (tests of
// other parts) skips it.
func (c *Coordinator) reservations(ctx context.Context, space *crdv1alpha1.SharedSpace, devs []string) error {
	if c.cfg.Reservations == nil {
		return nil
	}

	if space.Spec.Reservations == crdv1alpha1.SharedSpaceReservationsDisabled {
		return c.disableReservations(ctx, space, devs)
	}

	state := space.Status.Reservations.State
	if state == crdv1alpha1.SharedSpaceReservationsUnsupported {
		if !c.reprobe(&space.Status.Reservations) {
			return nil
		}

		state = "" // probed again by another coordinator or after a while (M2 of review r3)
	}

	if len(devs) != 1 {
		if state == "" {
			c.setReservations(ctx, crdv1alpha1.SharedSpaceReservationsUnsupported, false,
				fmt.Sprintf("the volume group is on %d devices; reservations are served on one", len(devs)))
		}

		return nil
	}

	dev, err := c.cfg.Reservations.Open(devs[0])
	if errors.Is(err, reservation.ErrDeviceMapper) {
		return c.onDeviceMapper(ctx, space, state, devs[0], err)
	}

	if err != nil {
		// On an Enabled space this node cannot keep the reservation;
		// its satellite reports the same, and it does not stand for
		// the Lease (9.5).
		return fmt.Errorf("open %s: %w", devs[0], err)
	}

	// The device is one commands are sent through again: a multipath map
	// removed within the term no longer makes this node unfit (m3 of
	// review r5).
	c.unsupportedDevice = false
	c.device = devs[0]

	defer func() { _ = dev.Close() }()

	if c.heldByExhaustedKey(ctx, dev, space) {
		return nil
	}

	switch state {
	case crdv1alpha1.SharedSpaceReservationsEnabled:
		return c.maintainReservations(ctx, dev, space)
	case crdv1alpha1.SharedSpaceReservationsEnabling:
		return c.enableReservations(ctx, dev, space)
	case "", crdv1alpha1.SharedSpaceReservationsStateDisabled:
		c.probe(ctx, dev)

		return nil
	case crdv1alpha1.SharedSpaceReservationsUnsupported:
		return nil
	default:
		return nil
	}
}

// onDeviceMapper handles this node's device being one reservation
// commands are not sent through (M2 of review r4). The space is
// Unsupported only when every member that is not fenced reports such a
// device: the coordinator's own device says nothing about the others'.
// Otherwise this node is unfit and steps down, so a node with a usable
// device probes; on an Enabled space it cannot keep the reservation.
func (c *Coordinator) onDeviceMapper(ctx context.Context, space *crdv1alpha1.SharedSpace,
	state crdv1alpha1.SharedSpaceReservationsState, dev string, err error,
) error {
	if state != crdv1alpha1.SharedSpaceReservationsEnabled && everyMemberUnsupported(space, c.cfg.Node) {
		c.setReservations(ctx, crdv1alpha1.SharedSpaceReservationsUnsupported, false,
			"no member's device takes reservation commands from blockstor; this node's: "+reservation.DeviceReason(err))

		return nil
	}

	c.unsupportedDevice = true

	if state == crdv1alpha1.SharedSpaceReservationsEnabled {
		return fmt.Errorf("open %s: %w", dev, err)
	}

	return nil
}

// everyMemberUnsupported: every member other than self that is not
// fenced reports a device reservation commands are not sent through.
func everyMemberUnsupported(space *crdv1alpha1.SharedSpace, self string) bool {
	for _, m := range space.Spec.Members {
		if naming.Same(m.Node, self) || m.Fenced {
			continue
		}

		seen, ok := attach.Observed(space, m.Node)
		if !ok || !reservation.DeviceUnsupported(seen.Reason) {
			return false
		}
	}

	return true
}

// ReprobeAfter is how long an Unsupported space waits before the same
// coordinator probes it again.
const ReprobeAfter = 10 * time.Minute

// reprobe reports whether an Unsupported state is probed again: it was
// set by another coordinator, or long enough ago.
func (c *Coordinator) reprobe(r *crdv1alpha1.SharedSpaceReservations) bool {
	return !naming.Same(r.ProbedBy, c.cfg.Node) || r.ProbedAt == nil || time.Since(r.ProbedAt.Time) >= ReprobeAfter
}

// SenseProbes is how many probes in a row may meet a CHECK CONDITION a
// retry does not clear (reservation.ErrSense) before the space is
// Unsupported with the sense key as the reason (m4 of review r5); it is
// probed again after ReprobeAfter.
const SenseProbes = 5

// nextSenseProbes counts a probe that answered err.
func nextSenseProbes(n int, err error) int {
	if errors.Is(err, reservation.ErrSense) {
		return n + 1
	}

	return 0
}

// heldByExhaustedKey scans the LU's keys and reports whether a key at
// the last epoch holds the space (docs/storage-pool-lost.md 4.2).
func (c *Coordinator) heldByExhaustedKey(ctx context.Context, dev reservation.Device, space *crdv1alpha1.SharedSpace) bool {
	exhausted := c.scanKeys(ctx, dev, space)
	if len(exhausted) == 0 {
		return false
	}

	c.setCondition(ctx, crdv1alpha1.SharedSpaceConditionReservations, metav1.ConditionFalse, ReasonKeyEpochExhausted,
		fmt.Sprintf("the LU carries a blockstor key at the last epoch (prefix %s); no member registers until "+
			"the LU's blockstor keys are cleared (docs/storage-pool-lost.md 4.2)", strings.Join(exhausted, ", ")))

	return true
}

// scanKeys records, once, the highest epoch of each blockstor-marked key
// the LU carries before any member registered: a re-initialised LU can
// still hold the keys of a lost space (docs/storage-pool-lost.md 4.2). A
// space with a registered member was scanned in effect before the scan
// existed, and is recorded with nothing found. A read that fails is
// tried again on the next pass; the probe reports it. A scan that found
// a key at the last epoch is taken again on every pass, so it clears
// once an operator removed the key; it returns the prefixes of such
// keys.
func (c *Coordinator) scanKeys(ctx context.Context, dev reservation.Device, space *crdv1alpha1.SharedSpace) []string {
	recorded := space.Status.Reservations.KeyScan
	if recorded.Done && len(reservation.EpochsExhausted(recorded.MaxEpochByPrefix)) == 0 {
		return nil
	}

	found := map[string]int64{}

	registered := slices.ContainsFunc(space.Status.Reservations.Nodes, func(e crdv1alpha1.SharedSpaceNodeReservation) bool {
		return e.State == crdv1alpha1.SharedSpaceNodeRegistered
	})
	if !registered {
		keys, err := dev.ReadKeys()
		if err != nil {
			c.cfg.Log.Info("scan the keys of the LU", "space", c.cfg.SpaceID, "err", err)

			return reservation.EpochsExhausted(recorded.MaxEpochByPrefix)
		}

		for _, key := range keys {
			if reservation.Ours(key) {
				prefix := reservation.KeyPrefix(key)
				found[prefix] = max(found[prefix], reservation.KeyEpoch(key))
			}
		}
	}

	err := c.updateSpace(ctx, func(space *crdv1alpha1.SharedSpace) bool {
		scan := &space.Status.Reservations.KeyScan
		if scan.Done && (len(reservation.EpochsExhausted(scan.MaxEpochByPrefix)) == 0 || maps.Equal(scan.MaxEpochByPrefix, found)) {
			return false
		}

		scan.Done, scan.MaxEpochByPrefix = true, found

		return true
	})
	if err != nil {
		c.cfg.Log.Info("write the key scan", "space", c.cfg.SpaceID, "err", err)

		return reservation.EpochsExhausted(recorded.MaxEpochByPrefix)
	}

	space.Status.Reservations.KeyScan = crdv1alpha1.SharedSpaceKeyScan{Done: true, MaxEpochByPrefix: found}

	return reservation.EpochsExhausted(found)
}

// probe is D47, read-only: the keys, the reservation and the target's
// capabilities can be read, and type 7 is offered. Nothing is registered;
// the nodes register their own keys once the space is Enabling.
func (c *Coordinator) probe(ctx context.Context, dev reservation.Device) {
	_, err := dev.ReadKeys()
	if err == nil {
		_, err = dev.ReadReservation()
	}

	c.senseProbes = nextSenseProbes(c.senseProbes, err)
	if c.senseProbes >= SenseProbes {
		c.senseProbes = 0
		c.setReservations(ctx, crdv1alpha1.SharedSpaceReservationsUnsupported, false,
			fmt.Sprintf("the target answered %d probes in a row with a CHECK CONDITION a retry does not clear: %v",
				SenseProbes, err))

		return
	}

	// A read that has not returned says nothing about the target either.
	if errors.Is(err, reservation.ErrTransient) || errors.Is(err, reservation.ErrPathStuck) {
		c.setCondition(ctx, crdv1alpha1.SharedSpaceConditionReservations, metav1.ConditionFalse, ReasonProbeRetrying,
			"the reservation keys cannot be read on this device now; the probe is retried: "+err.Error())

		return
	}

	if err != nil {
		c.setReservations(ctx, crdv1alpha1.SharedSpaceReservationsUnsupported, false,
			"the reservation keys cannot be read on this device and kernel: "+err.Error())

		return
	}

	caps, err := dev.Capabilities()

	switch {
	case err == nil && caps.TypeMaskValid && !caps.WriteExclusiveAllRegistrants:
		c.setReservations(ctx, crdv1alpha1.SharedSpaceReservationsUnsupported, false,
			"the target does not offer the reservation type Write Exclusive - All Registrants")
	case err == nil && !caps.PTPLCapable:
		c.setReservations(ctx, crdv1alpha1.SharedSpaceReservationsUnsupported, false,
			ReasonNoPersistence+"the target cannot persist reservations through a power loss (PTPL_C is 0)")
	default:
		c.setReservations(ctx, crdv1alpha1.SharedSpaceReservationsEnabling, false, "")
	}
}

// ownKey is this node's key of its member epoch, checked as a satellite
// checks it: listed, and a register of the key over itself (D44). A node fenced, or with evidence against it,
// answers ErrFencedSelf.
func (c *Coordinator) ownKey(ctx context.Context, dev reservation.Device, space *crdv1alpha1.SharedSpace) (uint64, error) {
	member, ok := attach.Member(space, c.cfg.Node)
	if !ok {
		return 0, fmt.Errorf("%w: %s is no member of the space yet", errOwnKey, c.cfg.Node)
	}

	evidence, err := c.evidence(ctx, c.cfg.Node)
	if err != nil {
		return 0, err
	}

	if member.Fenced || evidence != "" {
		return 0, ErrFencedSelf
	}

	key := reservation.Key(c.cfg.Node, member.KeyEpoch)

	listed, err := reservation.Listed(dev, key)
	if err != nil {
		return 0, fmt.Errorf("read the keys: %w", err)
	}

	if !listed {
		return 0, fmt.Errorf("%w: %s is not registered", errOwnKey, reservation.FormatKey(key))
	}

	// Listed is not enough: the key may belong to a nexus this node no
	// longer uses (D44).
	// On a multipath map a path without the key yet (ErrPartial) is no
	// loss: the commands go through a path that holds it, and this
	// node's registrar adds the key to the path (D52).
	err = dev.Register(key, key)
	if err != nil && !errors.Is(err, reservation.ErrPartial) {
		return 0, fmt.Errorf("%w: %s is not registered through this node's device: %w", errOwnKey,
			reservation.FormatKey(key), err)
	}

	return key, nil
}

// cannotEnable handles the report that stops the switch on: a register
// refused for persistence on this node. A member on a device-mapper
// device is only left out (M2 of review r3): it cannot register, gets no
// volume, and a volume it has mapped keeps the space Enabling until it
// is detached.
func (c *Coordinator) cannotEnable(ctx context.Context, dev reservation.Device, space *crdv1alpha1.SharedSpace) bool {
	// A refused register alone is not enough to give up (M4 of review
	// r2): the target's capabilities have to say it cannot persist.
	if seen, ok := attach.Observed(space, c.cfg.Node); ok && strings.HasPrefix(seen.Reason, ReasonNoPersistence) {
		caps, err := dev.Capabilities()
		if err == nil && !caps.PTPLCapable {
			c.giveUp(ctx, dev, seen.Reason)

			return true
		}

		c.setCondition(ctx, crdv1alpha1.SharedSpaceConditionReservations, metav1.ConditionFalse, reasonEnabling,
			"this node's register was refused although the target reports it can persist; retrying: "+seen.Reason)

		return true
	}

	return false
}

// giveUp makes an Enabling space Unsupported, unless a reservation is
// held on the LUN (m6 of review r4): an earlier switch on took it and
// the write of Enabled was lost. Unsupported admits unregistered nodes,
// whose writes the reservation would refuse, so the space stays Enabling
// and a coordinator whose key is registered completes the switch on.
// This node cannot clear it: its own register was refused.
func (c *Coordinator) giveUp(ctx context.Context, dev reservation.Device, reason string) {
	held, err := dev.ReadReservation()
	if err != nil || held.Held {
		c.setCondition(ctx, crdv1alpha1.SharedSpaceConditionReservations, metav1.ConditionFalse, reasonEnabling,
			"this node cannot register ("+reason+"), but a reservation is held on the LUN or cannot be read; "+
				"the space stays Enabling until a coordinator whose key is registered completes the switch on")

		return
	}

	c.setReservations(ctx, crdv1alpha1.SharedSpaceReservationsUnsupported, false, reason)
}

// enableReservations is the switch on: once this node's key and the key
// of every node that may map an LV are registered, the reservation is
// taken, and the persistence read from the target (D47).
func (c *Coordinator) enableReservations(ctx context.Context, dev reservation.Device, space *crdv1alpha1.SharedSpace) error {
	if c.cannotEnable(ctx, dev, space) {
		return nil
	}

	own, err := c.ownKey(ctx, dev, space)
	if errors.Is(err, errOwnKey) {
		c.setCondition(ctx, crdv1alpha1.SharedSpaceConditionReservations, metav1.ConditionFalse, reasonEnabling,
			"waiting for this node's key to be registered: "+err.Error())

		return nil
	}

	if err != nil {
		return err
	}

	keys, err := dev.ReadKeys()
	if err != nil {
		return fmt.Errorf("read the keys: %w", err)
	}

	holders, err := c.holders(ctx)
	if err != nil {
		return err
	}

	waiting := unregisteredHolders(space, holders, keys, c.cfg.Node)
	if len(waiting) > 0 {
		c.setCondition(ctx, crdv1alpha1.SharedSpaceConditionReservations, metav1.ConditionFalse, reasonEnabling,
			"waiting for nodes "+strings.Join(waiting, ", ")+" that have volumes mapped to register their keys")

		return nil
	}

	// Before the reservation makes registrants writers, every key that
	// must not write goes: stale keys, and the keys of members fenced
	// while the space was enabling (M3 of review r2). A preempt needs no
	// reservation to remove registrations.
	err = c.preemptStale(dev, own, keys, space, true)
	if err != nil {
		return err
	}

	err = dev.Reserve(own)
	if err != nil {
		return fmt.Errorf("take the reservation: %w", err)
	}

	persist, reason := persistence(dev.Capabilities())
	c.setReservations(ctx, crdv1alpha1.SharedSpaceReservationsEnabled, persist, reason)

	return nil
}

// persistence reads PTPL_A after the keys were registered, with the
// reason when it cannot be known.
func persistence(caps reservation.Capabilities, err error) (bool, string) {
	switch {
	case err != nil:
		return false, "the target does not report whether reservations persist through a power loss: " + err.Error()
	case !caps.PTPLActive:
		return false, "the target does not persist reservations through a power loss"
	default:
		return true, ""
	}
}

// unregisteredHolders are the nodes other than self that may map an LV of
// the space and whose key of the member epoch is not registered.
func unregisteredHolders(space *crdv1alpha1.SharedSpace, holders map[string]string, keys []uint64, self string) []string {
	var out []string

	for _, name := range holders {
		if naming.Same(name, self) {
			continue
		}

		member, ok := attach.Member(space, name)
		if !ok || member.Fenced || !slices.Contains(keys, reservation.Key(name, member.KeyEpoch)) {
			out = append(out, name)
		}
	}

	sort.Strings(out)

	return out
}

// setReservations writes the space's level and its condition.
func (c *Coordinator) setReservations(ctx context.Context, state crdv1alpha1.SharedSpaceReservationsState, persist bool, reason string) {
	cond := metav1.Condition{Type: crdv1alpha1.SharedSpaceConditionReservations, Status: metav1.ConditionFalse}

	switch state {
	case crdv1alpha1.SharedSpaceReservationsEnabled:
		cond.Status, cond.Reason, cond.Message = metav1.ConditionTrue, reasonEnabled,
			"a Write Exclusive - All Registrants reservation is held; nodes are fenced by a preempt of their keys"
	case crdv1alpha1.SharedSpaceReservationsEnabling:
		cond.Reason, cond.Message = reasonEnabling, "the LUN supports reservations; waiting for the nodes to register"
	case crdv1alpha1.SharedSpaceReservationsUnsupported:
		cond.Reason, cond.Message = reasonUnsupported, reason
	case crdv1alpha1.SharedSpaceReservationsStateDisabled:
		cond.Reason, cond.Message = reasonDisabled, "spec.reservations is Disabled"
	}

	err := c.updateSpace(ctx, func(space *crdv1alpha1.SharedSpace) bool {
		r := &space.Status.Reservations
		changed := r.State != state || r.PersistThroughPowerLoss != persist || r.Reason != reason
		r.State, r.PersistThroughPowerLoss, r.Reason = state, persist, reason

		if state == crdv1alpha1.SharedSpaceReservationsUnsupported {
			// The members' reports of their device kind are kept: they
			// decide the next probe (M2 of review r4).
			r.Nodes = slices.DeleteFunc(r.Nodes, func(e crdv1alpha1.SharedSpaceNodeReservation) bool {
				return !reservation.DeviceUnsupported(e.Reason)
			})

			// Every probe that ends Unsupported is recorded, the same
			// outcome too, so the next is ReprobeAfter later (m1 of
			// review r4).
			now := metav1.Now()
			r.ProbedBy, r.ProbedAt, changed = c.cfg.Node, &now, true
		}

		return meta.SetStatusCondition(&space.Status.Conditions, cond) || changed
	})
	if err != nil {
		c.cfg.Log.Info("write the reservation state", "space", c.cfg.SpaceID, "err", err)
	}
}

// disableReservations is the switch off: one CLEAR removes every
// registration and the reservation. The members stay, so fenced nodes
// stay overruled in the API; the registered entries go back to
// Unregistered.
func (c *Coordinator) disableReservations(ctx context.Context, space *crdv1alpha1.SharedSpace, devs []string) error {
	state := space.Status.Reservations.State
	if state == crdv1alpha1.SharedSpaceReservationsStateDisabled {
		return nil
	}

	if (state == crdv1alpha1.SharedSpaceReservationsEnabled || state == crdv1alpha1.SharedSpaceReservationsEnabling) &&
		len(devs) == 1 {
		err := c.clear(ctx, space, devs[0], state == crdv1alpha1.SharedSpaceReservationsEnabled)
		if err != nil {
			return err
		}
	}

	err := c.updateSpace(ctx, func(fresh *crdv1alpha1.SharedSpace) bool {
		for i := range fresh.Status.Reservations.Nodes {
			e := &fresh.Status.Reservations.Nodes[i]
			if e.State == crdv1alpha1.SharedSpaceNodeRegistered {
				e.State = crdv1alpha1.SharedSpaceNodeUnregistered
			}
		}

		return true
	})
	if err != nil {
		return err
	}

	c.setReservations(ctx, crdv1alpha1.SharedSpaceReservationsStateDisabled, false, "")

	return nil
}

// clear runs the CLEAR under this node's key. Without the key registered
// it fails on an Enabled space; an Enabling one holds no reservation, and
// the keys left are stale ones the next enabling sweeps.
func (c *Coordinator) clear(ctx context.Context, space *crdv1alpha1.SharedSpace, path string, required bool) error {
	dev, err := c.cfg.Reservations.Open(path)
	if err != nil {
		return fmt.Errorf("open %s: %w", path, err)
	}

	defer func() { _ = dev.Close() }()

	own, err := c.ownKey(ctx, dev, space)
	if err != nil && !required {
		return nil
	}

	if err != nil {
		return err
	}

	err = dev.Clear(own)
	if err != nil {
		return fmt.Errorf("clear the reservation: %w", err)
	}

	return nil
}

// maintainReservations is a pass on an Enabled space: the invariant of
// M4 (a type 7 reservation exists and this node is registered), the
// fences the controller decided, keys lost without a fence, and stale
// keys (D44 to D49).
func (c *Coordinator) maintainReservations(ctx context.Context, dev reservation.Device, space *crdv1alpha1.SharedSpace) error {
	own, err := c.ownKey(ctx, dev, space)
	if err != nil {
		return err
	}

	err = c.keepReservation(ctx, dev, own)
	if err != nil {
		return err
	}

	keys, err := dev.ReadKeys()
	if err != nil {
		return fmt.Errorf("read the keys: %w", err)
	}

	var errs []error

	for _, m := range space.Spec.Members {
		if naming.Same(m.Node, c.cfg.Node) {
			continue
		}

		if m.Fenced {
			errs = append(errs, c.fence(ctx, dev, own, space, m, keys))

			continue
		}

		errs = append(errs, c.lostKey(ctx, dev, space, m, keys))
	}

	errs = append(errs, c.preemptStale(dev, own, keys, space, false), c.askRotation(ctx, dev, own, keys, space))

	return errors.Join(errs...)
}

// keepReservation is M4: a reservation of type 7 must exist. One found
// gone, as after a restart of a target without persistence, is recorded
// and taken again at once, whether or not the other nodes are registered
// again yet: a node without its key cannot write until it registers,
// which is the side to fail on.
func (c *Coordinator) keepReservation(ctx context.Context, dev reservation.Device, own uint64) error {
	rsv, err := dev.ReadReservation()
	if err != nil {
		return fmt.Errorf("read the reservation: %w", err)
	}

	if rsv.Held && rsv.Type == reservation.TypeWriteExclusiveAllRegistrants {
		return nil
	}

	lost := fmt.Sprintf("the reservation was gone from the LUN (held %v, type %d; a restart of the target?); "+
		"it is taken again, and until then every node could write", rsv.Held, rsv.Type)
	c.setCondition(ctx, crdv1alpha1.SharedSpaceConditionReservations, metav1.ConditionFalse, reasonStateLost, lost)
	c.event(ctx, EventReservationLost, "Reserve", lost)

	err = dev.Reserve(own)
	if err != nil {
		return fmt.Errorf("take the reservation again: %w", err)
	}

	c.setCondition(ctx, crdv1alpha1.SharedSpaceConditionReservations, metav1.ConditionTrue, reasonEnabled,
		"the reservation was taken again after it was found gone")

	return nil
}

// lostKey: a member observed Registered at its epoch whose key is not on
// the LUN, read twice, lost it without a fence (a target restart, a
// session change). It is recorded as RegistrationLost, and the controller
// gives the node the next epoch.
func (c *Coordinator) lostKey(ctx context.Context, dev reservation.Device, space *crdv1alpha1.SharedSpace,
	m crdv1alpha1.SharedSpaceMember, keys []uint64,
) error {
	seen, ok := attach.Observed(space, m.Node)
	if !ok || seen.State != crdv1alpha1.SharedSpaceNodeRegistered || seen.KeyEpoch != m.KeyEpoch {
		return nil
	}

	key := reservation.Key(m.Node, m.KeyEpoch)
	if slices.Contains(keys, key) || !c.stillAbsent(dev, key) {
		return nil
	}

	return c.observe(ctx, &crdv1alpha1.SharedSpaceNodeReservation{
		Node: m.Node, State: crdv1alpha1.SharedSpaceNodeUnregistered, KeyEpoch: m.KeyEpoch,
		Reason: reservation.ReasonRegistrationLost,
	}, func(cur crdv1alpha1.SharedSpaceNodeReservation) bool {
		return cur.State == crdv1alpha1.SharedSpaceNodeRegistered && cur.KeyEpoch == m.KeyEpoch
	})
}

// stillAbsent reads the keys again: a node that registered between the
// first read and the read of its entry is not taken for a lost one.
func (c *Coordinator) stillAbsent(dev reservation.Device, key uint64) bool {
	keys, err := dev.ReadKeys()

	return err == nil && !slices.Contains(keys, key)
}

// fence is the coordinator's part of D45 for a member the controller
// fenced: every key of the node's prefix, of any epoch, is preempted with
// PREEMPT AND ABORT (M2, M3), and only once a read shows none left is the
// fence recorded as preempted at the member's epoch and an Event emitted.
// It is idempotent, so a successor repeats a fence left half done.
func (c *Coordinator) fence(ctx context.Context, dev reservation.Device, own uint64, space *crdv1alpha1.SharedSpace,
	m crdv1alpha1.SharedSpaceMember, keys []uint64,
) error {
	if naming.Same(m.Node, c.cfg.Node) || reservation.NodeHash(m.Node) == reservation.NodeHash(c.cfg.Node) {
		return nil // never its own prefix (M5)
	}

	// A verified fence is kept: a key of the node that shows up again (a
	// register from before the fence that landed after it) is preempted
	// again, without a second Event (M3 of review r2).
	if attach.Preempted(space, m.Node) || attach.PreemptReported(space, m.Node) {
		if len(prefixKeys(keys, m.Node)) == 0 || collision(space, m.Node) != "" {
			return nil
		}

		c.cfg.Log.Info("a fenced node's key is back; preempting it again", "space", c.cfg.SpaceID, "node", m.Node)

		return c.preemptPrefix(dev, own, m.Node)
	}

	if other := collision(space, m.Node); other != "" {
		return fmt.Errorf("%w: node %s shares its key prefix with node %s; the fence is left to an operator",
			errPreempt, m.Node, other)
	}

	// The device report decides the wait; it is read directly, so a stale
	// cache cannot shorten it (m1 of review r6).
	var fresh crdv1alpha1.SharedSpace

	err := c.reader().Get(ctx, client.ObjectKey{Name: c.cfg.SpaceID}, &fresh)
	if err != nil {
		return fmt.Errorf("read the shared space: %w", err)
	}

	settled, err := c.settled(ctx, dev, own, m, settleFor(&fresh, m.Node, &c.cfg.Timings))
	if err != nil || !settled {
		return err
	}

	err = c.observe(ctx, &crdv1alpha1.SharedSpaceNodeReservation{
		Node: m.Node, State: crdv1alpha1.SharedSpaceNodeFenced, KeyEpoch: m.KeyEpoch, Preempted: true, Reason: m.Evidence,
	}, nil)
	if err != nil {
		return err
	}

	c.fenceLog(m.Node).Info("fence recorded as preempted; the node's volumes may be given to other nodes",
		"memberEpoch", m.KeyEpoch, "evidence", m.Evidence)

	c.event(ctx, EventNodeFenced, "Preempt", fmt.Sprintf("node %s fenced: its reservation keys were preempted (%s); "+
		"its volumes of this space may now be attached on other nodes", m.Node, m.Evidence))

	return nil
}

// settled is the preempt of a fenced member's keys and the wait after it
// (D52, D57): the target may still complete writes it accepted before
// the preempt, and a register the node sent before it read the fence, on
// a path that came back, can land after it. Once the keys were found
// gone, the entry says Fenced and settling, the coordinator waits and
// reads them again; a key of the node that came back is preempted again
// and the wait starts over. Only then is the fence recorded and the
// node's volumes released.
func (c *Coordinator) settled(ctx context.Context, dev reservation.Device, own uint64, m crdv1alpha1.SharedSpaceMember,
	wait time.Duration,
) (bool, error) {
	key := naming.Key(m.Node)
	cur, waiting := c.settling[key]
	waiting = waiting && cur.epoch == m.KeyEpoch

	if !waiting {
		c.cfg.Log.Info("fencing a node of the shared space", "space", c.cfg.SpaceID, "node", m.Node, "evidence", m.Evidence)
	}

	keys, err := dev.ReadKeys()
	if err != nil {
		return false, fmt.Errorf("read the keys: %w", err)
	}

	back := len(prefixKeys(keys, m.Node)) > 0
	if waiting && !back && c.clock().Sub(cur.at) < wait {
		return false, nil
	}

	err = c.preemptPrefix(dev, own, m.Node)
	if err != nil {
		return false, err
	}

	if waiting && !back {
		delete(c.settling, key)

		return true, nil
	}

	if waiting {
		c.cfg.Log.Info("a fenced node's key came back while the fence settled; preempted again",
			"space", c.cfg.SpaceID, "node", m.Node)
	}

	// The entry says the fence is settling before the wait starts, so
	// a wait the API does not show never runs.
	err = c.observe(ctx, &crdv1alpha1.SharedSpaceNodeReservation{
		Node: m.Node, State: crdv1alpha1.SharedSpaceNodeFenced, KeyEpoch: m.KeyEpoch, Settling: true,
		Reason: fmt.Sprintf("%s; its keys are preempted, and the fence is recorded after %v without a key of "+
			"the node coming back, by %s: the target may still complete writes it accepted before the preempt (D57)",
			m.Evidence, wait, c.clock().Add(wait).UTC().Format(time.RFC3339)),
	}, nil)
	if err != nil {
		return false, err
	}

	c.fenceLog(m.Node).Info("preempt verified: no key of the node left; the fence settles before it is recorded (D52, D57)",
		"memberEpoch", m.KeyEpoch, "wait", wait.String(), "recordAfter", c.clock().Add(wait).UTC().Format(time.RFC3339))

	if c.settling == nil {
		c.settling = map[string]settle{}
	}

	c.settling[key] = settle{at: c.clock(), epoch: m.KeyEpoch}

	return false, nil
}

// fenceLog is the coordinator's log of a fence of node: the space, the
// node, its key prefix and the device the commands go through.
func (c *Coordinator) fenceLog(node string) logr.Logger {
	return c.cfg.Log.WithValues("space", c.cfg.SpaceID, "node", node,
		"keyPrefix", reservation.FormatPrefix(node), "device", c.device)
}

// settleFor is how long a fence of node settles (D52, D57). Every fence
// waits at least the target drain, for the writes the target accepted
// before the preempt. Only a node on a multipath map adds a path behind
// its registration while it has mappings, so a node whose satellite
// reported a single path waits no longer. A node on a multipath map
// waits for its reported command bound plus SettleMargin, and at least
// SettleAfter (M1 of review r6); one with no bound reported, or no
// report at all, waits SettleUnknown. The space's spec.targetDrainSeconds
// replaces the drain of the timings.
func settleFor(space *crdv1alpha1.SharedSpace, node string, timings *Timings) time.Duration {
	drain := timings.targetDrain()
	if space.Spec.TargetDrainSeconds > 0 {
		drain = time.Duration(space.Spec.TargetDrainSeconds) * time.Second
	}

	seen, ok := attach.Observed(space, node)

	switch {
	case ok && seen.Device == crdv1alpha1.SharedSpaceNodeSinglePath:
		return drain
	case ok && seen.Device == crdv1alpha1.SharedSpaceNodeMultipath && seen.PathCommandBoundSeconds > 0:
		return max(drain, timings.settleAfter(), time.Duration(seen.PathCommandBoundSeconds)*time.Second+SettleMargin)
	}

	return max(drain, timings.settleUnknown())
}

// preemptPrefix removes every key of node's prefix. A preempt counts only
// when the target answered GOOD; a conflict means the key may be gone
// already, and the read after it decides. A timeout or any other error
// fails the fence, which the next pass repeats. The coordinator's own
// key, the reservation and the absence of the node's keys are read back.
func (c *Coordinator) preemptPrefix(dev reservation.Device, own uint64, node string) error {
	keys, err := dev.ReadKeys()
	if err != nil {
		return fmt.Errorf("read the keys: %w", err)
	}

	for _, victim := range prefixKeys(keys, node) {
		keyLog := c.fenceLog(node).WithValues("key", reservation.FormatKey(victim), "keyEpoch", int64(victim&reservation.MaxEpoch))
		keyLog.Info("sending PREEMPT AND ABORT of a fenced node's key")

		err = dev.PreemptAbort(own, victim)

		switch {
		case err == nil:
			keyLog.Info("PREEMPT AND ABORT answered GOOD")
		case errors.Is(err, reservation.ErrConflict):
			keyLog.Info("PREEMPT AND ABORT answered RESERVATION CONFLICT; the read after it decides")
		default:
			keyLog.Info("PREEMPT AND ABORT failed; the fence is repeated on the next pass", "err", err)

			return fmt.Errorf("preempt %s of %s: %w", reservation.FormatKey(victim), node, err)
		}
	}

	keys, err = dev.ReadKeys()
	if err != nil {
		return fmt.Errorf("read the keys: %w", err)
	}

	if left := prefixKeys(keys, node); len(left) > 0 || !slices.Contains(keys, own) {
		return fmt.Errorf("%w for node %s: keys %v left", errPreempt, node, formatKeys(left))
	}

	rsv, err := dev.ReadReservation()
	if err != nil {
		return fmt.Errorf("read the reservation: %w", err)
	}

	if !rsv.Held || rsv.Type != reservation.TypeWriteExclusiveAllRegistrants {
		return fmt.Errorf("%w for node %s: the reservation is not held", errPreempt, node)
	}

	return nil
}

// prefixKeys are the keys of blockstor's layout with node's hash.
func prefixKeys(keys []uint64, node string) []uint64 {
	hash := reservation.NodeHash(node)

	var out []uint64

	for _, k := range keys {
		if reservation.Ours(k) && reservation.KeyHash(k) == hash {
			out = append(out, k)
		}
	}

	return out
}

func formatKeys(keys []uint64) []string {
	out := make([]string, len(keys))
	for i, k := range keys {
		out[i] = reservation.FormatKey(k)
	}

	return out
}

// collision names another member whose name hashes like node's.
func collision(space *crdv1alpha1.SharedSpace, node string) string {
	for _, m := range space.Spec.Members {
		if !naming.Same(m.Node, node) && reservation.NodeHash(m.Node) == reservation.NodeHash(node) {
			return m.Node
		}
	}

	return ""
}

// preemptStale removes keys of blockstor's layout that are not the
// current key of a member that is not fenced: older epochs, nodes that
// are no member. Fenced members' keys go with their fence, unless
// withFenced, which is the clean-up before the reservation is taken;
// keys of another layout (key 0 included) are left alone, and so are the
// keys of members whose names collide. Of this node's prefix only keys
// of an older epoch go, and only while every live path of its device
// holds the current key (ownStale).
func (c *Coordinator) preemptStale(dev reservation.Device, own uint64, keys []uint64, space *crdv1alpha1.SharedSpace,
	withFenced bool,
) error {
	current := map[uint64]bool{own: true}
	skip := map[uint32]bool{reservation.NodeHash(c.cfg.Node): true}
	errs := []error{c.preemptOwnStale(dev, own, keys, space)}

	for _, m := range space.Spec.Members {
		if collision(space, m.Node) != "" || (m.Fenced && !withFenced) {
			skip[reservation.NodeHash(m.Node)] = true

			continue
		}

		if m.Fenced {
			continue
		}

		current[reservation.Key(m.Node, m.KeyEpoch)] = true
	}

	for _, key := range slices.Compact(slices.Sorted(slices.Values(keys))) {
		if !reservation.Ours(key) || current[key] || skip[reservation.KeyHash(key)] {
			continue
		}

		c.cfg.Log.Info("preempting a stale reservation key", "space", c.cfg.SpaceID, "key", reservation.FormatKey(key))

		err := dev.PreemptAbort(own, key)
		if err != nil && !errors.Is(err, reservation.ErrConflict) {
			errs = append(errs, fmt.Errorf("preempt the stale key %s: %w", reservation.FormatKey(key), err))
		}
	}

	return errors.Join(errs...)
}

// preemptOwnStale removes the keys of this node's prefix of an epoch
// older than own's: each re-login of the coordinator's node leaves its
// old key on the dead I_T nexus, where the target keeps it, and the
// registrations grow with every re-login. A key of an older epoch is on
// a nexus this node no longer uses once the device shows, by a register
// of own over itself that every live path accepts, that each live nexus
// holds own: a nexus holds one key. A path without own yet (ErrPartial)
// may be a live nexus still holding an older key, whose removal would
// turn its writes into reservation conflicts, so nothing goes then. The
// PREEMPT names the old key, never own, so the issuing nexus is not among
// those it removes on any reading of SPC-4; when the old key is the one
// LIO records as the reservation's holder, the preempt re-establishes the
// reservation for the issuing nexus (SPC-4 5.13.11.4.3). A key of a
// newer epoch is left alone, and so is the prefix when another member's
// name hashes to it.
func (c *Coordinator) preemptOwnStale(dev reservation.Device, own uint64, keys []uint64,
	space *crdv1alpha1.SharedSpace,
) error {
	var stale []uint64

	for _, key := range slices.Compact(slices.Sorted(slices.Values(keys))) {
		if reservation.Ours(key) && reservation.KeyHash(key) == reservation.KeyHash(own) &&
			reservation.KeyEpoch(key) < reservation.KeyEpoch(own) {
			stale = append(stale, key)
		}
	}

	if len(stale) == 0 || collision(space, c.cfg.Node) != "" {
		return nil
	}

	err := reservation.HeldOnEveryPath(dev, own)
	if err != nil {
		c.cfg.Log.Info("keys of an older epoch of this node are left while a path does not hold its current key",
			"space", c.cfg.SpaceID, "keys", len(stale), "err", err)

		return nil
	}

	var errs []error

	for _, key := range stale {
		c.cfg.Log.Info("preempting a key of an older epoch of this node, left on a nexus it no longer uses",
			"space", c.cfg.SpaceID, "key", reservation.FormatKey(key))

		err := dev.PreemptAbort(own, key)
		if err != nil && !errors.Is(err, reservation.ErrConflict) {
			errs = append(errs, fmt.Errorf("preempt this node's stale key %s: %w", reservation.FormatKey(key), err))
		}
	}

	return errors.Join(errs...)
}

// KeyRotationPasses is the fewest passes between two key rotations the
// coordinator asks for its node: a target that keeps adding registrations
// of the node's key gets no rotation loop.
const KeyRotationPasses = 30

// askRotation asks the controller for the next epoch of this node's key
// when the device lists the current key more often than the device has
// live paths: a path that re-logged in got the key again (D52) and its
// dead nexus keeps it. Those copies cannot be preempted by their key,
// which the live paths hold too; under the next epoch they are an older
// key, which preemptOwnStale removes once every live path holds the new
// one. The count is trusted only when every live path answered in this
// pass, and the coordinator asks at most once per KeyRotationPasses.
func (c *Coordinator) askRotation(ctx context.Context, dev reservation.Device, own uint64, keys []uint64,
	space *crdv1alpha1.SharedSpace,
) error {
	c.passesSinceRotation++

	copies := 0

	for _, key := range keys {
		if key == own {
			copies++
		}
	}

	live := reservation.LivePaths(dev)
	if copies <= live || (c.rotationAsked && c.passesSinceRotation < KeyRotationPasses) {
		return nil
	}

	seen, ok := attach.Observed(space, c.cfg.Node)
	if !ok || seen.State != crdv1alpha1.SharedSpaceNodeRegistered || seen.KeyEpoch != reservation.KeyEpoch(own) ||
		collision(space, c.cfg.Node) != "" {
		return nil
	}

	err := reservation.HeldOnEveryPath(dev, own)
	if err != nil {
		c.cfg.Log.Info("this node's key is listed more often than it has live paths; a path did not answer, "+
			"so no rotation is asked", "space", c.cfg.SpaceID, "copies", copies, "livePaths", live, "err", err)

		return nil
	}

	c.cfg.Log.Info("this node's key is held by more I_T nexuses than it has live paths; asking for the next epoch",
		"space", c.cfg.SpaceID, "key", reservation.FormatKey(own), "copies", copies, "livePaths", live)

	c.rotationAsked, c.passesSinceRotation = true, 0
	next := seen
	next.Reason = reservation.ReasonKeyRotation

	return c.observe(ctx, &next, func(cur crdv1alpha1.SharedSpaceNodeReservation) bool {
		return cur.State == crdv1alpha1.SharedSpaceNodeRegistered && cur.KeyEpoch == seen.KeyEpoch && cur.Reason == ""
	})
}

// observe upserts one node's entry in status.reservations.nodes, when
// match accepts the current entry (or there is none, or match is nil).
// The node's own reports of its kernel log and its device are kept.
func (c *Coordinator) observe(ctx context.Context, entry *crdv1alpha1.SharedSpaceNodeReservation,
	match func(crdv1alpha1.SharedSpaceNodeReservation) bool,
) error {
	return c.updateSpace(ctx, func(space *crdv1alpha1.SharedSpace) bool {
		next := *entry
		nodes := space.Status.Reservations.Nodes

		i := slices.IndexFunc(nodes, func(e crdv1alpha1.SharedSpaceNodeReservation) bool { return naming.Same(e.Node, next.Node) })
		if i < 0 {
			nodes = append(nodes, next)
			sort.Slice(nodes, func(a, b int) bool { return nodes[a].Node < nodes[b].Node })
			space.Status.Reservations.Nodes = nodes

			return true
		}

		next.ConflictsUnwatched, next.Device = nodes[i].ConflictsUnwatched, nodes[i].Device
		next.PathCommandBoundSeconds = nodes[i].PathCommandBoundSeconds

		if (match != nil && !match(nodes[i])) || nodes[i] == next {
			return false
		}

		next.Node = nodes[i].Node
		nodes[i] = next

		return true
	})
}

// evidence reads, directly from the API server, the statements that a
// node is dead (9.2): the out-of-service taint on its Kubernetes Node, or
// blockstor's Node object gone. Deleting the Kubernetes Node is not one.
func (c *Coordinator) evidence(ctx context.Context, node string) (string, error) {
	return Evidence(ctx, c.reader(), node)
}

// Evidence is the statement that node is dead, read through reader: the
// out-of-service taint on its Kubernetes Node, or its blockstor Node
// object gone (9.2); "" when there is none.
func Evidence(ctx context.Context, reader client.Reader, node string) (string, error) {
	var kn corev1.Node

	err := reader.Get(ctx, client.ObjectKey{Name: node}, &kn)
	if err == nil && slices.ContainsFunc(kn.Spec.Taints, func(t corev1.Taint) bool { return t.Key == OutOfServiceTaint }) {
		return "its Kubernetes Node carries the " + OutOfServiceTaint + " taint", nil
	}

	if err != nil && !apierrors.IsNotFound(err) {
		return "", fmt.Errorf("read the Kubernetes Node %s: %w", node, err)
	}

	var bn crdv1alpha1.Node

	err = reader.Get(ctx, client.ObjectKey{Name: naming.Key(node)}, &bn)
	if apierrors.IsNotFound(err) {
		return "its blockstor Node object is gone (node lost or node delete --force)", nil
	}

	if err != nil {
		return "", fmt.Errorf("read the Node %s: %w", node, err)
	}

	return "", nil
}

func (c *Coordinator) reader() client.Reader {
	if c.cfg.Reader != nil {
		return c.cfg.Reader
	}

	return c.cfg.Client
}

// event emits an Event on the space.
func (c *Coordinator) event(ctx context.Context, reason, action, note string) {
	if c.cfg.Events == nil {
		return
	}

	var space crdv1alpha1.SharedSpace

	err := c.cfg.Client.Get(ctx, client.ObjectKey{Name: c.cfg.SpaceID}, &space)
	if err != nil {
		return
	}

	c.cfg.Events.Eventf(&space, nil, corev1.EventTypeWarning, reason, action, "%s", note)
}

// fencePrevious is 9.5: on a space with reservations, the holder of the
// Lease completes the fence of a previous coordinator that went away
// without stepping down, once the controller fenced it. The controller
// then clears coordinator.node, and the claim succeeds.
func (c *Coordinator) fencePrevious(ctx context.Context, previous string, devs []string) error {
	if c.cfg.Reservations == nil || len(devs) != 1 {
		return nil
	}

	var space crdv1alpha1.SharedSpace

	err := c.cfg.Client.Get(ctx, client.ObjectKey{Name: c.cfg.SpaceID}, &space)
	if err != nil {
		return fmt.Errorf("get shared space %s: %w", c.cfg.SpaceID, err)
	}

	m, ok := attach.Member(&space, previous)
	if !ok || !m.Fenced || space.Status.Reservations.State != crdv1alpha1.SharedSpaceReservationsEnabled ||
		space.Spec.Reservations == crdv1alpha1.SharedSpaceReservationsDisabled {
		return nil
	}

	dev, err := c.cfg.Reservations.Open(devs[0])
	if err != nil {
		return fmt.Errorf("open %s: %w", devs[0], err)
	}

	defer func() { _ = dev.Close() }()

	own, err := c.ownKey(ctx, dev, &space)
	if err != nil {
		return err
	}

	keys, err := dev.ReadKeys()
	if err != nil {
		return fmt.Errorf("read the keys: %w", err)
	}

	return c.fence(ctx, dev, own, &space, m, keys)
}
