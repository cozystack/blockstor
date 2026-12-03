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
	"slices"
	"sort"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/naming"
	"github.com/cozystack/blockstor/pkg/sharedlun/reservation"
)

// OutOfServiceTaint is the taint Kubernetes defines as a statement that a
// node is shut down; on a space with reservations it is evidence (9.2).
const OutOfServiceTaint = "node.kubernetes.io/out-of-service"

// EventNodeFenced is the reason of the Event on the SharedSpace after a
// node's key was preempted (D45).
const EventNodeFenced = "NodeFenced"

// Reasons of the Reservations condition.
const (
	reasonEnabled     = "Enabled"
	reasonEnabling    = "Enabling"
	reasonUnsupported = "Unsupported"
	reasonDisabled    = "Disabled"
	reasonStateLost   = "StateLost"
)

// ErrFencedSelf: this node was fenced on the space; it cannot coordinate.
var ErrFencedSelf = errors.New("this node is fenced on the shared space")

// errOwnKey: the coordinator could not register its own key.
var errOwnKey = errors.New("the coordinator's own key is not registered")

// membership is what the API says about the nodes of a space.
type membership struct {
	// members are the nodes with a live pool of the space, by naming.Key.
	members map[string]string
	// holders may map an LV of the space: in nodes or releasing of a
	// volume, or creating one.
	holders map[string]string
	// named appear anywhere in a volume's attach or creatingNode.
	named map[string]bool
}

func (m membership) isMember(node string) bool {
	_, ok := m.members[naming.Key(node)]

	return ok
}

// spaceMembership reads the pools and volumes of the space.
func (c *Coordinator) spaceMembership(ctx context.Context, space *crdv1alpha1.SharedSpace) (membership, error) {
	out := membership{members: map[string]string{}, holders: map[string]string{}, named: map[string]bool{}}

	var pools crdv1alpha1.StoragePoolList

	err := c.cfg.Client.List(ctx, &pools)
	if err != nil {
		return out, fmt.Errorf("list storage pools: %w", err)
	}

	for i := range pools.Items {
		pool := &pools.Items[i]
		if pool.Spec.SharedSpaceID == space.Name && apiv1.IsSharedPoolKind(pool.Spec.ProviderKind) &&
			pool.DeletionTimestamp.IsZero() {
			out.members[naming.Key(pool.Spec.NodeName)] = pool.Spec.NodeName
		}
	}

	var vols crdv1alpha1.SharedVolumeList

	err = c.cfg.Client.List(ctx, &vols)
	if err != nil {
		return out, fmt.Errorf("list shared volumes: %w", err)
	}

	for i := range vols.Items {
		vol := &vols.Items[i]
		if vol.Spec.SharedSpaceID != space.Name {
			continue
		}

		hold := slices.Clone(vol.Spec.Attach.Nodes)
		for _, r := range vol.Spec.Attach.Releasing {
			hold = append(hold, r.Node)
		}

		if vol.Status.CreatingNode != "" {
			hold = append(hold, vol.Status.CreatingNode)
		}

		for _, n := range hold {
			out.holders[naming.Key(n)] = n
			out.named[naming.Key(n)] = true
		}

		for _, f := range vol.Spec.Attach.Fenced {
			out.named[naming.Key(f.Node)] = true
		}
	}

	return out, nil
}

// reservations keeps the space's persistent reservation in line with the
// API (docs/shared-lun.md 9.4 to 9.6). It runs on every pass, before the
// coordinator writes metadata. A coordinator without an opener (tests of
// other parts) skips it.
func (c *Coordinator) reservations(ctx context.Context, space *crdv1alpha1.SharedSpace, devs []string) error {
	if c.cfg.Reservations == nil {
		return nil
	}

	m, err := c.spaceMembership(ctx, space)
	if err != nil {
		return err
	}

	if space.Spec.Reservations == crdv1alpha1.SharedSpaceReservationsDisabled {
		return c.disableReservations(ctx, space, devs)
	}

	state := space.Status.Reservations.State
	if state == crdv1alpha1.SharedSpaceReservationsUnsupported {
		return nil // probed again only after Disabled and back (D47)
	}

	if len(devs) != 1 {
		if state == "" {
			c.setReservations(ctx, crdv1alpha1.SharedSpaceReservationsUnsupported, false,
				fmt.Sprintf("the volume group is on %d devices; reservations are served on one", len(devs)))
		}

		return nil
	}

	dev, err := c.cfg.Reservations.Open(devs[0])
	if err != nil {
		return fmt.Errorf("open %s: %w", devs[0], err)
	}
	defer func() { _ = dev.Close() }()

	err = c.ensureEntries(ctx, m)
	if err != nil {
		return err
	}

	if state != crdv1alpha1.SharedSpaceReservationsEnabled {
		return c.enableReservations(ctx, dev, m)
	}

	return c.maintainReservations(ctx, dev, m)
}

// ensureEntries gives every member an entry, Unregistered at epoch 1, and
// drops the entries of nodes that are no longer members, hold nothing of
// the space and are not fenced. A dropped node's key, if still listed,
// is preempted as stale on the next pass.
func (c *Coordinator) ensureEntries(ctx context.Context, m membership) error {
	return c.updateSpace(ctx, func(space *crdv1alpha1.SharedSpace) bool {
		nodes := space.Status.Reservations.Nodes
		changed := false

		for key, name := range m.members {
			if entryIndex(nodes, key) < 0 {
				nodes = append(nodes, crdv1alpha1.SharedSpaceNodeReservation{
					Node: name, State: crdv1alpha1.SharedSpaceNodeUnregistered, KeyEpoch: 1,
				})
				changed = true
			}
		}

		kept := nodes[:0]

		for _, e := range nodes {
			k := naming.Key(e.Node)
			if m.isMember(e.Node) || m.named[k] || e.State == crdv1alpha1.SharedSpaceNodeFenced {
				kept = append(kept, e)

				continue
			}

			changed = true
		}

		sort.Slice(kept, func(i, j int) bool { return kept[i].Node < kept[j].Node })
		space.Status.Reservations.Nodes = kept

		return changed
	})
}

// entryIndex finds the entry of node (by naming.Key).
func entryIndex(nodes []crdv1alpha1.SharedSpaceNodeReservation, key string) int {
	return slices.IndexFunc(nodes, func(e crdv1alpha1.SharedSpaceNodeReservation) bool { return naming.Key(e.Node) == key })
}

// entry reads node's entry from a fresh copy of the space.
func (c *Coordinator) entry(ctx context.Context, node string) (crdv1alpha1.SharedSpaceNodeReservation, crdv1alpha1.SharedSpace, bool, error) {
	var space crdv1alpha1.SharedSpace

	err := c.cfg.Client.Get(ctx, client.ObjectKey{Name: c.cfg.SpaceID}, &space)
	if err != nil {
		return crdv1alpha1.SharedSpaceNodeReservation{}, space, false, fmt.Errorf("get shared space %s: %w", c.cfg.SpaceID, err)
	}

	i := entryIndex(space.Status.Reservations.Nodes, naming.Key(node))
	if i < 0 {
		return crdv1alpha1.SharedSpaceNodeReservation{}, space, false, nil
	}

	return space.Status.Reservations.Nodes[i], space, true, nil
}

// transition moves node's entry from its state at epoch to next, only
// when it is still at that state and epoch: an entry another writer
// moved meanwhile is left to the next pass.
func (c *Coordinator) transition(ctx context.Context, node string, from crdv1alpha1.SharedSpaceNodeReservation,
	next crdv1alpha1.SharedSpaceNodeReservation,
) (bool, error) {
	moved := false

	err := c.updateSpace(ctx, func(space *crdv1alpha1.SharedSpace) bool {
		i := entryIndex(space.Status.Reservations.Nodes, naming.Key(node))
		if i < 0 {
			return false
		}

		cur := &space.Status.Reservations.Nodes[i]
		if cur.State != from.State || cur.KeyEpoch != from.KeyEpoch || cur.Preempted != from.Preempted {
			return false
		}

		next.Node = cur.Node
		*cur = next
		moved = true

		return true
	})

	return moved, err
}

// registerOwn makes sure this node's key of its entry's epoch is
// registered through its path: the check of D44, then a registration
// when the entry allows one. A key lost without a fence is replaced by
// the next epoch's. It answers the key.
func (c *Coordinator) registerOwn(ctx context.Context, dev reservation.Device) (uint64, error) {
	own, _, ok, err := c.entry(ctx, c.cfg.Node)
	if err != nil {
		return 0, err
	}

	if !ok {
		return 0, fmt.Errorf("%w: no entry for %s", errOwnKey, c.cfg.Node)
	}

	if own.State == crdv1alpha1.SharedSpaceNodeFenced {
		return 0, ErrFencedSelf
	}

	key := reservation.Key(c.cfg.Node, own.KeyEpoch)

	if dev.Register(key, key) == nil {
		return key, c.markRegistered(ctx, own)
	}

	err = dev.Register(0, key)
	if err == nil {
		return key, c.markRegistered(ctx, own)
	}

	if !errors.Is(err, reservation.ErrConflict) {
		return 0, err //nolint:wrapcheck // the device's answer
	}

	// This port holds another key: an older epoch of this node. Move on
	// to the next epoch over it, which also leaves no stale key of ours.
	next := own
	next.KeyEpoch = own.KeyEpoch + 1
	next.State = crdv1alpha1.SharedSpaceNodeUnregistered

	_, err = c.transition(ctx, c.cfg.Node, own, next)
	if err != nil {
		return 0, err
	}

	for epoch := own.KeyEpoch - 1; epoch >= 1 && epoch >= own.KeyEpoch-8; epoch-- {
		old := reservation.Key(c.cfg.Node, epoch)
		if dev.Register(old, reservation.Key(c.cfg.Node, next.KeyEpoch)) == nil {
			return reservation.Key(c.cfg.Node, next.KeyEpoch), c.markRegistered(ctx, next)
		}
	}

	return 0, fmt.Errorf("%w: register %s: %w", errOwnKey, reservation.FormatKey(key), err)
}

// markRegistered writes own as Registered.
func (c *Coordinator) markRegistered(ctx context.Context, own crdv1alpha1.SharedSpaceNodeReservation) error {
	if own.State == crdv1alpha1.SharedSpaceNodeRegistered {
		return nil
	}

	next := own
	next.State, next.Reason, next.Preempted = crdv1alpha1.SharedSpaceNodeRegistered, "", false

	_, err := c.transition(ctx, c.cfg.Node, own, next)

	return err
}

// enableReservations is the probe of D47 and the switch on: register,
// read back, ask for the capabilities, and take the reservation once
// every node that maps an LV of the space is registered.
func (c *Coordinator) enableReservations(ctx context.Context, dev reservation.Device, m membership) error {
	key, err := c.registerOwn(ctx, dev)
	if errors.Is(err, reservation.ErrNotSupported) {
		c.setReservations(ctx, crdv1alpha1.SharedSpaceReservationsUnsupported, false,
			"the LUN does not support persistent reservations: "+err.Error())

		return nil
	}

	if err != nil {
		return err
	}

	keys, err := dev.ReadKeys()
	if err == nil {
		_, err = dev.ReadReservation()
	}

	if errors.Is(err, reservation.ErrNotSupported) {
		c.unsupported(ctx, dev, key, "the reservation keys cannot be read on this device and kernel: "+err.Error())

		return nil
	}

	if err != nil {
		return fmt.Errorf("read the reservation: %w", err)
	}

	caps, capsErr := dev.Capabilities()
	if capsErr == nil && caps.TypeMaskValid && !caps.WriteExclusiveAllRegistrants {
		c.unsupported(ctx, dev, key, "the target does not offer the reservation type Write Exclusive - All Registrants")

		return nil
	}

	persist, reason := persistence(caps, capsErr)

	_, space, _, err := c.entry(ctx, c.cfg.Node)
	if err != nil {
		return err
	}

	waiting := unregisteredHolders(&space, m, keys, c.cfg.Node)
	if len(waiting) > 0 {
		c.setCondition(ctx, crdv1alpha1.SharedSpaceConditionReservations, metav1.ConditionFalse, reasonEnabling,
			"waiting for nodes "+strings.Join(waiting, ", ")+" that have volumes mapped to register their keys")

		return nil
	}

	err = dev.Reserve(key)
	if err != nil {
		return fmt.Errorf("take the reservation: %w", err)
	}

	c.setReservations(ctx, crdv1alpha1.SharedSpaceReservationsEnabled, persist, reason)

	return nil
}

// unsupported takes the probe's key back and reports the LUN Unsupported.
func (c *Coordinator) unsupported(ctx context.Context, dev reservation.Device, key uint64, reason string) {
	err := dev.Register(key, 0)
	if err != nil {
		c.cfg.Log.Info("unregister the probe's key", "space", c.cfg.SpaceID, "err", err)
	}

	c.setReservations(ctx, crdv1alpha1.SharedSpaceReservationsUnsupported, false, reason)
}

// persistence reads PTPL_A, with the reason when it cannot be known.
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
// the space and whose current key is not registered.
func unregisteredHolders(space *crdv1alpha1.SharedSpace, m membership, keys []uint64, self string) []string {
	var out []string

	for key, name := range m.holders {
		if naming.Same(name, self) {
			continue
		}

		i := entryIndex(space.Status.Reservations.Nodes, key)
		if i < 0 {
			out = append(out, name)

			continue
		}

		e := space.Status.Reservations.Nodes[i]
		if e.State != crdv1alpha1.SharedSpaceNodeRegistered || !slices.Contains(keys, reservation.Key(e.Node, e.KeyEpoch)) {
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
			"a Write Exclusive - All Registrants reservation is held; nodes are fenced by a preempt of their key"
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
			r.Nodes = nil
		}

		return meta.SetStatusCondition(&space.Status.Conditions, cond) || changed
	})
	if err != nil {
		c.cfg.Log.Info("write the reservation state", "space", c.cfg.SpaceID, "err", err)
	}
}

// disableReservations is the switch off: one CLEAR removes every
// registration and the reservation. Fenced entries stay, so fenced nodes
// stay overruled in the API; the others go back to Unregistered.
func (c *Coordinator) disableReservations(ctx context.Context, space *crdv1alpha1.SharedSpace, devs []string) error {
	if space.Status.Reservations.State == crdv1alpha1.SharedSpaceReservationsStateDisabled {
		return nil
	}

	if space.Status.Reservations.State == crdv1alpha1.SharedSpaceReservationsEnabled && len(devs) == 1 {
		dev, err := c.cfg.Reservations.Open(devs[0])
		if err != nil {
			return fmt.Errorf("open %s: %w", devs[0], err)
		}
		defer func() { _ = dev.Close() }()

		key, err := c.registerOwn(ctx, dev)
		if err != nil {
			return err
		}

		err = dev.Clear(key)
		if err != nil {
			return fmt.Errorf("clear the reservation: %w", err)
		}
	}

	err := c.updateSpace(ctx, func(fresh *crdv1alpha1.SharedSpace) bool {
		for i := range fresh.Status.Reservations.Nodes {
			e := &fresh.Status.Reservations.Nodes[i]
			if e.State == crdv1alpha1.SharedSpaceNodeRegistered {
				e.State = crdv1alpha1.SharedSpaceNodeUnregistered
				e.KeyEpoch++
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

// maintainReservations is a pass on an Enabled space: own registration,
// lost state, stale keys, evidence and fences, admission (D44 to D49).
func (c *Coordinator) maintainReservations(ctx context.Context, dev reservation.Device, m membership) error {
	own, err := c.registerOwn(ctx, dev)
	if err != nil {
		return err
	}

	keys, err := dev.ReadKeys()
	if err != nil {
		return fmt.Errorf("read the keys: %w", err)
	}

	rsv, err := dev.ReadReservation()
	if err != nil {
		return fmt.Errorf("read the reservation: %w", err)
	}

	_, space, _, err := c.entry(ctx, c.cfg.Node)
	if err != nil {
		return err
	}

	errs := []error{c.restoreReservation(ctx, dev, own, rsv, &space, m, keys)}

	for _, e := range space.Status.Reservations.Nodes {
		if naming.Same(e.Node, c.cfg.Node) {
			continue
		}

		errs = append(errs, c.reconcileEntry(ctx, dev, own, keys, e, m))
	}

	errs = append(errs, c.preemptStale(dev, own, keys, &space))

	return errors.Join(errs...)
}

// restoreReservation takes the reservation again when it is gone, as
// after a restart of a target without persistence, once every node that
// maps an LV is registered again (D46).
func (c *Coordinator) restoreReservation(ctx context.Context, dev reservation.Device, own uint64, rsv reservation.Reservation,
	space *crdv1alpha1.SharedSpace, m membership, keys []uint64,
) error {
	if rsv.Held && rsv.Type == reservation.TypeWriteExclusiveAllRegistrants {
		return nil
	}

	waiting := unregisteredHolders(space, m, keys, c.cfg.Node)
	if len(waiting) > 0 {
		c.setCondition(ctx, crdv1alpha1.SharedSpaceConditionReservations, metav1.ConditionFalse, reasonStateLost,
			"the reservation is gone from the LUN (a restart of the target?); fenced nodes could write until it "+
				"is taken again, which waits for nodes "+strings.Join(waiting, ", ")+" to register again")

		return nil
	}

	err := dev.Reserve(own)
	if err != nil {
		return fmt.Errorf("take the reservation again: %w", err)
	}

	c.setCondition(ctx, crdv1alpha1.SharedSpaceConditionReservations, metav1.ConditionTrue, reasonEnabled,
		"the reservation was taken again")

	return nil
}

// reconcileEntry handles one other node: a key lost without a fence, a
// stale key under an Unregistered entry, evidence, a fence to complete,
// and admission after a fence.
func (c *Coordinator) reconcileEntry(ctx context.Context, dev reservation.Device, own uint64, keys []uint64,
	rec crdv1alpha1.SharedSpaceNodeReservation, m membership,
) error {
	key := reservation.Key(rec.Node, rec.KeyEpoch)

	switch rec.State {
	case crdv1alpha1.SharedSpaceNodeFenced:
		if !rec.Preempted {
			return c.completeFence(ctx, dev, own, rec)
		}

		return c.admitAgain(ctx, rec, m)
	case crdv1alpha1.SharedSpaceNodeRegistered, crdv1alpha1.SharedSpaceNodeUnregistered:
		evidence, err := c.evidence(ctx, rec.Node)
		if err != nil {
			return err
		}

		if evidence != "" {
			return c.fence(ctx, dev, own, rec, evidence)
		}

		if rec.State == crdv1alpha1.SharedSpaceNodeRegistered && !slices.Contains(keys, key) && c.stillAbsent(dev, key) {
			// Lost without a fence: a session change or a target
			// restart. The node registers again under a new epoch.
			next := rec
			next.State, next.KeyEpoch, next.Reason = crdv1alpha1.SharedSpaceNodeUnregistered, rec.KeyEpoch+1,
				"its key was not found on the LUN"
			_, err = c.transition(ctx, rec.Node, rec, next)

			return err
		}

		if rec.State == crdv1alpha1.SharedSpaceNodeUnregistered && rec.Reason == ReasonRegistrationLost {
			// The node found its key gone from its path. A key still
			// listed is a registration left behind under another port:
			// it goes, and the node gets the next epoch.
			if slices.Contains(keys, key) {
				err = dev.PreemptAbort(own, key)
				if err != nil && !errors.Is(err, reservation.ErrConflict) {
					return fmt.Errorf("preempt the stale key %s of %s: %w", reservation.FormatKey(key), rec.Node, err)
				}
			}

			next := rec
			next.KeyEpoch, next.Reason = rec.KeyEpoch+1, ""
			_, err = c.transition(ctx, rec.Node, rec, next)

			return err
		}
	}

	return nil
}

// stillAbsent reads the keys again: a node that registered between the
// first read and the read of its entry is not taken for a lost one.
func (c *Coordinator) stillAbsent(dev reservation.Device, key uint64) bool {
	keys, err := dev.ReadKeys()

	return err == nil && !slices.Contains(keys, key)
}

// ReasonRegistrationLost is what a satellite writes into its entry when
// its check finds its key not registered and no fence recorded (D44).
const ReasonRegistrationLost = "RegistrationLost: the node's key is not registered through its current path"

// evidence reads, directly from the API server, the statements that a
// node is dead (9.2): the out-of-service taint on its Kubernetes Node, or
// blockstor's Node object gone. Deleting the Kubernetes Node is not one.
func (c *Coordinator) evidence(ctx context.Context, node string) (string, error) {
	reader := c.reader()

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

// fence is D45: the decision is written first, then the key preempted.
func (c *Coordinator) fence(ctx context.Context, dev reservation.Device, own uint64,
	rec crdv1alpha1.SharedSpaceNodeReservation, evidence string,
) error {
	next := rec
	next.State, next.Preempted, next.Reason = crdv1alpha1.SharedSpaceNodeFenced, false, evidence

	moved, err := c.transition(ctx, rec.Node, rec, next)
	if err != nil || !moved {
		return err
	}

	c.cfg.Log.Info("fencing a node of the shared space", "space", c.cfg.SpaceID, "node", rec.Node, "evidence", evidence)

	return c.completeFence(ctx, dev, own, next)
}

// completeFence preempts the key of a Fenced entry and verifies the
// result: the key gone, the coordinator's own present, the reservation
// held. Only then the entry is marked preempted and an Event emitted.
// It is idempotent, so a successor repeats a fence its predecessor left
// half done.
func (c *Coordinator) completeFence(ctx context.Context, dev reservation.Device, own uint64, rec crdv1alpha1.SharedSpaceNodeReservation) error {
	key := reservation.Key(rec.Node, rec.KeyEpoch)

	keys, err := dev.ReadKeys()
	if err != nil {
		return fmt.Errorf("read the keys: %w", err)
	}

	if slices.Contains(keys, key) {
		err = dev.PreemptAbort(own, key)
		if err != nil {
			return fmt.Errorf("preempt %s of %s: %w", reservation.FormatKey(key), rec.Node, err)
		}

		keys, err = dev.ReadKeys()
		if err != nil {
			return fmt.Errorf("read the keys: %w", err)
		}
	}

	rsv, err := dev.ReadReservation()
	if err != nil {
		return fmt.Errorf("read the reservation: %w", err)
	}

	if !rsv.Held {
		err = dev.Reserve(own)
		if err != nil {
			return fmt.Errorf("take the reservation: %w", err)
		}
	}

	if slices.Contains(keys, key) || !slices.Contains(keys, own) {
		return fmt.Errorf("the preempt of %s did not take: keys %v", rec.Node, keys) //nolint:err113 // a device answer
	}

	next := rec
	next.Preempted = true

	moved, err := c.transition(ctx, rec.Node, rec, next)
	if err != nil || !moved {
		return err
	}

	c.event(ctx, corev1.EventTypeWarning, fmt.Sprintf("node %s fenced: its reservation key %s was preempted (%s); "+
		"its volumes of this space may now be attached on other nodes", rec.Node, reservation.FormatKey(key), rec.Reason))

	return nil
}

// admitAgain is D49: a fenced node that is back, untainted, online and
// holds nothing of the space gets Unregistered under the next epoch.
func (c *Coordinator) admitAgain(ctx context.Context, rec crdv1alpha1.SharedSpaceNodeReservation, m membership) error {
	if m.named[naming.Key(rec.Node)] || !m.isMember(rec.Node) {
		return nil
	}

	evidence, err := c.evidence(ctx, rec.Node)
	if err != nil || evidence != "" {
		return err
	}

	var bn crdv1alpha1.Node

	err = c.reader().Get(ctx, client.ObjectKey{Name: naming.Key(rec.Node)}, &bn)
	if err != nil || bn.Status.ConnectionStatus != crdv1alpha1.NodeConnectionStatusOnline {
		return client.IgnoreNotFound(err) //nolint:wrapcheck // the client's error
	}

	_, space, _, err := c.entry(ctx, rec.Node)
	if err != nil || naming.Same(space.Status.Coordinator.Node, rec.Node) {
		return err
	}

	next := rec
	next.State, next.KeyEpoch, next.Preempted, next.Reason = crdv1alpha1.SharedSpaceNodeUnregistered, rec.KeyEpoch+1, false, ""

	_, err = c.transition(ctx, rec.Node, rec, next)

	return err
}

// preemptStale removes keys of blockstor's layout that are not the
// current key of a node that may hold one: older epochs, fenced nodes,
// nodes no longer in the space. Keys of another layout are left alone.
func (c *Coordinator) preemptStale(dev reservation.Device, own uint64, keys []uint64, space *crdv1alpha1.SharedSpace) error {
	current := map[uint64]bool{own: true}

	for _, e := range space.Status.Reservations.Nodes {
		if e.State != crdv1alpha1.SharedSpaceNodeFenced {
			current[reservation.Key(e.Node, e.KeyEpoch)] = true
		}
	}

	var errs []error

	for _, key := range keys {
		if !reservation.Ours(key) || current[key] {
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

// event emits an Event on the space.
func (c *Coordinator) event(ctx context.Context, kind, note string) {
	if c.cfg.Events == nil {
		return
	}

	var space crdv1alpha1.SharedSpace

	err := c.cfg.Client.Get(ctx, client.ObjectKey{Name: c.cfg.SpaceID}, &space)
	if err != nil {
		return
	}

	c.cfg.Events.Eventf(&space, nil, kind, EventNodeFenced, "Preempt", "%s", note)
}

// fencePrevious is 9.5: on a space with reservations, the holder of the
// Lease fences a previous coordinator that went away without stepping
// down, once there is evidence about it. The controller then clears
// coordinator.node, and the claim succeeds.
func (c *Coordinator) fencePrevious(ctx context.Context, previous string, devs []string) error {
	if c.cfg.Reservations == nil || len(devs) != 1 {
		return nil
	}

	rec, space, ok, err := c.entry(ctx, previous)
	if err != nil || !ok || space.Status.Reservations.State != crdv1alpha1.SharedSpaceReservationsEnabled ||
		space.Spec.Reservations == crdv1alpha1.SharedSpaceReservationsDisabled {
		return err
	}

	dev, err := c.cfg.Reservations.Open(devs[0])
	if err != nil {
		return fmt.Errorf("open %s: %w", devs[0], err)
	}
	defer func() { _ = dev.Close() }()

	own, err := c.registerOwn(ctx, dev)
	if err != nil {
		return err
	}

	if rec.State == crdv1alpha1.SharedSpaceNodeFenced {
		if rec.Preempted {
			return nil
		}

		return c.completeFence(ctx, dev, own, rec)
	}

	evidence, err := c.evidence(ctx, previous)
	if err != nil || evidence == "" {
		return err
	}

	return c.fence(ctx, dev, own, rec, evidence)
}
