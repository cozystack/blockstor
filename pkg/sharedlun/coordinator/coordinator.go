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

// Package coordinator is the metadata coordinator of a shared space
// (docs/shared-lun.md, section 5): the one satellite that writes the
// volume group's metadata, elected by a Lease, allowed to write only on
// evidence about its predecessor, bounded by its own deadline, and
// checking before every write that nobody else wrote.
package coordinator

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/go-logr/logr"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/events"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/naming"
	"github.com/cozystack/blockstor/pkg/sharedlun/attach"
	"github.com/cozystack/blockstor/pkg/sharedlun/reservation"
	"github.com/cozystack/blockstor/pkg/sharedlun/thin"
	"github.com/cozystack/blockstor/pkg/sharedlun/vg"
)

// Errors of a refused metadata command.
var (
	// ErrDeadline: less than a command timeout is left on the holder's
	// own timer, so the command could outlive the role.
	ErrDeadline = errors.New("the coordinator's deadline does not leave room for a metadata command")
	// ErrMetadataInconsistent: the on-disk metadata is not what the last
	// coordinator wrote. Nothing is written until it is restored.
	ErrMetadataInconsistent = errors.New("the volume group's metadata differs from what the coordinator recorded")
	// ErrTermEnded: the term ended while a command ran; the rest of the
	// operation is the next coordinator's.
	ErrTermEnded = errors.New("the coordinator's term ended")
	// ErrNotRecorded: the metadata a command produced could not be
	// recorded in the space, because status.coordinator does not name
	// this node. The space keeps the previous record; this node's own
	// write is kept as pending and recorded once it can prove it (5.2).
	ErrNotRecorded = errors.New("the metadata was not recorded: status.coordinator does not name this node")
	// ErrCoordinatorTaken: status.coordinator names another node while
	// this one holds the Lease; nothing is written.
	ErrCoordinatorTaken = errors.New("status.coordinator names another node")
	// ErrRecordPending: the on-disk metadata is this node's own write,
	// proven by its pending note, and the space refused its record so
	// far. Nothing else is written until it is recorded (D58).
	ErrRecordPending = errors.New("this coordinator's own write is not recorded yet")
)

// DeviceResolver finds the devices of a space's PVs on this node (D8).
type DeviceResolver interface {
	Resolve(ctx context.Context, pvUUIDs []string) ([]string, error)
}

// DefaultBackupDir is where the coordinator keeps the metadata copies
// of 5.2, one directory per space.
const DefaultBackupDir = "/var/lib/blockstor/shared"

// DefaultKeep is how many metadata copies a node keeps per space.
const DefaultKeep = 20

// Config is what a coordinator of one space needs.
type Config struct {
	// Node is this satellite's node name.
	Node string
	// SpaceID is the shared space.
	SpaceID string
	// Client reads and writes the SharedSpace and SharedVolume objects.
	Client client.Client
	// LVM runs the commands on the volume group.
	LVM vg.LVM
	// Devices resolves the LUN's devices on this node.
	Devices DeviceResolver
	// BackupDir is the root of the metadata copies; empty means
	// DefaultBackupDir.
	BackupDir string
	// Keep is how many copies are kept; zero means DefaultKeep.
	Keep int
	// Timings are D10's.
	Timings Timings
	// Images formats the qcow2 image of a new thin volume, in the
	// blockstor-qsd pod of this node (7.1); nil means thin volumes are
	// not created here.
	Images Images
	// Log is the coordinator's logger.
	Log logr.Logger
	// Reservations opens the LUN's device for its persistent
	// reservation (section 9); nil leaves reservations alone.
	Reservations reservation.Opener
	// Reader reads the evidence about a node directly from the API
	// server; nil reads through Client.
	Reader client.Reader
	// Events records the preempts on the SharedSpace; nil records none.
	Events events.EventRecorder
}

// Images formats qcow2 images (pkg/qsd/client).
type Images interface {
	Format(ctx context.Context, path string, virtualBytes int64) error
}

// Coordinator is one term of one node as coordinator of one space: it
// starts when the node acquires the Lease and ends when it loses it.
type Coordinator struct {
	cfg      Config
	deadline *Deadline
	// backedUp is set once the metadata was copied after taking over.
	backedUp bool
	// unfitSince is when this term was first found unfit, zero while it
	// is fit; steppedDown says the term ended for it.
	unfitSince  time.Time
	steppedDown bool
	// unsupportedDevice is set by a pass that found this node's device
	// one reservation commands are not sent through.
	unsupportedDevice bool
	// senseProbes counts the probes in a row that met reservation.ErrSense.
	senseProbes int
	// settling holds, per node, when its keys were last found preempted
	// at which epoch, until the fence is recorded (D52).
	settling map[string]settle
	// device is the device the reservation commands of this pass go
	// through, for the log.
	device string
	// now replaces time.Now in tests.
	now func() time.Time
	// orphanSince is when each LV of the phase-3 kind was first found
	// named by nothing (S31).
	orphanSince map[string]time.Time
	// rotationAsked says this term asked for a key rotation of its node,
	// and passesSinceRotation counts the passes since (KeyRotationPasses).
	rotationAsked       bool
	passesSinceRotation int
}

// settle is a verified preempt waiting to be recorded.
type settle struct {
	at    time.Time
	epoch int64
}

// SteppedDown reports whether the term ended because this node was unfit
// to coordinate (M1 of review r4); the elector then holds off.
func (c *Coordinator) SteppedDown() bool { return c.steppedDown }

// New returns a coordinator whose commands are bounded by deadline.
func New(cfg *Config, deadline *Deadline) *Coordinator {
	if cfg.BackupDir == "" {
		cfg.BackupDir = DefaultBackupDir
	}

	if cfg.Keep == 0 {
		cfg.Keep = DefaultKeep
	}

	return &Coordinator{cfg: *cfg, deadline: deadline}
}

// Lead runs the term: it waits until it may write (D30), then reconciles
// the space every resync until ctx ends, and steps down. It returns only
// after its last command returned, so a step-down never clears the field
// while a command of this node may still be running. A coordinator that
// finds itself fenced, or evidence against its node, stops without
// clearing coordinator.node: the field is cleared by the controller once
// its keys were preempted (9.5, M5 of review r1).
func (c *Coordinator) Lead(ctx context.Context) {
	if !c.takeOver(ctx) {
		return
	}

	fenced := false

	defer func() { //nolint:contextcheck // the step-down outlives the term's cancelled ctx
		if !fenced {
			c.stepDown()
		}
	}()

	ticker := time.NewTicker(c.cfg.Timings.Resync)
	defer ticker.Stop()

	for {
		err := c.pass(ctx)
		if errors.Is(err, ErrFencedSelf) {
			c.cfg.Log.Info("fenced on the shared space; stopping without stepping down", "space", c.cfg.SpaceID)

			fenced = true

			return
		}

		if err != nil && ctx.Err() == nil {
			c.cfg.Log.Info("shared space pass failed", "space", c.cfg.SpaceID, "err", err)
		}

		if c.stepDownDue(ctx) {
			c.steppedDown = true

			return
		}

		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// stepDownDue reports whether the term has been unfit for StepDownAfter:
// a term won is kept only while the node could have stood for it.
func (c *Coordinator) stepDownDue(ctx context.Context) bool {
	reason := c.unfit(ctx)
	if reason == "" {
		c.unfitSince = time.Time{}

		return false
	}

	if c.unfitSince.IsZero() {
		c.unfitSince = c.clock()
	}

	if c.clock().Sub(c.unfitSince) < c.cfg.Timings.stepDownAfter() {
		return false
	}

	c.cfg.Log.Info("stepping down as coordinator", "space", c.cfg.SpaceID, "reason", reason)

	return true
}

// unfit says why this node should not coordinate the space now: on a
// space whose reservation is enforced its key is not registered, so it
// can neither fence nor take the reservation again, and the other nodes
// may be waiting for it (9.5). "" when it is fit.
func (c *Coordinator) unfit(ctx context.Context) string {
	if c.cfg.Reservations == nil {
		return ""
	}

	var space crdv1alpha1.SharedSpace

	err := c.cfg.Client.Get(ctx, client.ObjectKey{Name: c.cfg.SpaceID}, &space)
	if err != nil {
		return ""
	}

	if !attach.Enforced(&space) {
		if c.unsupportedDevice && space.Spec.Reservations != crdv1alpha1.SharedSpaceReservationsDisabled {
			if other := c.betterCandidate(ctx, &space); other != "" {
				return "reservation commands are not sent through its device, and node " + other + " can coordinate"
			}
		}

		return ""
	}

	err = attach.Registered(&space, c.cfg.Node)
	if err != nil {
		return "its key is not registered on a space whose reservation is enforced: " + err.Error()
	}

	return ""
}

// betterCandidate names a member that is not fenced, reports no device
// that reservation commands are refused on, and is ONLINE: a node that
// can probe and fence where this one cannot.
func (c *Coordinator) betterCandidate(ctx context.Context, space *crdv1alpha1.SharedSpace) string {
	for _, m := range space.Spec.Members {
		if naming.Same(m.Node, c.cfg.Node) || m.Fenced {
			continue
		}

		if seen, ok := attach.Observed(space, m.Node); ok && reservation.DeviceUnsupported(seen.Reason) {
			continue
		}

		var node crdv1alpha1.Node

		err := c.reader().Get(ctx, client.ObjectKey{Name: naming.Key(m.Node)}, &node)
		if err == nil && node.Status.ConnectionStatus == crdv1alpha1.NodeConnectionStatusOnline {
			return m.Node
		}
	}

	return ""
}

// takeOver is D30: a new holder writes only when coordinator.node is empty
// or names itself. Otherwise the previous coordinator went away without
// stepping down, and may have a command in flight; the field is cleared by
// fence evidence or by that node itself once it is back and idle. Until
// then the space's metadata is frozen. It reports false when ctx ended
// first.
func (c *Coordinator) takeOver(ctx context.Context) bool {
	for {
		claimed, previous, err := c.claim(ctx)
		if err != nil && ctx.Err() == nil {
			c.cfg.Log.Info("claim the shared space", "space", c.cfg.SpaceID, "err", err)
		}

		if claimed {
			return true
		}

		if previous != "" {
			err = c.fencePrevious(ctx, previous, c.spaceDevices(ctx))
			if err != nil && ctx.Err() == nil {
				c.cfg.Log.Info("fence the previous coordinator", "space", c.cfg.SpaceID, "node", previous, "err", err)
			}

			c.setCondition(ctx, crdv1alpha1.SharedSpaceConditionCoordinatorReady, metav1.ConditionFalse,
				"WaitingForPrevious", fmt.Sprintf("node %s coordinated this space and did not step down; "+
					"metadata is frozen until it is back and idle or fenced (docs/shared-lun.md 5.2, 9.5)", previous))
		}

		select {
		case <-ctx.Done():
			return false
		case <-time.After(c.cfg.Timings.RetryPeriod):
		}
	}
}

// claim writes this node into coordinator.node when the field is empty or
// already names it. It returns the node that holds the field otherwise.
func (c *Coordinator) claim(ctx context.Context) (bool, string, error) {
	claimed := false
	previous := ""

	err := c.updateSpace(ctx, func(space *crdv1alpha1.SharedSpace) bool {
		holder := space.Status.Coordinator.Node
		if holder != "" && !naming.Same(holder, c.cfg.Node) {
			previous = holder

			return false
		}

		claimed = true
		now := metav1.Now()
		space.Status.Coordinator = crdv1alpha1.SharedSpaceCoordinator{Node: c.cfg.Node, Since: &now}

		return true
	})

	return claimed && err == nil, previous, err
}

// reassert writes this node into coordinator.node again when the field is
// empty while this node holds the Lease, as claim did at the start of the
// term. A field that names another node stops the pass: two nodes think
// they coordinate, and nothing may be written. The controller empties the
// field on purpose when it fences this node (9.2), so a node fenced in
// its member or with evidence against it never writes it back: it stops,
// as a fenced coordinator does, with ErrFencedSelf.
func (c *Coordinator) reassert(ctx context.Context, space *crdv1alpha1.SharedSpace) error {
	if naming.Same(space.Status.Coordinator.Node, c.cfg.Node) {
		return nil
	}

	if member, ok := attach.Member(space, c.cfg.Node); ok && member.Fenced {
		return fmt.Errorf("%w: coordinator.node was cleared by its fence", ErrFencedSelf)
	}

	evidence, err := c.evidence(ctx, c.cfg.Node)
	if err != nil {
		return err
	}

	if evidence != "" {
		return fmt.Errorf("%w: coordinator.node was cleared, and %s", ErrFencedSelf, evidence)
	}

	var other string

	err = c.updateSpace(ctx, func(fresh *crdv1alpha1.SharedSpace) bool {
		switch holder := fresh.Status.Coordinator.Node; {
		case naming.Same(holder, c.cfg.Node):
			return false
		case holder != "":
			other = holder

			return false
		}

		now := metav1.Now()
		fresh.Status.Coordinator = crdv1alpha1.SharedSpaceCoordinator{Node: c.cfg.Node, Since: &now}

		return true
	})
	if err != nil {
		return fmt.Errorf("re-assert coordinator.node: %w", err)
	}

	if other != "" {
		return fmt.Errorf("%w: %s, while %s holds the Lease", ErrCoordinatorTaken, other, c.cfg.Node)
	}

	c.cfg.Log.Info("coordinator.node was empty while this node holds the Lease; written again", "space", c.cfg.SpaceID)
	space.Status.Coordinator.Node = c.cfg.Node

	return nil
}

// writesHeld says in CoordinatorReady that this node coordinates and
// holds metadata writes back, with MetadataConsistent's reason, so a stop
// is not read as a takeover in progress.
func (c *Coordinator) writesHeld(ctx context.Context) {
	var space crdv1alpha1.SharedSpace

	err := c.cfg.Client.Get(ctx, client.ObjectKey{Name: c.cfg.SpaceID}, &space)
	if err != nil {
		return
	}

	cond, held := heldBack(&space)
	if !held {
		return
	}

	c.setCondition(ctx, crdv1alpha1.SharedSpaceConditionCoordinatorReady, metav1.ConditionFalse, cond.Reason,
		c.cfg.Node+" coordinates this space and holds metadata writes back: see MetadataConsistent")
}

// stepDown clears coordinator.node, the last act of a clean term. It runs
// after the term's last command returned; the Lease is released after it.
func (c *Coordinator) stepDown() {
	ctx, cancel := context.WithTimeout(context.Background(), c.cfg.Timings.RenewDeadline)
	defer cancel()

	err := c.updateSpace(ctx, func(space *crdv1alpha1.SharedSpace) bool {
		if !naming.Same(space.Status.Coordinator.Node, c.cfg.Node) {
			return false
		}

		space.Status.Coordinator = crdv1alpha1.SharedSpaceCoordinator{}
		meta.SetStatusCondition(&space.Status.Conditions, metav1.Condition{
			Type: crdv1alpha1.SharedSpaceConditionCoordinatorReady, Status: metav1.ConditionFalse,
			Reason: "SteppedDown", Message: c.cfg.Node + " stepped down",
		})

		return true
	})
	if err != nil {
		c.cfg.Log.Info("step down", "space", c.cfg.SpaceID, "err", err)
	}
}

// pass reconciles the space once.
func (c *Coordinator) pass(ctx context.Context) error {
	var space crdv1alpha1.SharedSpace

	err := c.cfg.Client.Get(ctx, client.ObjectKey{Name: c.cfg.SpaceID}, &space)
	if err != nil {
		return client.IgnoreNotFound(err) //nolint:wrapcheck // the client's error
	}

	// D55: blockstor never creates the volume group; until a node adopted
	// the one the operator made, there is nothing to coordinate.
	if space.Status.VGUUID == "" {
		return nil
	}

	// docs/storage-pool-lost.md 4.2: nothing is read or written on a lost
	// space's LUN, its metadata included; the controller releases its
	// volumes once no node maps them.
	if space.Spec.Lost != nil {
		c.setCondition(ctx, crdv1alpha1.SharedSpaceConditionCoordinatorReady, metav1.ConditionFalse,
			"StorageLost", "the space was declared lost; nothing is written to it")

		return nil
	}

	devs, err := c.cfg.Devices.Resolve(ctx, space.Status.PVUUIDs)
	if err != nil {
		c.setCondition(ctx, crdv1alpha1.SharedSpaceConditionCoordinatorReady, metav1.ConditionFalse,
			"DevicesNotFound", err.Error())

		return fmt.Errorf("resolve the devices of %s: %w", space.Name, err)
	}

	// The term's claim is re-asserted before anything is written: a status
	// that lost coordinator.node (an older CRD schema applied mid-term
	// prunes it) would otherwise refuse the record of the next write, and
	// the pass after would take the coordinator's own write for a foreign
	// one (B7).
	err = c.reassert(ctx, &space)
	if err != nil {
		c.setCondition(ctx, crdv1alpha1.SharedSpaceConditionCoordinatorReady, metav1.ConditionFalse,
			"CoordinatorField", err.Error())

		return err
	}

	// The probe of D47 runs here, on the existing VG's device, the first
	// time; afterwards a coordinator whose own key is not registered
	// cannot write on a space with reservations, and one that was fenced
	// stops (9.5). The space counts as enforced on the spec too: a status
	// that lost Enabled must not let the pass write (m14 of the holistic
	// review r1).
	err = c.reservations(ctx, &space, devs)
	if err != nil {
		c.setCondition(ctx, crdv1alpha1.SharedSpaceConditionCoordinatorReady, metav1.ConditionFalse,
			"Reservations", err.Error())

		if errors.Is(err, ErrFencedSelf) || attach.Enforced(&space) {
			return fmt.Errorf("persistent reservations of %s: %w", space.Name, err)
		}

		c.cfg.Log.Info("persistent reservations", "space", space.Name, "err", err)
	}

	ok, err := c.consistent(ctx, &space, devs)
	if !ok || err != nil {
		c.writesHeld(ctx)

		return err
	}

	c.setCondition(ctx, crdv1alpha1.SharedSpaceConditionCoordinatorReady, metav1.ConditionTrue,
		"Coordinating", c.cfg.Node+" coordinates this space")

	return c.reconcile(ctx, &space, devs)
}

// reconcile brings the space's volumes and layers in line with their
// objects and writes its capacity. Layers wait while the metadata is
// inconsistent or a deadline passed.
func (c *Coordinator) reconcile(ctx context.Context, space *crdv1alpha1.SharedSpace, devs []string) error {
	open, err := c.reconcileVolumes(ctx, space, devs)
	if errors.Is(err, ErrMetadataInconsistent) || errors.Is(err, ErrDeadline) {
		return errors.Join(err, c.capacity(ctx, space, devs, open))
	}

	err = errors.Join(err, c.reconcileLayers(ctx, space, devs))

	return errors.Join(err, c.capacity(ctx, space, devs, open))
}

// spaceDevices resolves the space's devices, or none.
func (c *Coordinator) spaceDevices(ctx context.Context) []string {
	var space crdv1alpha1.SharedSpace

	err := c.cfg.Client.Get(ctx, client.ObjectKey{Name: c.cfg.SpaceID}, &space)
	if err != nil || len(space.Status.PVUUIDs) == 0 {
		return nil
	}

	devs, err := c.cfg.Devices.Resolve(ctx, space.Status.PVUUIDs)
	if err != nil {
		return nil
	}

	return devs
}

// capacity writes the volume group's size and free space into the space:
// the number the placer reads for every pool of it (4.4). openKib is
// what the growth requests of the space's qcow2 volumes still lack after
// this pass; more of it than the VG has free is GrowthStarved (10). A
// volume group smaller than the smallest qcow2 volume's first LV is
// Qcow2PolicyFits False, with a Warning Event when it turns so, on a
// space that has a qcow2 pool.
func (c *Coordinator) capacity(ctx context.Context, space *crdv1alpha1.SharedSpace, devs []string, openKib int64) error {
	info, err := c.cfg.LVM.ReadVG(ctx, space.Spec.VGName, devs)
	if err != nil {
		return fmt.Errorf("read volume group %s: %w", space.Spec.VGName, err)
	}

	fits, err := c.policyFits(ctx, space, info)
	if err != nil {
		return err
	}

	starved := starvedCondition(openKib, info)

	if sameCondition(space, &starved) && keptCondition(space, crdv1alpha1.SharedSpaceConditionQcow2PolicyFits, fits) &&
		space.Status.TotalCapacity == info.SizeKib && space.Status.FreeCapacity == info.FreeKib {
		return nil
	}

	return c.updateSpace(ctx, func(fresh *crdv1alpha1.SharedSpace) bool {
		changed := meta.SetStatusCondition(&fresh.Status.Conditions, starved)
		changed = setOrDrop(&fresh.Status.Conditions, crdv1alpha1.SharedSpaceConditionQcow2PolicyFits, fits) || changed

		if fresh.Status.TotalCapacity == info.SizeKib && fresh.Status.FreeCapacity == info.FreeKib &&
			fresh.Status.ExtentSizeKib == info.ExtentSizeKib {
			return changed
		}

		fresh.Status.TotalCapacity = info.SizeKib
		fresh.Status.FreeCapacity = info.FreeKib
		fresh.Status.ExtentSizeKib = info.ExtentSizeKib

		return true
	})
}

// starvedCondition is GrowthStarved: openKib is what the growth requests
// of the space's qcow2 volumes still lack (10).
func starvedCondition(openKib int64, info vg.Info) metav1.Condition {
	starved := metav1.Condition{
		Type: crdv1alpha1.SharedSpaceConditionGrowthStarved, Status: metav1.ConditionFalse, Reason: "Enough",
		Message: "the volume group has room for every open growth request",
	}

	if openKib > info.FreeKib {
		starved.Status, starved.Reason = metav1.ConditionTrue, "FreeBelowRequests"
		starved.Message = fmt.Sprintf("qcow2 volumes ask for %d KiB more, the volume group has %d KiB free",
			openKib, info.FreeKib)
	}

	return starved
}

// policyFits is the space's Qcow2PolicyFits condition, nil when the
// space has no qcow2 pool; a Warning Event goes out when it turns False.
func (c *Coordinator) policyFits(ctx context.Context, space *crdv1alpha1.SharedSpace, info vg.Info) (*metav1.Condition, error) {
	qcow2, err := c.hasQcow2Pool(ctx)
	if err != nil || !qcow2 {
		return nil, err
	}

	fits := qcow2Fits(&space.Spec.Qcow2, info)

	cur := meta.FindStatusCondition(space.Status.Conditions, fits.Type)
	if fits.Status == metav1.ConditionFalse && (cur == nil || cur.Status != metav1.ConditionFalse) {
		c.event(ctx, fits.Reason, "Capacity", fits.Message)
	}

	return &fits, nil
}

// keptCondition reports whether the space carries cond as it is, or
// carries no condition of the type when cond is nil.
func keptCondition(space *crdv1alpha1.SharedSpace, condType string, cond *metav1.Condition) bool {
	if cond == nil {
		return meta.FindStatusCondition(space.Status.Conditions, condType) == nil
	}

	return sameCondition(space, cond)
}

// setOrDrop sets cond, or removes the condition of the type when cond is
// nil, and reports a change.
func setOrDrop(conds *[]metav1.Condition, condType string, cond *metav1.Condition) bool {
	if cond == nil {
		return meta.RemoveStatusCondition(conds, condType)
	}

	return meta.SetStatusCondition(conds, *cond)
}

// hasQcow2Pool reports whether a SHARED_LVM_QCOW2 pool is in the space:
// only then is the qcow2 policy's fit a question.
func (c *Coordinator) hasQcow2Pool(ctx context.Context) (bool, error) {
	var pools crdv1alpha1.StoragePoolList

	err := c.reader().List(ctx, &pools)
	if err != nil {
		return false, fmt.Errorf("list storage pools: %w", err)
	}

	for i := range pools.Items {
		spec := &pools.Items[i].Spec
		if spec.SharedSpaceID == c.cfg.SpaceID && spec.ProviderKind == poolKindQcow2 {
			return true, nil
		}
	}

	return false, nil
}

// poolKindQcow2 is the provider kind of a qcow2 pool of a shared space.
const poolKindQcow2 = "SHARED_LVM_QCOW2"

// sameCondition reports whether the space already carries cond as it is.
func sameCondition(space *crdv1alpha1.SharedSpace, cond *metav1.Condition) bool {
	cur := meta.FindStatusCondition(space.Status.Conditions, cond.Type)

	return cur != nil && cur.Status == cond.Status && cur.Reason == cond.Reason && cur.Message == cond.Message
}

// qcow2Fits is the Qcow2PolicyFits condition of a volume group: whether
// the LV the smallest qcow2 volume starts with under spec.qcow2, one
// extent of virtual size, fits into it at all (docs/shared-lun-qcow2.md
// 4.2, 4.3). That LV is never below suspendBelowMiB, which the cap keeps
// as headroom so that lack of space pauses a volume and never fails a
// write; the policy is not shrunk to fit the volume group.
func qcow2Fits(spec *crdv1alpha1.SharedSpaceQcow2, info vg.Info) metav1.Condition {
	extent := max(info.ExtentSizeKib, minExtentKib)
	initial, _ := thin.Sizes(spec, info.ExtentSizeKib, extent)

	if initial <= info.SizeKib {
		return metav1.Condition{
			Type: crdv1alpha1.SharedSpaceConditionQcow2PolicyFits, Status: metav1.ConditionTrue, Reason: "Fits",
			Message: fmt.Sprintf("the smallest qcow2 volume starts with an LV of %d KiB; the volume group has %d KiB",
				initial, info.SizeKib),
		}
	}

	return metav1.Condition{
		Type: crdv1alpha1.SharedSpaceConditionQcow2PolicyFits, Status: metav1.ConditionFalse, Reason: "PolicyLargerThanSpace",
		Message: fmt.Sprintf("the smallest qcow2 volume starts with an LV of %d KiB under spec.qcow2, the volume group "+
			"has %d KiB: no qcow2 volume fits. The LV keeps suspendBelowMiB of headroom, so that lack of space "+
			"pauses a volume and never fails a write; use a larger LUN, or a lower suspendBelowMiB, which must "+
			"still hold what the device's queues can have in flight", initial, info.SizeKib),
	}
}

// minExtentKib is LVM's default extent, for a volume group that did not
// report one.
const minExtentKib = 4 << 10

// updateSpace applies mutate to a fresh copy of the space's status and
// writes it when mutate reports a change, retrying on conflict.
func (c *Coordinator) updateSpace(ctx context.Context, mutate func(*crdv1alpha1.SharedSpace) bool) error {
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var space crdv1alpha1.SharedSpace

		err := c.cfg.Client.Get(ctx, client.ObjectKey{Name: c.cfg.SpaceID}, &space)
		if err != nil {
			return err //nolint:wrapcheck // wrapped below
		}

		if !mutate(&space) {
			return nil
		}

		return c.cfg.Client.Status().Update(ctx, &space)
	})
	if err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("update the status of shared space %s: %w", c.cfg.SpaceID, err)
	}

	return nil
}

// setCondition writes one condition of the space.
func (c *Coordinator) setCondition(ctx context.Context, kind string, status metav1.ConditionStatus, reason, message string) {
	err := c.updateSpace(ctx, func(space *crdv1alpha1.SharedSpace) bool {
		return meta.SetStatusCondition(&space.Status.Conditions, metav1.Condition{
			Type: kind, Status: status, Reason: reason, Message: message,
		})
	})
	if err != nil {
		c.cfg.Log.Info("set condition", "space", c.cfg.SpaceID, "condition", kind, "err", err)
	}
}

func (c *Coordinator) clock() time.Time {
	if c.now != nil {
		return c.now()
	}

	return time.Now()
}
