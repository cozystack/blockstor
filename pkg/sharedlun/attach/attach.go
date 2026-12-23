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

// Package attach is the gate of a shared volume (docs/shared-lun.md 6.1,
// 8.1, 8.2 and 9.2): which write to SharedVolume.spec.attach a
// make-available, an unmake-available, a confirmation or a fencing
// statement makes, and what a node may do with the LV under a given
// attach value. It holds no I/O: the REST server, the native CLI, the
// controller and the satellite call it with what they read, so every
// door leads to the same rules.
package attach

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/naming"
	"github.com/cozystack/blockstor/pkg/sharedlun/reservation"
)

// Report is what one node's attachment of a definition says about one
// volume, together with what the API knows about the node.
type Report struct {
	// Node is the node's name.
	Node string
	// Online is true when the node's satellite is ONLINE. Anything else,
	// an unknown state included, is not online (rule 4).
	Online bool
	// Present is true when the node has a Resource of the definition.
	Present bool
	// Deleting is true when that Resource is being deleted.
	Deleting bool
	// NodeExists is false once blockstor's Node object of that name is
	// gone.
	NodeExists bool
	// InUse is the Resource's status.inUse: the open count of the node's
	// device.
	InUse bool
	// Shared is the node's report about this volume; nil when it has
	// written none.
	Shared *v1alpha1.ResourceSharedStatus
	// Unconfirmed is true when the volume's space fences with a
	// persistent reservation and the node's key was not verified
	// preempted (D45): the node may still write, so the absence of its
	// Resource is no release.
	Unconfirmed bool
}

// Reports are the reports of a definition's attachments of one volume,
// by node. A node without an entry has no Resource of the definition and
// is not online; its Node object is taken to exist.
type Reports map[string]Report

// Lookup returns the report of node, matching names without regard to
// case, as node names are matched everywhere (pkg/naming).
func (r Reports) Lookup(node string) (Report, bool) {
	for name, rep := range r {
		if naming.Same(name, node) {
			return rep, true
		}
	}

	// No Resource of the definition on the node. Whether the node
	// itself exists is not known here, so it is taken to exist: a
	// fenced entry is dropped only on a positive report that it is gone.
	return Report{Node: node, NodeExists: true}, false
}

// Refusal kinds: what the REST layer answers for each.
var (
	// ErrInUse: the volume is in use on another node and the call does
	// not ask for a second consumer, or the node itself still holds the
	// device open (FAIL_IN_USE).
	ErrInUse = errors.New("the volume is in use")
	// ErrNotFenced: a node that has the volume, or is letting go of it,
	// is not ONLINE. Nothing is attached elsewhere until it is fenced
	// (9.2, D22).
	ErrNotFenced = errors.New("a node that may still map the volume is not online and not fenced")
	// ErrNotRegistered: on a space with persistent reservations, the node
	// has no registered key, so its writes would be refused (D50).
	ErrNotRegistered = errors.New("the node's reservation key is not registered on the shared space's LUN")
	// ErrTwoActive: two nodes are already active (FAIL_EXISTS_LIVE_MIGRATE).
	ErrTwoActive = errors.New("the volume is already active on two nodes")
	// ErrSecondConsumer: a second consumer is not served for this volume
	// (FAIL_INVLD_LAYER_STACK).
	ErrSecondConsumer = errors.New("a second consumer of this volume is not served")
	// ErrStillReleasing: the node is still letting go of the volume after
	// an earlier detach; the call is retried once it has.
	ErrStillReleasing = errors.New("the node is still letting go of the volume")
	// ErrNotReady: the LV does not exist yet.
	ErrNotReady = errors.New("the volume is not created yet")
)

// Options are what a deployment allows beyond one active node.
type Options struct {
	// DualPrimary is the call's auto_manage_dual_primary: a second
	// consumer while the first is in use (8.1).
	DualPrimary bool
	// SecondConsumerRaw serves the second consumer of a raw volume
	// (stage 4).
	SecondConsumerRaw bool
	// SecondConsumerQcow2 serves the second consumer of a qcow2 volume
	// as a standby device (docs/shared-lun-qcow2.md 9).
	SecondConsumerQcow2 bool
	// ObservedSince is the epoch the caller asked the active node to
	// report under, after the call arrived; zero when it asked nothing.
	// A move of a qcow2 volume needs that node's report idle under it:
	// an idle report made before the call may predate the consumer that
	// opened the device since (MovableFrom).
	ObservedSince int64
}

// notCreated is why the volume's LV is not created yet, as the
// coordinator recorded it, for the error of an attach that waits.
func notCreated(vol *v1alpha1.SharedVolume) string {
	cond := meta.FindStatusCondition(vol.Status.Conditions, v1alpha1.SharedVolumeConditionCreated)
	if cond == nil || cond.Status != metav1.ConditionFalse {
		return ""
	}

	return fmt.Sprintf(" (%s: %s)", cond.Reason, cond.Message)
}

// Change is the outcome of a call: the attach value to write, and
// whether it differs from the current one.
type Change struct {
	Attach  v1alpha1.SharedVolumeAttach
	Changed bool
}

// MakeAvailable is the write a make-available or resource activate on
// node makes to vol (8.1, 8.2). It never writes on a refusal.
func MakeAvailable(vol *v1alpha1.SharedVolume, node string, reports Reports, opts Options) (Change, error) {
	cur := &vol.Spec.Attach
	same := Change{Attach: *cur.DeepCopy()}

	if vol.Status.Phase != v1alpha1.SharedVolumePhaseReady || !vol.DeletionTimestamp.IsZero() {
		return same, fmt.Errorf("%w: shared volume %s is %q%s", ErrNotReady, vol.Name, vol.Status.Phase, notCreated(vol))
	}

	err := blockedByUnfenced(cur, node, reports)
	if err != nil {
		return same, err
	}

	if InNodes(cur, node) {
		return same, nil
	}

	if Releasing(cur, node) {
		return same, fmt.Errorf("%w: node %s", ErrStillReleasing, node)
	}

	next := cur.DeepCopy()
	next.Epoch = cur.Epoch + 1
	qcow2 := vol.Spec.Format == v1alpha1.SharedVolumeFormatQcow2

	switch len(cur.Nodes) {
	case 0:
		next.Nodes = []string{node}
	case 1:
		err = besideOne(vol, next, node, reports, opts)
		if err != nil {
			return same, err
		}
	default:
		return same, fmt.Errorf("%w: nodes %v", ErrTwoActive, cur.Nodes)
	}

	if len(next.Releasing) > MaxReleasing {
		return same, fmt.Errorf("%w: %d nodes are letting go", ErrStillReleasing, len(next.Releasing))
	}

	if qcow2 && (next.WriterNode == "" || !slices.Contains(next.Nodes, next.WriterNode)) {
		next.WriterNode = node
	}

	return Change{Attach: *next, Changed: true}, nil
}

// MaxReleasing bounds attach.releasing, as the CRD does.
const MaxReleasing = 2

// secondConsumer decides the "in use elsewhere" row of 8.1.
func secondConsumer(vol *v1alpha1.SharedVolume, other string, opts Options) error {
	if !opts.DualPrimary {
		return fmt.Errorf("%w on node %s", ErrInUse, other)
	}

	served := opts.SecondConsumerRaw
	if vol.Spec.Format == v1alpha1.SharedVolumeFormatQcow2 {
		served = opts.SecondConsumerQcow2
	}

	if !served {
		return fmt.Errorf("%w: shared volume %s (%s) is in use on node %s", ErrSecondConsumer, vol.Name,
			vol.Spec.Format, other)
	}

	return nil
}

// besideOne writes into next the attach of node while one other node is
// active: a move of a qcow2 volume from an idle writer, otherwise node
// beside it.
func besideOne(vol *v1alpha1.SharedVolume, next *v1alpha1.SharedVolumeAttach, node string, reports Reports,
	opts Options,
) error {
	cur := &vol.Spec.Attach
	other := cur.Nodes[0]
	qcow2 := vol.Spec.Format == v1alpha1.SharedVolumeFormatQcow2

	if qcow2 && MovableFrom(cur, reports, other, opts.ObservedSince) {
		// A move: the idle node lets go, the new one waits for it.
		next.Nodes = []string{node}
		next.Releasing = append(withoutRelease(next.Releasing, other),
			v1alpha1.SharedVolumeRelease{Node: other, SinceEpoch: next.Epoch})

		return nil
	}

	// A thick LV is active on several nodes at once, so another node is
	// added and nobody is moved or released: only an unmake-available or
	// a delete releases a node, as in LINSTOR, which drops no replica
	// because another node asked. An idle report may be older than the
	// consumer that opened the device since, so it decides nothing here.
	if qcow2 || otherInUse(cur, reports, other) {
		err := secondConsumer(vol, other, opts)
		if err != nil {
			return err
		}
	}

	next.Nodes = []string{other, node}

	return nil
}

// MoveShaped reports whether a make-available of vol on node would move
// it, were the active node's last report taken at its word: a qcow2
// volume active on one other node, online and idle by that report. The
// door then asks that node for a report made after the call (D59).
func MoveShaped(vol *v1alpha1.SharedVolume, node string, reports Reports) bool {
	cur := &vol.Spec.Attach
	if vol.Spec.Format != v1alpha1.SharedVolumeFormatQcow2 || len(cur.Nodes) != 1 || InNodes(cur, node) ||
		Releasing(cur, node) {
		return false
	}

	other := cur.Nodes[0]
	rep, ok := reports.Lookup(other)

	return ok && rep.Online && !otherInUse(cur, reports, other)
}

// AskReport is the write that asks the active node of vol for a report
// made after the call: the epoch one higher, nothing else changed (6.1
// allows it). The node reports under it on its next pass.
func AskReport(vol *v1alpha1.SharedVolume) Change {
	next := vol.Spec.Attach.DeepCopy()
	next.Epoch++

	return Change{Attach: *next, Changed: true}
}

// MovableFrom reports whether node, the one active node of a volume with
// a single active node (qcow2), is idle by a report made after the call
// arrived: under observedSince, the epoch the caller asked it to report
// under, Active and not in use. A report older than the call, even one
// under the current epoch, may predate a consumer that opened the device
// since, so without it the node counts as in use.
func MovableFrom(cur *v1alpha1.SharedVolumeAttach, reports Reports, node string, observedSince int64) bool {
	if observedSince <= 0 || otherInUse(cur, reports, node) {
		return false
	}

	rep, _ := reports.Lookup(node)

	return rep.Shared.ObservedEpoch >= observedSince
}

// otherInUse reports whether node, active on the volume, may have the
// device open: it says so, or it has not yet reported Active under the
// current epoch. A report under an older epoch confirms nothing (6.1).
func otherInUse(cur *v1alpha1.SharedVolumeAttach, reports Reports, node string) bool {
	rep, ok := reports.Lookup(node)
	if !ok || rep.InUse || rep.Shared == nil {
		return true
	}

	return rep.Shared.ObservedEpoch < cur.Epoch || rep.Shared.State == v1alpha1.ResourceSharedStateActivating ||
		rep.Shared.State == v1alpha1.ResourceSharedStateDeactivating
}

// blockedByUnfenced is D22: a node other than target that is in nodes or
// releasing and is not online blocks every new activation.
func blockedByUnfenced(cur *v1alpha1.SharedVolumeAttach, target string, reports Reports) error {
	for _, node := range Holders(cur) {
		if naming.Same(node, target) {
			continue
		}

		rep, _ := reports.Lookup(node)
		if !rep.Online {
			return fmt.Errorf("%w: node %s (taint it node.kubernetes.io/out-of-service once it is powered "+
				"off, or run node lost; on a space with persistent reservations its key is preempted first, "+
				"on one without the statement is trusted as given)", ErrNotFenced, node)
		}
	}

	return nil
}

// UnmakeAvailable is the write an unmake-available or resource deactivate
// on node makes: the node moves from nodes to releasing (8.1). It is never
// refused (D54). The report's inUse may be up to one satellite poll old,
// and linstor-csi takes a refusal for success and never asks again, so a
// refused release after the consumer left would be lost. A node in
// releasing whose device is still open keeps its mapping until its holder
// closes it, then lets go (Decide); an offline node's entry keeps blocking
// until the node confirms or is fenced.
func UnmakeAvailable(vol *v1alpha1.SharedVolume, node string, _ Reports) (Change, error) {
	cur := &vol.Spec.Attach

	if !InNodes(cur, node) {
		return Change{Attach: *cur.DeepCopy()}, nil
	}

	return Change{Attach: release(cur, node), Changed: true}, nil
}

// release moves node from nodes to releasing, at the next epoch.
func release(cur *v1alpha1.SharedVolumeAttach, node string) v1alpha1.SharedVolumeAttach {
	node = spelled(cur, node)
	next := cur.DeepCopy()
	next.Epoch = cur.Epoch + 1
	next.Nodes = without(cur.Nodes, node)
	next.Releasing = append(withoutRelease(next.Releasing, node),
		v1alpha1.SharedVolumeRelease{Node: node, SinceEpoch: next.Epoch})

	if naming.Same(next.WriterNode, node) {
		next.WriterNode = ""
		if len(next.Nodes) == 1 {
			next.WriterNode = next.Nodes[0]
		}
	}

	return *next
}

// Fence is the write that acting on fence evidence about node makes (9.2):
// the node leaves nodes and releasing and enters fenced at the new epoch.
// From then on it is overruled whatever happens to the evidence. The
// remaining node, if any, becomes the writer of a qcow2 volume.
func Fence(cur *v1alpha1.SharedVolumeAttach, node string) Change {
	if !InNodes(cur, node) && !Releasing(cur, node) {
		return Change{Attach: *cur.DeepCopy()}
	}

	node = spelled(cur, node)
	next := cur.DeepCopy()
	next.Epoch = cur.Epoch + 1
	next.Nodes = without(cur.Nodes, node)
	next.Releasing = withoutRelease(next.Releasing, node)
	next.Fenced = append(withoutFence(next.Fenced, node), v1alpha1.SharedVolumeFence{Node: node, Epoch: next.Epoch})

	if naming.Same(next.WriterNode, node) {
		next.WriterNode = ""
		if len(next.Nodes) == 1 {
			next.WriterNode = next.Nodes[0]
		}
	}

	if len(next.Fenced) > MaxFenced {
		next.Fenced = next.Fenced[len(next.Fenced)-MaxFenced:]
	}

	return Change{Attach: *next, Changed: true}
}

// MaxFenced bounds attach.fenced, as the CRD does. The oldest entries go
// first: a node fenced 64 fencings ago that never came back is the least
// likely to hold a mapping.
const MaxFenced = 64

// Settle is the controller's write on the confirmations (6.1):
//
//   - an entry leaves releasing once its node reports releasedEpoch at or
//     after sinceEpoch;
//   - an entry leaves fenced once its node reports releasedEpoch at or
//     after it, or once both blockstor's Node and the node's Resource
//     are gone;
//   - a node in nodes whose Resource is being deleted, or gone, is
//     released, as an unmake-available would.
//
// All of it is one write at the next epoch, or none.
func Settle(cur *v1alpha1.SharedVolumeAttach, reports Reports) Change {
	next := cur.DeepCopy()

	released := releaseGone(next, cur.Epoch+1, reports)
	drained := drainReleasing(next, cur.Epoch, reports)
	dropped := dropFenced(next, reports)

	if !released && !drained && !dropped {
		return Change{Attach: *cur.DeepCopy()}
	}

	next.Epoch = cur.Epoch + 1

	return Change{Attach: *next, Changed: true}
}

// releaseGone moves the nodes of next whose Resource is gone or being
// deleted to releasing at epoch.
func releaseGone(next *v1alpha1.SharedVolumeAttach, epoch int64, reports Reports) bool {
	changed := false

	for _, node := range slices.Clone(next.Nodes) {
		rep, ok := reports.Lookup(node)
		if ok && rep.Present && !rep.Deleting {
			continue
		}

		// A node that may still hold its key keeps the volume until it
		// lets go itself or is fenced (D45), whatever its Resource.
		if rep.Unconfirmed && (!rep.Present || !rep.Deleting) {
			continue
		}

		next.Nodes = without(next.Nodes, node)
		next.Releasing = append(withoutRelease(next.Releasing, node),
			v1alpha1.SharedVolumeRelease{Node: node, SinceEpoch: epoch})
		changed = true

		if naming.Same(next.WriterNode, node) {
			next.WriterNode = ""
			if len(next.Nodes) == 1 {
				next.WriterNode = next.Nodes[0]
			}
		}
	}

	return changed
}

// drainReleasing drops the releasing entries, made at or before epoch,
// whose node confirmed it let go.
func drainReleasing(next *v1alpha1.SharedVolumeAttach, epoch int64, reports Reports) bool {
	kept := make([]v1alpha1.SharedVolumeRelease, 0, len(next.Releasing))

	for _, entry := range next.Releasing {
		rep, _ := reports.Lookup(entry.Node)
		confirmed := rep.Shared != nil && rep.Shared.ReleasedEpoch >= entry.SinceEpoch
		// A replica is gone only once its satellite unmapped and saw
		// this entry drained on its report (D36), or after a fencing
		// statement (node lost, a finalizer removed by hand), so its
		// absence is a release where no reservation may still let the
		// node write (D45).
		gone := !rep.Present && !rep.Unconfirmed

		if entry.SinceEpoch <= epoch && (confirmed || gone) {
			continue
		}

		kept = append(kept, entry)
	}

	changed := len(kept) != len(next.Releasing)
	next.Releasing = kept

	return changed
}

// dropFenced drops the fenced entries whose node confirmed, or whose Node
// and Resource are both gone.
func dropFenced(next *v1alpha1.SharedVolumeAttach, reports Reports) bool {
	kept := make([]v1alpha1.SharedVolumeFence, 0, len(next.Fenced))

	for _, entry := range next.Fenced {
		rep, _ := reports.Lookup(entry.Node)
		confirmed := rep.Shared != nil && rep.Shared.ReleasedEpoch >= entry.Epoch
		gone := !rep.Present && !rep.NodeExists

		if confirmed || gone {
			continue
		}

		kept = append(kept, entry)
	}

	changed := len(kept) != len(next.Fenced)
	next.Fenced = kept

	return changed
}

// MayStillWrite reports whether node may still write to the LUN of space
// on a space that fences with a persistent reservation: a member that is
// not fenced with the preempt verified, and whose key is registered or
// was reported lost from its path (it may still be listed under another
// path until the coordinator preempted it). On a space without
// reservations it answers false: nothing but the API stops a node there.
func MayStillWrite(space *v1alpha1.SharedSpace, node string) bool {
	if !Enforced(space) {
		return false
	}

	member, ok := Member(space, node)
	if !ok {
		return false // a node without a member entry never registers (D51)
	}

	if member.Fenced {
		return !Preempted(space, node)
	}

	seen, ok := Observed(space, node)
	if !ok {
		return true // a lost status says nothing: fail closed
	}

	switch seen.State {
	case v1alpha1.SharedSpaceNodeRegistered, v1alpha1.SharedSpaceNodeFenced:
		return true
	case v1alpha1.SharedSpaceNodeUnregistered:
		return seen.Reason == reservation.ReasonRegistrationLost
	default:
		return true
	}
}

// Registered is the gate of D50: on a space with persistent reservations a
// node may be given a volume only while it is a member that is not fenced
// and its key of the member's epoch is registered. A space without
// reservations lets every node through.
func Registered(space *v1alpha1.SharedSpace, node string) error {
	if !Enforced(space) {
		return nil
	}

	member, ok := Member(space, node)
	if !ok {
		return fmt.Errorf("%w: node %s is no member of shared space %s yet", ErrNotRegistered, node, space.Name)
	}

	if member.Fenced {
		return fmt.Errorf("%w: node %s is fenced on shared space %s (%s)", ErrNotRegistered, node, space.Name, member.Evidence)
	}

	seen, ok := Observed(space, node)
	if !ok || seen.KeyEpoch != member.KeyEpoch {
		return fmt.Errorf("%w: node %s has not registered its key of epoch %d on shared space %s yet",
			ErrNotRegistered, node, member.KeyEpoch, space.Name)
	}

	if seen.State != v1alpha1.SharedSpaceNodeRegistered {
		return fmt.Errorf("%w: node %s is %s on shared space %s", ErrNotRegistered, node, seen.State, space.Name)
	}

	return nil
}

// Member is node's fence decision in space.spec.members (D51).
func Member(space *v1alpha1.SharedSpace, node string) (v1alpha1.SharedSpaceMember, bool) {
	for _, m := range space.Spec.Members {
		if naming.Same(m.Node, node) {
			return m, true
		}
	}

	return v1alpha1.SharedSpaceMember{}, false
}

// Observed is what is observed of node's key in space.status.
func Observed(space *v1alpha1.SharedSpace, node string) (v1alpha1.SharedSpaceNodeReservation, bool) {
	for i := range space.Status.Reservations.Nodes {
		if naming.Same(space.Status.Reservations.Nodes[i].Node, node) {
			return space.Status.Reservations.Nodes[i], true
		}
	}

	return v1alpha1.SharedSpaceNodeReservation{}, false
}

// Preempted reports a completed fence: node's member entry is fenced, and
// the coordinator verified the preempt of its keys at the member's epoch
// (D45). Only then may its volumes go to another node.
func Preempted(space *v1alpha1.SharedSpace, node string) bool {
	member, ok := Member(space, node)

	return ok && member.Fenced && member.Preempted
}

// PreemptReported: the coordinator reported the verified preempt of the
// fenced member's keys at its current epoch, in status. The controller
// copies that into the member (Preempted); nothing else acts on it.
func PreemptReported(space *v1alpha1.SharedSpace, node string) bool {
	member, ok := Member(space, node)
	if !ok || !member.Fenced {
		return false
	}

	seen, ok := Observed(space, node)

	return ok && seen.State == v1alpha1.SharedSpaceNodeFenced && seen.Preempted && seen.KeyEpoch == member.KeyEpoch
}

// Offered is the topology key of D26 (M6 of review r2): whether
// linstor-csi may place volumes of space on node. It is false only for
// a node that will not be able to take one for a while: no member, a
// fenced member, a member whose registrar reports a lasting refusal, or
// one whose registration checks have reached no decision for a long
// streak (checkStuck, m2 of review r5).
// A lost registration or a new epoch not registered yet passes in
// seconds; the gate of D50 (Registered) covers that window, and a
// topology that flapped with it would make linstor-csi reschedule.
func Offered(space *v1alpha1.SharedSpace, node string) bool {
	if !Enforced(space) {
		return true
	}

	member, ok := Member(space, node)
	if !ok || member.Fenced {
		return false
	}

	seen, ok := Observed(space, node)
	if !ok || seen.KeyEpoch != member.KeyEpoch {
		return true
	}

	if seen.State == v1alpha1.SharedSpaceNodeRegistered {
		return !seen.CheckStuck
	}

	if seen.State != v1alpha1.SharedSpaceNodeUnregistered {
		return true
	}

	// The prefixes of what a registrar reports when its node cannot
	// register until something changes (another node name, another
	// target): member.ReasonKeyCollision, member.ReasonNotSupported and
	// coordinator.ReasonNoPersistence, and reservation.ReasonDeviceMapper.
	lasting := []string{"KeyCollision:", "NotSupported:", "NoPersistence:", "device-mapper device:"}

	return !slices.ContainsFunc(lasting, func(p string) bool { return strings.HasPrefix(seen.Reason, p) })
}

// Enforced reports whether space fences with a persistent reservation:
// as recorded in spec (M5 of review r2), so a lost status keeps it, or as
// the coordinator reported before the controller recorded it (m2).
func Enforced(space *v1alpha1.SharedSpace) bool {
	return space.Spec.Reservations != v1alpha1.SharedSpaceReservationsDisabled &&
		(space.Spec.ReservationsEnforced || space.Status.Reservations.State == v1alpha1.SharedSpaceReservationsEnabled)
}

// Inactive reports whether a node's row carries the INACTIVE flag on the
// wire: it is in nodes of none of the definition's volumes (6.1).
func Inactive(vols []v1alpha1.SharedVolume, node string) bool {
	for i := range vols {
		if InNodes(&vols[i].Spec.Attach, node) {
			return false
		}
	}

	return true
}

// Unwritten reports whether vol's top was never granted a writer and no
// node holds the volume (S9): only a grant with a writer clears the
// top's pristine, and an offline snapshot's new top is pristine only
// when no node holds the volume. It tells the top, not the volume's
// history: after an offline snapshot the new top is unwritten again,
// whatever the layers below it hold (review r4 MINOR 7). A volume
// restored and never granted is unwritten, also after an offline
// snapshot raised its epoch, which attach.epoch alone does not tell
// (review r3, decision 1).
func Unwritten(vol *v1alpha1.SharedVolume) bool {
	top := vol.Spec.Top

	return top != nil && top.Pristine && vol.Spec.Attach.WriterNode == "" && len(Holders(&vol.Spec.Attach)) == 0
}

// Holders are the nodes that may map the LV or are letting go of it.
func Holders(cur *v1alpha1.SharedVolumeAttach) []string {
	out := slices.Clone(cur.Nodes)
	for _, entry := range cur.Releasing {
		out = append(out, entry.Node)
	}

	return out
}

// InNodes reports whether node is in attach.nodes.
func InNodes(cur *v1alpha1.SharedVolumeAttach, node string) bool {
	return slices.ContainsFunc(cur.Nodes, func(n string) bool { return naming.Same(n, node) })
}

// Releasing reports whether node is in attach.releasing.
func Releasing(cur *v1alpha1.SharedVolumeAttach, node string) bool {
	return slices.ContainsFunc(cur.Releasing, func(r v1alpha1.SharedVolumeRelease) bool {
		return naming.Same(r.Node, node)
	})
}

// Fenced reports whether node is in attach.fenced.
func Fenced(cur *v1alpha1.SharedVolumeAttach, node string) bool {
	return slices.ContainsFunc(cur.Fenced, func(f v1alpha1.SharedVolumeFence) bool {
		return naming.Same(f.Node, node)
	})
}

// spelled returns node as attach spells it: the lists are compared by
// the API server's CEL exactly, so an entry that moves keeps its spelling.
func spelled(cur *v1alpha1.SharedVolumeAttach, node string) string {
	for _, n := range Holders(cur) {
		if naming.Same(n, node) {
			return n
		}
	}

	return node
}

func without(nodes []string, node string) []string {
	out := make([]string, 0, len(nodes))

	for _, n := range nodes {
		if !naming.Same(n, node) {
			out = append(out, n)
		}
	}

	return out
}

func withoutRelease(entries []v1alpha1.SharedVolumeRelease, node string) []v1alpha1.SharedVolumeRelease {
	out := make([]v1alpha1.SharedVolumeRelease, 0, len(entries)+1)

	for _, e := range entries {
		if !naming.Same(e.Node, node) {
			out = append(out, e)
		}
	}

	return out
}

func withoutFence(entries []v1alpha1.SharedVolumeFence, node string) []v1alpha1.SharedVolumeFence {
	out := make([]v1alpha1.SharedVolumeFence, 0, len(entries)+1)

	for _, e := range entries {
		if !naming.Same(e.Node, node) {
			out = append(out, e)
		}
	}

	return out
}
