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

package attach

import (
	"errors"
	"fmt"

	"github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/naming"
)

// Action is what a node does with its mapping of one volume.
type Action int

const (
	// Keep: nothing to change; the node reports what it has.
	Keep Action = iota
	// Wait: the node may not act yet (releasing is not empty, the LV is
	// not created, the device is still open); it reports and retries.
	Wait
	// Activate: the node may map the volume, after its intent write and
	// a direct read that still allows it.
	Activate
	// Release: the node was told to let go and the device is closed: it
	// closes gracefully and unmaps.
	Release
	// Kill: the node was overruled (fenced, or holds a mapping nothing
	// permits): another node may already write, so the mapping is
	// replaced with the error target and removed, without a graceful
	// close (D23).
	Kill
	// Standby: a member of a qcow2 volume that is not the writer: the
	// consumer's device without the image, no permit, the LV inactive
	// (docs/shared-lun-qcow2.md 9.1, 9.2).
	Standby
)

// String names the action for logs.
func (a Action) String() string {
	switch a {
	case Keep:
		return "keep"
	case Wait:
		return "wait"
	case Activate:
		return "activate"
	case Release:
		return "release"
	case Kill:
		return "kill"
	case Standby:
		return "standby"
	default:
		return fmt.Sprintf("action(%d)", int(a))
	}
}

// Local is what a node knows about its own mapping of one volume.
type Local struct {
	// Mapped is true when the LV, or for qcow2 the consumer's device, is
	// present on the node.
	Mapped bool
	// Open is true when the consumer's device has a non-zero open count.
	Open bool
}

// Decide is the rule of 6.1 for one node and one volume, read from vol as
// read directly from the API server:
//
//   - fenced, or in no list while it holds a mapping: kill;
//   - in releasing: let go once the device is closed;
//   - in nodes: keep a mapping it has; map only while releasing is empty
//     and the LV exists; for qcow2 open the image only as the writer, and
//     stand by as the other member;
//   - otherwise nothing is mapped and nothing is done.
func Decide(vol *v1alpha1.SharedVolume, node string, local Local) Action {
	cur := &vol.Spec.Attach

	switch {
	case Fenced(cur, node):
		return killIfMapped(local)
	case Releasing(cur, node) && !InNodes(cur, node):
		if !local.Mapped {
			return Keep
		}

		if local.Open {
			return Wait
		}

		return Release
	case InNodes(cur, node):
		return decideMember(vol, node, local)
	default:
		return killIfMapped(local)
	}
}

func killIfMapped(local Local) Action {
	if local.Mapped {
		return Kill
	}

	return Keep
}

func decideMember(vol *v1alpha1.SharedVolume, node string, local Local) Action {
	cur := &vol.Spec.Attach

	if vol.Spec.Format == v1alpha1.SharedVolumeFormatQcow2 && !naming.Same(cur.WriterNode, node) {
		// A member that is not the writer has a standby device (9.1).
		if vol.Status.Phase != v1alpha1.SharedVolumePhaseReady || !vol.DeletionTimestamp.IsZero() {
			return Wait
		}

		return Standby
	}

	if local.Mapped {
		return Keep
	}

	if len(cur.Releasing) > 0 || vol.Status.Phase != v1alpha1.SharedVolumePhaseReady || !vol.DeletionTimestamp.IsZero() {
		return Wait
	}

	return Activate
}

// OtherWaiting reports whether the other member of a two-node qcow2
// volume reports, at the current epoch, requests waiting on its standby
// device: the writer then gives the image up (9.2, step 2).
func OtherWaiting(vol *v1alpha1.SharedVolume, node string, reports Reports) bool {
	cur := &vol.Spec.Attach

	if vol.Spec.Format != v1alpha1.SharedVolumeFormatQcow2 || len(cur.Nodes) != 2 || !InNodes(cur, node) {
		return false
	}

	for _, other := range cur.Nodes {
		if naming.Same(other, node) {
			continue
		}

		rep, _ := reports.Lookup(other)

		return rep.Shared != nil && rep.Shared.ObservedEpoch == cur.Epoch && rep.Shared.Waiting &&
			rep.Shared.State == v1alpha1.ResourceSharedStateActive
	}

	return false
}

// MoveWriter is the controller's write of 9.2, step 3: the writer of a
// two-node qcow2 volume moves to the other member once that member
// reports requests waiting and the writer reports that it gave the image
// up, both at the current epoch. The move never comes first: a writer
// that still has the image open, or whose report is older than the
// epoch, keeps it, so two nodes never hold the image at once.
func MoveWriter(vol *v1alpha1.SharedVolume, reports Reports) Change {
	cur := &vol.Spec.Attach
	same := Change{Attach: *cur.DeepCopy()}

	if cur.WriterNode == "" || !OtherWaiting(vol, cur.WriterNode, reports) {
		return same
	}

	writer, _ := reports.Lookup(cur.WriterNode)
	if !writer.Online || writer.Shared == nil || writer.Shared.ObservedEpoch != cur.Epoch ||
		writer.Shared.State != v1alpha1.ResourceSharedStateActive || writer.Shared.ImageOpenEpoch != nil {
		return same
	}

	next := cur.DeepCopy()
	next.Epoch = cur.Epoch + 1

	for _, node := range cur.Nodes {
		if !naming.Same(node, cur.WriterNode) {
			next.WriterNode = node
		}
	}

	return Change{Attach: *next, Changed: true}
}

// ErrHeldElsewhere refuses an activation while another attachment may
// still map the volume or have its image open.
var ErrHeldElsewhere = errors.New("another node may still hold the volume")

// NobodyElse is the second half of the direct read before an activation
// (6.1): it refuses when an attachment of the definition other than node
// that is neither in nodes nor in fenced reports a state other than
// Inactive, and, for qcow2, when any other attachment not in fenced
// reports the image open.
func NobodyElse(vol *v1alpha1.SharedVolume, node string, reports Reports) error {
	cur := &vol.Spec.Attach

	for name, rep := range reports {
		if naming.Same(name, node) || rep.Shared == nil || Fenced(cur, name) {
			continue
		}

		if !InNodes(cur, name) && rep.Shared.State != "" && rep.Shared.State != v1alpha1.ResourceSharedStateInactive {
			return fmt.Errorf("%w: node %s reports %s at epoch %d", ErrHeldElsewhere, name, rep.Shared.State,
				rep.Shared.ObservedEpoch)
		}

		if vol.Spec.Format == v1alpha1.SharedVolumeFormatQcow2 && rep.Shared.ImageOpenEpoch != nil {
			return fmt.Errorf("%w: node %s has the image open at epoch %d", ErrHeldElsewhere, name,
				*rep.Shared.ImageOpenEpoch)
		}
	}

	return nil
}
