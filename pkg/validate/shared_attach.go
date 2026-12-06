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

package validate

import (
	"errors"
	"fmt"
	"slices"

	"github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/naming"
)

// ErrSharedAttach is wrapped by every refusal of a SharedVolume attach
// value or change.
var ErrSharedAttach = errors.New("invalid shared volume attach")

// MaxSharedAttachNodes is how many nodes may map one shared LV at once:
// one, and a second only for a second ReadWriteMany consumer.
const MaxSharedAttachNodes = 2

// MaxSharedAttachReleasing and MaxSharedAttachFenced bound the two lists
// of SharedVolume.spec.attach, as the CRD's maxItems do.
const (
	MaxSharedAttachReleasing = 2
	MaxSharedAttachFenced    = 64
)

// SharedVolumeAttach checks one SharedVolume.spec.attach value on its own:
// list bounds, and writerNode empty or a member of nodes (set only for
// qcow2). The CRD carries the same rules in CEL so that they hold for
// every writer, kubectl included; this copy gives the REST and CLI doors
// a readable error before the write.
func SharedVolumeAttach(format v1alpha1.SharedVolumeFormat, attach *v1alpha1.SharedVolumeAttach) error {
	if len(attach.Nodes) > MaxSharedAttachNodes {
		return fmt.Errorf("%w: attach.nodes has %d entries; at most %d nodes may map a shared volume", ErrSharedAttach,
			len(attach.Nodes), MaxSharedAttachNodes)
	}

	if len(attach.Releasing) > MaxSharedAttachReleasing {
		return fmt.Errorf("%w: attach.releasing has %d entries; at most %d", ErrSharedAttach, len(attach.Releasing), MaxSharedAttachReleasing)
	}

	if len(attach.Fenced) > MaxSharedAttachFenced {
		return fmt.Errorf("%w: attach.fenced has %d entries; at most %d", ErrSharedAttach, len(attach.Fenced), MaxSharedAttachFenced)
	}

	if attach.WriterNode == "" {
		return nil
	}

	if format != v1alpha1.SharedVolumeFormatQcow2 {
		return fmt.Errorf("%w: attach.writerNode is set only for qcow2 volumes", ErrSharedAttach)
	}

	if !hasNode(attach.Nodes, attach.WriterNode) {
		return fmt.Errorf("%w: attach.writerNode %q is not a member of attach.nodes", ErrSharedAttach, attach.WriterNode)
	}

	return nil
}

// writerSwap reports whether after moves the writer to the other member
// of two nodes that stay as they were: the takeover of 9.2.
func writerSwap(before, after *v1alpha1.SharedVolumeAttach) bool {
	if len(after.Nodes) != 2 || len(before.Nodes) != 2 || after.WriterNode == "" {
		return false
	}

	for _, node := range before.Nodes {
		if !hasNode(after.Nodes, node) {
			return false
		}
	}

	return hasNode(after.Nodes, after.WriterNode)
}

// hasNode reports whether nodes names node, in any spelling.
func hasNode(nodes []string, node string) bool {
	return slices.ContainsFunc(nodes, func(n string) bool { return naming.Same(n, node) })
}

// SharedVolumeAttachChange checks a write that replaces before with after
// (docs/shared-lun.md, 6.1):
//
//   - any change sets epoch to the old epoch plus one;
//   - writerNode changes only when the old writer was empty or leaves
//     nodes in the same write, or moves to the other member of two nodes
//     that stay as they were (docs/shared-lun-qcow2.md 9.2);
//   - a node that leaves nodes enters releasing with sinceEpoch equal to
//     the new epoch, or fenced with the new epoch.
//
// The one transition it cannot check is an entry leaving releasing: that
// needs the node's confirmation, which lives in another object.
func SharedVolumeAttachChange(format v1alpha1.SharedVolumeFormat, before, after *v1alpha1.SharedVolumeAttach) error {
	err := SharedVolumeAttach(format, after)
	if err != nil {
		return err
	}

	if sharedAttachEqual(before, after) {
		return nil
	}

	if after.Epoch != before.Epoch+1 {
		return fmt.Errorf("%w: attach changed with epoch %d; it must be %d, the old epoch plus one", ErrSharedAttach,
			after.Epoch, before.Epoch+1)
	}

	if before.WriterNode != "" && !naming.Same(after.WriterNode, before.WriterNode) &&
		hasNode(after.Nodes, before.WriterNode) && !writerSwap(before, after) {
		return fmt.Errorf("%w: attach.writerNode moves from %q, which stays in nodes; the writer changes only when the old one leaves, "+
			"or to the other member of two unchanged nodes", ErrSharedAttach, before.WriterNode)
	}

	for _, node := range before.Nodes {
		if hasNode(after.Nodes, node) {
			continue
		}

		if releasingAt(after, node) || fencedAt(after, node) {
			continue
		}

		return fmt.Errorf("%w: node %q leaves attach.nodes without entering releasing or fenced at epoch %d", ErrSharedAttach,
			node, after.Epoch)
	}

	return nil
}

func releasingAt(attach *v1alpha1.SharedVolumeAttach, node string) bool {
	return slices.ContainsFunc(attach.Releasing, func(r v1alpha1.SharedVolumeRelease) bool {
		return r.Node == node && r.SinceEpoch == attach.Epoch
	})
}

func fencedAt(attach *v1alpha1.SharedVolumeAttach, node string) bool {
	return slices.ContainsFunc(attach.Fenced, func(f v1alpha1.SharedVolumeFence) bool {
		return f.Node == node && f.Epoch == attach.Epoch
	})
}

// sharedAttachEqual compares two attach values the way the API server's
// CEL does for these lists: nodes is a set, releasing and fenced are maps
// keyed by node, so order does not matter.
func sharedAttachEqual(left, right *v1alpha1.SharedVolumeAttach) bool {
	if left.Epoch != right.Epoch || left.WriterNode != right.WriterNode {
		return false
	}

	if !sameMembers(left.Nodes, right.Nodes) {
		return false
	}

	if !sameMembers(left.Releasing, right.Releasing) {
		return false
	}

	return sameMembers(left.Fenced, right.Fenced)
}

func sameMembers[T comparable](left, right []T) bool {
	if len(left) != len(right) {
		return false
	}

	for _, item := range left {
		if !slices.Contains(right, item) {
			return false
		}
	}

	return true
}
