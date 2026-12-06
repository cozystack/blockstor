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

package validate_test

import (
	"errors"
	"testing"

	"github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/validate"
)

type attachCase struct {
	name   string
	format v1alpha1.SharedVolumeFormat
	before v1alpha1.SharedVolumeAttach
	after  v1alpha1.SharedVolumeAttach
	legal  bool
}

func rel(node string, epoch int64) []v1alpha1.SharedVolumeRelease {
	return []v1alpha1.SharedVolumeRelease{{Node: node, SinceEpoch: epoch}}
}

func fence(node string, epoch int64) []v1alpha1.SharedVolumeFence {
	return []v1alpha1.SharedVolumeFence{{Node: node, Epoch: epoch}}
}

// attachCases are the transitions of docs/shared-lun.md 8.2 and the
// illegal writes 14 lists. The envtest copy in tests/integration runs the
// same shapes against the CRD's CEL rules.
func attachCases() []attachCase {
	qcow2 := v1alpha1.SharedVolumeFormatQcow2
	raw := v1alpha1.SharedVolumeFormatRaw

	return []attachCase{
		{
			name: "unchanged", format: qcow2,
			before: v1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{"a"}, WriterNode: "a"},
			after:  v1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{"a"}, WriterNode: "a"}, legal: true,
		},
		{
			name: "first attach qcow2", format: qcow2,
			before: v1alpha1.SharedVolumeAttach{},
			after:  v1alpha1.SharedVolumeAttach{Epoch: 1, Nodes: []string{"a"}, WriterNode: "a"}, legal: true,
		},
		{
			name: "first attach raw", format: raw,
			before: v1alpha1.SharedVolumeAttach{},
			after:  v1alpha1.SharedVolumeAttach{Epoch: 1, Nodes: []string{"a"}}, legal: true,
		},
		{
			name: "detach without successor", format: qcow2,
			before: v1alpha1.SharedVolumeAttach{Epoch: 1, Nodes: []string{"a"}, WriterNode: "a"},
			after:  v1alpha1.SharedVolumeAttach{Epoch: 2, Releasing: rel("a", 2)}, legal: true,
		},
		{
			name: "move from a to b", format: qcow2,
			before: v1alpha1.SharedVolumeAttach{Epoch: 1, Nodes: []string{"a"}, WriterNode: "a"},
			after:  v1alpha1.SharedVolumeAttach{Epoch: 2, Nodes: []string{"b"}, WriterNode: "b", Releasing: rel("a", 2)}, legal: true,
		},
		{
			name: "second consumer", format: qcow2,
			before: v1alpha1.SharedVolumeAttach{Epoch: 1, Nodes: []string{"a"}, WriterNode: "a"},
			after:  v1alpha1.SharedVolumeAttach{Epoch: 2, Nodes: []string{"a", "b"}, WriterNode: "a"}, legal: true,
		},
		{
			name: "second consumer cancelled", format: qcow2,
			before: v1alpha1.SharedVolumeAttach{Epoch: 2, Nodes: []string{"a", "b"}, WriterNode: "a"},
			after:  v1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{"a"}, WriterNode: "a", Releasing: rel("b", 3)}, legal: true,
		},
		{
			name: "migration completes", format: qcow2,
			before: v1alpha1.SharedVolumeAttach{Epoch: 2, Nodes: []string{"a", "b"}, WriterNode: "a"},
			after:  v1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{"b"}, WriterNode: "b", Releasing: rel("a", 3)}, legal: true,
		},
		{
			name: "fence moves a node out", format: qcow2,
			before: v1alpha1.SharedVolumeAttach{Epoch: 1, Nodes: []string{"a"}, WriterNode: "a"},
			after:  v1alpha1.SharedVolumeAttach{Epoch: 2, Fenced: fence("a", 2)}, legal: true,
		},
		{
			name: "attach after fence", format: qcow2,
			before: v1alpha1.SharedVolumeAttach{Epoch: 2, Fenced: fence("a", 2)},
			after:  v1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{"b"}, WriterNode: "b", Fenced: fence("a", 2)}, legal: true,
		},
		{
			name: "releasing emptied on confirmation", format: qcow2,
			before: v1alpha1.SharedVolumeAttach{Epoch: 2, Releasing: rel("a", 2)},
			after:  v1alpha1.SharedVolumeAttach{Epoch: 3}, legal: true,
		},

		{
			name: "epoch not incremented", format: qcow2,
			before: v1alpha1.SharedVolumeAttach{Epoch: 1, Nodes: []string{"a"}, WriterNode: "a"},
			after:  v1alpha1.SharedVolumeAttach{Epoch: 1, Nodes: []string{"a", "b"}, WriterNode: "a"},
		},
		{
			name: "epoch incremented by two", format: qcow2,
			before: v1alpha1.SharedVolumeAttach{Epoch: 1, Nodes: []string{"a"}, WriterNode: "a"},
			after:  v1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{"a", "b"}, WriterNode: "a"},
		},
		{
			name: "three nodes", format: raw,
			before: v1alpha1.SharedVolumeAttach{Epoch: 1, Nodes: []string{"a", "b"}},
			after:  v1alpha1.SharedVolumeAttach{Epoch: 2, Nodes: []string{"a", "b", "c"}},
		},
		{
			name: "writer outside nodes", format: qcow2,
			before: v1alpha1.SharedVolumeAttach{},
			after:  v1alpha1.SharedVolumeAttach{Epoch: 1, Nodes: []string{"a"}, WriterNode: "b"},
		},
		{
			name: "writer on a raw volume", format: raw,
			before: v1alpha1.SharedVolumeAttach{},
			after:  v1alpha1.SharedVolumeAttach{Epoch: 1, Nodes: []string{"a"}, WriterNode: "a"},
		},
		{
			name: "node dropped without releasing", format: raw,
			before: v1alpha1.SharedVolumeAttach{Epoch: 1, Nodes: []string{"a"}},
			after:  v1alpha1.SharedVolumeAttach{Epoch: 2},
		},
		{
			name: "releasing at a stale epoch", format: raw,
			before: v1alpha1.SharedVolumeAttach{Epoch: 1, Nodes: []string{"a"}},
			after:  v1alpha1.SharedVolumeAttach{Epoch: 2, Releasing: rel("a", 1)},
		},
		{
			name: "writer swapped between two members", format: qcow2,
			before: v1alpha1.SharedVolumeAttach{Epoch: 2, Nodes: []string{"a", "b"}, WriterNode: "a"},
			after:  v1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{"a", "b"}, WriterNode: "b"}, legal: true,
		},
		{
			name: "writer swapped, a member in another spelling", format: qcow2,
			before: v1alpha1.SharedVolumeAttach{Epoch: 2, Nodes: []string{"Node-A", "b"}, WriterNode: "Node-A"},
			after:  v1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{"node-a", "b"}, WriterNode: "b"}, legal: true,
		},
		{
			name: "writer moved to a node that joins", format: qcow2,
			before: v1alpha1.SharedVolumeAttach{Epoch: 1, Nodes: []string{"a"}, WriterNode: "a"},
			after:  v1alpha1.SharedVolumeAttach{Epoch: 2, Nodes: []string{"a", "b"}, WriterNode: "b"},
		},
		{
			name: "writer moved to a node that joins, the writer in another spelling", format: qcow2,
			before: v1alpha1.SharedVolumeAttach{Epoch: 1, Nodes: []string{"Node-A"}, WriterNode: "Node-A"},
			after:  v1alpha1.SharedVolumeAttach{Epoch: 2, Nodes: []string{"node-a", "b"}, WriterNode: "b"},
		},
		{
			name: "writer swapped while the other member changes", format: qcow2,
			before: v1alpha1.SharedVolumeAttach{Epoch: 2, Nodes: []string{"a", "b"}, WriterNode: "a"},
			after:  v1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{"a", "c"}, WriterNode: "c", Releasing: rel("b", 3)},
		},
	}
}

func TestSharedVolumeAttachChange(t *testing.T) {
	t.Parallel()

	for _, tc := range attachCases() {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			err := validate.SharedVolumeAttachChange(tc.format, &tc.before, &tc.after)
			if tc.legal && err != nil {
				t.Fatalf("legal transition refused: %v", err)
			}

			if !tc.legal {
				if err == nil {
					t.Fatal("illegal transition accepted")
				}

				if !errors.Is(err, validate.ErrSharedAttach) {
					t.Fatalf("error %v does not wrap ErrSharedAttach", err)
				}
			}
		})
	}
}

// The set and map lists compare without order, as the API server's CEL
// equality does: a rewrite in another order is no change and needs no
// new epoch.
func TestSharedVolumeAttachChangeIgnoresOrder(t *testing.T) {
	t.Parallel()

	before := v1alpha1.SharedVolumeAttach{Epoch: 4, Nodes: []string{"a", "b"}, WriterNode: "a"}
	after := v1alpha1.SharedVolumeAttach{Epoch: 4, Nodes: []string{"b", "a"}, WriterNode: "a"}

	err := validate.SharedVolumeAttachChange(v1alpha1.SharedVolumeFormatQcow2, &before, &after)
	if err != nil {
		t.Fatalf("reordered nodes refused: %v", err)
	}
}
