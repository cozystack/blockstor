//go:build integration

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

package integration

import (
	"context"
	"fmt"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	k8sstore "github.com/cozystack/blockstor/pkg/store/k8s"
	"github.com/cozystack/blockstor/tests/integration/harness"
)

// The chain of a qcow2 volume and its top are under the attach epoch and
// change only in the ways docs/shared-lun-snapshots.md S3 allows; the
// rules are in the CRD, so they hold for kubectl as much as for the
// controller.

type chainState struct {
	top    *blockstoriov1alpha1.SharedVolumeTop
	chain  []blockstoriov1alpha1.SharedChainEntry
	merge  *blockstoriov1alpha1.SharedVolumeMerge
	attach blockstoriov1alpha1.SharedVolumeAttach
}

type celChainCase struct {
	name          string
	before, after chainState
	format        blockstoriov1alpha1.SharedVolumeFormat
	legal         bool
	msg           string
}

func celTop(id string, sizeKib int64, pristine bool) *blockstoriov1alpha1.SharedVolumeTop {
	return &blockstoriov1alpha1.SharedVolumeTop{ID: id, LVName: "bsl_" + id, PhysicalSizeKib: sizeKib, Pristine: pristine}
}

func celChain(ids ...string) []blockstoriov1alpha1.SharedChainEntry {
	out := make([]blockstoriov1alpha1.SharedChainEntry, 0, len(ids))
	for _, id := range ids {
		out = append(out, blockstoriov1alpha1.SharedChainEntry{Layer: "san-a." + id, ID: id, LVName: "bsl_" + id})
	}

	return out
}

const (
	lA = "0000000a"
	lB = "0000000b"
	lC = "0000000c"
	lD = "0000000d"
	lZ = "0000000f"
)

func epochAt(epoch int64, nodes ...string) blockstoriov1alpha1.SharedVolumeAttach {
	at := blockstoriov1alpha1.SharedVolumeAttach{Epoch: epoch, Nodes: nodes}
	if len(nodes) > 0 {
		at.WriterNode = nodes[0]
	}

	return at
}

func celChainCases() []celChainCase {
	type st = chainState

	stream := &blockstoriov1alpha1.SharedVolumeMerge{Kind: blockstoriov1alpha1.SharedVolumeMergeStream, Layer: lA, Into: lB}

	return []celChainCase{
		{
			name: "offline-snapshot", legal: true,
			before: st{top: celTop(lA, 4096, false), attach: epochAt(3)},
			after:  st{top: celTop(lB, 4096, true), chain: celChain(lA), attach: epochAt(4)},
		},
		{
			name: "snapshot-onto-a-chain", legal: true,
			before: st{top: celTop(lC, 4096, false), chain: celChain(lA, lB), attach: epochAt(5, "n1")},
			after:  st{top: celTop(lD, 4096, false), chain: celChain(lA, lB, lC), attach: epochAt(6, "n1")},
		},
		{
			name: "first-snapshot-of-a-volume-without-a-top", legal: true,
			before: st{attach: epochAt(2)},
			after:  st{top: celTop(lB, 4096, true), chain: celChain(lZ), attach: epochAt(3)},
		},
		{
			name: "merge-drops-a-middle-entry", legal: true,
			before: st{top: celTop(lD, 4096, false), chain: celChain(lA, lB, lC), attach: epochAt(5, "n1")},
			after:  st{top: celTop(lD, 4096, false), chain: celChain(lA, lC), attach: epochAt(6, "n1")},
		},
		{
			name: "merge-drops-the-only-entry", legal: true,
			before: st{top: celTop(lB, 4096, false), chain: celChain(lA), attach: epochAt(5, "n1")},
			after:  st{top: celTop(lB, 4096, false), attach: epochAt(6, "n1")},
		},
		{
			name: "merge-recorded", legal: true,
			before: st{top: celTop(lB, 4096, false), chain: celChain(lA), attach: epochAt(5, "n1")},
			after:  st{top: celTop(lB, 4096, false), chain: celChain(lA), merge: stream, attach: epochAt(6, "n1")},
		},
		{
			name: "top-floor-raised-without-an-epoch", legal: true,
			before: st{top: celTop(lB, 4096, false), chain: celChain(lA), attach: epochAt(5)},
			after:  st{top: celTop(lB, 8192, false), chain: celChain(lA), attach: epochAt(5)},
		},
		{
			name: "pristine-cleared-with-the-grant", legal: true,
			before: st{top: celTop(lB, 4096, true), chain: celChain(lA), attach: epochAt(5)},
			after:  st{top: celTop(lB, 4096, false), chain: celChain(lA), attach: epochAt(6, "n1")},
		},

		{
			name: "chain-change-without-an-epoch", msg: "every change of top, chain or merge",
			before: st{top: celTop(lA, 4096, false), attach: epochAt(3)},
			after:  st{top: celTop(lB, 4096, true), chain: celChain(lA), attach: epochAt(3)},
		},
		{
			name: "pristine-changed-without-an-epoch", msg: "every change of top, chain or merge",
			before: st{top: celTop(lB, 4096, true), attach: epochAt(3)},
			after:  st{top: celTop(lB, 4096, false), attach: epochAt(3)},
		},
		{
			name: "append-without-a-new-top", msg: "chain changes only",
			before: st{top: celTop(lB, 4096, false), chain: celChain(lA), attach: epochAt(3)},
			after:  st{top: celTop(lB, 4096, false), chain: celChain(lA, lC), attach: epochAt(4)},
		},
		{
			name: "append-of-another-layer-than-the-old-top", msg: "chain changes only",
			before: st{top: celTop(lA, 4096, false), attach: epochAt(3)},
			after:  st{top: celTop(lB, 4096, true), chain: celChain(lZ), attach: epochAt(4)},
		},
		{
			name: "two-entries-removed", msg: "chain changes only",
			before: st{top: celTop(lD, 4096, false), chain: celChain(lA, lB, lC), attach: epochAt(5)},
			after:  st{top: celTop(lD, 4096, false), chain: celChain(lA), attach: epochAt(6)},
		},
		{
			name: "chain-reordered", msg: "chain changes only",
			before: st{top: celTop(lC, 4096, false), chain: celChain(lA, lB), attach: epochAt(5)},
			after:  st{top: celTop(lC, 4096, false), chain: celChain(lB, lA), attach: epochAt(6)},
		},
		{
			name: "removal-with-a-new-top", msg: "chain changes only",
			before: st{top: celTop(lC, 4096, false), chain: celChain(lA, lB), attach: epochAt(5)},
			after:  st{top: celTop(lD, 4096, false), chain: celChain(lA), attach: epochAt(6)},
		},
		{
			name: "new-top-without-an-append", msg: "top.id changes only",
			before: st{top: celTop(lA, 4096, false), attach: epochAt(3)},
			after:  st{top: celTop(lB, 4096, false), attach: epochAt(4)},
		},
		{
			name: "first-top-without-an-append", msg: "a first top comes only",
			before: st{attach: epochAt(2)},
			after:  st{top: celTop(lB, 4096, true), attach: epochAt(3)},
		},
		{
			name: "top-removed", msg: "top.id changes only",
			before: st{top: celTop(lA, 4096, false), attach: epochAt(3)},
			after:  st{attach: epochAt(4)},
		},
		{
			name: "snapshot-with-two-nodes", msg: "while two nodes are attached",
			before: st{top: celTop(lA, 4096, false), attach: epochAt(3, "n1", "n2")},
			after:  st{top: celTop(lB, 4096, false), chain: celChain(lA), attach: epochAt(4, "n1", "n2")},
		},
		{
			name: "second-node-in-the-snapshot-write", msg: "while two nodes are attached",
			before: st{top: celTop(lA, 4096, false), attach: epochAt(3, "n1")},
			after:  st{top: celTop(lB, 4096, false), chain: celChain(lA), attach: epochAt(4, "n1", "n2")},
		},
		{
			name: "merge-with-two-nodes", msg: "merge is empty while two nodes",
			before: st{top: celTop(lB, 4096, false), chain: celChain(lA), attach: epochAt(5, "n1", "n2")},
			after:  st{top: celTop(lB, 4096, false), chain: celChain(lA), merge: stream, attach: epochAt(6, "n1", "n2")},
		},
		{
			name: "second-node-while-a-merge-is-set", msg: "merge is empty while two nodes",
			before: st{top: celTop(lB, 4096, false), chain: celChain(lA), merge: stream, attach: epochAt(5, "n1")},
			after:  st{top: celTop(lB, 4096, false), chain: celChain(lA), merge: stream, attach: epochAt(6, "n1", "n2")},
		},
		{
			name: "top-floor-lowered", msg: "never decreases",
			before: st{top: celTop(lB, 8192, false), attach: epochAt(5)},
			after:  st{top: celTop(lB, 4096, false), attach: epochAt(5)},
		},
		{
			name: "top-in-the-chain", msg: "the top is not in the chain",
			before: st{top: celTop(lA, 4096, false), attach: epochAt(3)},
			after:  st{top: celTop(lB, 4096, true), chain: celChain(lB), attach: epochAt(4)},
		},
		{
			name: "merge-without-a-top", msg: "merge needs a top",
			before: st{attach: epochAt(3)},
			after:  st{merge: stream, attach: epochAt(4)},
		},
		{
			name: "raw-with-a-top", format: blockstoriov1alpha1.SharedVolumeFormatRaw, msg: "only for qcow2",
			before: st{attach: blockstoriov1alpha1.SharedVolumeAttach{Epoch: 3}},
			after:  st{top: celTop(lB, 4096, true), chain: celChain(lA), attach: blockstoriov1alpha1.SharedVolumeAttach{Epoch: 4}},
		},
	}
}

func setChainState(sv *blockstoriov1alpha1.SharedVolume, state chainState) {
	sv.Spec.Top, sv.Spec.Chain, sv.Spec.Merge, sv.Spec.Attach = state.top, state.chain, state.merge, state.attach
}

func TestSharedVolumeChainCEL(t *testing.T) {
	env := harness.Start(t)
	ctx := context.Background()

	for i, tc := range celChainCases() {
		t.Run(tc.name, func(t *testing.T) {
			format := tc.format
			if format == "" {
				format = blockstoriov1alpha1.SharedVolumeFormatQcow2
			}

			sv := newSharedVolume(fmt.Sprintf("chain-%02d", i), format, tc.before.attach)
			setChainState(sv, tc.before)

			if err := env.Client.Create(ctx, sv); err != nil {
				t.Fatalf("create with the before state: %v", err)
			}

			setChainState(sv, tc.after)

			err := env.Client.Update(ctx, sv)
			if tc.legal {
				if err != nil {
					t.Fatalf("legal transition refused: %v", err)
				}

				return
			}

			expectRefusal(t, err, tc.msg)
		})
	}
}

// A chain with the same layer twice is refused at create.
func TestSharedVolumeChainEntriesAreDistinct(t *testing.T) {
	env := harness.Start(t)

	sv := newSharedVolume("chain-dup", blockstoriov1alpha1.SharedVolumeFormatQcow2, epochAt(1))
	setChainState(sv, chainState{top: celTop(lC, 4096, true), chain: celChain(lA, lA), attach: epochAt(1)})

	expectRefusal(t, env.Client.Create(context.Background(), sv), "chain entries are distinct")
}

// S3: status.top.lvUUID is immutable while status.top.id is unchanged; a
// new top has a new identity.
func TestSharedVolumeTopIdentityCEL(t *testing.T) {
	env := harness.Start(t)
	ctx := context.Background()

	sv := newSharedVolume("top-uuid", blockstoriov1alpha1.SharedVolumeFormatQcow2, epochAt(1))
	setChainState(sv, chainState{top: celTop(lA, 4096, true), attach: epochAt(1)})

	if err := env.Client.Create(ctx, sv); err != nil {
		t.Fatal(err)
	}

	sv.Status.Top = &blockstoriov1alpha1.SharedVolumeTopStatus{ID: lA, LVUUID: "uuid-1", PhysicalSizeKib: 4096}
	if err := env.Client.Status().Update(ctx, sv); err != nil {
		t.Fatalf("first identity: %v", err)
	}

	sv.Status.Top.LVUUID = "uuid-2"
	expectRefusal(t, env.Client.Status().Update(ctx, sv), "status.top.lvUUID is immutable")

	if err := env.Client.Get(ctx, client.ObjectKey{Name: sv.Name}, sv); err != nil {
		t.Fatal(err)
	}

	sv.Status.Top = &blockstoriov1alpha1.SharedVolumeTopStatus{ID: lB, LVUUID: "uuid-3", PhysicalSizeKib: 4096}
	if err := env.Client.Status().Update(ctx, sv); err != nil {
		t.Fatalf("a new top's identity: %v", err)
	}
}

func newSharedLayer(id string) *blockstoriov1alpha1.SharedLayer {
	return &blockstoriov1alpha1.SharedLayer{
		ObjectMeta: metav1.ObjectMeta{Name: "san-a." + id},
		Spec: blockstoriov1alpha1.SharedLayerSpec{
			SharedSpaceID: "san-a", ID: id, LVName: "bsl_" + id, VirtualSizeKib: 1 << 20,
		},
	}
}

// S22, S25 and 4.1: what the layer's CRD refuses.
func TestSharedLayerCEL(t *testing.T) {
	env := harness.Start(t)
	ctx := context.Background()

	bad := newSharedLayer(lZ)
	bad.Name = "san-b." + lZ
	expectRefusal(t, env.Client.Create(ctx, bad), "the name is <sharedSpaceID>.<id>")

	layer := newSharedLayer(lA)
	if err := env.Client.Create(ctx, layer); err != nil {
		t.Fatal(err)
	}

	reload := func() {
		t.Helper()

		if err := env.Client.Get(ctx, client.ObjectKey{Name: layer.Name}, layer); err != nil {
			t.Fatal(err)
		}
	}

	for name, mutate := range map[string]func(*blockstoriov1alpha1.SharedLayerSpec){
		"lvName is immutable":         func(s *blockstoriov1alpha1.SharedLayerSpec) { s.LVName = "bsl_other" },
		"virtualSizeKib is immutable": func(s *blockstoriov1alpha1.SharedLayerSpec) { s.VirtualSizeKib++ },
	} {
		reload()
		mutate(&layer.Spec)
		expectRefusal(t, env.Client.Update(ctx, layer), name)
	}

	// S22: removeConfirmed only in a write after the one that set
	// removing.
	reload()
	layer.Spec.Removing, layer.Spec.RemoveConfirmed = true, true
	expectRefusal(t, env.Client.Update(ctx, layer), "set only in a write after")

	reload()
	layer.Spec.Removing = true
	if err := env.Client.Update(ctx, layer); err != nil {
		t.Fatalf("removing: %v", err)
	}

	layer.Spec.Removing = false
	if err := env.Client.Update(ctx, layer); err != nil {
		t.Fatalf("removing cleared before the confirm: %v", err)
	}

	layer.Spec.Removing = true
	if err := env.Client.Update(ctx, layer); err != nil {
		t.Fatalf("removing again: %v", err)
	}

	layer.Spec.RemoveConfirmed = true
	if err := env.Client.Update(ctx, layer); err != nil {
		t.Fatalf("removeConfirmed: %v", err)
	}

	layer.Spec.Removing = false
	expectRefusal(t, env.Client.Update(ctx, layer), "removeConfirmed needs removing")

	reload()
	layer.Spec.Removing, layer.Spec.RemoveConfirmed = false, false
	expectRefusal(t, env.Client.Update(ctx, layer), "removeConfirmed cannot be cleared")

	// Review r1 MINOR 11: the origin is fixed at the freeze.
	reload()
	layer.Spec.Origin = &blockstoriov1alpha1.SharedLayerOrigin{ResourceDefinition: "vm-a", VolumeNumber: 0}
	expectRefusal(t, env.Client.Update(ctx, layer), "origin is immutable")

	frozenFrom := newSharedLayer(lZ)
	frozenFrom.Spec.Origin = &blockstoriov1alpha1.SharedLayerOrigin{ResourceDefinition: "vm-a", VolumeNumber: 0}
	if err := env.Client.Create(ctx, frozenFrom); err != nil {
		t.Fatal(err)
	}

	frozenFrom.Spec.Origin.VolumeNumber = 1
	expectRefusal(t, env.Client.Update(ctx, frozenFrom), "origin is immutable")

	if err := env.Client.Get(ctx, client.ObjectKey{Name: frozenFrom.Name}, frozenFrom); err != nil {
		t.Fatal(err)
	}

	frozenFrom.Spec.Origin = nil
	expectRefusal(t, env.Client.Update(ctx, frozenFrom), "origin is immutable")

	// Stand run Z5: a backing is never cleared, and moves only under the
	// record of the layer above a commit's top.
	above := newSharedLayer(lD)
	above.Spec.Backing = "san-a." + lC

	if err := env.Client.Create(ctx, above); err != nil {
		t.Fatal(err)
	}

	above.Spec.Backing = ""
	expectRefusal(t, env.Client.Update(ctx, above), "backing cannot be cleared")

	if err := env.Client.Get(ctx, client.ObjectKey{Name: above.Name}, above); err != nil {
		t.Fatal(err)
	}

	above.Spec.Backing = "san-a." + lA
	expectRefusal(t, env.Client.Update(ctx, above), "backing changes only under the merge record of the layer above")

	if err := env.Client.Get(ctx, client.ObjectKey{Name: above.Name}, above); err != nil {
		t.Fatal(err)
	}

	above.Spec.Merge = &blockstoriov1alpha1.SharedLayerMerge{
		Volume: "vm-a-0001", Node: "n1", Epoch: 3, Role: blockstoriov1alpha1.SharedLayerMergeRoleAbove,
	}
	if err := env.Client.Update(ctx, above); err != nil {
		t.Fatalf("the above record: %v", err)
	}

	above.Spec.Backing = "san-a." + lA
	if err := env.Client.Update(ctx, above); err != nil {
		t.Fatalf("the result's reback: %v", err)
	}

	// S25: a merge record is taken only when the field is empty.
	other := newSharedLayer(lB)
	if err := env.Client.Create(ctx, other); err != nil {
		t.Fatal(err)
	}

	record := func(volume string) *blockstoriov1alpha1.SharedLayerMerge {
		return &blockstoriov1alpha1.SharedLayerMerge{
			Volume: volume, Node: "n1", Epoch: 4, Role: blockstoriov1alpha1.SharedLayerMergeRoleBase,
		}
	}

	// Review r1 MINOR 11: a record is taken without rechecked and
	// closeGrowth, by an update or with the layer.
	for _, flag := range []func(*blockstoriov1alpha1.SharedLayerMerge){
		func(m *blockstoriov1alpha1.SharedLayerMerge) { m.Rechecked = true },
		func(m *blockstoriov1alpha1.SharedLayerMerge) { m.CloseGrowth = true },
	} {
		other.Spec.Merge = record("vm-a-00000")
		flag(other.Spec.Merge)
		expectRefusal(t, env.Client.Update(ctx, other), "taken without rechecked")

		if err := env.Client.Get(ctx, client.ObjectKey{Name: other.Name}, other); err != nil {
			t.Fatal(err)
		}

		born := newSharedLayer(lC)
		born.Spec.Merge = record("vm-a-00000")
		flag(born.Spec.Merge)
		expectRefusal(t, env.Client.Create(ctx, born), "taken without rechecked")
	}

	other.Spec.Merge = record("vm-a-00000")
	if err := env.Client.Update(ctx, other); err != nil {
		t.Fatalf("a record: %v", err)
	}

	other.Spec.Merge = record("vm-b-00000")
	expectRefusal(t, env.Client.Update(ctx, other), "replaced only after it was cleared")

	if err := env.Client.Get(ctx, client.ObjectKey{Name: other.Name}, other); err != nil {
		t.Fatal(err)
	}

	other.Spec.Merge = nil
	if err := env.Client.Update(ctx, other); err != nil {
		t.Fatalf("clear: %v", err)
	}

	other.Spec.Merge = record("vm-b-00000")
	if err := env.Client.Update(ctx, other); err != nil {
		t.Fatalf("a record after the clear: %v", err)
	}

	// S25: rechecked and closeGrowth are set once on the record and
	// cleared only with it.
	other.Spec.Merge.Rechecked = true
	if err := env.Client.Update(ctx, other); err != nil {
		t.Fatalf("rechecked: %v", err)
	}

	other.Spec.Merge.CloseGrowth = true
	if err := env.Client.Update(ctx, other); err != nil {
		t.Fatalf("closeGrowth: %v", err)
	}

	other.Spec.Merge.Rechecked = false
	expectRefusal(t, env.Client.Update(ctx, other), "rechecked cannot be cleared")

	if err := env.Client.Get(ctx, client.ObjectKey{Name: other.Name}, other); err != nil {
		t.Fatal(err)
	}

	other.Spec.Merge.CloseGrowth = false
	expectRefusal(t, env.Client.Update(ctx, other), "closeGrowth cannot be cleared")

	if err := env.Client.Get(ctx, client.ObjectKey{Name: other.Name}, other); err != nil {
		t.Fatal(err)
	}

	other.Spec.Merge = nil
	if err := env.Client.Update(ctx, other); err != nil {
		t.Fatalf("clear a closed record: %v", err)
	}

	other.Spec.Merge = record("vm-b-00000")
	if err := env.Client.Update(ctx, other); err != nil {
		t.Fatalf("a fresh record: %v", err)
	}

	// Status: the generation never goes back, the LV's identity is set
	// once.
	other.Status.WriteGeneration, other.Status.LVUUID = 2, "uuid-1"
	if err := env.Client.Status().Update(ctx, other); err != nil {
		t.Fatalf("status: %v", err)
	}

	other.Status.WriteGeneration = 1
	expectRefusal(t, env.Client.Status().Update(ctx, other), "writeGeneration never decreases")

	if err := env.Client.Get(ctx, client.ObjectKey{Name: other.Name}, other); err != nil {
		t.Fatal(err)
	}

	other.Status.LVUUID = "uuid-2"
	expectRefusal(t, env.Client.Status().Update(ctx, other), "status.lvUUID is immutable")
}

// S31: the CRD refuses a nextTop that is the top or a layer of the chain,
// or on a raw volume; a fresh one is written without an epoch.
func TestSharedVolumeNextTopCEL(t *testing.T) {
	env := harness.Start(t)
	ctx := context.Background()

	sv := newSharedVolume("next-top", blockstoriov1alpha1.SharedVolumeFormatQcow2, epochAt(5))
	setChainState(sv, chainState{top: celTop(lB, 4096, false), chain: celChain(lA), attach: epochAt(5)})

	if err := env.Client.Create(ctx, sv); err != nil {
		t.Fatal(err)
	}

	for _, bad := range []string{lB, lA} {
		sv.Spec.NextTop = celTop(bad, 4096, true)
		expectRefusal(t, env.Client.Update(ctx, sv), "neither the top nor in the chain")
	}

	sv.Spec.NextTop = celTop(lC, 4096, true)
	if err := env.Client.Update(ctx, sv); err != nil {
		t.Fatalf("a fresh nextTop without an epoch: %v", err)
	}

	raw := newSharedVolume("next-top-raw", blockstoriov1alpha1.SharedVolumeFormatRaw, blockstoriov1alpha1.SharedVolumeAttach{Epoch: 1})
	raw.Spec.NextTop = celTop(lC, 4096, true)
	expectRefusal(t, env.Client.Create(ctx, raw), "nextTop is set only for qcow2")
}

// S44: a cut is written only with a new top, and only on qcow2; it is
// cleared without an epoch.
func TestSharedVolumeCutCEL(t *testing.T) {
	env := harness.Start(t)
	ctx := context.Background()

	cut := &blockstoriov1alpha1.SharedVolumeCut{
		ID: "0123abcd", Node: "node-a", Volumes: []string{"cut-a", "cut-b"}, Deadline: metav1.Now(),
	}

	sv := newSharedVolume("cut", blockstoriov1alpha1.SharedVolumeFormatQcow2, epochAt(5, "node-a"))
	setChainState(sv, chainState{top: celTop(lB, 4096, false), chain: celChain(lA), attach: epochAt(5, "node-a")})

	if err := env.Client.Create(ctx, sv); err != nil {
		t.Fatal(err)
	}

	sv.Spec.Cut = cut.DeepCopy()
	expectRefusal(t, env.Client.Update(ctx, sv), "cut is set only together with a new top")

	setChainState(sv, chainState{top: celTop(lC, 4096, false), chain: celChain(lA, lB), attach: epochAt(6, "node-a")})

	if err := env.Client.Update(ctx, sv); err != nil {
		t.Fatalf("a cut with a new top: %v", err)
	}

	sv.Spec.Cut.ID = "0123abce"
	expectRefusal(t, env.Client.Update(ctx, sv), "cut is set only together with a new top")

	sv.Spec.Cut = nil
	if err := env.Client.Update(ctx, sv); err != nil {
		t.Fatalf("a cut cleared without an epoch: %v", err)
	}

	raw := newSharedVolume("cut-raw", blockstoriov1alpha1.SharedVolumeFormatRaw, blockstoriov1alpha1.SharedVolumeAttach{Epoch: 1})
	raw.Spec.Cut = cut.DeepCopy()
	expectRefusal(t, env.Client.Create(ctx, raw), "cut is set only for qcow2")

	one := newSharedVolume("cut-one", blockstoriov1alpha1.SharedVolumeFormatQcow2, blockstoriov1alpha1.SharedVolumeAttach{Epoch: 1})
	one.Spec.Cut = cut.DeepCopy()
	one.Spec.Cut.Volumes = []string{"cut-one"}
	expectRefusal(t, env.Client.Create(ctx, one), "volumes")
}

// docs/shared-lun-snapshots.md S9: the grant that clears a pristine top
// is one write under the next epoch, which the API server takes.
func TestSharedVolumeGrantClearsPristine(t *testing.T) {
	env := harness.Start(t)
	ctx := context.Background()
	st := k8sstore.New(env.Client)

	sv := newSharedVolume("pristine-grant", blockstoriov1alpha1.SharedVolumeFormatQcow2, epochAt(5))
	setChainState(sv, chainState{top: celTop(lB, 4096, true), chain: celChain(lA), attach: epochAt(5)})

	if err := env.Client.Create(ctx, sv); err != nil {
		t.Fatal(err)
	}

	got, err := st.SharedVolumes().UpdateAttach(ctx, sv.Name,
		func(*blockstoriov1alpha1.SharedVolume) (blockstoriov1alpha1.SharedVolumeAttach, bool, error) {
			return epochAt(6, "node-a"), true, nil
		})
	if err != nil {
		t.Fatalf("grant: %v", err)
	}

	if got.Spec.Top.Pristine || got.Spec.Attach.WriterNode != "node-a" {
		t.Fatalf("grant wrote %+v", got.Spec)
	}
}
