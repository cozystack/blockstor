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
	"strings"
	"testing"

	"github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/validate"
)

func top(id string, sizeKib int64, pristine bool) *v1alpha1.SharedVolumeTop {
	return &v1alpha1.SharedVolumeTop{ID: id, LVName: "bsl_" + id, PhysicalSizeKib: sizeKib, Pristine: pristine}
}

func chain(ids ...string) []v1alpha1.SharedChainEntry {
	out := make([]v1alpha1.SharedChainEntry, 0, len(ids))
	for _, id := range ids {
		out = append(out, v1alpha1.SharedChainEntry{Layer: "san-a." + id, ID: id, LVName: "bsl_" + id})
	}

	return out
}

func at(epoch int64, nodes ...string) v1alpha1.SharedVolumeAttach {
	return v1alpha1.SharedVolumeAttach{Epoch: epoch, Nodes: nodes}
}

type chainSpec struct {
	top    *v1alpha1.SharedVolumeTop
	chain  []v1alpha1.SharedChainEntry
	merge  *v1alpha1.SharedVolumeMerge
	attach v1alpha1.SharedVolumeAttach
}

func (c chainSpec) spec() *v1alpha1.SharedVolumeSpec {
	return &v1alpha1.SharedVolumeSpec{
		Format: v1alpha1.SharedVolumeFormatQcow2, Top: c.top, Chain: c.chain, Merge: c.merge, Attach: c.attach,
	}
}

// The same transitions as the CRD's envtest (tests/integration,
// TestSharedVolumeChainCEL): the in-process copy refuses what CEL
// refuses, with the same words.
func TestSharedVolumeChainChange(t *testing.T) {
	t.Parallel()

	const a, b, c, d, z = "0000000a", "0000000b", "0000000c", "0000000d", "0000000f"

	stream := &v1alpha1.SharedVolumeMerge{Kind: v1alpha1.SharedVolumeMergeStream, Layer: a, Into: b}

	for _, tc := range []struct {
		name          string
		before, after chainSpec
		msg           string
	}{
		{
			name:   "offline-snapshot",
			before: chainSpec{top: top(a, 4096, false), attach: at(3)},
			after:  chainSpec{top: top(b, 4096, true), chain: chain(a), attach: at(4)},
		},
		{
			name:   "snapshot-onto-a-chain",
			before: chainSpec{top: top(c, 4096, false), chain: chain(a, b), attach: at(5, "n1")},
			after:  chainSpec{top: top(d, 4096, false), chain: chain(a, b, c), attach: at(6, "n1")},
		},
		{
			name:   "first-snapshot-of-a-volume-without-a-top",
			before: chainSpec{attach: at(2)},
			after:  chainSpec{top: top(b, 4096, true), chain: chain(z), attach: at(3)},
		},
		{
			name:   "merge-drops-a-middle-entry",
			before: chainSpec{top: top(d, 4096, false), chain: chain(a, b, c), attach: at(5)},
			after:  chainSpec{top: top(d, 4096, false), chain: chain(a, c), attach: at(6)},
		},
		{
			name:   "merge-drops-the-only-entry",
			before: chainSpec{top: top(b, 4096, false), chain: chain(a), attach: at(5)},
			after:  chainSpec{top: top(b, 4096, false), attach: at(6)},
		},
		{
			name:   "merge-recorded",
			before: chainSpec{top: top(b, 4096, false), chain: chain(a), attach: at(5, "n1")},
			after:  chainSpec{top: top(b, 4096, false), chain: chain(a), merge: stream, attach: at(6, "n1")},
		},
		{
			name:   "top-floor-raised-without-an-epoch",
			before: chainSpec{top: top(b, 4096, false), attach: at(5)},
			after:  chainSpec{top: top(b, 8192, false), attach: at(5)},
		},
		{
			name:   "pristine-cleared-with-the-grant",
			before: chainSpec{top: top(b, 4096, true), chain: chain(a), attach: at(5)},
			after:  chainSpec{top: top(b, 4096, false), chain: chain(a), attach: at(6, "n1")},
		},

		{
			name: "chain-change-without-an-epoch", msg: "every change of top, chain or merge",
			before: chainSpec{top: top(a, 4096, false), attach: at(3)},
			after:  chainSpec{top: top(b, 4096, true), chain: chain(a), attach: at(3)},
		},
		{
			name: "pristine-changed-without-an-epoch", msg: "every change of top, chain or merge",
			before: chainSpec{top: top(b, 4096, true), attach: at(3)},
			after:  chainSpec{top: top(b, 4096, false), attach: at(3)},
		},
		{
			name: "merge-without-an-epoch", msg: "every change of top, chain or merge",
			before: chainSpec{top: top(b, 4096, false), chain: chain(a), attach: at(5)},
			after:  chainSpec{top: top(b, 4096, false), chain: chain(a), merge: stream, attach: at(5)},
		},
		{
			name: "append-without-a-new-top", msg: "chain changes only",
			before: chainSpec{top: top(b, 4096, false), chain: chain(a), attach: at(3)},
			after:  chainSpec{top: top(b, 4096, false), chain: chain(a, c), attach: at(4)},
		},
		{
			name: "append-of-another-layer-than-the-old-top", msg: "chain changes only",
			before: chainSpec{top: top(a, 4096, false), attach: at(3)},
			after:  chainSpec{top: top(b, 4096, true), chain: chain(z), attach: at(4)},
		},
		{
			name: "two-entries-removed", msg: "chain changes only",
			before: chainSpec{top: top(d, 4096, false), chain: chain(a, b, c), attach: at(5)},
			after:  chainSpec{top: top(d, 4096, false), chain: chain(a), attach: at(6)},
		},
		{
			name: "chain-reordered", msg: "chain changes only",
			before: chainSpec{top: top(c, 4096, false), chain: chain(a, b), attach: at(5)},
			after:  chainSpec{top: top(c, 4096, false), chain: chain(b, a), attach: at(6)},
		},
		{
			name: "removal-with-a-new-top", msg: "chain changes only",
			before: chainSpec{top: top(c, 4096, false), chain: chain(a, b), attach: at(5)},
			after:  chainSpec{top: top(d, 4096, false), chain: chain(a), attach: at(6)},
		},
		{
			name: "new-top-without-an-append", msg: "top.id changes only",
			before: chainSpec{top: top(a, 4096, false), attach: at(3)},
			after:  chainSpec{top: top(b, 4096, false), attach: at(4)},
		},
		{
			name: "first-top-without-an-append", msg: "a first top comes only",
			before: chainSpec{attach: at(2)},
			after:  chainSpec{top: top(b, 4096, true), attach: at(3)},
		},
		{
			name: "top-removed", msg: "top.id changes only",
			before: chainSpec{top: top(a, 4096, false), attach: at(3)},
			after:  chainSpec{attach: at(4)},
		},
		{
			name: "snapshot-with-two-nodes", msg: "while two nodes are attached",
			before: chainSpec{top: top(a, 4096, false), attach: at(3, "n1", "n2")},
			after:  chainSpec{top: top(b, 4096, false), chain: chain(a), attach: at(4, "n1", "n2")},
		},
		{
			name: "second-node-in-the-snapshot-write", msg: "while two nodes are attached",
			before: chainSpec{top: top(a, 4096, false), attach: at(3, "n1")},
			after:  chainSpec{top: top(b, 4096, false), chain: chain(a), attach: at(4, "n1", "n2")},
		},
		{
			name: "merge-with-two-nodes", msg: "merge is empty while two nodes",
			before: chainSpec{top: top(b, 4096, false), chain: chain(a), attach: at(5, "n1", "n2")},
			after:  chainSpec{top: top(b, 4096, false), chain: chain(a), merge: stream, attach: at(6, "n1", "n2")},
		},
		{
			name: "top-floor-lowered", msg: "never decreases",
			before: chainSpec{top: top(b, 8192, false), attach: at(5)},
			after:  chainSpec{top: top(b, 4096, false), attach: at(5)},
		},
		{
			name: "top-in-the-chain", msg: "the top is not in the chain",
			before: chainSpec{top: top(a, 4096, false), attach: at(3)},
			after:  chainSpec{top: top(b, 4096, true), chain: chain(b), attach: at(4)},
		},
		{
			name: "chain-entries-twice", msg: "chain entries are distinct",
			before: chainSpec{top: top(c, 4096, false), attach: at(3)},
			after:  chainSpec{top: top(d, 4096, true), chain: chain(c, c), attach: at(4)},
		},
		{
			name: "merge-without-a-top", msg: "merge needs a top",
			before: chainSpec{attach: at(3)},
			after:  chainSpec{merge: stream, attach: at(4)},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			err := validate.SharedVolumeChainChange(tc.before.spec(), tc.after.spec())
			if tc.msg == "" {
				if err != nil {
					t.Fatalf("legal transition refused: %v", err)
				}

				return
			}

			if !errors.Is(err, validate.ErrSharedChain) || !strings.Contains(err.Error(), tc.msg) {
				t.Fatalf("err = %v; want a refusal naming %q", err, tc.msg)
			}
		})
	}
}

func TestSharedVolumeChainOnlyForQcow2(t *testing.T) {
	t.Parallel()

	spec := &v1alpha1.SharedVolumeSpec{Format: v1alpha1.SharedVolumeFormatRaw, Top: top("0000000a", 4096, true)}

	err := validate.SharedVolumeChain(spec)
	if !errors.Is(err, validate.ErrSharedChain) || !strings.Contains(err.Error(), "only for qcow2") {
		t.Fatalf("err = %v; want the raw refusal", err)
	}
}

// S31: nextTop is a qcow2 volume's next top, neither its top nor a layer
// of its chain.
func TestSharedVolumeNextTop(t *testing.T) {
	t.Parallel()

	const a, b, c = "0000000a", "0000000b", "0000000c"

	for name, tc := range map[string]struct {
		spec v1alpha1.SharedVolumeSpec
		msg  string
	}{
		"fresh": {spec: v1alpha1.SharedVolumeSpec{
			Format: v1alpha1.SharedVolumeFormatQcow2, Top: top(b, 4096, false), Chain: chain(a), NextTop: top(c, 4096, true),
		}},
		"the-top": {spec: v1alpha1.SharedVolumeSpec{
			Format: v1alpha1.SharedVolumeFormatQcow2, Top: top(b, 4096, false), NextTop: top(b, 4096, true),
		}, msg: "neither the top nor in the chain"},
		"in-the-chain": {spec: v1alpha1.SharedVolumeSpec{
			Format: v1alpha1.SharedVolumeFormatQcow2, Top: top(b, 4096, false), Chain: chain(a), NextTop: top(a, 4096, true),
		}, msg: "neither the top nor in the chain"},
		"raw": {spec: v1alpha1.SharedVolumeSpec{
			Format: v1alpha1.SharedVolumeFormatRaw, NextTop: top(c, 4096, true),
		}, msg: "only for qcow2"},
	} {
		err := validate.SharedVolumeChain(&tc.spec)
		if tc.msg == "" && err != nil {
			t.Errorf("%s: %v", name, err)
		}

		if tc.msg != "" && (!errors.Is(err, validate.ErrSharedChain) || !strings.Contains(err.Error(), tc.msg)) {
			t.Errorf("%s: err = %v; want %q", name, err, tc.msg)
		}
	}
}

// S44: a cut is a qcow2 volume's, of two volumes or more, and is set
// only together with a new top; it is cleared at any time.
func TestSharedVolumeCut(t *testing.T) {
	t.Parallel()

	const a, b, c = "0000000a", "0000000b", "0000000c"

	cut := &v1alpha1.SharedVolumeCut{ID: "0123abcd", Node: "n1", Volumes: []string{"v1", "v2"}}
	running := v1alpha1.SharedVolumeSpec{
		Format: v1alpha1.SharedVolumeFormatQcow2, Top: top(b, 4096, false), Chain: chain(a),
		Attach: at(5, "n1"),
	}

	switched := running
	switched.Top, switched.Chain, switched.Attach, switched.Cut = top(c, 4096, false), chain(a, b), at(6, "n1"), cut

	if err := validate.SharedVolumeChainChange(&running, &switched); err != nil {
		t.Fatalf("a cut with a new top: %v", err)
	}

	alone := running
	alone.Cut = cut

	err := validate.SharedVolumeChainChange(&running, &alone)
	if !errors.Is(err, validate.ErrSharedChain) || !strings.Contains(err.Error(), "only together with a new top") {
		t.Fatalf("err = %v; want the cut refused without a new top", err)
	}

	other := switched
	other.Cut = &v1alpha1.SharedVolumeCut{ID: "0123abce", Node: "n1", Volumes: []string{"v1", "v2"}}

	err = validate.SharedVolumeChainChange(&switched, &other)
	if !errors.Is(err, validate.ErrSharedChain) || !strings.Contains(err.Error(), "only together with a new top") {
		t.Fatalf("err = %v; want another cut refused on the same top", err)
	}

	cleared := switched
	cleared.Cut = nil

	if err := validate.SharedVolumeChainChange(&switched, &cleared); err != nil {
		t.Fatalf("a cut cleared: %v", err)
	}

	for name, spec := range map[string]v1alpha1.SharedVolumeSpec{
		"raw": {Format: v1alpha1.SharedVolumeFormatRaw, Cut: cut},
		"one": {Format: v1alpha1.SharedVolumeFormatQcow2, Cut: &v1alpha1.SharedVolumeCut{ID: "0123abcd", Volumes: []string{"v1"}}},
	} {
		if err := validate.SharedVolumeChain(&spec); !errors.Is(err, validate.ErrSharedChain) {
			t.Errorf("%s: err = %v; want a refusal", name, err)
		}
	}
}
