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

func layerSpec(mutate func(*v1alpha1.SharedLayerSpec)) *v1alpha1.SharedLayerSpec {
	out := &v1alpha1.SharedLayerSpec{SharedSpaceID: "san-a", ID: "0000000a", LVName: "bsl_0000000a", VirtualSizeKib: 1024}
	if mutate != nil {
		mutate(out)
	}

	return out
}

func mergeRecord(volume string) *v1alpha1.SharedLayerMerge {
	return &v1alpha1.SharedLayerMerge{Volume: volume, Node: "n1", Epoch: 4, Role: v1alpha1.SharedLayerMergeRoleBase}
}

func flagged(rechecked, closeGrowth bool) *v1alpha1.SharedLayerSpec {
	return layerSpec(func(s *v1alpha1.SharedLayerSpec) {
		s.Merge = mergeRecord("vm-a")
		s.Merge.Rechecked, s.Merge.CloseGrowth = rechecked, closeGrowth
	})
}

// The in-process copy of the SharedLayer spec rules refuses what the CRD
// refuses (tests/integration, TestSharedLayerCEL).
func TestSharedLayerChange(t *testing.T) {
	t.Parallel()

	base := layerSpec(nil)
	removing := layerSpec(func(s *v1alpha1.SharedLayerSpec) { s.Removing = true })
	confirmed := layerSpec(func(s *v1alpha1.SharedLayerSpec) { s.Removing, s.RemoveConfirmed = true, true })
	merged := layerSpec(func(s *v1alpha1.SharedLayerSpec) { s.Merge = mergeRecord("vm-a") })

	for _, tc := range []struct {
		name      string
		old, next *v1alpha1.SharedLayerSpec
		msg       string
	}{
		{name: "mark", old: base, next: removing},
		{name: "unmark", old: removing, next: base},
		{name: "confirm", old: removing, next: confirmed},
		{name: "backing", old: base, next: layerSpec(func(s *v1alpha1.SharedLayerSpec) { s.Backing = "san-a.0000000b" })},
		{name: "record", old: base, next: merged},
		{name: "clear-record", old: merged, next: base},
		{name: "lv-name", old: base, next: layerSpec(func(s *v1alpha1.SharedLayerSpec) { s.LVName = "x" }), msg: "immutable"},
		{name: "size", old: base, next: layerSpec(func(s *v1alpha1.SharedLayerSpec) { s.VirtualSizeKib++ }), msg: "immutable"},
		{name: "confirm-with-the-mark", old: base, next: confirmed, msg: "only in a write after"},
		{
			name: "confirm-without-removing", old: removing,
			next: layerSpec(func(s *v1alpha1.SharedLayerSpec) { s.RemoveConfirmed = true }), msg: "needs removing",
		},
		{
			name: "unmark-after-the-confirm", old: confirmed,
			next: layerSpec(func(s *v1alpha1.SharedLayerSpec) { s.RemoveConfirmed = true }), msg: "needs removing",
		},
		{name: "unconfirm", old: confirmed, next: removing, msg: "cannot be cleared"},
		{
			name: "replace-record", old: merged,
			next: layerSpec(func(s *v1alpha1.SharedLayerSpec) { s.Merge = mergeRecord("vm-b") }), msg: "replaced only after",
		},
		{name: "recheck", old: merged, next: flagged(true, false)},
		{name: "close-growth", old: flagged(true, false), next: flagged(true, true)},
		{name: "keep-a-closed-record", old: flagged(true, true), next: flagged(true, true)},
		{name: "clear-a-closed-record", old: flagged(true, true), next: base},
		{name: "uncheck", old: flagged(true, false), next: merged, msg: "rechecked cannot be cleared"},
		{name: "reopen-growth", old: flagged(false, true), next: merged, msg: "closeGrowth cannot be cleared"},
		{
			name: "another-node", old: merged,
			next: layerSpec(func(s *v1alpha1.SharedLayerSpec) { s.Merge = mergeRecord("vm-a"); s.Merge.Node = "n2" }),
			msg:  "replaced only after",
		},
		{
			name: "another-epoch", old: merged,
			next: layerSpec(func(s *v1alpha1.SharedLayerSpec) { s.Merge = mergeRecord("vm-a"); s.Merge.Epoch++ }),
			msg:  "replaced only after",
		},
		{
			name: "another-role", old: merged,
			next: layerSpec(func(s *v1alpha1.SharedLayerSpec) {
				s.Merge = mergeRecord("vm-a")
				s.Merge.Role = v1alpha1.SharedLayerMergeRoleTop
			}),
			msg: "replaced only after",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			err := validate.SharedLayerChange(tc.old, tc.next)
			if tc.msg == "" {
				if err != nil {
					t.Fatalf("legal change refused: %v", err)
				}

				return
			}

			if !errors.Is(err, validate.ErrSharedLayer) || !strings.Contains(err.Error(), tc.msg) {
				t.Fatalf("err = %v; want a refusal naming %q", err, tc.msg)
			}
		})
	}
}
