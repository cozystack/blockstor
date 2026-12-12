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

package controller

import (
	"strings"
	"testing"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/sharedlun/vg"
)

// D61, stand run 3: the left-behind report of a member not done says
// what its case leaves. An offline node keeps its keys until it returns;
// a node that finds no device of the space's PV (the LUN is gone, as for
// lio-c) has nothing to come back for and leaves no key on a device it
// reaches; an online node whose part failed may leave its keys.
func TestLeftBehindTellsAGoneLUNFromAnOfflineNode(t *testing.T) {
	t.Parallel()

	noPV := "resolve the PV of lio-c: PV r0ZfBf: " + vg.ErrDeviceNotFound.Error()

	cases := []struct {
		name    string
		waiting waitingMember
		want    []string
		notWant []string
	}{{
		name:    "offline",
		waiting: waitingMember{node: "n2", why: "its node is offline", offline: true},
		want:    []string{"may stay until the node returns", "n2 (its node is offline)"},
		notWant: []string{"no longer exists"},
	}, {
		name:    "gone LUN",
		waiting: waitingMember{node: "n0", why: noPV, noPV: true},
		want:    []string{"no longer exists", "no key of the space is left", "n0 (" + noPV + ")"},
		notWant: []string{"until the node returns", "come back", "may stay"},
	}, {
		name:    "failed online",
		waiting: waitingMember{node: "n1", why: "unregister on /dev/sdb: i/o error"},
		want:    []string{"its part failed", "keys may stay on the LUN", "n1 (unregister on /dev/sdb"},
		notWant: []string{"until the node returns", "no longer exists"},
	}}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			got := leftBehind(&blockstoriov1alpha1.SharedSpace{}, []waitingMember{tc.waiting})

			for _, w := range tc.want {
				if !strings.Contains(got, w) {
					t.Errorf("want %q in %q", w, got)
				}
			}

			for _, w := range tc.notWant {
				if strings.Contains(got, w) {
					t.Errorf("want no %q in %q", w, got)
				}
			}
		})
	}
}
