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

package attach_test

import (
	"errors"
	"testing"

	"github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/sharedlun/attach"
)

func TestDecide(t *testing.T) {
	t.Parallel()

	raw, qcow2 := v1alpha1.SharedVolumeFormatRaw, v1alpha1.SharedVolumeFormatQcow2
	mapped, open, none := attach.Local{Mapped: true}, attach.Local{Mapped: true, Open: true}, attach.Local{}

	rows := []struct {
		name   string
		format v1alpha1.SharedVolumeFormat
		cur    v1alpha1.SharedVolumeAttach
		phase  v1alpha1.SharedVolumePhase
		local  attach.Local
		want   attach.Action
	}{
		{"member maps", raw, v1alpha1.SharedVolumeAttach{Nodes: []string{"n"}}, "", none, attach.Activate},
		{"member keeps", raw, v1alpha1.SharedVolumeAttach{Nodes: []string{"n"}}, "", open, attach.Keep},
		{
			"member waits while another node lets go", raw,
			v1alpha1.SharedVolumeAttach{Nodes: []string{"n"}, Releasing: []v1alpha1.SharedVolumeRelease{{Node: "a"}}},
			"", none, attach.Wait,
		},
		{
			"a member that already maps keeps its mapping while another lets go", raw,
			v1alpha1.SharedVolumeAttach{Nodes: []string{"n"}, Releasing: []v1alpha1.SharedVolumeRelease{{Node: "a"}}},
			"", mapped, attach.Keep,
		},
		{"member waits for the LV", raw, v1alpha1.SharedVolumeAttach{Nodes: []string{"n"}}, v1alpha1.SharedVolumePhaseCreating, none, attach.Wait},
		{"qcow2 writer maps", qcow2, v1alpha1.SharedVolumeAttach{Nodes: []string{"n"}, WriterNode: "n"}, "", none, attach.Activate},
		{"qcow2 non-writer stands by", qcow2, v1alpha1.SharedVolumeAttach{Nodes: []string{"a", "n"}, WriterNode: "a"}, "", none, attach.Standby},
		{"qcow2 non-writer holding a mapping stands by", qcow2, v1alpha1.SharedVolumeAttach{Nodes: []string{"a", "n"}, WriterNode: "a"}, "", mapped, attach.Standby},
		{"releasing closed", raw, v1alpha1.SharedVolumeAttach{Releasing: []v1alpha1.SharedVolumeRelease{{Node: "n"}}}, "", mapped, attach.Release},
		{"releasing open waits", raw, v1alpha1.SharedVolumeAttach{Releasing: []v1alpha1.SharedVolumeRelease{{Node: "n"}}}, "", open, attach.Wait},
		{"releasing done", raw, v1alpha1.SharedVolumeAttach{Releasing: []v1alpha1.SharedVolumeRelease{{Node: "n"}}}, "", none, attach.Keep},
		{"fenced is killed, open or not", raw, v1alpha1.SharedVolumeAttach{Fenced: []v1alpha1.SharedVolumeFence{{Node: "n"}}}, "", open, attach.Kill},
		{"in no list with a mapping is killed", raw, v1alpha1.SharedVolumeAttach{Nodes: []string{"a"}}, "", mapped, attach.Kill},
		{"in no list without one", raw, v1alpha1.SharedVolumeAttach{Nodes: []string{"a"}}, "", none, attach.Keep},
	}

	for _, tc := range rows {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			vol := volume(tc.format, tc.cur)
			if tc.phase != "" {
				vol.Status.Phase = tc.phase
			}

			if got := attach.Decide(vol, "n", tc.local); got != tc.want {
				t.Fatalf("Decide = %s, want %s", got, tc.want)
			}
		})
	}
}

func TestNobodyElse(t *testing.T) {
	t.Parallel()

	raw := volume(v1alpha1.SharedVolumeFormatRaw, v1alpha1.SharedVolumeAttach{
		Epoch: 4, Nodes: []string{"n"}, Fenced: []v1alpha1.SharedVolumeFence{{Node: "f", Epoch: 2}},
	})

	ok := reports(
		online("i", v1alpha1.ResourceSharedStateInactive, 4, false),
		online("f", v1alpha1.ResourceSharedStateActive, 1, true), // fenced: overruled
	)
	if err := attach.NobodyElse(raw, "n", ok); err != nil {
		t.Fatalf("refused: %v", err)
	}

	// A node outside nodes that still reports Active, even at an old
	// epoch: the stale status a race could show (6.1).
	stale := reports(online("a", v1alpha1.ResourceSharedStateActive, 2, false))
	if err := attach.NobodyElse(raw, "n", stale); !errors.Is(err, attach.ErrHeldElsewhere) {
		t.Fatalf("err %v, want ErrHeldElsewhere", err)
	}

	// A second member of nodes may be active on a raw volume.
	dual := volume(v1alpha1.SharedVolumeFormatRaw, v1alpha1.SharedVolumeAttach{Epoch: 4, Nodes: []string{"a", "n"}})
	if err := attach.NobodyElse(dual, "n", stale); err != nil {
		t.Fatalf("refused the second consumer: %v", err)
	}

	// qcow2: any other attachment with the image open refuses, a member
	// of nodes included.
	thin := volume(v1alpha1.SharedVolumeFormatQcow2, v1alpha1.SharedVolumeAttach{
		Epoch: 6, Nodes: []string{"a", "n"}, WriterNode: "n",
	})
	open := online("a", v1alpha1.ResourceSharedStateActive, 6, false)
	epoch := int64(5)
	open.Shared.ImageOpenEpoch = &epoch

	if err := attach.NobodyElse(thin, "n", reports(open)); !errors.Is(err, attach.ErrHeldElsewhere) {
		t.Fatalf("err %v, want ErrHeldElsewhere", err)
	}
}
