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
	"slices"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/sharedlun/attach"
	"github.com/cozystack/blockstor/pkg/sharedlun/reservation"
	"github.com/cozystack/blockstor/pkg/validate"
)

func volume(format v1alpha1.SharedVolumeFormat, cur v1alpha1.SharedVolumeAttach) *v1alpha1.SharedVolume {
	return &v1alpha1.SharedVolume{
		ObjectMeta: metav1.ObjectMeta{Name: "pvc-1-00000"},
		Spec:       v1alpha1.SharedVolumeSpec{Format: format, Attach: cur},
		Status:     v1alpha1.SharedVolumeStatus{Phase: v1alpha1.SharedVolumePhaseReady},
	}
}

// online is a node with a Resource that reports state at epoch.
func online(node string, state v1alpha1.ResourceSharedState, epoch int64, inUse bool) attach.Report {
	return attach.Report{
		Node: node, Online: true, Present: true, NodeExists: true, InUse: inUse,
		Shared: &v1alpha1.ResourceSharedStatus{State: state, ObservedEpoch: epoch},
	}
}

func reports(list ...attach.Report) attach.Reports {
	out := attach.Reports{}
	for _, r := range list {
		out[r.Node] = r
	}

	return out
}

// mustValid checks a change against the rules the CRD's CEL enforces, so a
// write the gate makes is never one the API server would refuse.
func mustValid(t *testing.T, vol *v1alpha1.SharedVolume, change attach.Change) {
	t.Helper()

	if !change.Changed {
		return
	}

	err := validate.SharedVolumeAttachChange(vol.Spec.Format, &vol.Spec.Attach, &change.Attach)
	if err != nil {
		t.Fatalf("the gate wrote what CEL refuses: %v\nbefore %+v\nafter  %+v", err, vol.Spec.Attach, change.Attach)
	}
}

// The rows of the table in 8.1 and the transitions of 8.2, raw and qcow2.
func TestMakeAvailable(t *testing.T) {
	t.Parallel()

	type row struct {
		name    string
		format  v1alpha1.SharedVolumeFormat
		cur     v1alpha1.SharedVolumeAttach
		reports attach.Reports
		opts    attach.Options
		want    v1alpha1.SharedVolumeAttach
		changed bool
		err     error
	}

	raw, qcow2 := v1alpha1.SharedVolumeFormatRaw, v1alpha1.SharedVolumeFormatQcow2
	dual := attach.Options{DualPrimary: true, SecondConsumerRaw: true}

	rows := []row{
		{
			name: "first attach", format: raw,
			cur: v1alpha1.SharedVolumeAttach{Epoch: 0}, reports: reports(),
			want: v1alpha1.SharedVolumeAttach{Epoch: 1, Nodes: []string{"b"}}, changed: true,
		},
		{
			name: "first attach qcow2 names the writer", format: qcow2,
			cur: v1alpha1.SharedVolumeAttach{Epoch: 3}, reports: reports(),
			want: v1alpha1.SharedVolumeAttach{Epoch: 4, Nodes: []string{"b"}, WriterNode: "b"}, changed: true,
		},
		{
			name: "repeat", format: raw,
			cur:     v1alpha1.SharedVolumeAttach{Epoch: 2, Nodes: []string{"b"}},
			reports: reports(online("b", v1alpha1.ResourceSharedStateActive, 2, true)),
			want:    v1alpha1.SharedVolumeAttach{Epoch: 2, Nodes: []string{"b"}},
		},
		{
			// A thick LV is active on several nodes: b is added, a is
			// never moved or released by another node's call.
			name: "raw: b is added beside an idle a", format: raw,
			cur:     v1alpha1.SharedVolumeAttach{Epoch: 2, Nodes: []string{"a"}},
			reports: reports(online("a", v1alpha1.ResourceSharedStateActive, 2, false)),
			want:    v1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{"a", "b"}},
			changed: true,
		},
		{
			// The stand race: a reported idle under the current epoch
			// before kubelet opened its device for pod A; pod B's RWX
			// attach on b must not take the volume from a.
			name: "raw: a stale idle report of a, second RWX attach", format: raw,
			cur:     v1alpha1.SharedVolumeAttach{Epoch: 1, Nodes: []string{"a"}},
			reports: reports(online("a", v1alpha1.ResourceSharedStateActive, 1, false)),
			opts:    dual,
			want:    v1alpha1.SharedVolumeAttach{Epoch: 2, Nodes: []string{"a", "b"}},
			changed: true,
		},
		{
			name: "move qcow2 hands the writer over on a report made after the call", format: qcow2,
			cur:     v1alpha1.SharedVolumeAttach{Epoch: 2, Nodes: []string{"a"}, WriterNode: "a"},
			reports: reports(online("a", v1alpha1.ResourceSharedStateActive, 2, false)),
			opts:    attach.Options{ObservedSince: 2},
			want: v1alpha1.SharedVolumeAttach{
				Epoch: 3, Nodes: []string{"b"}, WriterNode: "b",
				Releasing: []v1alpha1.SharedVolumeRelease{{Node: "a", SinceEpoch: 3}},
			},
			changed: true,
		},
		{
			// The same race for a single writer: an idle report of a
			// made before the call may predate the VM that opened the
			// image since; the writer stays.
			name: "qcow2: an idle report older than the call moves nothing", format: qcow2,
			cur:     v1alpha1.SharedVolumeAttach{Epoch: 2, Nodes: []string{"a"}, WriterNode: "a"},
			reports: reports(online("a", v1alpha1.ResourceSharedStateActive, 2, false)),
			opts:    attach.Options{ObservedSince: 3},
			want:    v1alpha1.SharedVolumeAttach{Epoch: 2, Nodes: []string{"a"}, WriterNode: "a"},
			err:     attach.ErrInUse,
		},
		{
			name: "qcow2: no report asked for moves nothing", format: qcow2,
			cur:     v1alpha1.SharedVolumeAttach{Epoch: 2, Nodes: []string{"a"}, WriterNode: "a"},
			reports: reports(online("a", v1alpha1.ResourceSharedStateActive, 2, false)),
			want:    v1alpha1.SharedVolumeAttach{Epoch: 2, Nodes: []string{"a"}, WriterNode: "a"},
			err:     attach.ErrInUse,
		},
		{
			name: "qcow2: a fresh report in use moves nothing", format: qcow2,
			cur:     v1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{"a"}, WriterNode: "a"},
			reports: reports(online("a", v1alpha1.ResourceSharedStateActive, 3, true)),
			opts:    attach.Options{ObservedSince: 3},
			want:    v1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{"a"}, WriterNode: "a"},
			err:     attach.ErrInUse,
		},
		{
			name: "a idle but its report is older than the epoch", format: raw,
			cur:     v1alpha1.SharedVolumeAttach{Epoch: 2, Nodes: []string{"a"}},
			reports: reports(online("a", v1alpha1.ResourceSharedStateInactive, 1, false)),
			want:    v1alpha1.SharedVolumeAttach{Epoch: 2, Nodes: []string{"a"}},
			err:     attach.ErrInUse,
		},
		{
			name: "in use elsewhere without dual primary", format: raw,
			cur:     v1alpha1.SharedVolumeAttach{Epoch: 2, Nodes: []string{"a"}},
			reports: reports(online("a", v1alpha1.ResourceSharedStateActive, 2, true)),
			want:    v1alpha1.SharedVolumeAttach{Epoch: 2, Nodes: []string{"a"}},
			err:     attach.ErrInUse,
		},
		{
			name: "in use elsewhere with dual primary, second consumer not served", format: raw,
			cur:     v1alpha1.SharedVolumeAttach{Epoch: 2, Nodes: []string{"a"}},
			reports: reports(online("a", v1alpha1.ResourceSharedStateActive, 2, true)),
			opts:    attach.Options{DualPrimary: true},
			want:    v1alpha1.SharedVolumeAttach{Epoch: 2, Nodes: []string{"a"}},
			err:     attach.ErrSecondConsumer,
		},
		{
			name: "second consumer of a raw volume", format: raw,
			cur:     v1alpha1.SharedVolumeAttach{Epoch: 2, Nodes: []string{"a"}},
			reports: reports(online("a", v1alpha1.ResourceSharedStateActive, 2, true)),
			opts:    dual,
			want:    v1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{"a", "b"}},
			changed: true,
		},
		{
			name: "second consumer of a qcow2 volume is refused", format: qcow2,
			cur:     v1alpha1.SharedVolumeAttach{Epoch: 2, Nodes: []string{"a"}, WriterNode: "a"},
			reports: reports(online("a", v1alpha1.ResourceSharedStateActive, 2, true)),
			opts:    dual,
			want:    v1alpha1.SharedVolumeAttach{Epoch: 2, Nodes: []string{"a"}, WriterNode: "a"},
			err:     attach.ErrSecondConsumer,
		},
		{
			name: "two nodes already active", format: raw,
			cur: v1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{"a", "c"}},
			reports: reports(online("a", v1alpha1.ResourceSharedStateActive, 3, true),
				online("c", v1alpha1.ResourceSharedStateActive, 3, true)),
			opts: dual,
			want: v1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{"a", "c"}},
			err:  attach.ErrTwoActive,
		},
		{
			name: "a repeat for one of two", format: raw,
			cur: v1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{"a", "b"}},
			reports: reports(online("a", v1alpha1.ResourceSharedStateActive, 3, true),
				online("b", v1alpha1.ResourceSharedStateActive, 3, true)),
			opts: dual,
			want: v1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{"a", "b"}},
		},
		{
			name: "active node offline", format: raw,
			cur:     v1alpha1.SharedVolumeAttach{Epoch: 2, Nodes: []string{"a"}},
			reports: reports(attach.Report{Node: "a", Present: true, NodeExists: true}),
			want:    v1alpha1.SharedVolumeAttach{Epoch: 2, Nodes: []string{"a"}},
			err:     attach.ErrNotFenced,
		},
		{
			name: "releasing node offline", format: raw,
			cur: v1alpha1.SharedVolumeAttach{
				Epoch: 3, Releasing: []v1alpha1.SharedVolumeRelease{{Node: "a", SinceEpoch: 3}},
			},
			reports: reports(attach.Report{Node: "a", Present: true, NodeExists: true}),
			want: v1alpha1.SharedVolumeAttach{
				Epoch: 3, Releasing: []v1alpha1.SharedVolumeRelease{{Node: "a", SinceEpoch: 3}},
			},
			err: attach.ErrNotFenced,
		},
		{
			name: "nothing active, an online node still releasing: granted, the node waits", format: raw,
			cur: v1alpha1.SharedVolumeAttach{
				Epoch: 3, Releasing: []v1alpha1.SharedVolumeRelease{{Node: "a", SinceEpoch: 3}},
			},
			reports: reports(online("a", v1alpha1.ResourceSharedStateActive, 3, false)),
			want: v1alpha1.SharedVolumeAttach{
				Epoch: 4, Nodes: []string{"b"},
				Releasing: []v1alpha1.SharedVolumeRelease{{Node: "a", SinceEpoch: 3}},
			},
			changed: true,
		},
		{
			name: "the node itself is still releasing", format: raw,
			cur: v1alpha1.SharedVolumeAttach{
				Epoch: 3, Releasing: []v1alpha1.SharedVolumeRelease{{Node: "b", SinceEpoch: 3}},
			},
			reports: reports(online("b", v1alpha1.ResourceSharedStateActive, 3, false)),
			want: v1alpha1.SharedVolumeAttach{
				Epoch: 3, Releasing: []v1alpha1.SharedVolumeRelease{{Node: "b", SinceEpoch: 3}},
			},
			err: attach.ErrStillReleasing,
		},
		{
			name: "after a fence", format: raw,
			cur: v1alpha1.SharedVolumeAttach{
				Epoch: 4, Fenced: []v1alpha1.SharedVolumeFence{{Node: "a", Epoch: 4}},
			},
			reports: reports(attach.Report{Node: "a", Present: true, NodeExists: true}),
			want: v1alpha1.SharedVolumeAttach{
				Epoch: 5, Nodes: []string{"b"}, Fenced: []v1alpha1.SharedVolumeFence{{Node: "a", Epoch: 4}},
			},
			changed: true,
		},
	}

	for _, tc := range rows {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			vol := volume(tc.format, tc.cur)
			got, err := attach.MakeAvailable(vol, "b", tc.reports, tc.opts)

			if !errors.Is(err, tc.err) {
				t.Fatalf("err %v, want %v", err, tc.err)
			}

			if got.Changed != tc.changed || !attachEqual(&got.Attach, &tc.want) {
				t.Fatalf("got %+v changed=%v, want %+v changed=%v", got.Attach, got.Changed, tc.want, tc.changed)
			}

			mustValid(t, vol, got)
		})
	}
}

func TestMakeAvailableNotReady(t *testing.T) {
	t.Parallel()

	vol := volume(v1alpha1.SharedVolumeFormatRaw, v1alpha1.SharedVolumeAttach{})
	vol.Status.Phase = v1alpha1.SharedVolumePhaseCreating

	_, err := attach.MakeAvailable(vol, "b", reports(), attach.Options{})
	if !errors.Is(err, attach.ErrNotReady) {
		t.Fatalf("err %v, want ErrNotReady", err)
	}
}

// X1: an attach that waits for a volume the coordinator could not
// create says why.
func TestMakeAvailableNotReadySaysWhy(t *testing.T) {
	t.Parallel()

	vol := volume(v1alpha1.SharedVolumeFormatQcow2, v1alpha1.SharedVolumeAttach{})
	vol.Status.Phase = ""
	vol.Status.Conditions = []metav1.Condition{{
		Type: v1alpha1.SharedVolumeConditionCreated, Status: metav1.ConditionFalse, Reason: "InsufficientSpace",
		Message: "the LV needs 8192 KiB and volume group san_a has 1024 KiB free",
	}}

	_, err := attach.MakeAvailable(vol, "b", reports(), attach.Options{})
	if !errors.Is(err, attach.ErrNotReady) || !strings.Contains(err.Error(), "InsufficientSpace: the LV needs 8192 KiB") {
		t.Fatalf("err %v", err)
	}
}

func TestUnmakeAvailable(t *testing.T) {
	t.Parallel()

	raw := v1alpha1.SharedVolumeFormatRaw

	// D54: a report of inUse, current or one poll old, does not refuse
	// the release. linstor-csi answers success to a refused unpublish and
	// never asks again, so the release is recorded; the node lets go once
	// its device is closed.
	t.Run("in use: the release is recorded", func(t *testing.T) {
		t.Parallel()

		vol := volume(raw, v1alpha1.SharedVolumeAttach{Epoch: 2, Nodes: []string{"a"}})

		got, err := attach.UnmakeAvailable(vol, "a", reports(online("a", v1alpha1.ResourceSharedStateActive, 2, true)))
		if err != nil {
			t.Fatal(err)
		}

		want := v1alpha1.SharedVolumeAttach{Epoch: 3, Releasing: []v1alpha1.SharedVolumeRelease{{Node: "a", SinceEpoch: 3}}}
		if !got.Changed || !attachEqual(&got.Attach, &want) {
			t.Fatalf("got %+v", got)
		}

		mustValid(t, vol, got)

		// Until the node confirms, nobody else maps: a move to b waits
		// for a's release.
		next := volume(raw, got.Attach)
		if action := attach.Decide(next, "a", attach.Local{Mapped: true, Open: true}); action != attach.Wait {
			t.Fatalf("a with its device open: %v, want wait", action)
		}

		moved, err := attach.MakeAvailable(next, "b", reports(online("a", v1alpha1.ResourceSharedStateActive, 2, true),
			online("b", v1alpha1.ResourceSharedStateInactive, 2, false)), attach.Options{})
		if err != nil {
			t.Fatal(err)
		}

		if action := attach.Decide(volume(raw, moved.Attach), "b", attach.Local{}); action != attach.Wait {
			t.Fatalf("b while a is letting go: %v, want wait", action)
		}
	})

	t.Run("idle", func(t *testing.T) {
		t.Parallel()

		vol := volume(raw, v1alpha1.SharedVolumeAttach{Epoch: 2, Nodes: []string{"a"}})

		got, err := attach.UnmakeAvailable(vol, "a", reports(online("a", v1alpha1.ResourceSharedStateActive, 2, false)))
		if err != nil {
			t.Fatal(err)
		}

		want := v1alpha1.SharedVolumeAttach{Epoch: 3, Releasing: []v1alpha1.SharedVolumeRelease{{Node: "a", SinceEpoch: 3}}}
		if !got.Changed || !attachEqual(&got.Attach, &want) {
			t.Fatalf("got %+v", got)
		}

		mustValid(t, vol, got)
	})

	t.Run("offline in use: the write is made and keeps blocking", func(t *testing.T) {
		t.Parallel()

		vol := volume(raw, v1alpha1.SharedVolumeAttach{Epoch: 2, Nodes: []string{"a"}})
		rep := online("a", v1alpha1.ResourceSharedStateActive, 2, true)
		rep.Online = false

		got, err := attach.UnmakeAvailable(vol, "a", reports(rep))
		if err != nil || !got.Changed || !attach.Releasing(&got.Attach, "a") {
			t.Fatalf("got %+v err %v", got, err)
		}
	})

	t.Run("the first of two lets go: the other one stays, qcow2 writer moves", func(t *testing.T) {
		t.Parallel()

		vol := volume(v1alpha1.SharedVolumeFormatQcow2,
			v1alpha1.SharedVolumeAttach{Epoch: 5, Nodes: []string{"a", "b"}, WriterNode: "a"})

		got, err := attach.UnmakeAvailable(vol, "a", reports(online("a", v1alpha1.ResourceSharedStateActive, 5, false)))
		if err != nil {
			t.Fatal(err)
		}

		if got.Attach.WriterNode != "b" || !slices.Equal(got.Attach.Nodes, []string{"b"}) {
			t.Fatalf("got %+v", got.Attach)
		}

		mustValid(t, vol, got)
	})

	t.Run("not active: nothing", func(t *testing.T) {
		t.Parallel()

		vol := volume(raw, v1alpha1.SharedVolumeAttach{Epoch: 2})

		got, err := attach.UnmakeAvailable(vol, "a", reports())
		if err != nil || got.Changed {
			t.Fatalf("got %+v err %v", got, err)
		}
	})
}

func TestFence(t *testing.T) {
	t.Parallel()

	vol := volume(v1alpha1.SharedVolumeFormatQcow2, v1alpha1.SharedVolumeAttach{
		Epoch: 6, Nodes: []string{"a", "b"}, WriterNode: "a",
	})

	got := attach.Fence(&vol.Spec.Attach, "A")
	if !got.Changed || got.Attach.Epoch != 7 || attach.InNodes(&got.Attach, "a") || !attach.Fenced(&got.Attach, "a") ||
		got.Attach.WriterNode != "b" {
		t.Fatalf("got %+v", got.Attach)
	}

	mustValid(t, vol, got)

	again := attach.Fence(&got.Attach, "a")
	if again.Changed {
		t.Fatalf("a second fence changed %+v", again.Attach)
	}

	releasing := volume(v1alpha1.SharedVolumeFormatRaw, v1alpha1.SharedVolumeAttach{
		Epoch: 3, Releasing: []v1alpha1.SharedVolumeRelease{{Node: "a", SinceEpoch: 3}},
	})

	got = attach.Fence(&releasing.Spec.Attach, "a")
	if !got.Changed || len(got.Attach.Releasing) != 0 || !attach.Fenced(&got.Attach, "a") {
		t.Fatalf("got %+v", got.Attach)
	}

	mustValid(t, releasing, got)
}

func TestSettle(t *testing.T) {
	t.Parallel()

	raw := v1alpha1.SharedVolumeFormatRaw
	released := func(node string, epoch int64) attach.Report {
		rep := online(node, v1alpha1.ResourceSharedStateInactive, epoch, false)
		rep.Shared.ReleasedEpoch = epoch

		return rep
	}

	t.Run("a confirmation at the epoch drains releasing", func(t *testing.T) {
		t.Parallel()

		vol := volume(raw, v1alpha1.SharedVolumeAttach{
			Epoch: 3, Nodes: []string{"b"}, Releasing: []v1alpha1.SharedVolumeRelease{{Node: "a", SinceEpoch: 3}},
		})

		got := attach.Settle(&vol.Spec.Attach, reports(released("a", 3), online("b", "", 3, false)))
		if !got.Changed || len(got.Attach.Releasing) != 0 || got.Attach.Epoch != 4 {
			t.Fatalf("got %+v", got)
		}

		mustValid(t, vol, got)
	})

	t.Run("a stale confirmation does not", func(t *testing.T) {
		t.Parallel()

		vol := volume(raw, v1alpha1.SharedVolumeAttach{
			Epoch: 3, Nodes: []string{"b"}, Releasing: []v1alpha1.SharedVolumeRelease{{Node: "a", SinceEpoch: 3}},
		})

		// a let go of an earlier attachment at epoch 1; its report says
		// nothing about epoch 3.
		got := attach.Settle(&vol.Spec.Attach, reports(released("a", 1), online("b", "", 3, false)))
		if got.Changed {
			t.Fatalf("a stale report drained releasing: %+v", got.Attach)
		}
	})

	t.Run("a replica that is gone counts as released", func(t *testing.T) {
		t.Parallel()

		vol := volume(raw, v1alpha1.SharedVolumeAttach{
			Epoch: 3, Nodes: []string{"b"}, Releasing: []v1alpha1.SharedVolumeRelease{{Node: "a", SinceEpoch: 3}},
		})

		// a's satellite unmapped and dropped its finalizer before its
		// last report was read: there is no report of a at all.
		got := attach.Settle(&vol.Spec.Attach, reports(online("b", "", 3, false)))
		if !got.Changed || len(got.Attach.Releasing) != 0 {
			t.Fatalf("got %+v", got.Attach)
		}

		mustValid(t, vol, got)
	})

	t.Run("a deleted attachment is released", func(t *testing.T) {
		t.Parallel()

		vol := volume(raw, v1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{"a"}})
		rep := online("a", v1alpha1.ResourceSharedStateActive, 3, false)
		rep.Deleting = true

		got := attach.Settle(&vol.Spec.Attach, reports(rep))
		if !got.Changed || attach.InNodes(&got.Attach, "a") || !attach.Releasing(&got.Attach, "a") {
			t.Fatalf("got %+v", got.Attach)
		}

		mustValid(t, vol, got)

		// The release made in this write is not drained by a report
		// that predates it.
		rep.Shared.ReleasedEpoch = 3
		if again := attach.Settle(&got.Attach, reports(rep)); again.Changed {
			t.Fatalf("drained on an older report: %+v", again.Attach)
		}
	})

	t.Run("fenced entries", func(t *testing.T) {
		t.Parallel()

		cur := v1alpha1.SharedVolumeAttach{Epoch: 5, Fenced: []v1alpha1.SharedVolumeFence{{Node: "a", Epoch: 4}}}

		if got := attach.Settle(&cur, reports(released("a", 3))); got.Changed {
			t.Fatalf("dropped on a report older than the fence: %+v", got.Attach)
		}

		if got := attach.Settle(&cur, reports(released("a", 5))); !got.Changed || len(got.Attach.Fenced) != 0 {
			t.Fatalf("kept after the node confirmed: %+v", got.Attach)
		}

		// The Resource is gone and the Node is not known to be: kept.
		if got := attach.Settle(&cur, reports()); got.Changed {
			t.Fatalf("dropped without the Node gone: %+v", got.Attach)
		}

		gone := attach.Reports{"a": {Node: "a"}}
		if got := attach.Settle(&cur, gone); !got.Changed || len(got.Attach.Fenced) != 0 {
			t.Fatalf("kept after Node and Resource went: %+v", got.Attach)
		}
	})
}

func TestInactive(t *testing.T) {
	t.Parallel()

	vols := []v1alpha1.SharedVolume{
		*volume(v1alpha1.SharedVolumeFormatRaw, v1alpha1.SharedVolumeAttach{Nodes: []string{"a"}}),
		*volume(v1alpha1.SharedVolumeFormatRaw, v1alpha1.SharedVolumeAttach{}),
	}

	if attach.Inactive(vols, "A") || !attach.Inactive(vols, "b") {
		t.Fatal("INACTIVE is set exactly on the nodes in no volume's nodes")
	}
}

func attachEqual(left, right *v1alpha1.SharedVolumeAttach) bool {
	return left.Epoch == right.Epoch && left.WriterNode == right.WriterNode &&
		slices.Equal(left.Nodes, right.Nodes) && slices.Equal(left.Releasing, right.Releasing) &&
		slices.Equal(left.Fenced, right.Fenced)
}

// D45: on a space with reservations, a node whose key was not verified
// preempted keeps its volumes when its Resource disappears, as after
// `node lost`, until the controller fences it.
func TestSettleWaitsForThePreempt(t *testing.T) {
	t.Parallel()

	raw := v1alpha1.SharedVolumeFormatRaw
	gone := attach.Report{Node: "a", Unconfirmed: true}

	vol := volume(raw, v1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{"a"}})
	if got := attach.Settle(&vol.Spec.Attach, reports(gone)); got.Changed {
		t.Fatalf("an unconfirmed node was released: %+v", got.Attach)
	}

	vol = volume(raw, v1alpha1.SharedVolumeAttach{
		Epoch: 3, Releasing: []v1alpha1.SharedVolumeRelease{{Node: "a", SinceEpoch: 3}},
	})
	if got := attach.Settle(&vol.Spec.Attach, reports(gone)); got.Changed {
		t.Fatalf("an unconfirmed node's absence drained releasing: %+v", got.Attach)
	}
}

func TestMayStillWrite(t *testing.T) {
	t.Parallel()

	entry := func(state v1alpha1.SharedSpaceNodeReservationState, preempted bool, reason string) *v1alpha1.SharedSpace {
		return reserved(v1alpha1.SharedSpaceMember{Node: "a", KeyEpoch: 1, Fenced: state == v1alpha1.SharedSpaceNodeFenced},
			v1alpha1.SharedSpaceNodeReservation{Node: "a", State: state, KeyEpoch: 1, Preempted: preempted, Reason: reason})
	}

	staleProof := reserved(v1alpha1.SharedSpaceMember{Node: "a", KeyEpoch: 2, Fenced: true},
		v1alpha1.SharedSpaceNodeReservation{Node: "a", State: v1alpha1.SharedSpaceNodeFenced, KeyEpoch: 1, Preempted: true})
	noMember := entry(v1alpha1.SharedSpaceNodeRegistered, false, "")
	noMember.Spec.Members = nil

	for name, tc := range map[string]struct {
		space *v1alpha1.SharedSpace
		want  bool
	}{
		"registered":                  {entry(v1alpha1.SharedSpaceNodeRegistered, false, ""), true},
		"fence decided":               {entry(v1alpha1.SharedSpaceNodeFenced, false, "taint"), true},
		"fence verified":              {entry(v1alpha1.SharedSpaceNodeFenced, true, "taint"), false},
		"verified for an older epoch": {staleProof, true},
		"never registered":            {entry(v1alpha1.SharedSpaceNodeUnregistered, false, ""), false},
		"key reported lost":           {entry(v1alpha1.SharedSpaceNodeUnregistered, false, reservation.ReasonRegistrationLost), true},
		"no member":                   {noMember, false},
		"no reservations":             {&v1alpha1.SharedSpace{}, false},
		"disabled with entries":       {disable(entry(v1alpha1.SharedSpaceNodeRegistered, false, "")), false},
	} {
		if got := attach.MayStillWrite(tc.space, "A"); got != tc.want {
			t.Errorf("%s: got %v, want %v", name, got, tc.want)
		}
	}
}

// M5 of review r2: the enforcement level and the preempt verdict live in
// spec, so a lost status fails closed: no volume goes to a node, a node
// not verified preempted may still write, and a verified one stays so.
func TestALostStatusFailsClosed(t *testing.T) {
	t.Parallel()

	lose := func(space *v1alpha1.SharedSpace) *v1alpha1.SharedSpace {
		space.Status = v1alpha1.SharedSpaceStatus{}

		return space
	}

	member := lose(reserved(v1alpha1.SharedSpaceMember{Node: "a", KeyEpoch: 1},
		v1alpha1.SharedSpaceNodeReservation{Node: "a", State: v1alpha1.SharedSpaceNodeRegistered, KeyEpoch: 1}))
	verified := lose(reserved(v1alpha1.SharedSpaceMember{Node: "a", KeyEpoch: 1, Fenced: true},
		v1alpha1.SharedSpaceNodeReservation{Node: "a", State: v1alpha1.SharedSpaceNodeFenced, KeyEpoch: 1, Preempted: true}))

	if !attach.Enforced(member) || attach.Registered(member, "a") == nil {
		t.Fatal("a lost status must keep the space enforced and give no node a volume")
	}

	if !attach.MayStillWrite(member, "a") {
		t.Fatal("a member must count as one that may still write when its status is lost")
	}

	if !attach.Preempted(verified, "a") || attach.MayStillWrite(verified, "a") {
		t.Fatal("a verified preempt must survive a lost status")
	}

	reported := reserved(v1alpha1.SharedSpaceMember{Node: "a", KeyEpoch: 1, Fenced: true},
		v1alpha1.SharedSpaceNodeReservation{Node: "a", State: v1alpha1.SharedSpaceNodeFenced, KeyEpoch: 1, Preempted: true})
	reported.Spec.Members[0].Preempted = false

	if attach.Preempted(reported, "a") || !attach.PreemptReported(reported, "a") {
		t.Fatal("a preempt only reported in status must not count until the controller copied it")
	}
}

// m2 of review r2: the coordinator's report of Enabled counts before the
// controller recorded it in spec.
func TestEnforcedBeforeTheControllerRecordedIt(t *testing.T) {
	t.Parallel()

	space := &v1alpha1.SharedSpace{}
	space.Status.Reservations.State = v1alpha1.SharedSpaceReservationsEnabled

	if !attach.Enforced(space) {
		t.Fatal("a space reported Enabled must count as enforced")
	}

	space.Spec.Reservations = v1alpha1.SharedSpaceReservationsDisabled
	if attach.Enforced(space) {
		t.Fatal("reservations Disabled are never enforced")
	}
}

// D50, D51: a volume goes only to a member that is not fenced and whose
// key of the member's epoch is registered.
func TestRegistered(t *testing.T) {
	t.Parallel()

	registered := v1alpha1.SharedSpaceNodeReservation{Node: "a", State: v1alpha1.SharedSpaceNodeRegistered, KeyEpoch: 2}

	for name, tc := range map[string]struct {
		space *v1alpha1.SharedSpace
		ok    bool
	}{
		"registered at the member's epoch": {reserved(v1alpha1.SharedSpaceMember{Node: "a", KeyEpoch: 2}, registered), true},
		"registered at an older epoch":     {reserved(v1alpha1.SharedSpaceMember{Node: "a", KeyEpoch: 3}, registered), false},
		"fenced, still registered":         {reserved(v1alpha1.SharedSpaceMember{Node: "a", KeyEpoch: 2, Fenced: true}, registered), false},
		"no member, registered":            {reserved(v1alpha1.SharedSpaceMember{Node: "b", KeyEpoch: 2}, registered), false},
		"no reservations":                  {&v1alpha1.SharedSpace{}, true},
	} {
		if err := attach.Registered(tc.space, "A"); (err == nil) != tc.ok {
			t.Errorf("%s: %v", name, err)
		}
	}
}

// reserved is an enforced space with member and the observation seen; the
// member's preempted is what the controller copies from seen.
func reserved(member v1alpha1.SharedSpaceMember, seen v1alpha1.SharedSpaceNodeReservation) *v1alpha1.SharedSpace {
	member.Preempted = member.Fenced && seen.Preempted && seen.KeyEpoch == member.KeyEpoch

	return &v1alpha1.SharedSpace{
		Spec: v1alpha1.SharedSpaceSpec{Members: []v1alpha1.SharedSpaceMember{member}, ReservationsEnforced: true},
		Status: v1alpha1.SharedSpaceStatus{Reservations: v1alpha1.SharedSpaceReservations{
			State: v1alpha1.SharedSpaceReservationsEnabled,
			Nodes: []v1alpha1.SharedSpaceNodeReservation{seen},
		}},
	}
}

func disable(space *v1alpha1.SharedSpace) *v1alpha1.SharedSpace {
	space.Spec.Reservations = v1alpha1.SharedSpaceReservationsDisabled

	return space
}

// 9.2, step 3: the writer moves to the other member only when that one
// reports waiting I/O and the writer reports that it gave the image up,
// both at the current epoch; never while the writer has the image open.
func TestMoveWriter(t *testing.T) {
	t.Parallel()

	qcow2 := v1alpha1.SharedVolumeFormatQcow2
	cur := v1alpha1.SharedVolumeAttach{Epoch: 5, Nodes: []string{"a", "b"}, WriterNode: "a"}
	opened := int64(5)

	waiting := func(epoch int64) attach.Report {
		rep := online("b", v1alpha1.ResourceSharedStateActive, epoch, true)
		rep.Shared.Waiting = true

		return rep
	}
	gaveUp := online("a", v1alpha1.ResourceSharedStateActive, 5, true)
	serving := online("a", v1alpha1.ResourceSharedStateActive, 5, true)
	serving.Shared.ImageOpenEpoch = &opened
	oldReport := online("a", v1alpha1.ResourceSharedStateActive, 4, true)
	offline := gaveUp
	offline.Online = false
	idle := online("b", v1alpha1.ResourceSharedStateActive, 5, true)

	rows := []struct {
		name    string
		format  v1alpha1.SharedVolumeFormat
		cur     v1alpha1.SharedVolumeAttach
		reports attach.Reports
		moved   bool
	}{
		{"waiting and given up", qcow2, cur, reports(waiting(5), gaveUp), true},
		{"the writer still has the image", qcow2, cur, reports(waiting(5), serving), false},
		{"the writer's report is older", qcow2, cur, reports(waiting(5), oldReport), false},
		{"the writer is not online", qcow2, cur, reports(waiting(5), offline), false},
		{"nothing waits", qcow2, cur, reports(idle, gaveUp), false},
		{"the wait is from an older epoch", qcow2, cur, reports(waiting(4), gaveUp), false},
		{"one node", qcow2, v1alpha1.SharedVolumeAttach{Epoch: 5, Nodes: []string{"a"}, WriterNode: "a"}, reports(waiting(5), gaveUp), false},
		{"raw", v1alpha1.SharedVolumeFormatRaw, v1alpha1.SharedVolumeAttach{Epoch: 5, Nodes: []string{"a", "b"}}, reports(waiting(5), gaveUp), false},
		{"inc1: a target waits before its lock, the source gave the image up", qcow2, cur, reports(withHolder(waiting(5), unlocked), withHolder(gaveUp, released)), true},
		{"inc1: the same after a restart of the source's pod", qcow2, cur, reports(withHolder(waiting(5), noLocks), withHolder(gaveUp, unlocked)), true},
		{"a waiting target never moves a writer whose QEMU locked again", qcow2, cur, reports(withHolder(waiting(5), unlocked), withHolder(gaveUp, locked)), false},
		{"the target's QEMU locked", qcow2, cur, reports(withHolder(waiting(5), locked), withHolder(gaveUp, released)), true},
		{"the writer's QEMU is gone", qcow2, cur, reports(withHolder(waiting(5), unlocked), withHolder(gaveUp, noHolder)), true},
	}

	for _, tc := range rows {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			vol := volume(tc.format, tc.cur)
			change := attach.MoveWriter(vol, tc.reports)
			mustValid(t, vol, change)

			if change.Changed != tc.moved {
				t.Fatalf("moved = %v, want %v", change.Changed, tc.moved)
			}

			if tc.moved && (change.Attach.WriterNode != "b" || change.Attach.Epoch != 6 || len(change.Attach.Nodes) != 2) {
				t.Fatalf("attach = %+v", change.Attach)
			}
		})
	}
}

// withHolder is rep with the holder state h.
func withHolder(rep attach.Report, h v1alpha1.ResourceSharedHolder) attach.Report {
	shared := *rep.Shared
	shared.Holder = h
	rep.Shared = &shared

	return rep
}
