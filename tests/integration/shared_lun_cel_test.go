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
	"strings"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/tests/integration/harness"
)

// The permission to map a shared LV is SharedVolume.spec.attach, and its
// rules live in the CRD so that they hold for kubectl as much as for the
// controller (docs/shared-lun.md, 6.1). These tests write through a real
// API server; the same transitions run against pkg/validate in L1.

type celAttachCase struct {
	name   string
	format blockstoriov1alpha1.SharedVolumeFormat
	before blockstoriov1alpha1.SharedVolumeAttach
	after  blockstoriov1alpha1.SharedVolumeAttach
	legal  bool
	// msg is a fragment of the CEL message the refusal must carry, so a
	// case is not passed by some other rule refusing the same write.
	msg string
}

func celRel(node string, epoch int64) []blockstoriov1alpha1.SharedVolumeRelease {
	return []blockstoriov1alpha1.SharedVolumeRelease{{Node: node, SinceEpoch: epoch}}
}

func celFence(node string, epoch int64) []blockstoriov1alpha1.SharedVolumeFence {
	return []blockstoriov1alpha1.SharedVolumeFence{{Node: node, Epoch: epoch}}
}

func celAttachCases() []celAttachCase {
	qcow2 := blockstoriov1alpha1.SharedVolumeFormatQcow2
	raw := blockstoriov1alpha1.SharedVolumeFormatRaw

	type at = blockstoriov1alpha1.SharedVolumeAttach

	return []celAttachCase{
		{
			name: "first-attach-qcow2", format: qcow2, before: at{}, legal: true,
			after: at{Epoch: 1, Nodes: []string{"a"}, WriterNode: "a"},
		},
		{
			name: "first-attach-raw", format: raw, before: at{}, legal: true,
			after: at{Epoch: 1, Nodes: []string{"a"}},
		},
		{
			name: "detach", format: qcow2, legal: true,
			before: at{Epoch: 1, Nodes: []string{"a"}, WriterNode: "a"},
			after:  at{Epoch: 2, Releasing: celRel("a", 2)},
		},
		{
			name: "move", format: qcow2, legal: true,
			before: at{Epoch: 1, Nodes: []string{"a"}, WriterNode: "a"},
			after:  at{Epoch: 2, Nodes: []string{"b"}, WriterNode: "b", Releasing: celRel("a", 2)},
		},
		{
			name: "second-consumer", format: qcow2, legal: true,
			before: at{Epoch: 1, Nodes: []string{"a"}, WriterNode: "a"},
			after:  at{Epoch: 2, Nodes: []string{"a", "b"}, WriterNode: "a"},
		},
		{
			name: "second-consumer-cancelled", format: qcow2, legal: true,
			before: at{Epoch: 2, Nodes: []string{"a", "b"}, WriterNode: "a"},
			after:  at{Epoch: 3, Nodes: []string{"a"}, WriterNode: "a", Releasing: celRel("b", 3)},
		},
		{
			name: "migration-completes", format: qcow2, legal: true,
			before: at{Epoch: 2, Nodes: []string{"a", "b"}, WriterNode: "a"},
			after:  at{Epoch: 3, Nodes: []string{"b"}, WriterNode: "b", Releasing: celRel("a", 3)},
		},
		{
			name: "fence", format: qcow2, legal: true,
			before: at{Epoch: 1, Nodes: []string{"a"}, WriterNode: "a"},
			after:  at{Epoch: 2, Fenced: celFence("a", 2)},
		},
		{
			name: "attach-after-fence", format: qcow2, legal: true,
			before: at{Epoch: 2, Fenced: celFence("a", 2)},
			after:  at{Epoch: 3, Nodes: []string{"b"}, WriterNode: "b", Fenced: celFence("a", 2)},
		},
		{
			name: "releasing-emptied", format: raw, legal: true,
			before: at{Epoch: 2, Releasing: celRel("a", 2)},
			after:  at{Epoch: 3},
		},

		{
			name: "epoch-not-incremented", format: qcow2, msg: "old epoch plus one",
			before: at{Epoch: 1, Nodes: []string{"a"}, WriterNode: "a"},
			after:  at{Epoch: 1, Nodes: []string{"a", "b"}, WriterNode: "a"},
		},
		{
			name: "epoch-plus-two", format: qcow2, msg: "old epoch plus one",
			before: at{Epoch: 1, Nodes: []string{"a"}, WriterNode: "a"},
			after:  at{Epoch: 3, Nodes: []string{"a", "b"}, WriterNode: "a"},
		},
		{
			name: "three-nodes", format: raw, msg: "must have at most 2 items",
			before: at{Epoch: 1, Nodes: []string{"a", "b"}},
			after:  at{Epoch: 2, Nodes: []string{"a", "b", "c"}},
		},
		{
			name: "writer-outside-nodes", format: qcow2, msg: "member of nodes",
			before: at{},
			after:  at{Epoch: 1, Nodes: []string{"a"}, WriterNode: "b"},
		},
		{
			name: "writer-on-raw", format: raw, msg: "only for qcow2",
			before: at{},
			after:  at{Epoch: 1, Nodes: []string{"a"}, WriterNode: "a"},
		},
		{
			name: "dropped-without-releasing", format: raw, msg: "must enter releasing",
			before: at{Epoch: 1, Nodes: []string{"a"}},
			after:  at{Epoch: 2},
		},
		{
			name: "releasing-stale-epoch", format: raw, msg: "must enter releasing",
			before: at{Epoch: 1, Nodes: []string{"a"}},
			after:  at{Epoch: 2, Releasing: celRel("a", 1)},
		},
		{
			name: "writer-swap", format: qcow2, legal: true,
			before: at{Epoch: 2, Nodes: []string{"a", "b"}, WriterNode: "a"},
			after:  at{Epoch: 3, Nodes: []string{"b", "a"}, WriterNode: "b"},
		},
		{
			name: "writer-to-joining-node", format: qcow2, msg: "old writer leaves nodes",
			before: at{Epoch: 1, Nodes: []string{"a"}, WriterNode: "a"},
			after:  at{Epoch: 2, Nodes: []string{"a", "b"}, WriterNode: "b"},
		},
		{
			name: "writer-swap-member-changes", format: qcow2, msg: "old writer leaves nodes",
			before: at{Epoch: 2, Nodes: []string{"a", "b"}, WriterNode: "a"},
			after:  at{Epoch: 3, Nodes: []string{"a", "c"}, WriterNode: "c", Releasing: celRel("b", 3)},
		},
	}
}

func newSharedVolume(name string, format blockstoriov1alpha1.SharedVolumeFormat, attach blockstoriov1alpha1.SharedVolumeAttach) *blockstoriov1alpha1.SharedVolume {
	return &blockstoriov1alpha1.SharedVolume{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: blockstoriov1alpha1.SharedVolumeSpec{
			SharedSpaceID:      "san-a",
			ResourceDefinition: "pvc-" + name,
			VolumeNumber:       0,
			Format:             format,
			VirtualSizeKib:     1 << 20,
			PhysicalSizeKib:    1 << 12,
			Attach:             attach,
		},
	}
}

func expectRefusal(t *testing.T, err error, msg string) {
	t.Helper()

	if err == nil {
		t.Fatalf("write accepted; want a refusal mentioning %q", msg)
	}

	if !apierrors.IsInvalid(err) {
		t.Fatalf("write refused with %v; want 422 Invalid", err)
	}

	if !strings.Contains(err.Error(), msg) {
		t.Fatalf("refusal %q does not name %q", err.Error(), msg)
	}
}

func TestSharedVolumeAttachCEL(t *testing.T) {
	env := harness.Start(t)
	ctx := context.Background()

	for i, tc := range celAttachCases() {
		t.Run(tc.name, func(t *testing.T) {
			sv := newSharedVolume(fmt.Sprintf("sv-%02d", i), tc.format, tc.before)

			err := env.Client.Create(ctx, sv)
			if err != nil {
				t.Fatalf("create with the before state: %v", err)
			}

			sv.Spec.Attach = tc.after

			err = env.Client.Update(ctx, sv)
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

// explicitEmptyAttach is spec.attach as a client that writes empty lists
// and an empty writerNode leaves it; a typed client drops all of them.
const explicitEmptyAttach = `{"epoch":6,"nodes":[],"writerNode":"","releasing":[],"fenced":[]}`

// createExplicitEmpty creates a SharedVolume whose stored spec.attach is
// explicitEmptyAttach, as kubectl would leave it.
func createExplicitEmpty(ctx context.Context, t *testing.T, c client.Client, name string) {
	t.Helper()

	obj, err := runtime.DefaultUnstructuredConverter.ToUnstructured(
		newSharedVolume(name, blockstoriov1alpha1.SharedVolumeFormatQcow2, blockstoriov1alpha1.SharedVolumeAttach{}))
	if err != nil {
		t.Fatalf("convert: %v", err)
	}

	attach := map[string]any{
		"epoch":      int64(6),
		"nodes":      []any{},
		"writerNode": "",
		"releasing":  []any{},
		"fenced":     []any{},
	}

	err = unstructured.SetNestedField(obj, attach, "spec", "attach")
	if err != nil {
		t.Fatalf("set attach: %v", err)
	}

	u := &unstructured.Unstructured{Object: obj}
	u.SetGroupVersionKind(blockstoriov1alpha1.GroupVersion.WithKind("SharedVolume"))

	err = c.Create(ctx, u)
	if err != nil {
		t.Fatalf("create with explicit empty attach: %v", err)
	}
}

func patchAttach(ctx context.Context, c client.Client, name, attach string) error {
	sv := &blockstoriov1alpha1.SharedVolume{ObjectMeta: metav1.ObjectMeta{Name: name}}

	err := c.Patch(ctx, sv, client.RawPatch(types.MergePatchType, []byte(`{"spec":{"attach":`+attach+`}}`)))
	if err != nil {
		return fmt.Errorf("merge patch spec.attach %s: %w", attach, err)
	}

	return nil
}

// TestSharedVolumeAttachEmptyVsAbsentCEL pins that the epoch rule reads an
// absent list as an empty one: a kubectl patch with nodes: [] must not make
// every later controller update, which omits the empty field, look like a
// change of attach without an epoch bump.
func TestSharedVolumeAttachEmptyVsAbsentCEL(t *testing.T) {
	env := harness.Start(t)
	ctx := context.Background()

	t.Run("explicit-empty-then-typed-update", func(t *testing.T) {
		createExplicitEmpty(ctx, t, env.Client, "ee-typed")

		sv := &blockstoriov1alpha1.SharedVolume{}

		err := env.Client.Get(ctx, client.ObjectKey{Name: "ee-typed"}, sv)
		if err != nil {
			t.Fatalf("get: %v", err)
		}

		sv.Spec.PhysicalSizeKib *= 2

		err = env.Client.Update(ctx, sv)
		if err != nil {
			t.Fatalf("typed update omitting the empty fields refused: %v", err)
		}
	})

	t.Run("absent-then-explicit-empty", func(t *testing.T) {
		sv := newSharedVolume("ee-patch", blockstoriov1alpha1.SharedVolumeFormatQcow2,
			blockstoriov1alpha1.SharedVolumeAttach{Epoch: 6})

		err := env.Client.Create(ctx, sv)
		if err != nil {
			t.Fatalf("create: %v", err)
		}

		err = patchAttach(ctx, env.Client, "ee-patch", explicitEmptyAttach)
		if err != nil {
			t.Fatalf("explicit empty lists at the same epoch refused: %v", err)
		}
	})

	t.Run("explicit-empty-then-nodes-without-bump", func(t *testing.T) {
		createExplicitEmpty(ctx, t, env.Client, "ee-grow")

		sv := &blockstoriov1alpha1.SharedVolume{}

		err := env.Client.Get(ctx, client.ObjectKey{Name: "ee-grow"}, sv)
		if err != nil {
			t.Fatalf("get: %v", err)
		}

		sv.Spec.Attach.Nodes = []string{"a"}
		expectRefusal(t, env.Client.Update(ctx, sv), "old epoch plus one")
	})

	t.Run("releasing-emptied-explicitly-without-bump", func(t *testing.T) {
		sv := newSharedVolume("ee-rel", blockstoriov1alpha1.SharedVolumeFormatQcow2,
			blockstoriov1alpha1.SharedVolumeAttach{Epoch: 6, Releasing: celRel("a", 6)})

		err := env.Client.Create(ctx, sv)
		if err != nil {
			t.Fatalf("create: %v", err)
		}

		expectRefusal(t, patchAttach(ctx, env.Client, "ee-rel", `{"releasing":[]}`), "old epoch plus one")
	})

	t.Run("fenced-emptied-explicitly-without-bump", func(t *testing.T) {
		sv := newSharedVolume("ee-fen", blockstoriov1alpha1.SharedVolumeFormatQcow2,
			blockstoriov1alpha1.SharedVolumeAttach{Epoch: 6, Fenced: celFence("a", 6)})

		err := env.Client.Create(ctx, sv)
		if err != nil {
			t.Fatalf("create: %v", err)
		}

		expectRefusal(t, patchAttach(ctx, env.Client, "ee-fen", `{"fenced":[]}`), "old epoch plus one")
	})

	t.Run("writer-cleared-explicitly-without-bump", func(t *testing.T) {
		sv := newSharedVolume("ee-wr", blockstoriov1alpha1.SharedVolumeFormatQcow2,
			blockstoriov1alpha1.SharedVolumeAttach{Epoch: 6, Nodes: []string{"a"}, WriterNode: "a"})

		err := env.Client.Create(ctx, sv)
		if err != nil {
			t.Fatalf("create: %v", err)
		}

		expectRefusal(t, patchAttach(ctx, env.Client, "ee-wr", `{"writerNode":""}`), "old epoch plus one")
	})
}

func TestSharedVolumeImmutablesCEL(t *testing.T) {
	env := harness.Start(t)
	ctx := context.Background()

	mutations := []struct {
		name   string
		mutate func(sv *blockstoriov1alpha1.SharedVolume)
		msg    string
	}{
		{"format", func(sv *blockstoriov1alpha1.SharedVolume) { sv.Spec.Format = blockstoriov1alpha1.SharedVolumeFormatRaw }, "format is immutable"},
		{"space", func(sv *blockstoriov1alpha1.SharedVolume) { sv.Spec.SharedSpaceID = "san-b" }, "sharedSpaceID is immutable"},
		{"definition", func(sv *blockstoriov1alpha1.SharedVolume) { sv.Spec.ResourceDefinition = "other" }, "resourceDefinition is immutable"},
		{"volume-number", func(sv *blockstoriov1alpha1.SharedVolume) { sv.Spec.VolumeNumber = 1 }, "volumeNumber is immutable"},
		{"physical-shrinks", func(sv *blockstoriov1alpha1.SharedVolume) { sv.Spec.PhysicalSizeKib-- }, "never decreases"},
	}

	for i, m := range mutations {
		t.Run(m.name, func(t *testing.T) {
			sv := newSharedVolume(fmt.Sprintf("imm-%02d", i), blockstoriov1alpha1.SharedVolumeFormatQcow2, blockstoriov1alpha1.SharedVolumeAttach{})

			err := env.Client.Create(ctx, sv)
			if err != nil {
				t.Fatalf("create: %v", err)
			}

			m.mutate(sv)
			expectRefusal(t, env.Client.Update(ctx, sv), m.msg)
		})
	}

	t.Run("physical-grows", func(t *testing.T) {
		sv := newSharedVolume("imm-grow", blockstoriov1alpha1.SharedVolumeFormatQcow2, blockstoriov1alpha1.SharedVolumeAttach{})

		err := env.Client.Create(ctx, sv)
		if err != nil {
			t.Fatalf("create: %v", err)
		}

		sv.Spec.PhysicalSizeKib *= 2

		err = env.Client.Update(ctx, sv)
		if err != nil {
			t.Fatalf("growth refused: %v", err)
		}
	})

	t.Run("lv-uuid-set-once", func(t *testing.T) {
		sv := newSharedVolume("imm-lvuuid", blockstoriov1alpha1.SharedVolumeFormatRaw, blockstoriov1alpha1.SharedVolumeAttach{})

		err := env.Client.Create(ctx, sv)
		if err != nil {
			t.Fatalf("create: %v", err)
		}

		sv.Status.LVUUID = "first"

		err = env.Client.Status().Update(ctx, sv)
		if err != nil {
			t.Fatalf("first lvUUID refused: %v", err)
		}

		sv.Status.LVUUID = "second"
		expectRefusal(t, env.Client.Status().Update(ctx, sv), "lvUUID is immutable")
	})
}

func TestSharedSpaceCEL(t *testing.T) {
	env := harness.Start(t)
	ctx := context.Background()

	newSpace := func(name string) *blockstoriov1alpha1.SharedSpace {
		return &blockstoriov1alpha1.SharedSpace{
			ObjectMeta: metav1.ObjectMeta{Name: name},
			Spec:       blockstoriov1alpha1.SharedSpaceSpec{VGName: "san_a"},
		}
	}

	t.Run("defaults", func(t *testing.T) {
		space := newSpace("san-defaults")

		err := env.Client.Create(ctx, space)
		if err != nil {
			t.Fatalf("create: %v", err)
		}

		var got blockstoriov1alpha1.SharedSpace

		err = env.Client.Get(ctx, client.ObjectKeyFromObject(space), &got)
		if err != nil {
			t.Fatalf("get: %v", err)
		}

		// QN2: oVirt's policy, a fixed 2560 MiB step asked for below
		// 2048 MiB free.
		want := blockstoriov1alpha1.SharedSpaceQcow2{
			ExtendBelowMiB: 2048, SuspendBelowMiB: 1024, MinExtendStepMiB: 2560, MaxExtendStepMiB: 2560,
			ExtendHorizonSeconds: 60, GrowthReservePercent: 0,
		}
		if got.Spec.Reservations != blockstoriov1alpha1.SharedSpaceReservationsAuto || got.Spec.Qcow2 != want {
			t.Fatalf("defaults not applied: reservations %q qcow2 %+v", got.Spec.Reservations, got.Spec.Qcow2)
		}
	})

	t.Run("reservations-enum", func(t *testing.T) {
		space := newSpace("san-reservations-enum")
		space.Spec.Reservations = "ScsiPR"
		expectRefusal(t, env.Client.Create(ctx, space), "spec.reservations")
	})

	t.Run("reservation-entry", func(t *testing.T) {
		space := newSpace("san-reservation-entry")

		err := env.Client.Create(ctx, space)
		if err != nil {
			t.Fatalf("create: %v", err)
		}

		space.Status.Reservations = blockstoriov1alpha1.SharedSpaceReservations{
			State: blockstoriov1alpha1.SharedSpaceReservationsEnabled,
			Nodes: []blockstoriov1alpha1.SharedSpaceNodeReservation{{Node: "a", State: "Gone", KeyEpoch: 1}},
		}
		expectRefusal(t, env.Client.Status().Update(ctx, space), "state")

		space.Status.Reservations.Nodes[0].State = blockstoriov1alpha1.SharedSpaceNodeRegistered
		space.Status.Reservations.Nodes[0].KeyEpoch = 0
		expectRefusal(t, env.Client.Status().Update(ctx, space), "keyEpoch")

		space.Status.Reservations.Nodes[0].KeyEpoch = 1

		err = env.Client.Status().Update(ctx, space)
		if err != nil {
			t.Fatalf("a valid entry: %v", err)
		}
	})

	// D51: the fence decision only moves forward. A member is never
	// removed, its epoch never goes down, and fenced is cleared only
	// together with a higher epoch, so a fenced node cannot be let back
	// under a key that may still be on the LUN.
	t.Run("members", func(t *testing.T) {
		space := newSpace("san-members")
		space.Spec.Members = []blockstoriov1alpha1.SharedSpaceMember{
			{Node: "a", KeyEpoch: 2},
			{Node: "b", KeyEpoch: 1, Fenced: true, Evidence: "taint"},
		}

		err := env.Client.Create(ctx, space)
		if err != nil {
			t.Fatalf("create: %v", err)
		}

		// In order: the accepted change comes last, so every refusal is
		// about the one rule it breaks.
		for _, tc := range []struct {
			name    string
			members []blockstoriov1alpha1.SharedSpaceMember
			ok      bool
		}{
			{name: "removed", members: []blockstoriov1alpha1.SharedSpaceMember{{Node: "a", KeyEpoch: 2}}},
			{name: "all removed"},
			{name: "epoch down", members: []blockstoriov1alpha1.SharedSpaceMember{
				{Node: "a", KeyEpoch: 1}, {Node: "b", KeyEpoch: 1, Fenced: true},
			}},
			{name: "unfenced at the same epoch", members: []blockstoriov1alpha1.SharedSpaceMember{
				{Node: "a", KeyEpoch: 2}, {Node: "b", KeyEpoch: 1},
			}},
			{name: "unfenced under a new epoch, one added", ok: true, members: []blockstoriov1alpha1.SharedSpaceMember{
				{Node: "a", KeyEpoch: 2}, {Node: "b", KeyEpoch: 2}, {Node: "c", KeyEpoch: 1},
			}},
		} {
			fresh := &blockstoriov1alpha1.SharedSpace{}

			err = env.Client.Get(ctx, client.ObjectKeyFromObject(space), fresh)
			if err != nil {
				t.Fatalf("%s: get: %v", tc.name, err)
			}

			fresh.Spec.Members = tc.members
			err = env.Client.Update(ctx, fresh)

			if tc.ok {
				if err != nil {
					t.Fatalf("%s: refused: %v", tc.name, err)
				}

				continue
			}

			expectRefusal(t, err, "a member cannot be removed")
		}
	})

	// M5 of review r2: the preempt verdict and the enforcement level are
	// durable. Only a fenced member is preempted, preempted is cleared
	// only with a higher epoch, and reservationsEnforced is cleared only
	// with reservations Disabled.
	t.Run("verdict", func(t *testing.T) {
		space := newSpace("san-verdict")
		space.Spec.Members = []blockstoriov1alpha1.SharedSpaceMember{{Node: "a", KeyEpoch: 1, Preempted: true}}
		expectRefusal(t, env.Client.Create(ctx, space), "only a fenced member can be preempted")

		space.Spec.Members[0].Fenced = true
		space.Spec.ReservationsEnforced = true

		err := env.Client.Create(ctx, space)
		if err != nil {
			t.Fatalf("create: %v", err)
		}

		update := func(change func(*blockstoriov1alpha1.SharedSpace)) error {
			fresh := &blockstoriov1alpha1.SharedSpace{}

			err := env.Client.Get(ctx, client.ObjectKeyFromObject(space), fresh)
			if err != nil {
				t.Fatalf("get: %v", err)
			}

			change(fresh)

			return env.Client.Update(ctx, fresh)
		}

		expectRefusal(t, update(func(s *blockstoriov1alpha1.SharedSpace) { s.Spec.Members[0].Preempted = false }),
			"preempted is cleared only with a higher keyEpoch")
		expectRefusal(t, update(func(s *blockstoriov1alpha1.SharedSpace) { s.Spec.ReservationsEnforced = false }),
			"reservationsEnforced is cleared only when reservations is Disabled")

		err = update(func(s *blockstoriov1alpha1.SharedSpace) {
			s.Spec.Members[0] = blockstoriov1alpha1.SharedSpaceMember{Node: "a", KeyEpoch: 2}
			s.Spec.Reservations = blockstoriov1alpha1.SharedSpaceReservationsDisabled
			s.Spec.ReservationsEnforced = false
		})
		if err != nil {
			t.Fatalf("re-admission under a new epoch with reservations disabled refused: %v", err)
		}
	})

	t.Run("qcow2-partial-defaults", func(t *testing.T) {
		space := newSpace("san-partial")
		space.Spec.Qcow2 = blockstoriov1alpha1.SharedSpaceQcow2{MaxExtendStepMiB: 32768}

		err := env.Client.Create(ctx, space)
		if err != nil {
			t.Fatalf("create: %v", err)
		}

		var got blockstoriov1alpha1.SharedSpace

		err = env.Client.Get(ctx, client.ObjectKeyFromObject(space), &got)
		if err != nil {
			t.Fatalf("get: %v", err)
		}

		if q := got.Spec.Qcow2; q.MaxExtendStepMiB != 32768 || q.MinExtendStepMiB != 2560 || q.ExtendBelowMiB != 2048 {
			t.Fatalf("a widened range lost its defaults: %+v", q)
		}
	})

	t.Run("name-too-long", func(t *testing.T) {
		expectRefusal(t, env.Client.Create(ctx, newSpace(strings.Repeat("a", 64))), "at most 63 characters")
	})

	t.Run("suspend-above-extend", func(t *testing.T) {
		space := newSpace("san-thresholds")
		space.Spec.Qcow2 = blockstoriov1alpha1.SharedSpaceQcow2{ExtendBelowMiB: 1024, SuspendBelowMiB: 1024}
		expectRefusal(t, env.Client.Create(ctx, space), "suspendBelowMiB must be below extendBelowMiB")
	})

	t.Run("step-range-inverted", func(t *testing.T) {
		space := newSpace("san-steps")
		space.Spec.Qcow2 = blockstoriov1alpha1.SharedSpaceQcow2{MinExtendStepMiB: 4096, MaxExtendStepMiB: 1024}
		expectRefusal(t, env.Client.Create(ctx, space), "minExtendStepMiB must not exceed maxExtendStepMiB")
	})

	t.Run("reserve-out-of-range", func(t *testing.T) {
		space := newSpace("san-reserve")
		space.Spec.Qcow2 = blockstoriov1alpha1.SharedSpaceQcow2{GrowthReservePercent: 95}
		expectRefusal(t, env.Client.Create(ctx, space), "growthReservePercent")
	})

	t.Run("vg-name-immutable", func(t *testing.T) {
		space := newSpace("san-vgname")

		err := env.Client.Create(ctx, space)
		if err != nil {
			t.Fatalf("create: %v", err)
		}

		space.Spec.VGName = "san_b"
		expectRefusal(t, env.Client.Update(ctx, space), "vgName is immutable")
	})

	t.Run("status-identity", func(t *testing.T) {
		space := newSpace("san-status")

		err := env.Client.Create(ctx, space)
		if err != nil {
			t.Fatalf("create: %v", err)
		}

		space.Status.VGUUID = "vg-1"
		space.Status.PVUUIDs = []string{"pv-1"}

		err = env.Client.Status().Update(ctx, space)
		if err != nil {
			t.Fatalf("first identity refused: %v", err)
		}

		space.Status.PVUUIDs = []string{"pv-1", "pv-2"}

		err = env.Client.Status().Update(ctx, space)
		if err != nil {
			t.Fatalf("adding a PV refused: %v", err)
		}

		space.Status.VGUUID = "vg-2"
		expectRefusal(t, env.Client.Status().Update(ctx, space), "vgUUID is immutable")

		space.Status.VGUUID = "vg-1"
		space.Status.PVUUIDs = []string{"pv-2"}
		expectRefusal(t, env.Client.Status().Update(ctx, space), "pvUUIDs entry cannot be removed")
	})
}

func TestSharedStoragePoolKindCEL(t *testing.T) {
	env := harness.Start(t)
	ctx := context.Background()

	newPool := func(pool, kind, space string) *blockstoriov1alpha1.StoragePool {
		return &blockstoriov1alpha1.StoragePool{
			ObjectMeta: metav1.ObjectMeta{Name: pool + ".node-a"},
			Spec: blockstoriov1alpha1.StoragePoolSpec{
				NodeName:      "node-a",
				PoolName:      pool,
				ProviderKind:  kind,
				SharedSpaceID: space,
				Props:         map[string]string{"StorDriver/LvmVg": "san_a"},
			},
		}
	}

	t.Run("shared-kind-needs-space", func(t *testing.T) {
		expectRefusal(t, env.Client.Create(ctx, newPool("nospace", "SHARED_LVM", "")), "require sharedSpaceID")
	})

	t.Run("shared-kind-space-must-be-a-name", func(t *testing.T) {
		expectRefusal(t, env.Client.Create(ctx, newPool("badspace", "SHARED_LVM_QCOW2", "San_A")), "require sharedSpaceID")
	})

	t.Run("old-kind-keeps-free-label", func(t *testing.T) {
		pool := newPool("legacy", "LVM", "Any_Label")

		err := env.Client.Create(ctx, pool)
		if err != nil {
			t.Fatalf("LVM with a free-form sharedSpaceID refused: %v", err)
		}

		pool.Spec.SharedSpaceID = "another"

		err = env.Client.Update(ctx, pool)
		if err != nil {
			t.Fatalf("LVM sharedSpaceID edit refused: %v", err)
		}

		pool.Spec.ProviderKind = "SHARED_LVM"
		expectRefusal(t, env.Client.Update(ctx, pool), "cannot change to or from SHARED_LVM")
	})

	t.Run("shared-pool-identity", func(t *testing.T) {
		pool := newPool("san", "SHARED_LVM", "san-a")

		err := env.Client.Create(ctx, pool)
		if err != nil {
			t.Fatalf("create: %v", err)
		}

		pool.Spec.SharedSpaceID = "san-b"
		expectRefusal(t, env.Client.Update(ctx, pool), "sharedSpaceID is immutable")

		pool.Spec.SharedSpaceID = "san-a"
		pool.Spec.ProviderKind = "LVM"
		expectRefusal(t, env.Client.Update(ctx, pool), "cannot change to or from SHARED_LVM")

		pool.Spec.ProviderKind = "SHARED_LVM_QCOW2"
		expectRefusal(t, env.Client.Update(ctx, pool), "cannot change to or from SHARED_LVM")
	})
}

// Resource.status.shared holds one report per volume, keyed by its
// volume number.
func TestResourceSharedStatusPerVolume(t *testing.T) {
	env := harness.Start(t)
	ctx := t.Context()

	res := &blockstoriov1alpha1.Resource{
		ObjectMeta: metav1.ObjectMeta{Name: "pvc-shared.node-a"},
		Spec:       blockstoriov1alpha1.ResourceSpec{ResourceDefinitionName: "pvc-shared", NodeName: "node-a"},
	}

	err := env.Client.Create(ctx, res)
	if err != nil {
		t.Fatalf("create: %v", err)
	}

	res.Status.Shared = []blockstoriov1alpha1.ResourceSharedStatus{
		{VolumeNumber: 0, ObservedEpoch: 3, State: blockstoriov1alpha1.ResourceSharedStateActive},
		{VolumeNumber: 1, ObservedEpoch: 1, State: blockstoriov1alpha1.ResourceSharedStateInactive},
	}

	err = env.Client.Status().Update(ctx, res)
	if err != nil {
		t.Fatalf("two volumes: %v", err)
	}

	res.Status.Shared = append(res.Status.Shared, blockstoriov1alpha1.ResourceSharedStatus{VolumeNumber: 1})
	expectRefusal(t, env.Client.Status().Update(ctx, res), "Duplicate value")
}
