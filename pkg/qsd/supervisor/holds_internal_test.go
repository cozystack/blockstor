// SPDX-License-Identifier: Apache-2.0

package supervisor

import (
	"context"
	"slices"
	"testing"
)

// S24: the growth hold and a cut's snapshot hold are a set: the device
// is suspended once, by the first, and resumed once, when the last goes;
// neither releases the other's.
func TestGrowthAndSnapshotHoldsAreASet(t *testing.T) {
	d := &tableDM{}
	v := consumerVolume(d, nil)
	mapper := v.sup.dm()
	holds := &v.sup.holds
	ctx := context.Background()

	steps := []struct {
		reason holdReason
		on     bool
		calls  []string
	}{
		{holdGrowth, true, []string{"suspend"}},
		{holdSnapshot, true, []string{"suspend"}},
		{holdGrowth, false, []string{"suspend"}},
		{holdGrowth, true, []string{"suspend"}},
		{holdSnapshot, false, []string{"suspend"}},
		{holdGrowth, false, []string{"suspend", "resume"}},
		{holdSnapshot, true, []string{"suspend", "resume", "suspend"}},
		{holdSnapshot, false, []string{"suspend", "resume", "suspend", "resume"}},
	}

	for i, step := range steps {
		if err := holds.set(ctx, mapper, "bs-v_00000", step.reason, step.on); err != nil {
			t.Fatalf("step %d: %v", i, err)
		}

		if !slices.Equal(d.calls, step.calls) {
			t.Fatalf("step %d: calls = %v", i, d.calls)
		}
	}
}

// S24: a device a cut holds stays held when the volume's recorded growth
// state says nothing holds it, as after the switch of the cut drops the
// old top's growth state.
func TestASnapshotHoldOutlivesTheGrowthSync(t *testing.T) {
	d := &tableDM{}
	v := consumerVolume(d, daemonHandle{exited: make(chan struct{})})
	holds := &v.sup.holds

	if err := holds.set(context.Background(), v.dm(), v.rec.Spec.DMName, holdSnapshot, true); err != nil {
		t.Fatal(err)
	}

	var held []bool

	err := holds.sync(v.rec.Spec.DMName, false, func(h bool) error {
		held = append(held, h)

		return nil
	})
	if err != nil || !slices.Equal(held, []bool{true}) {
		t.Fatalf("held = %v, err = %v", held, err)
	}

	holds.forget(v.rec.Spec.DMName)

	if holds.snapshotHeld(v.rec.Spec.DMName) {
		t.Fatal("the hold outlived forget")
	}
}

// M3: a cut's snapshot hold is released only by that cut, so a retried
// resume of an ended cut never drops the hold of a cut that took the
// device since.
func TestACutReleasesOnlyItsOwnHold(t *testing.T) {
	d := &tableDM{}
	v := consumerVolume(d, nil)
	mapper := v.sup.dm()
	holds := &v.sup.holds
	ctx := context.Background()

	for i, step := range []struct {
		cut   string
		hold  bool
		calls []string
	}{
		{"cut-2", true, []string{"suspend"}},
		{"cut-1", false, []string{"suspend"}},
		{"cut-2", false, []string{"suspend", "resume"}},
		{"cut-2", false, []string{"suspend", "resume"}},
	} {
		if err := holds.setCut(ctx, mapper, "bs-v_00000", step.cut, step.hold); err != nil {
			t.Fatalf("step %d: %v", i, err)
		}

		if !slices.Equal(d.calls, step.calls) {
			t.Fatalf("step %d: calls = %v", i, d.calls)
		}
	}
}
