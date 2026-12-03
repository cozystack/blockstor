// SPDX-License-Identifier: Apache-2.0

package supervisor_test

import (
	"testing"

	"github.com/cozystack/blockstor/pkg/qsd/supervisor"
)

const (
	mib    = supervisor.MiB
	gib    = 1024 * mib
	extent = 4 * mib
)

func TestPolicy(t *testing.T) {
	p := supervisor.DefaultPolicy(100*gib, extent)

	if got := p.InitialSize(); got != 4*gib {
		t.Fatalf("initial = %d", got)
	}

	small := supervisor.DefaultPolicy(1*gib+mib, extent)
	if got := small.InitialSize(); got != 1*gib+mib {
		t.Fatalf("small initial = %d, want the whole volume", got)
	}

	if th, ok := p.Threshold(4 * gib); !ok || th != 2*gib {
		t.Fatalf("threshold = %d %v", th, ok)
	}

	if _, ok := p.Threshold(100 * gib); ok {
		t.Fatal("threshold armed on a full-size LV")
	}

	if th, ok := p.Threshold(mib); !ok || th != 0 {
		t.Fatalf("threshold below zero: %d", th)
	}

	cases := []struct {
		highest, size, want int64
		ok                  bool
	}{
		{1 * gib, 4 * gib, 0, false},               // 3 GiB free
		{2*gib + 1, 4 * gib, 8*gib + extent, true}, // rounded up to an extent
		{2 * gib, 4 * gib, 0, false},               // exactly at the threshold, not past it
		{99 * gib, 99*gib + mib, 100 * gib, true},  // capped
		{99 * gib, 100 * gib, 0, false},            // at the maximum
	}

	for _, tc := range cases {
		got, ok := p.Request(tc.highest, tc.size)
		if got != tc.want || ok != tc.ok {
			t.Errorf("Request(%d, %d) = %d %v, want %d %v", tc.highest, tc.size, got, ok, tc.want, tc.ok)
		}
	}

	if !p.ShouldSuspend(3*gib+mib, 4*gib) || p.ShouldSuspend(3*gib, 4*gib) || p.ShouldSuspend(100*gib, 100*gib) {
		t.Fatal("ShouldSuspend")
	}

	noExtent := supervisor.Policy{ExtendBelow: 10, ExtendStep: 10, MaxPhysical: 1000}
	if got, _ := noExtent.Request(5, 10); got != 25 {
		t.Fatalf("without extent: %d", got)
	}
}
