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

package supervisor

import (
	"time"

	"github.com/cockroachdb/errors"
)

// MiB is a mebibyte in bytes.
const MiB = int64(1) << 20

// The defaults of docs/shared-lun-qcow2.md 7.1 and 7.2 (QN2): oVirt's.
// vdsm extends a thin volume by volume_utilization_chunk_mb (2560) when
// less than (100 - volume_utilization_percent) % of a chunk (2048 MiB)
// is free. Equal step bounds keep the step fixed, as vdsm's is.
const (
	DefaultExtendBelow   = 2048 * MiB
	DefaultSuspendBelow  = 1024 * MiB
	DefaultMinExtendStep = 2560 * MiB
	DefaultMaxExtendStep = 2560 * MiB
	DefaultHorizon       = 60 * time.Second
)

// inflightShare is the part of SuspendBelow that what is below the
// device may take; the rest covers what completes between the event and
// the suspend (7.4): three quarters.
const (
	inflightShareNum = 3
	inflightShareDen = 4
)

// ErrBadPolicy is returned for a policy that cannot keep its promise.
var ErrBadPolicy = errors.New("qsd: invalid growth policy")

// Policy is the size policy of a qcow2 volume's LV, in bytes (7.1, 7.2).
// It is the single place the policy lives; the satellite fills it from
// the space's spec.qcow2 (pkg/sharedlun/thin.PolicyOf) and the
// supervisor runs it.
type Policy struct {
	// ExtendBelow: ask for an extension when less than this is free
	// above the highest written offset. The first mark.
	ExtendBelow int64 `json:"extendBelow"`
	// SuspendBelow: below this much free space the consumer's device is
	// suspended until the extension arrives. The second mark.
	SuspendBelow int64 `json:"suspendBelow"`
	// MinExtendStep and MaxExtendStep bound the step; equal bounds give
	// a fixed step.
	MinExtendStep int64 `json:"minExtendStep"`
	MaxExtendStep int64 `json:"maxExtendStep"`
	// Horizon is how many seconds of writes at the current rate one
	// extension is meant to cover.
	Horizon time.Duration `json:"horizon"`
	// MaxPhysical is the cap: the LV never needs to be larger (4.3).
	MaxPhysical int64 `json:"maxPhysical"`
	// Extent is the VG's extent size; requests are rounded up to it.
	Extent int64 `json:"extent"`
	// FullImage is the size of the image with every cluster allocated
	// (pkg/sharedlun/thin.Measure). A healthy image never writes past
	// it; the final mark at the cap is never below it.
	FullImage int64 `json:"fullImage,omitempty"`
}

// DefaultPolicy is the design's policy for a volume whose cap is
// maxPhysical, in a VG with the given extent size.
func DefaultPolicy(maxPhysical, extent int64) Policy {
	return Policy{
		ExtendBelow:   DefaultExtendBelow,
		SuspendBelow:  DefaultSuspendBelow,
		MinExtendStep: DefaultMinExtendStep,
		MaxExtendStep: DefaultMaxExtendStep,
		Horizon:       DefaultHorizon,
		MaxPhysical:   maxPhysical,
		Extent:        extent,
	}
}

// Validate refuses a policy whose marks or steps contradict each other.
func (p *Policy) Validate() error {
	switch {
	case p.MaxPhysical <= 0:
		return errors.Wrap(ErrBadPolicy, "no cap")
	case p.SuspendBelow <= 0 || p.ExtendBelow <= p.SuspendBelow:
		return errors.Wrapf(ErrBadPolicy, "marks %d and %d", p.ExtendBelow, p.SuspendBelow)
	case p.MinExtendStep <= 0 || p.MaxExtendStep < p.MinExtendStep:
		return errors.Wrapf(ErrBadPolicy, "steps %d to %d", p.MinExtendStep, p.MaxExtendStep)
	case p.Horizon < 0 || p.Extent < 0:
		return errors.Wrap(ErrBadPolicy, "negative horizon or extent")
	case p.FullImage < 0 || p.FullImage > p.MaxPhysical:
		return errors.Wrapf(ErrBadPolicy, "a fully allocated image of %d above the cap %d", p.FullImage, p.MaxPhysical)
	}

	return nil
}

// InflightBudget is the most that may be below the consumer's device
// when it is suspended: three quarters of SuspendBelow (7.4).
func (p *Policy) InflightBudget() int64 {
	return p.SuspendBelow / inflightShareDen * inflightShareNum
}

// InitialSize is the LV size a new volume starts with: the first mark
// plus the smallest step, or the cap when that is smaller (4.2).
func InitialSize(p *Policy) int64 {
	return min(p.roundUp(p.ExtendBelow+p.MinExtendStep), p.MaxPhysical)
}

// Marks returns the write threshold to arm for an LV of lvSize when the
// highest written offset is highest: the first mark while the writes are
// below it, the second once they passed the first, the final mark at the
// cap, and none (false) past the last one.
func (p *Policy) Marks(highest, lvSize int64) (int64, bool) {
	if lvSize >= p.MaxPhysical {
		final := p.finalMark()
		if highest < final {
			return final, true
		}

		return 0, false
	}

	first := max(lvSize-p.ExtendBelow, 0)
	if highest < first {
		return first, true
	}

	second := max(lvSize-p.SuspendBelow, 0)
	if highest < second {
		return second, true
	}

	return 0, false
}

// AtFinalMark reports whether a volume is suspended at its cap.
func (p *Policy) AtFinalMark(highest, lvSize int64) bool {
	return lvSize >= p.MaxPhysical && highest >= p.finalMark()
}

// Sample is a point of the write history: the highest written offset
// at a time.
type Sample struct {
	Highest int64     `json:"highest"`
	At      time.Time `json:"at"`
}

// Step is how much to ask for beyond the first mark: the write rate
// between prev and now times the horizon, clamped to the step bounds
// (Q13).
func (p *Policy) Step(prev, now Sample) int64 {
	elapsed := now.At.Sub(prev.At)
	written := now.Highest - prev.Highest

	if elapsed <= 0 || written <= 0 || p.Horizon <= 0 {
		return p.MinExtendStep
	}

	// In floating point: written times the horizon in nanoseconds
	// overflows int64 for a few GiB.
	step := int64(float64(written) / float64(elapsed) * float64(p.Horizon))

	return min(max(step, p.MinExtendStep), p.MaxExtendStep)
}

// Request returns the LV size to ask for when the highest written
// offset is now.Highest on an LV of lvSize, and whether to ask at all:
// only past the first mark and below the cap. prev is the point of the
// previous request, or of the attach for the first one. The size is
// rounded up to an extent and capped.
func (p *Policy) Request(prev, now Sample, lvSize int64) (int64, bool) {
	if lvSize >= p.MaxPhysical || lvSize-now.Highest >= p.ExtendBelow {
		return 0, false
	}

	want := min(p.roundUp(now.Highest+p.ExtendBelow+p.Step(prev, now)), p.MaxPhysical)

	return want, want > lvSize
}

// ShouldSuspend reports whether the writes are past the second mark of
// an LV below its cap, or past the final mark of one at its cap.
func (p *Policy) ShouldSuspend(highest, lvSize int64) bool {
	if lvSize >= p.MaxPhysical {
		return p.AtFinalMark(highest, lvSize)
	}

	return lvSize-highest < p.SuspendBelow
}

// HasRoom reports whether an image daemon may start on a device with
// requests waiting: the LV must have at least SuspendBelow free above
// the allocation, because those requests are already below the
// device-mapper device where no suspend holds them (9.2). An LV at its
// cap has room while the allocation is below the final mark.
func (p *Policy) HasRoom(allocated, lvSize int64) bool {
	if lvSize >= p.MaxPhysical {
		return !p.AtFinalMark(allocated, lvSize)
	}

	return lvSize-allocated >= p.SuspendBelow
}

// finalMark is where a volume at its cap is suspended (4.3): SuspendBelow
// under the cap, but never below the fully allocated image, which a
// healthy image does not pass. Only clusters leaked by killed daemons
// take a volume past it; it stays suspended, ImageFull, until its cap
// grows with a resize or a repair frees the clusters.
func (p *Policy) finalMark() int64 {
	return max(p.MaxPhysical-p.SuspendBelow, min(p.FullImage, p.MaxPhysical), 0)
}

func (p *Policy) roundUp(size int64) int64 {
	if p.Extent <= 0 {
		return size
	}

	return (size + p.Extent - 1) / p.Extent * p.Extent
}
