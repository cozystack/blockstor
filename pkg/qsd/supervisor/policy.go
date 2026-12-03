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

// MiB is a mebibyte in bytes.
const MiB = int64(1) << 20

// The defaults of D14 (docs/shared-lun.md, 6.3).
const (
	DefaultExtendBelow  = 2048 * MiB
	DefaultExtendStep   = 4096 * MiB
	DefaultSuspendBelow = 1024 * MiB
)

// Policy is the size policy of a thin volume's LV (D14), in bytes.
type Policy struct {
	// ExtendBelow: ask for an extension when less than this is free
	// above the highest written offset.
	ExtendBelow int64
	// ExtendStep is added on top of ExtendBelow to the highest offset.
	ExtendStep int64
	// SuspendBelow: below this much free space the consumer's device is
	// suspended until the extension arrives (6.4).
	SuspendBelow int64
	// MaxPhysical is the size at which the LV holds every cluster of
	// the image and never grows again.
	MaxPhysical int64
	// Extent is the VG's extent size; requests are rounded up to it.
	Extent int64
}

// DefaultPolicy is D14 for a volume whose fully allocated size is
// maxPhysical, in a VG with the given extent size.
func DefaultPolicy(maxPhysical, extent int64) Policy {
	return Policy{
		ExtendBelow:  DefaultExtendBelow,
		ExtendStep:   DefaultExtendStep,
		SuspendBelow: DefaultSuspendBelow,
		MaxPhysical:  maxPhysical,
		Extent:       extent,
	}
}

// InitialSize is the LV size a new volume starts with: one step, or the
// whole volume when it is smaller than a step.
func (p *Policy) InitialSize() int64 {
	return min(p.roundUp(p.ExtendStep), p.MaxPhysical)
}

// Threshold is where the write threshold goes on an LV of lvSize. It
// reports false when the LV has reached its maximum and needs no
// threshold.
func (p *Policy) Threshold(lvSize int64) (int64, bool) {
	if lvSize >= p.MaxPhysical {
		return 0, false
	}

	return max(lvSize-p.ExtendBelow, 0), true
}

// Request is the physical size to ask for once the highest written
// offset is highest on an LV of lvSize: highest + ExtendBelow +
// ExtendStep, rounded up to an extent and capped at MaxPhysical. It
// reports false when the LV is large enough.
func (p *Policy) Request(highest, lvSize int64) (int64, bool) {
	if lvSize >= p.MaxPhysical || lvSize-highest >= p.ExtendBelow {
		return 0, false
	}

	want := min(p.roundUp(highest+p.ExtendBelow+p.ExtendStep), p.MaxPhysical)

	return want, want > lvSize
}

// ShouldSuspend reports whether the free space above highest is below
// SuspendBelow on an LV that can still grow.
func (p *Policy) ShouldSuspend(highest, lvSize int64) bool {
	return lvSize < p.MaxPhysical && lvSize-highest < p.SuspendBelow
}

func (p *Policy) roundUp(size int64) int64 {
	if p.Extent <= 0 {
		return size
	}

	return (size + p.Extent - 1) / p.Extent * p.Extent
}
