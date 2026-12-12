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
	"context"
	"sync"

	"github.com/cockroachdb/errors"
)

// holdReason is why a consumer's device is suspended: the set of phase
// 2's 5.4, with the growth hold of the watcher and the snapshot hold of
// a cut (docs/shared-lun-snapshots.md S24). The device is suspended
// while the set is not empty and resumed when it becomes empty, so that
// neither releases the other's hold.
type holdReason int

const (
	holdGrowth holdReason = iota
	holdSnapshot
)

// deviceHolds are the hold reasons of every consumer's device.
type deviceHolds struct {
	mu sync.Mutex
	m  map[string]*deviceHold
}

// deviceHold is the reason set of one device and the lock of its
// changes: a change and its device-mapper call are one step. cut is the
// cut whose snapshot hold it is: only that cut's end releases it.
type deviceHold struct {
	mu               sync.Mutex
	growth, snapshot bool
	cut              string
}

func (h *deviceHolds) get(dmName string) *deviceHold {
	h.mu.Lock()
	defer h.mu.Unlock()

	if h.m == nil {
		h.m = map[string]*deviceHold{}
	}

	dev := h.m[dmName]
	if dev == nil {
		dev = &deviceHold{}
		h.m[dmName] = dev
	}

	return dev
}

// set holds dmName for reason, or releases it, suspending the device when the
// set stops being empty and resuming it whenever a release leaves it
// empty, as the release of a hold the kernel kept across a restart. On
// a failed call the set is left as it was.
func (h *deviceHolds) set(ctx context.Context, mapper boundedDM, dmName string, reason holdReason, hold bool) error {
	dev := h.get(dmName)

	dev.mu.Lock()
	defer dev.mu.Unlock()

	growth, snapshot := dev.growth, dev.snapshot
	if reason == holdSnapshot {
		snapshot = hold
		dev.cut = ""
	} else {
		growth = hold
	}

	return dev.apply(ctx, mapper, dmName, growth, snapshot, hold)
}

// setCut holds dmName for the snapshot of the cut cutID, or releases the
// hold of that cut; the release of a hold another cut took since leaves
// it.
func (h *deviceHolds) setCut(ctx context.Context, mapper boundedDM, dmName, cutID string, hold bool) error {
	dev := h.get(dmName)

	dev.mu.Lock()
	defer dev.mu.Unlock()

	if !hold && dev.cut != cutID {
		return nil
	}

	err := dev.apply(ctx, mapper, dmName, dev.growth, hold, hold)
	if err != nil {
		return err
	}

	dev.cut = ""
	if hold {
		dev.cut = cutID
	}

	return nil
}

// cutHolds reports whether the cut cutID holds dmName.
func (h *deviceHolds) cutHolds(dmName, cutID string) bool {
	dev := h.get(dmName)

	dev.mu.Lock()
	defer dev.mu.Unlock()

	return dev.snapshot && dev.cut == cutID
}

// apply makes growth and snapshot the device's reasons, under dev.mu.
func (dev *deviceHold) apply(ctx context.Context, mapper boundedDM, dmName string, growth, snapshot, hold bool) error {
	before, after := dev.growth || dev.snapshot, growth || snapshot

	var err error

	switch {
	case after && !before:
		err = mapper.Suspend(ctx, dmName)
	case !after && !hold:
		err = mapper.Resume(ctx, dmName)
	}

	if err != nil {
		return errors.WithStack(err)
	}

	dev.growth, dev.snapshot = growth, snapshot

	return nil
}

// sync makes the growth reason of dmName the recorded one and calls
// apply with whether the device is to be held, for either reason: a
// growth hold recorded on disk, or a snapshot hold of a cut under way.
func (h *deviceHolds) sync(dmName string, growth bool, apply func(held bool) error) error {
	dev := h.get(dmName)

	dev.mu.Lock()
	defer dev.mu.Unlock()

	err := apply(growth || dev.snapshot)
	if err != nil {
		return err
	}

	dev.growth = growth

	return nil
}

// snapshotHeld reports whether a cut holds dmName.
func (h *deviceHolds) snapshotHeld(dmName string) bool {
	dev := h.get(dmName)

	dev.mu.Lock()
	defer dev.mu.Unlock()

	return dev.snapshot
}

// forget clears both reasons of dmName, whose device was resumed or
// removed by a path that ends the volume's service here.
func (h *deviceHolds) forget(dmName string) {
	dev := h.get(dmName)

	dev.mu.Lock()
	defer dev.mu.Unlock()

	dev.growth, dev.snapshot, dev.cut = false, false, ""
}
