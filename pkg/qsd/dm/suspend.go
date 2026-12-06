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

package dm

import (
	"context"
	"slices"
	"sync"
)

// Reason is why a device is suspended.
type Reason string

// ReasonGrowth: the free space above the highest written offset is
// below suspendBelowMiB and no extension has arrived
// (docs/shared-lun-qcow2.md 7.4).
const ReasonGrowth Reason = "growth"

// Suspender keeps the set of suspend reasons per device. The device is
// suspended while its set is non-empty and resumed only when it becomes
// empty, so that the end of one reason does not resume a device another
// reason still holds.
//
// Every device has its own lock. A suspend waits for the requests below
// its device, and when that device's daemon is dead it waits until a
// daemon is back; that must not delay the suspend of another device
// (7.4).
type Suspender struct {
	DM *DM

	mu      sync.Mutex
	devices map[string]*device
}

// device is the reason set of one device and the lock of its changes.
type device struct {
	mu      sync.Mutex
	reasons map[Reason]struct{}
}

// Hold adds reason to the set of name and suspends the device when the
// set was empty. On a failed suspend the set is left as it was.
func (s *Suspender) Hold(ctx context.Context, name string, reason Reason) error {
	dev := s.device(name)

	dev.mu.Lock()
	defer dev.mu.Unlock()

	if _, held := dev.reasons[reason]; held {
		return nil
	}

	if len(dev.reasons) == 0 {
		err := s.DM.Suspend(ctx, name)
		if err != nil {
			return err
		}
	}

	dev.reasons[reason] = struct{}{}

	return nil
}

// Release removes reason from the set of name and resumes the device
// when the set becomes empty. On a failed resume the reason stays, so a
// retry resumes again.
func (s *Suspender) Release(ctx context.Context, name string, reason Reason) error {
	dev := s.device(name)

	dev.mu.Lock()
	defer dev.mu.Unlock()

	if _, held := dev.reasons[reason]; !held {
		return nil
	}

	if len(dev.reasons) == 1 {
		err := s.DM.Resume(ctx, name)
		if err != nil {
			return err
		}
	}

	delete(dev.reasons, reason)

	return nil
}

// Sync makes the set of name equal to reasons and the device's state
// agree with it, whatever the device's state was. A restarted
// supervisor calls it with the reasons it recorded: the in-memory set
// is lost on a restart, the suspension is not.
func (s *Suspender) Sync(ctx context.Context, name string, reasons ...Reason) error {
	dev := s.device(name)

	dev.mu.Lock()
	defer dev.mu.Unlock()

	info, err := s.DM.Info(ctx, name)
	if err != nil {
		return err
	}

	switch {
	case len(reasons) > 0 && !info.Suspended:
		err = s.DM.Suspend(ctx, name)
	case len(reasons) == 0 && info.Suspended:
		err = s.DM.Resume(ctx, name)
	}

	if err != nil {
		return err
	}

	dev.reasons = map[Reason]struct{}{}
	for _, r := range reasons {
		dev.reasons[r] = struct{}{}
	}

	return nil
}

// Reasons returns the reasons name is held for, sorted.
func (s *Suspender) Reasons(name string) []Reason {
	dev := s.device(name)

	dev.mu.Lock()
	defer dev.mu.Unlock()

	out := make([]Reason, 0, len(dev.reasons))
	for r := range dev.reasons {
		out = append(out, r)
	}

	slices.Sort(out)

	return out
}

// Forget drops the set of a device that was removed or replaced with
// the error target.
func (s *Suspender) Forget(name string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	delete(s.devices, name)
}

// device returns the entry of name, creating it.
func (s *Suspender) device(name string) *device {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.devices == nil {
		s.devices = map[string]*device{}
	}

	dev := s.devices[name]
	if dev == nil {
		dev = &device{reasons: map[Reason]struct{}{}}
		s.devices[name] = dev
	}

	return dev
}
