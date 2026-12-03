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

// The two independent reasons of docs/shared-lun.md, 6.4.
const (
	// ReasonGrowth: the free space above the highest written offset is
	// below suspendBelowMiB and no extension has arrived.
	ReasonGrowth Reason = "growth"
	// ReasonHandover: the image changes hands between two nodes (8.4).
	ReasonHandover Reason = "handover"
)

// Suspender keeps the set of suspend reasons per device. The device is
// suspended while its set is non-empty and resumed only when it becomes
// empty, so that the end of one reason does not resume a device another
// reason still holds.
type Suspender struct {
	DM *DM

	mu      sync.Mutex
	reasons map[string]map[Reason]struct{}
}

// Hold adds reason to the set of name and suspends the device when the
// set was empty. On a failed suspend the set is left as it was.
func (s *Suspender) Hold(ctx context.Context, name string, reason Reason) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	set := s.set(name)
	if _, held := set[reason]; held {
		return nil
	}

	if len(set) == 0 {
		err := s.DM.Suspend(ctx, name)
		if err != nil {
			return err
		}
	}

	set[reason] = struct{}{}

	return nil
}

// Release removes reason from the set of name and resumes the device
// when the set becomes empty. On a failed resume the reason stays, so a
// retry resumes again.
func (s *Suspender) Release(ctx context.Context, name string, reason Reason) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	set := s.set(name)
	if _, held := set[reason]; !held {
		return nil
	}

	if len(set) == 1 {
		err := s.DM.Resume(ctx, name)
		if err != nil {
			return err
		}
	}

	delete(set, reason)

	return nil
}

// Sync makes the set of name equal to reasons and the device's state
// agree with it, whatever the device's state was. A restarted satellite
// calls it with the reasons it recomputed: the in-memory set is lost on
// a restart, the suspension is not.
func (s *Suspender) Sync(ctx context.Context, name string, reasons ...Reason) error {
	s.mu.Lock()
	defer s.mu.Unlock()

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

	set := map[Reason]struct{}{}
	for _, r := range reasons {
		set[r] = struct{}{}
	}

	s.init()
	s.reasons[name] = set

	return nil
}

// Reasons returns the reasons name is held for, sorted.
func (s *Suspender) Reasons(name string) []Reason {
	s.mu.Lock()
	defer s.mu.Unlock()

	out := make([]Reason, 0, len(s.reasons[name]))
	for r := range s.reasons[name] {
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

	delete(s.reasons, name)
}

func (s *Suspender) init() {
	if s.reasons == nil {
		s.reasons = map[string]map[Reason]struct{}{}
	}
}

func (s *Suspender) set(name string) map[Reason]struct{} {
	s.init()

	set := s.reasons[name]
	if set == nil {
		set = map[Reason]struct{}{}
		s.reasons[name] = set
	}

	return set
}
