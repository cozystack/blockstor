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

package take

import (
	"context"
	"fmt"
	"time"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/store"
)

// RestoreRefusedError is a restore the controller refused, with its
// message, the one a door answered when it restored itself.
type RestoreRefusedError struct{ Message string }

func (e RestoreRefusedError) Error() string { return e.Message }

// Unwrap makes the refusal an ErrRestoreRefused.
func (RestoreRefusedError) Unwrap() error { return ErrRestoreRefused }

// restorePoll is how often a door waiting for a restore reads the
// controller's report.
const restorePoll = 100 * time.Millisecond

// DefaultRestoreWait bounds how long a door waits for the controller to
// restore the shared volumes of a definition: a restore waits for
// nothing slow, the snapshot being taken already, but for its retries of
// the check of S22.
const DefaultRestoreWait = time.Minute

// AwaitRestore waits, within wait (DefaultRestoreWait when zero), for the
// controller to restore the shared volumes of rd its volume definitions
// declare (S47): nil once every one is restored, a RestoreRefusedError
// with the controller's message when it refused, or an ErrRestoreRefused
// when the wait ran out, which linstor-csi retries.
func AwaitRestore(ctx context.Context, st store.Store, rd string, wait time.Duration) error {
	shared, ok := st.(store.SharedStore)
	if !ok {
		return fmt.Errorf("%w: this store keeps no shared volumes", ErrRestoreRefused)
	}

	if wait <= 0 {
		wait = DefaultRestoreWait
	}

	ctx, cancel := context.WithTimeout(ctx, wait)
	defer cancel()

	for {
		state, err := shared.SharedRestores().GetDirect(ctx, rd)
		if err != nil && ctx.Err() == nil {
			return fmt.Errorf("read the restore of %s: %w", rd, err)
		}

		if err == nil && state.Current() {
			switch state.Reason {
			case crdv1alpha1.SharedRestoreReasonRestored:
				return nil
			case crdv1alpha1.SharedRestoreReasonRefused:
				return RestoreRefusedError{Message: state.Message}
			}
		}

		select {
		case <-ctx.Done():
			return fmt.Errorf("%w: the shared volumes of %s were not restored in %s", ErrRestoreRefused, rd, wait)
		case <-time.After(restorePoll):
		}
	}
}
