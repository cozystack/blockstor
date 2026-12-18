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

package controllers

import (
	"context"
	"time"

	"github.com/cockroachdb/errors"
	"k8s.io/apimachinery/pkg/util/wait"
)

// waitSnapshotStatusRetry spreads competing status writes over a bounded
// interval, giving each retry a chance to see the winning write.
func waitSnapshotStatusRetry(ctx context.Context, attempt int) error {
	err := ctx.Err()
	if err != nil {
		return errors.Wrap(err, "retry Snapshot status update")
	}

	if attempt == 0 {
		return nil
	}

	const (
		baseRetryDelay  = 25 * time.Millisecond
		maxBackoffShift = 5
	)

	delay := baseRetryDelay << min(attempt-1, maxBackoffShift)

	timer := time.NewTimer(wait.Jitter(delay, 1))
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return errors.Wrap(ctx.Err(), "retry Snapshot status update")
	case <-timer.C:
		return nil
	}
}
