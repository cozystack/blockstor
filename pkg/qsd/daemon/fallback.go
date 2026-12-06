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

package daemon

import (
	"context"

	"github.com/cockroachdb/errors"

	"github.com/cozystack/blockstor/pkg/qsd/dm"
)

// FailConsumer is the fallback of D33 for a daemon that died: the
// consumer's device-mapper device gets the error target, so that its
// I/O fails instead of waiting for a daemon that comes back with a
// different idea of what was written. It is the path if write-through
// is ever given up, and the path for a reattach that failed (7.4, E1).
// The device's suspend reasons are dropped: the error table answers
// every request at once.
//
// The swap waits for the requests already below the device-mapper
// device. With the daemon dead those wait in the VDUSE device until a
// daemon serves them, so the call blocks until ctx ends; on the stand a
// host process had the new device open with a read in flight and the
// swap never completed while no daemon ran. A daemon started again
// under the same name drains them (7.4), after which the swap is
// immediate.
func FailConsumer(ctx context.Context, suspender *dm.Suspender, dmName string) error {
	err := suspender.DM.ReplaceWithError(ctx, dmName)
	if err != nil {
		return errors.Wrapf(err, "qsd: fail the consumer device %s", dmName)
	}

	suspender.Forget(dmName)

	return nil
}
