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

package drbd

import (
	"context"
	"encoding/json"

	"github.com/cockroachdb/errors"
)

// DownWithoutDisk takes resource down when the kernel holds it with no
// lower disk on any volume, as Secondary, with no device open: a diskful
// replica whose disk cannot be opened, brought up only as a diskless
// node. Such a slot has no quorum of its own and serves nothing, and an
// HA controller that sees quorum lost on it taints the node. It reports
// whether it took the resource down.
//
// Anything else is left as it is: a resource the kernel does not hold, or
// whose status cannot be read, has nothing to take down that is known to
// be idle; one with a disk attached or a device open is in use.
func (a *Adm) DownWithoutDisk(ctx context.Context, resource string) (bool, error) {
	out, err := a.status(ctx, resource, "--json")
	if err != nil {
		return false, nil //nolint:nilerr // not loaded, or unknown: nothing to take down
	}

	var status drbdsetupStatusRoot

	err = json.Unmarshal(out, &status)
	if err != nil || len(status) == 0 {
		return false, nil //nolint:nilerr // unparseable: not known to be idle
	}

	if !holdsNoDisk(&status[0]) {
		return false, nil
	}

	_, err = a.exec.Run(ctx, "drbdsetup", "down", resource)
	if err != nil {
		return false, errors.Wrapf(err, "drbdsetup down %s", resource)
	}

	return true, nil
}

// holdsNoDisk reports a Secondary slot whose every volume is Diskless and
// unopened.
func holdsNoDisk(res *drbdsetupStatusResource) bool {
	if res.Role == "Primary" || len(res.Devices) == 0 {
		return false
	}

	for _, dev := range res.Devices {
		if DiskState(dev.DiskState) != DiskStateDiskless || dev.Open {
			return false
		}
	}

	return true
}
