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

package reservation

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// ReasonDeviceMapper is the reason of a space, or of a node's entry,
// whose device is a device-mapper device (A1 of review r2).
const ReasonDeviceMapper = "device-mapper device: reservations through a multipath map are not supported; " +
	"the space works without persistent reservations"

// ErrDeviceMapper: reservation commands are not issued through this
// device, a device-mapper device. dm-multipath registers on every path
// and, when a register fails on any path for any reason (a dead path
// included), unregisters the key on all of them; a node with one path
// down would be unregistered by its own check and could not register
// again until the path is back.
var ErrDeviceMapper = errors.New(ReasonDeviceMapper)

// DeviceUnsupported reports whether a node's entry reason says its device
// takes no reservation commands (Route refused it). It is the one test of
// a device kind outside Route, so a route added there (per-path commands
// on a multipath map) changes both together.
func DeviceUnsupported(reason string) bool {
	return strings.HasPrefix(reason, ReasonDeviceMapper)
}

// Route is the one place that decides how reservation commands reach the
// LUN through dev: through the device itself (nil), or not at all
// (ErrDeviceMapper). A per-path or multipathd variant for multipath maps
// belongs here. sysBlock is /sys/block, or a fake tree in tests.
func Route(sysBlock, dev string) error {
	target, err := filepath.EvalSymlinks(dev)
	if err != nil {
		return fmt.Errorf("resolve %s: %w", dev, err)
	}

	_, err = os.Stat(filepath.Join(sysBlock, filepath.Base(target), "dm"))
	if err == nil {
		return fmt.Errorf("%s: %w", dev, ErrDeviceMapper)
	}

	if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("read the sysfs entry of %s: %w", dev, err)
	}

	return nil
}
