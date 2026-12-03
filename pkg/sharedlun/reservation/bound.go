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
	"strconv"
	"strings"
	"time"
)

// errNoTransport: a path whose transport is neither iSCSI nor Fibre
// Channel; how long it keeps a command is not known.
var errNoTransport = errors.New("the path's transport is neither iSCSI nor Fibre Channel")

// PathCommandBound is how long a command sent to the SCSI disk name can
// still reach the target after it was issued (M1 of review r6). sd's
// timer runs only while the command is dispatched: while the transport
// recovers, a queued command is held, and a dispatched one has its
// timer reset. So the bound is the transport's recovery time plus the
// command timeout plus the error handler's:
//   - iSCSI: the session's recovery_tmo (the time a session may stay
//     down before its commands are failed);
//   - Fibre Channel: the remote port's fast_io_fail_tmo, or its
//     dev_loss_tmo when fast_io_fail_tmo is off.
//
// sysBlock is /sys/block; the classes are read next to it.
func PathCommandBound(sysBlock, name string) (time.Duration, error) {
	device := filepath.Join(sysBlock, name, "device")

	timeout, err := readSeconds(filepath.Join(device, "timeout"))
	if err != nil {
		return 0, err
	}

	handler, err := readSeconds(filepath.Join(device, "eh_timeout"))
	if err != nil {
		return 0, err
	}

	recovery, err := transportRecovery(filepath.Dir(sysBlock), device)
	if err != nil {
		return 0, fmt.Errorf("%s: %w", name, err)
	}

	return recovery + timeout + handler, nil
}

// MapCommandBound is the largest PathCommandBound of paths; zero when any
// path's bound is unknown.
func MapCommandBound(sysBlock string, paths []string) time.Duration {
	var bound time.Duration

	for _, name := range paths {
		path, err := PathCommandBound(sysBlock, name)
		if err != nil {
			return 0
		}

		bound = max(bound, path)
	}

	return bound
}

// transportRecovery finds the iSCSI session or the FC remote port in the
// sysfs path of the SCSI device and reads its recovery time.
func transportRecovery(sys, device string) (time.Duration, error) {
	resolved, err := filepath.EvalSymlinks(device)
	if err != nil {
		return 0, fmt.Errorf("resolve %s: %w", device, err)
	}

	for part := range strings.SplitSeq(resolved, string(filepath.Separator)) {
		switch {
		case strings.HasPrefix(part, "session"):
			return readSeconds(filepath.Join(sys, "class", "iscsi_session", part, "recovery_tmo"))
		case strings.HasPrefix(part, "rport-"):
			rport := filepath.Join(sys, "class", "fc_remote_ports", part)

			fast, err := readSeconds(filepath.Join(rport, "fast_io_fail_tmo"))
			if err == nil {
				return fast, nil
			}

			return readSeconds(filepath.Join(rport, "dev_loss_tmo"))
		}
	}

	return 0, errNoTransport
}

// readSeconds reads a sysfs attribute in whole seconds; "off" and any
// other text is an error.
func readSeconds(path string) (time.Duration, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return 0, fmt.Errorf("read %s: %w", path, err)
	}

	n, err := strconv.ParseUint(strings.TrimSpace(string(raw)), 10, 32)
	if err != nil {
		return 0, fmt.Errorf("read %s: %w", path, err)
	}

	return time.Duration(n) * time.Second, nil
}
