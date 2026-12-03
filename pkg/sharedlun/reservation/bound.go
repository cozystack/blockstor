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
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

// errNoTransport: a path whose transport is not iSCSI, Fibre Channel or
// SRP; how long it keeps a command is not known.
var errNoTransport = errors.New("the path's transport is not iSCSI, Fibre Channel or SRP")

// libiscsi's task management timeouts when the session does not show
// them (libiscsi.c, iscsi_session_setup): the abort, the LU reset and the
// target reset (m3 of review r8).
const (
	defaultAbortTmo    = 10 * time.Second
	defaultLUResetTmo  = 15 * time.Second
	defaultTgtResetTmo = 30 * time.Second
)

// PathCommandBound is how long the register that adds the key to the
// SCSI disk name (RegisterNoRetry) can still reach the target after it
// was issued (M1 of reviews r6 and r7). The command's timer runs only
// while it is dispatched: while the transport recovers, a queued command
// is held, and a dispatched one has its timer reset. SG_IO runs it once,
// so the bound is one recovery of the transport plus PathRegisterTimeout
// plus the time its error handler may take:
//   - iSCSI: the session's recovery_tmo (the time a session may stay
//     down before its commands are failed), and libiscsi's error
//     handler, which escalates through an abort, an LU reset and a
//     target reset, each waiting for the target's answer for the
//     session's abort_tmo, lu_reset_tmo and tgt_reset_tmo (m3 of review
//     r8);
//   - Fibre Channel and SRP: the remote port's fast_io_fail_tmo, or its
//     dev_loss_tmo when fast_io_fail_tmo is off, and the device's
//     eh_timeout (m2 of review r8 for SRP).
//
// sysBlock is /sys/block; the classes are read next to it.
func PathCommandBound(sysBlock, name string) (time.Duration, error) {
	device := filepath.Join(sysBlock, name, "device")

	recovery, handler, err := transportBound(filepath.Dir(sysBlock), device)
	if err != nil {
		return 0, fmt.Errorf("%s: %w", name, err)
	}

	return recovery + PathRegisterTimeout + handler, nil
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

// transportBound finds the iSCSI session, the FC remote port or the SRP
// remote port in the sysfs path of the SCSI device, and reads its
// recovery time and the time its error handler may take.
func transportBound(sys, device string) (time.Duration, time.Duration, error) {
	resolved, err := filepath.EvalSymlinks(device)
	if err != nil {
		return 0, 0, fmt.Errorf("resolve %s: %w", device, err)
	}

	for part := range strings.SplitSeq(resolved, string(filepath.Separator)) {
		switch {
		case strings.HasPrefix(part, "session"):
			return iscsiBound(filepath.Join(sys, "class", "iscsi_session", part))
		case strings.HasPrefix(part, "rport-"):
			return portBound(filepath.Join(sys, "class", "fc_remote_ports", part), device)
		case strings.HasPrefix(part, "port-"):
			// SAS ports are named so too; they have no entry in the SRP
			// class, so their bound reads as unknown.
			return portBound(filepath.Join(sys, "class", "srp_remote_ports", part), device)
		}
	}

	return 0, 0, errNoTransport
}

// iscsiBound reads an iSCSI session's recovery_tmo and the sum of its task
// management timeouts, with libiscsi's defaults for those it does not
// show.
func iscsiBound(session string) (time.Duration, time.Duration, error) {
	recovery, err := readSeconds(filepath.Join(session, "recovery_tmo"))
	if err != nil {
		return 0, 0, err
	}

	var handler time.Duration

	for _, tmf := range []struct {
		name string
		def  time.Duration
	}{{"abort_tmo", defaultAbortTmo}, {"lu_reset_tmo", defaultLUResetTmo}, {"tgt_reset_tmo", defaultTgtResetTmo}} {
		tmo, err := readSeconds(filepath.Join(session, tmf.name))

		switch {
		case errors.Is(err, fs.ErrNotExist):
			tmo = tmf.def
		case err != nil:
			return 0, 0, err
		}

		handler += tmo
	}

	return recovery, handler, nil
}

// portBound reads an FC or SRP remote port's fast_io_fail_tmo, or its
// dev_loss_tmo when that is off, and the device's eh_timeout.
func portBound(port, device string) (time.Duration, time.Duration, error) {
	handler, err := readSeconds(filepath.Join(device, "eh_timeout"))
	if err != nil {
		return 0, 0, err
	}

	recovery, err := readSeconds(filepath.Join(port, "fast_io_fail_tmo"))
	if err != nil {
		recovery, err = readSeconds(filepath.Join(port, "dev_loss_tmo"))
		if err != nil {
			return 0, 0, err
		}
	}

	return recovery, handler, nil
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
