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
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// M1 of review r7: the register of a path add is PERSISTENT RESERVE OUT,
// REGISTER, with the old and the new key and APTPL set as the kernel's
// generic register sets it, sent to the device once with
// PathRegisterTimeout.
func TestTheNoRetryRegisterIsAPersistentReserveOut(t *testing.T) {
	t.Parallel()

	var (
		gotCDB, gotParams []byte
		gotToDevice       bool
		gotTimeout        time.Duration
		answer            byte
	)

	run := func(cdb, buf []byte, toDevice bool, timeout time.Duration) (byte, []byte, int, error) {
		gotCDB, gotParams, gotToDevice, gotTimeout = cdb, buf, toDevice, timeout

		return answer, nil, 0, nil
	}

	err := registerNoRetry(run, 0, 0xB5000000AA000001)
	if err != nil {
		t.Fatal(err)
	}

	wantCDB := []byte{0x5F, 0x00, 0, 0, 0, 0, 0, 0, 24, 0}
	if !bytes.Equal(gotCDB, wantCDB) {
		t.Errorf("CDB % x, want % x", gotCDB, wantCDB)
	}

	wantParams := make([]byte, 24)
	copy(wantParams[8:16], []byte{0xB5, 0, 0, 0, 0xAA, 0, 0, 1})
	wantParams[20] = 0x01

	if !bytes.Equal(gotParams, wantParams) {
		t.Errorf("parameters % x, want % x", gotParams, wantParams)
	}

	if !gotToDevice || gotTimeout != PathRegisterTimeout || PathRegisterTimeout != 5*time.Second {
		t.Errorf("want data to the device with a 5 s timeout, got %v %v", gotToDevice, gotTimeout)
	}

	_ = registerNoRetry(run, 0xB5000000AA000001, 0)
	if !bytes.Equal(gotParams[0:8], []byte{0xB5, 0, 0, 0, 0xAA, 0, 0, 1}) || !bytes.Equal(gotParams[8:16], make([]byte, 8)) {
		t.Errorf("the old key goes first: % x", gotParams)
	}

	answer = 0x18

	err = registerNoRetry(run, 0, 1)
	if !errors.Is(err, ErrConflict) {
		t.Errorf("RESERVATION CONFLICT must be ErrConflict, got %v", err)
	}
}

// The path add's replace is PERSISTENT RESERVE OUT, REGISTER AND IGNORE
// EXISTING KEY: service action 06h, the reservation key zero (ignored)
// and the new key, APTPL set, sent once with PathRegisterTimeout.
func TestTheNoRetryReplaceIgnoresTheExistingKey(t *testing.T) {
	t.Parallel()

	var (
		gotCDB, gotParams []byte
		gotTimeout        time.Duration
	)

	run := func(cdb, buf []byte, _ bool, timeout time.Duration) (byte, []byte, int, error) {
		gotCDB, gotParams, gotTimeout = cdb, buf, timeout

		return 0, nil, 0, nil
	}

	err := replaceNoRetry(run, 0xB5000000AA000002)
	if err != nil {
		t.Fatal(err)
	}

	wantCDB := []byte{0x5F, 0x06, 0, 0, 0, 0, 0, 0, 24, 0}
	if !bytes.Equal(gotCDB, wantCDB) {
		t.Errorf("CDB % x, want % x", gotCDB, wantCDB)
	}

	wantParams := make([]byte, 24)
	copy(wantParams[8:16], []byte{0xB5, 0, 0, 0, 0xAA, 0, 0, 2})
	wantParams[20] = 0x01

	if !bytes.Equal(gotParams, wantParams) || gotTimeout != PathRegisterTimeout {
		t.Errorf("parameters % x (want % x), timeout %v", gotParams, wantParams, gotTimeout)
	}
}

// sysPath lays out a SCSI disk name whose device sits under parent (a
// path below /sys/devices), with its command timeout, which the bound
// does not use, and its error-handler timeout.
func sysPath(t *testing.T, sys, name, parent, timeout, handler string) {
	t.Helper()

	device := filepath.Join(sys, "devices", parent)
	writeFile(t, filepath.Join(device, "timeout"), timeout)
	writeFile(t, filepath.Join(device, "eh_timeout"), handler)
	mkdirs(t, filepath.Join(sys, "block", name))

	err := os.Symlink(device, filepath.Join(sys, "block", name, "device"))
	if err != nil {
		t.Fatal(err)
	}
}

// M1 of reviews r6 and r7: the bound of the register that adds a path is
// one recovery of the transport plus PathRegisterTimeout plus the error
// handler's timeout, not the disk's own command timeout; a map's is the
// largest of its paths', unknown when any is.
func TestThePathCommandBoundIsReadFromSysfs(t *testing.T) {
	t.Parallel()

	sys := t.TempDir()
	sysBlock := filepath.Join(sys, "block")

	sysPath(t, sys, "sdc", "platform/host2/session1/target2:0:0/2:0:0:1", "30\n", "10\n")
	writeFile(t, filepath.Join(sys, "class", "iscsi_session", "session1", "recovery_tmo"), "120\n")

	// m3 of review r8: libiscsi's TMF timeouts, as iscsid sets them, and
	// the kernel's defaults when the session does not show them.
	sysPath(t, sys, "sdg", "platform/host6/session2/target6:0:0/6:0:0:1", "30\n", "10\n")
	writeFile(t, filepath.Join(sys, "class", "iscsi_session", "session2", "recovery_tmo"), "5\n")
	writeFile(t, filepath.Join(sys, "class", "iscsi_session", "session2", "abort_tmo"), "15\n")
	writeFile(t, filepath.Join(sys, "class", "iscsi_session", "session2", "lu_reset_tmo"), "30\n")
	writeFile(t, filepath.Join(sys, "class", "iscsi_session", "session2", "tgt_reset_tmo"), "30\n")

	sysPath(t, sys, "sdh", "platform/host7/session3/target7:0:0/7:0:0:1", "30\n", "10\n")
	writeFile(t, filepath.Join(sys, "class", "iscsi_session", "session3", "recovery_tmo"), "5\n")
	writeFile(t, filepath.Join(sys, "class", "iscsi_session", "session3", "abort_tmo"), "bad\n")

	// m2 of review r8: SRP, like FC; a SAS port of the same name is not.
	sysPath(t, sys, "sdi", "pci0000:00/host8/port-8:1/target8:0:0/8:0:0:1", "30\n", "10\n")
	writeFile(t, filepath.Join(sys, "class", "srp_remote_ports", "port-8:1", "fast_io_fail_tmo"), "15\n")
	writeFile(t, filepath.Join(sys, "class", "srp_remote_ports", "port-8:1", "dev_loss_tmo"), "600\n")

	sysPath(t, sys, "sdj", "pci0000:00/host9/port-9:1/target9:0:0/9:0:0:1", "30\n", "10\n")
	writeFile(t, filepath.Join(sys, "class", "srp_remote_ports", "port-9:1", "fast_io_fail_tmo"), "off\n")
	writeFile(t, filepath.Join(sys, "class", "srp_remote_ports", "port-9:1", "dev_loss_tmo"), "600\n")

	sysPath(t, sys, "sdk", "pci0000:00/host10/port-10:0/end_device-10:0/target10:0:0/10:0:0:0", "30\n", "10\n")

	sysPath(t, sys, "sdd", "pci0000:00/host3/rport-3:0-1/target3:0:0/3:0:0:1", "30\n", "10\n")
	writeFile(t, filepath.Join(sys, "class", "fc_remote_ports", "rport-3:0-1", "fast_io_fail_tmo"), "5\n")
	writeFile(t, filepath.Join(sys, "class", "fc_remote_ports", "rport-3:0-1", "dev_loss_tmo"), "60\n")

	sysPath(t, sys, "sde", "pci0000:00/host4/rport-4:0-1/target4:0:0/4:0:0:1", "30\n", "10\n")
	writeFile(t, filepath.Join(sys, "class", "fc_remote_ports", "rport-4:0-1", "fast_io_fail_tmo"), "off\n")
	writeFile(t, filepath.Join(sys, "class", "fc_remote_ports", "rport-4:0-1", "dev_loss_tmo"), "60\n")

	sysPath(t, sys, "sdf", "pci0000:00/virtio1/host5/target5:0:0/5:0:0:1", "30\n", "10\n")

	for name, want := range map[string]time.Duration{
		"sdc": 180 * time.Second, // iSCSI, default TMF timeouts: 120 + 5 + 10 + 15 + 30
		"sdg": 85 * time.Second,  // iSCSI, iscsid's TMF timeouts: 5 + 5 + 15 + 30 + 30
		"sdi": 30 * time.Second,  // SRP with fast_io_fail_tmo: 15 + 5 + 10
		"sdj": 615 * time.Second, // SRP without it: 600 + 5 + 10
		"sdd": 20 * time.Second,  // FC with fast_io_fail_tmo: 5 + 5 + 10
		"sde": 75 * time.Second,  // FC without it: 60 + 5 + 10
	} {
		got, err := PathCommandBound(sysBlock, name)
		if err != nil || got != want {
			t.Errorf("%s: want %v, got %v %v", name, want, got, err)
		}
	}

	for _, name := range []string{"sdf", "sdk", "sdh"} {
		_, err := PathCommandBound(sysBlock, name)
		if err == nil {
			t.Errorf("%s: a transport other than iSCSI, FC or SRP, or an unreadable timeout, has no known bound", name)
		}
	}

	if got := MapCommandBound(sysBlock, []string{"sdc", "sdd", "sde"}); got != 180*time.Second {
		t.Errorf("a map's bound is its longest path's, got %v", got)
	}

	if got := MapCommandBound(sysBlock, []string{"sdc", "sdf"}); got != 0 {
		t.Errorf("a map with a path of unknown bound has none, got %v", got)
	}
}
