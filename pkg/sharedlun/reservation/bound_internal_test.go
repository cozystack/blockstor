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
	"os"
	"path/filepath"
	"testing"
	"time"
)

// sysPath lays out a SCSI disk name whose device sits under parent (a
// path below /sys/devices), with its command and error-handler timeouts.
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

// M1 of review r6: the bound of a command on a path is the transport's
// recovery time plus the command and error-handler timeouts; a map's is
// the largest of its paths', unknown when any is.
func TestThePathCommandBoundIsReadFromSysfs(t *testing.T) {
	t.Parallel()

	sys := t.TempDir()
	sysBlock := filepath.Join(sys, "block")

	sysPath(t, sys, "sdc", "platform/host2/session1/target2:0:0/2:0:0:1", "30\n", "10\n")
	writeFile(t, filepath.Join(sys, "class", "iscsi_session", "session1", "recovery_tmo"), "120\n")

	sysPath(t, sys, "sdd", "pci0000:00/host3/rport-3:0-1/target3:0:0/3:0:0:1", "30\n", "10\n")
	writeFile(t, filepath.Join(sys, "class", "fc_remote_ports", "rport-3:0-1", "fast_io_fail_tmo"), "5\n")
	writeFile(t, filepath.Join(sys, "class", "fc_remote_ports", "rport-3:0-1", "dev_loss_tmo"), "60\n")

	sysPath(t, sys, "sde", "pci0000:00/host4/rport-4:0-1/target4:0:0/4:0:0:1", "30\n", "10\n")
	writeFile(t, filepath.Join(sys, "class", "fc_remote_ports", "rport-4:0-1", "fast_io_fail_tmo"), "off\n")
	writeFile(t, filepath.Join(sys, "class", "fc_remote_ports", "rport-4:0-1", "dev_loss_tmo"), "60\n")

	sysPath(t, sys, "sdf", "pci0000:00/virtio1/host5/target5:0:0/5:0:0:1", "30\n", "10\n")

	for name, want := range map[string]time.Duration{
		"sdc": 160 * time.Second, // iSCSI: 120 + 30 + 10
		"sdd": 45 * time.Second,  // FC with fast_io_fail_tmo: 5 + 30 + 10
		"sde": 100 * time.Second, // FC without it: 60 + 30 + 10
	} {
		got, err := PathCommandBound(sysBlock, name)
		if err != nil || got != want {
			t.Errorf("%s: want %v, got %v %v", name, want, got, err)
		}
	}

	_, err := PathCommandBound(sysBlock, "sdf")
	if err == nil {
		t.Error("a transport that is neither iSCSI nor FC has no known bound")
	}

	if got := MapCommandBound(sysBlock, []string{"sdc", "sdd", "sde"}); got != 160*time.Second {
		t.Errorf("a map's bound is its longest path's, got %v", got)
	}

	if got := MapCommandBound(sysBlock, []string{"sdc", "sdf"}); got != 0 {
		t.Errorf("a map with a path of unknown bound has none, got %v", got)
	}
}
