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

package satellite_test

import (
	"strings"
	"testing"

	"github.com/cockroachdb/errors"

	"github.com/cozystack/blockstor/pkg/drbd"
	"github.com/cozystack/blockstor/pkg/luks"
	"github.com/cozystack/blockstor/pkg/satellite"
	intent "github.com/cozystack/blockstor/pkg/satellite/intent"
	"github.com/cozystack/blockstor/pkg/storage"
	"github.com/cozystack/blockstor/pkg/storage/lvm"
)

const tenantKeyDownRD = "pvc-tenant-down"

// statusJSON is `drbdsetup status <rd> --json` for one local volume.
func statusJSON(role, disk string, open bool) string {
	openWord := "false"
	if open {
		openWord = "true"
	}

	return `[{"name":"` + tenantKeyDownRD + `","node-id":0,"role":"` + role + `",` +
		`"devices":[{"volume":0,"minor":1000,"disk-state":"` + disk + `","open":` + openWord + `}],"connections":[]}]`
}

// applyWithoutTenantKey runs one apply of a DRBD-over-LUKS replica whose
// LUKS layer fails with keyErr while the kernel reports status, and
// returns the commands it ran.
func applyWithoutTenantKey(t *testing.T, keyErr error, status string) ([]string, *intent.ResourceApplyResult) {
	t.Helper()

	fx := storage.NewFakeExec()
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] } --noheadings -o lv_name vg/"+tenantKeyDownRD+"_00000",
		storage.FakeResponse{Stdout: []byte(tenantKeyDownRD + "_00000\n")})
	fx.Expect("lvs --config devices { filter=['r|^/dev/drbd|','r|^/dev/zd|'] } --noheadings --separator | -o lv_path,lv_size --units k --nosuffix vg/"+tenantKeyDownRD+"_00000",
		storage.FakeResponse{Stdout: []byte("/dev/vg/" + tenantKeyDownRD + "_00000|1048576\n")})
	fx.Expect("cryptsetup status "+tenantKeyDownRD+"-0-luks", storage.FakeResponse{Err: storage.FakeExitError{Code: 4}})
	fx.Expect("drbdsetup status "+tenantKeyDownRD+" --json", storage.FakeResponse{Stdout: []byte(status)})

	thin := lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "tp"}, fx)
	rec := satellite.NewReconciler(satellite.ReconcilerConfig{
		Providers:  map[string]storage.Provider{"thin1": thin},
		Adm:        drbd.NewAdm(fx),
		StateDir:   t.TempDir(),
		NodeName:   "n1",
		Cryptsetup: luks.NewCryptsetup(fx, anyBlockDevice()),
	})
	rec.SetLUKSKeys(&fakeLUKSKeys{err: keyErr})

	results, err := rec.Apply(t.Context(), []*intent.DesiredResource{{
		Name:     tenantKeyDownRD,
		NodeName: "n1",
		Volumes: []*intent.DesiredVolume{
			{VolumeNumber: 0, SizeKib: 1024 * 1024, StoragePool: "thin1"},
		},
		LayerStack: []string{"DRBD", "LUKS", "STORAGE"},
	}})
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}

	if len(results) != 1 {
		t.Fatalf("results: %d, want 1", len(results))
	}

	return fx.CommandLines(), results[0]
}

func ranCommand(lines []string, prefix string) bool {
	for _, line := range lines {
		if strings.HasPrefix(line, prefix) {
			return true
		}
	}

	return false
}

// A replica whose tenant key is gone is kept down: an apply never brings
// its DRBD resource up, and one the kernel holds without its disk (up
// before the key went, its mapper closed since) is taken down. Up without
// a disk it has no quorum, and piraeus's HA controller taints every node
// with lost-quorum for it.
func TestApplyKeepsDRBDDownWithoutTheTenantKey(t *testing.T) {
	t.Parallel()

	wrapped := errors.Wrap(luks.ErrTenantKeyMissing, "resource "+tenantKeyDownRD)

	for name, tc := range map[string]struct {
		keyErr   error
		status   string
		wantDown bool
	}{
		"up without its disk":        {wrapped, statusJSON("Secondary", "Diskless", false), true},
		"key version missing":        {luks.ErrTenantKeyMismatch, statusJSON("Secondary", "Diskless", false), true},
		"not loaded":                 {wrapped, "", false},
		"Primary":                    {wrapped, statusJSON("Primary", "Diskless", false), false},
		"device open":                {wrapped, statusJSON("Secondary", "Diskless", true), false},
		"disk attached":              {wrapped, statusJSON("Secondary", "UpToDate", false), false},
		"master key locked, as ever": {luks.ErrMasterKeyLocked, statusJSON("Secondary", "Diskless", false), false},
	} {
		lines, res := applyWithoutTenantKey(t, tc.keyErr, tc.status)

		if res.GetOk() || !strings.Contains(res.GetMessage(), errors.UnwrapAll(tc.keyErr).Error()) {
			t.Errorf("%s: ok=%v message %q, want the LUKS layer's refusal", name, res.GetOk(), res.GetMessage())
		}

		for _, forbidden := range []string{"drbdadm up", "drbdadm adjust", "drbdmeta", "cryptsetup luksFormat", "cryptsetup luksOpen"} {
			if ranCommand(lines, forbidden) {
				t.Errorf("%s: ran %q without the key: %v", name, forbidden, lines)
			}
		}

		if got := ranCommand(lines, "drbdsetup down "+tenantKeyDownRD); got != tc.wantDown {
			t.Errorf("%s: took the resource down = %v, want %v; commands %v", name, got, tc.wantDown, lines)
		}
	}
}
