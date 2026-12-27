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

package lvm_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/cozystack/blockstor/pkg/storage"
	"github.com/cozystack/blockstor/pkg/storage/lvm"
)

func lvsStatusOf(lv string) string {
	return "lvs " + strings.Join(lvm.Args("--noheadings", "--separator", "|",
		"-o", "lv_path,lv_size", "--units", "k", "--nosuffix", "vg/"+lv), " ")
}

func providers(fx *storage.FakeExec) map[string]storage.Provider {
	return map[string]storage.Provider{
		"thin":  lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "thin"}, fx),
		"thick": lvm.NewThick(lvm.ThickConfig{VolumeGroup: "vg"}, fx),
	}
}

// lvs answers for an LV that is not there with exit status 5. A restore asks
// before it creates the LV, and must be able to tell that answer from a probe
// that failed: the latter reads as a volume that was on disk already, which
// costs the clone its proof and leaves it Inconsistent.
func TestVolumeStatusMissingLVIsNotFound(t *testing.T) {
	t.Parallel()

	for _, name := range []string{"thin", "thick"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			fx := storage.NewFakeExec()
			fx.Expect(lvsStatusOf("pvc-1_00000"), storage.FakeResponse{Err: errLVMissing})

			_, err := providers(fx)[name].VolumeStatus(t.Context(), pvc1())
			if !errors.Is(err, storage.ErrNotFound) {
				t.Fatalf("VolumeStatus of a missing LV: got %v, want ErrNotFound", err)
			}
		})
	}
}

// Any other failure says nothing about the LV.
func TestVolumeStatusProbeFailureIsAnError(t *testing.T) {
	t.Parallel()

	for _, name := range []string{"thin", "thick"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			fx := storage.NewFakeExec()
			fx.Expect(lvsStatusOf("pvc-1_00000"), storage.FakeResponse{Err: errVGLocked})

			_, err := providers(fx)[name].VolumeStatus(t.Context(), pvc1())
			if err == nil || errors.Is(err, storage.ErrNotFound) {
				t.Fatalf("VolumeStatus with a locked VG: got %v, want an error other than ErrNotFound", err)
			}
		})
	}
}
