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
	"os"
	"path/filepath"
	"testing"
)

// A1 of review r2: no reservation command goes through a device-mapper
// device, found by its sysfs entry through any symlink; a SCSI disk is
// used directly.
func TestRouteRefusesADeviceMapperDevice(t *testing.T) {
	t.Parallel()

	root := t.TempDir()
	sysBlock := filepath.Join(root, "sys", "block")
	dev := filepath.Join(root, "dev")

	for _, dir := range []string{filepath.Join(sysBlock, "dm-3", "dm"), filepath.Join(sysBlock, "sdb"), filepath.Join(dev, "mapper")} {
		err := os.MkdirAll(dir, 0o755)
		if err != nil {
			t.Fatal(err)
		}
	}

	for _, name := range []string{"dm-3", "sdb"} {
		err := os.WriteFile(filepath.Join(dev, name), nil, 0o600)
		if err != nil {
			t.Fatal(err)
		}
	}

	err := os.Symlink(filepath.Join(dev, "dm-3"), filepath.Join(dev, "mapper", "mpatha"))
	if err != nil {
		t.Fatal(err)
	}

	for _, path := range []string{filepath.Join(dev, "dm-3"), filepath.Join(dev, "mapper", "mpatha")} {
		if err := Route(sysBlock, path); !errors.Is(err, ErrDeviceMapper) {
			t.Errorf("%s: want ErrDeviceMapper, got %v", path, err)
		}
	}

	if err := Route(sysBlock, filepath.Join(dev, "sdb")); err != nil {
		t.Errorf("a SCSI disk must be used directly: %v", err)
	}
}
