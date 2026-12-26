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

package dispatcher

import (
	"testing"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/store"
)

// The satellite has to know that a volume was restored after the snapshot, and
// the marker with it, is deleted.
func TestBuildVolumesTellsARestoredVolume(t *testing.T) {
	t.Parallel()

	rd := &blockstoriov1alpha1.ResourceDefinition{}
	rd.Spec.VolumeDefinitions = []blockstoriov1alpha1.ResourceDefinitionVolume{{VolumeNumber: 0}, {VolumeNumber: 1}}
	rd.Spec.Props = map[string]string{store.RestoreVolumesProp: "0=4096"}

	vols := buildVolumes(rd, &blockstoriov1alpha1.Resource{})
	if !vols[0].GetRestored() || vols[1].GetRestored() {
		t.Errorf("restored = %v, %v; want only volume 0", vols[0].GetRestored(), vols[1].GetRestored())
	}

	// Definitions restored by a release without the record have the marker only.
	rd.Spec.Props = map[string]string{store.RestoreFromSnapshotProp: "pvc-src:snap-1"}

	if vols = buildVolumes(rd, &blockstoriov1alpha1.Resource{}); !vols[0].GetRestored() {
		t.Error("a volume with the restore marker does not read as restored")
	}
}
