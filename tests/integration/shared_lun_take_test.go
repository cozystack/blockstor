//go:build integration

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

package integration

import (
	"bytes"
	"context"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/sharedlun/attach"
	"github.com/cozystack/blockstor/pkg/sharedlun/layer"
	"github.com/cozystack/blockstor/pkg/sharedlun/take"
	k8sstore "github.com/cozystack/blockstor/pkg/store/k8s"
	"github.com/cozystack/blockstor/tests/integration/harness"
)

// docs/shared-lun-snapshots.md S36: the first take of a volume created
// before this phase freezes its LV <rd>_<n> under a generated layer id,
// and the API server takes every write of it; a restore over that layer
// follows.
func TestSharedTakeOfAPhaseTwoVolume(t *testing.T) {
	env := harness.Start(t)
	ctx := context.Background()
	st := k8sstore.New(env.Client)

	space := &blockstoriov1alpha1.SharedSpace{
		ObjectMeta: metav1.ObjectMeta{Name: "san-a"},
		Spec:       blockstoriov1alpha1.SharedSpaceSpec{VGName: "san_a"},
		Status:     blockstoriov1alpha1.SharedSpaceStatus{ExtentSizeKib: 4096},
	}
	if err := st.SharedSpaces().Create(ctx, space); err != nil {
		t.Fatal(err)
	}

	// The shape phase 2 leaves: no top, no chain.
	vol := newSharedVolume("take-legacy", blockstoriov1alpha1.SharedVolumeFormatQcow2, blockstoriov1alpha1.SharedVolumeAttach{Epoch: 2})
	vol.Spec.MaxPhysicalSizeKib = 1 << 21

	if err := env.Client.Create(ctx, vol); err != nil {
		t.Fatal(err)
	}

	plan, err := take.NewPlan(vol, bytes.NewReader([]byte{10, 10, 10, 10, 11, 11, 11, 11}))
	if err != nil {
		t.Fatal(err)
	}

	if res, err := take.Step(ctx, st, noReports, vol.Name, plan, nil, time.Now()); err != nil || res.Done {
		t.Fatalf("ask: %+v, %v", res, err)
	}

	// The coordinator's report of the next top.
	err = st.SharedVolumes().PatchStatus(ctx, vol.Name, func(s *blockstoriov1alpha1.SharedVolumeStatus) {
		s.NextTop = &blockstoriov1alpha1.SharedVolumeTopStatus{ID: plan.Next, LVUUID: "uuid", PhysicalSizeKib: 4096}
	})
	if err != nil {
		t.Fatal(err)
	}

	res, err := take.Step(ctx, st, noReports, vol.Name, plan, nil, time.Now())
	if err != nil || !res.Done {
		t.Fatalf("switch: %+v, %v", res, err)
	}

	got, err := st.SharedVolumes().Get(ctx, vol.Name)
	if err != nil {
		t.Fatal(err)
	}

	if got.Spec.Attach.Epoch != 3 || got.Spec.Top == nil || got.Spec.Top.ID != plan.Next || !got.Spec.Top.Pristine ||
		len(got.Spec.Chain) != 1 || got.Spec.Chain[0].LVName != "pvc-take-legacy_00000" || got.Spec.NextTop != nil {
		t.Fatalf("volume after the take: %+v", got.Spec)
	}

	frozen, err := st.SharedLayers().Get(ctx, layer.ObjectName("san-a", plan.Frozen))
	if err != nil || frozen.Status.Phase != blockstoriov1alpha1.SharedLayerPhaseReady || frozen.Spec.LVName != "pvc-take-legacy_00000" {
		t.Fatalf("layer: %+v, %v", frozen, err)
	}

	_, err = take.Restore(ctx, st, frozen.Name, &take.Target{Definition: "pvc-take-restored", VirtualSizeKib: 1 << 20}, nil)
	if err != nil {
		t.Fatalf("restore: %v", err)
	}
}

// noReports are the reports of a detached volume: none.
func noReports(context.Context, *blockstoriov1alpha1.SharedVolume) (attach.Reports, error) {
	return attach.Reports{}, nil
}
