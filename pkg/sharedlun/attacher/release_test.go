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

package attacher_test

import (
	"testing"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/sharedlun/vg"
)

// D54: an unmake recorded while the replica still reported inUse, from a
// poll made before the consumer left, is completed at once: the node
// reads its device's open count fresh, not the reported one.
// TestSyncReleases covers the device that is really still open.
func TestSyncReleasesOnAStaleInUse(t *testing.T) {
	t.Parallel()

	e := newEnv(t, crdv1alpha1.SharedVolumeAttach{
		Epoch: 7, Releasing: []crdv1alpha1.SharedVolumeRelease{{Node: self, SinceEpoch: 7}},
	}, nil)
	e.setLV(func(lv *vg.LVInfo) { lv.Active, lv.Open = true, false })

	res := e.replica(t, self)
	res.Status.InUse = true
	res.Status.Shared = []crdv1alpha1.ResourceSharedStatus{{ObservedEpoch: 6, State: crdv1alpha1.ResourceSharedStateActive}}

	err := e.cli.Status().Update(t.Context(), res)
	if err != nil {
		t.Fatal(err)
	}

	result, err := e.sync(t)
	if err != nil || result.Released {
		t.Fatalf("result %+v err %v", result, err)
	}

	if !called(e.lvm, "lvchange -an") {
		t.Fatalf("the closed device was not unmapped: %v", e.lvm.Commands())
	}

	got := e.replica(t, self)
	if report := sharedOf(got); report.State != crdv1alpha1.ResourceSharedStateInactive || report.ReleasedEpoch != 7 || got.Status.InUse {
		t.Fatalf("report %+v inUse %v", report, got.Status.InUse)
	}

	e.drain(t)

	result, err = e.sync(t)
	if err != nil || !result.Released {
		t.Fatalf("drained: %+v %v", result, err)
	}
}
