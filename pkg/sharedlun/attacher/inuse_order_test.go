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
	"context"
	"sync"
	"testing"

	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/sharedlun/vg"
)

// D59: a node whose device was opened since its last report never writes
// a report under a new epoch next to the inUse false of before. Every
// status the API server holds that names the new epoch says inUse, so a
// door that asked for a report after the call cannot read an idle one.
func TestAReportUnderANewEpochNeverCarriesAStaleInUse(t *testing.T) {
	t.Parallel()

	var (
		mu      sync.Mutex
		written []crdv1alpha1.ResourceStatus
	)

	funcs := &interceptor.Funcs{
		SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object,
			opts ...client.SubResourceUpdateOption,
		) error {
			if res, ok := obj.(*crdv1alpha1.Resource); ok && res.Spec.NodeName == self {
				mu.Lock()
				written = append(written, *res.Status.DeepCopy())
				mu.Unlock()
			}

			return c.SubResource(sub).Update(ctx, obj, opts...)
		},
	}

	e := newEnv(t, crdv1alpha1.SharedVolumeAttach{Epoch: 3, Nodes: []string{self}}, funcs)
	e.setLV(func(lv *vg.LVInfo) { lv.Active = true })
	e.setReport(t, self, crdv1alpha1.ResourceSharedStatus{
		ObservedEpoch: 3, State: crdv1alpha1.ResourceSharedStateActive, RefreshedSizeKib: 4096,
	})

	// The door asks for a report: the epoch goes up, nothing else
	// changes. The consumer opened the device since the last pass.
	var vol crdv1alpha1.SharedVolume
	if err := e.cli.Get(t.Context(), client.ObjectKey{Name: volKey}, &vol); err != nil {
		t.Fatal(err)
	}

	vol.Spec.Attach.Epoch = 4
	if err := e.cli.Update(t.Context(), &vol); err != nil {
		t.Fatal(err)
	}

	e.setLV(func(lv *vg.LVInfo) { lv.Open = true })

	mu.Lock()
	written = nil
	mu.Unlock()

	if _, err := e.sync(t); err != nil {
		t.Fatal(err)
	}

	mu.Lock()
	defer mu.Unlock()

	reported := false

	for _, status := range written {
		for _, shared := range status.Shared {
			if shared.ObservedEpoch < 4 {
				continue
			}

			reported = true

			if !status.InUse {
				t.Fatalf("a report under epoch 4 with inUse false: %+v", status)
			}
		}
	}

	if !reported {
		t.Fatalf("no report under the new epoch: %+v", written)
	}
}
