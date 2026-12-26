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

package k8s_test

import (
	"testing"

	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/store"
	"github.com/cozystack/blockstor/pkg/store/k8s"
)

// A volume created under the number of a restored one that was deleted is
// blank everywhere. If it still read as restored, no replica would come up
// UpToDate. During the restore the record has to stay.
func TestNewVolumeIsNotRestored(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		marker string
		auto   bool
		want   string
	}{
		"restore is over":              {want: "1=2048"},
		"restore is over, auto number": {auto: true, want: "1=2048"},
		"restoring":                    {marker: "pvc-src:snap-1", want: "0=1024,1=2048"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			scheme := runtime.NewScheme()

			err := crdv1alpha1.AddToScheme(scheme)
			if err != nil {
				t.Fatal(err)
			}

			st := k8s.New(fake.NewClientBuilder().WithScheme(scheme).Build())
			props := map[string]string{store.RestoreVolumesProp: "0=1024,1=2048"}

			if tc.marker != "" {
				props[store.RestoreFromSnapshotProp] = tc.marker
			}

			err = st.ResourceDefinitions().Create(t.Context(), &apiv1.ResourceDefinition{Name: "pvc-1", Props: props})
			if err != nil {
				t.Fatal(err)
			}

			vd := &apiv1.VolumeDefinition{VolumeNumber: 0, SizeKib: 1024}
			if tc.auto {
				_, err = st.VolumeDefinitions().CreateAutoNumbered(t.Context(), "pvc-1", vd)
			} else {
				err = st.VolumeDefinitions().Create(t.Context(), "pvc-1", vd)
			}

			if err != nil {
				t.Fatal(err)
			}

			rd, err := st.ResourceDefinitions().Get(t.Context(), "pvc-1")
			if err != nil {
				t.Fatal(err)
			}

			if got := rd.Props[store.RestoreVolumesProp]; got != tc.want {
				t.Errorf("record = %q, want %q", got, tc.want)
			}
		})
	}
}
