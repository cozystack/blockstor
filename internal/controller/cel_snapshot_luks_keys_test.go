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

package controller

import (
	"context"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
)

// These tests pin the CEL rule that keeps Snapshot.spec.luksKeys as it
// was written at create. The field is omitempty: a typed client never
// sends an empty list, so a snapshot written with an explicit
// `luksKeys: []` must stay updatable by one that omits it, an absent
// list being the same as an empty one.
var _ = Describe("CEL Snapshot.spec.luksKeys", func() {
	ctx := context.Background()

	key := blockstoriov1alpha1.SnapshotLUKSKey{
		NodeName: "w1", VolumeNumber: 0,
		LUKSKey: blockstoriov1alpha1.LUKSKey{
			KeyID: "0123456789abcdef", Wrapped: []byte("wrapped"), Origin: blockstoriov1alpha1.LUKSKeyOriginGenerated,
		},
	}

	cleanup := func(name string) {
		_ = k8sClient.Delete(ctx, &blockstoriov1alpha1.Snapshot{ObjectMeta: metav1.ObjectMeta{Name: name}})
	}

	// createRaw writes the snapshot with spec.luksKeys exactly as given,
	// an empty list included, as a client that sends the field does.
	createRaw := func(rd string, luksKeys []any) string {
		name := rd + ".snap1"
		obj := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": blockstoriov1alpha1.GroupVersion.String(),
			"kind":       "Snapshot",
			"metadata":   map[string]any{"name": name},
			"spec": map[string]any{
				"resourceDefinitionName": rd,
				"snapshotName":           "snap1",
				"luksKeys":               luksKeys,
			},
		}}
		Expect(k8sClient.Create(ctx, obj)).To(Succeed())

		return name
	}

	// updateTyped reads the snapshot with the typed client, lets mutate
	// change it, and writes it back.
	updateTyped := func(name string, mutate func(*blockstoriov1alpha1.Snapshot)) error {
		var snap blockstoriov1alpha1.Snapshot
		Expect(k8sClient.Get(ctx, client.ObjectKey{Name: name}, &snap)).To(Succeed())

		if snap.Spec.Props == nil {
			snap.Spec.Props = map[string]string{}
		}

		snap.Spec.Props["touched"] = "yes"
		mutate(&snap)

		return k8sClient.Update(ctx, &snap)
	}

	It("lets a typed client update a snapshot written with an empty list", func() {
		name := createRaw("pvc-luks-empty", []any{})
		defer cleanup(name)

		Expect(updateTyped(name, func(*blockstoriov1alpha1.Snapshot) {})).To(Succeed())
	})

	It("keeps the keys of a snapshot written with them", func() {
		name := "pvc-luks-set.snap1"
		defer cleanup(name)

		snap := &blockstoriov1alpha1.Snapshot{
			ObjectMeta: metav1.ObjectMeta{Name: name},
			Spec: blockstoriov1alpha1.SnapshotSpec{
				ResourceDefinitionName: "pvc-luks-set", SnapshotName: "snap1",
				LUKSKeys: []blockstoriov1alpha1.SnapshotLUKSKey{key},
			},
		}
		Expect(k8sClient.Create(ctx, snap)).To(Succeed())

		Expect(updateTyped(name, func(*blockstoriov1alpha1.Snapshot) {})).To(Succeed())

		err := updateTyped(name, func(s *blockstoriov1alpha1.Snapshot) { s.Spec.LUKSKeys = nil })
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("luksKeys is set once"))

		err = updateTyped(name, func(s *blockstoriov1alpha1.Snapshot) {
			s.Spec.LUKSKeys[0].KeyID = "fedcba9876543210"
		})
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("luksKeys is set once"))
	})
})
