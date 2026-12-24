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

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/validate"
)

// A write straight to the CRD (kubectl, GitOps) never reaches the REST or
// CLI doors, so the layer-stack shapes they accept are held by admission
// too. Without it a definition stored with LUKS,DRBD,STORAGE was built by
// the satellite as DRBD,LUKS,STORAGE, and nobody was told. The cases run
// through pkg/validate as well, so the CEL rule and the Go validator
// cannot drift apart without this test failing.
var _ = Describe("layerStack admission", func() {
	ctx := context.Background()

	stacks := []struct {
		stack []string
		ok    bool
	}{
		{[]string{"STORAGE"}, true},
		{[]string{"LUKS", "STORAGE"}, true},
		{[]string{"DRBD", "STORAGE"}, true},
		{[]string{"DRBD", "LUKS", "STORAGE"}, true},
		{[]string{"drbd", "Storage"}, true},
		{[]string{"LUKS", "DRBD", "STORAGE"}, false},
		{[]string{"STORAGE", "DRBD"}, false},
		{[]string{"DRBD", "DRBD", "STORAGE"}, false},
		{[]string{"DRBD", "LUKS"}, false},
		{[]string{"DRBD", "CACHE", "STORAGE"}, false},
		{[]string{"DRDB", "STORAGE"}, false},
	}

	It("agrees with the Go validator on every case", func() {
		for _, tc := range stacks {
			Expect(validate.LayerStack(tc.stack) == nil).To(Equal(tc.ok), "%v", tc.stack)
		}
	})

	It("holds a resource definition's stack to the shapes the doors accept", func() {
		for i, tc := range stacks {
			rd := &blockstoriov1alpha1.ResourceDefinition{
				ObjectMeta: metav1.ObjectMeta{Name: "rd-layer-admission-" + string(rune('a'+i))},
				Spec:       blockstoriov1alpha1.ResourceDefinitionSpec{LayerStack: tc.stack},
			}

			err := k8sClient.Create(ctx, rd)
			if tc.ok {
				Expect(err).NotTo(HaveOccurred(), "%v", tc.stack)
				Expect(k8sClient.Delete(ctx, rd)).To(Succeed())

				continue
			}

			Expect(err).To(HaveOccurred(), "%v", tc.stack)
			Expect(err.Error()).To(ContainSubstring("invalid layer stack"), "%v", tc.stack)
		}
	})

	It("refuses an update that reorders a stored stack", func() {
		rd := &blockstoriov1alpha1.ResourceDefinition{
			ObjectMeta: metav1.ObjectMeta{Name: "rd-layer-admission-update"},
			Spec:       blockstoriov1alpha1.ResourceDefinitionSpec{LayerStack: []string{"DRBD", "LUKS", "STORAGE"}},
		}
		Expect(k8sClient.Create(ctx, rd)).To(Succeed())

		defer func() { _ = k8sClient.Delete(ctx, rd) }()

		rd.Spec.LayerStack = []string{"LUKS", "DRBD", "STORAGE"}
		err := k8sClient.Update(ctx, rd)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("invalid layer stack"))
	})

	It("holds a resource group's stack to the same shapes", func() {
		for i, tc := range stacks {
			rg := &blockstoriov1alpha1.ResourceGroup{
				ObjectMeta: metav1.ObjectMeta{Name: "rg-layer-admission-" + string(rune('a'+i))},
				Spec: blockstoriov1alpha1.ResourceGroupSpec{
					SelectFilter: blockstoriov1alpha1.ResourceGroupSelectFilter{LayerStack: tc.stack},
				},
			}

			err := k8sClient.Create(ctx, rg)
			if tc.ok {
				Expect(err).NotTo(HaveOccurred(), "%v", tc.stack)
				Expect(k8sClient.Delete(ctx, rg)).To(Succeed())

				continue
			}

			Expect(err).To(HaveOccurred(), "%v", tc.stack)
			Expect(err.Error()).To(ContainSubstring("invalid layer stack"), "%v", tc.stack)
		}
	})
})
