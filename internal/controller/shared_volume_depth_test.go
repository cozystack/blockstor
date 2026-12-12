// SPDX-License-Identifier: Apache-2.0

package controller_test

import (
	"fmt"
	"testing"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	controllerpkg "github.com/cozystack/blockstor/internal/controller"
)

func chainOf(depth int) []blockstoriov1alpha1.SharedChainEntry {
	chain := make([]blockstoriov1alpha1.SharedChainEntry, 0, depth)
	for i := range depth {
		id := fmt.Sprintf("%08x", i+1)
		chain = append(chain, blockstoriov1alpha1.SharedChainEntry{Layer: "san-a." + id, ID: id, LVName: "bsl_" + id})
	}

	return chain
}

func chainDeepOf(t *testing.T, cli client.Client, vol *blockstoriov1alpha1.SharedVolume) *metav1.Condition {
	t.Helper()

	r := &controllerpkg.SharedVolumeReconciler{Client: cli}

	_, err := r.ReconcileSharedVolume(t.Context(), reconcile.Request{NamespacedName: client.ObjectKey{Name: vol.Name}})
	if err != nil {
		t.Fatal(err)
	}

	err = cli.Get(t.Context(), client.ObjectKey{Name: vol.Name}, vol)
	if err != nil {
		t.Fatal(err)
	}

	return meta.FindStatusCondition(vol.Status.Conditions, blockstoriov1alpha1.SharedVolumeConditionChainDeep)
}

// S17: a qcow2 volume deeper than MaxChainDepth carries ChainDeep; it
// goes False once a merge brings the chain back, and a volume that never
// was deep carries no condition.
func TestAVolumeDeeperThanTheLimitCarriesChainDeep(t *testing.T) {
	t.Parallel()

	vol := &blockstoriov1alpha1.SharedVolume{
		ObjectMeta: metav1.ObjectMeta{Name: "pvc-deep-00000"},
		Spec: blockstoriov1alpha1.SharedVolumeSpec{
			SharedSpaceID: "san-a", ResourceDefinition: "pvc-1", Format: blockstoriov1alpha1.SharedVolumeFormatQcow2,
			VirtualSizeKib: 1024, PhysicalSizeKib: 1024, Chain: chainOf(blockstoriov1alpha1.MaxChainDepth),
		},
	}
	cli := sharedFixture(t, vol)

	if cond := chainDeepOf(t, cli, vol); cond != nil {
		t.Fatalf("at the limit: %+v", cond)
	}

	vol.Spec.Chain = chainOf(blockstoriov1alpha1.MaxChainDepth + 1)
	if err := cli.Update(t.Context(), vol); err != nil {
		t.Fatal(err)
	}

	if cond := chainDeepOf(t, cli, vol); cond == nil || cond.Status != metav1.ConditionTrue {
		t.Fatalf("beyond the limit: %+v", cond)
	}

	if depth := depthGauge(t, vol.Name); depth != blockstoriov1alpha1.MaxChainDepth+1 {
		t.Fatalf("gauge %v", depth)
	}

	vol.Spec.Chain = chainOf(2)
	if err := cli.Update(t.Context(), vol); err != nil {
		t.Fatal(err)
	}

	if cond := chainDeepOf(t, cli, vol); cond == nil || cond.Status != metav1.ConditionFalse {
		t.Fatalf("merged back: %+v", cond)
	}

	// A volume that goes loses its gauge.
	vol.Finalizers = []string{"test"}
	if err := cli.Update(t.Context(), vol); err != nil {
		t.Fatal(err)
	}

	if err := cli.Delete(t.Context(), vol); err != nil {
		t.Fatal(err)
	}

	chainDeepOf(t, cli, vol)

	if depth := depthGauge(t, vol.Name); depth != -1 {
		t.Fatalf("gauge of a deleted volume %v", depth)
	}
}

// S17: a raw volume has no chain and no condition.
func TestARawVolumeCarriesNoChainDeep(t *testing.T) {
	t.Parallel()

	vol := &blockstoriov1alpha1.SharedVolume{
		ObjectMeta: metav1.ObjectMeta{Name: "pvc-1-00000"},
		Spec: blockstoriov1alpha1.SharedVolumeSpec{
			SharedSpaceID: "san-a", ResourceDefinition: "pvc-1", Format: blockstoriov1alpha1.SharedVolumeFormatRaw,
			VirtualSizeKib: 1024, PhysicalSizeKib: 1024, Chain: chainOf(blockstoriov1alpha1.MaxChainDepth + 1),
		},
	}

	if cond := chainDeepOf(t, sharedFixture(t, vol), vol); cond != nil {
		t.Fatalf("raw: %+v", cond)
	}
}

// depthGauge reads the chain depth gauge of the volume from the
// controller's registry.
func depthGauge(t *testing.T, volume string) float64 {
	t.Helper()

	families, err := metrics.Registry.Gather()
	if err != nil {
		t.Fatal(err)
	}

	for _, family := range families {
		if family.GetName() != "blockstor_shared_volume_chain_depth" {
			continue
		}

		for _, metric := range family.GetMetric() {
			for _, label := range metric.GetLabel() {
				if label.GetName() == "volume" && label.GetValue() == volume {
					return metric.GetGauge().GetValue()
				}
			}
		}
	}

	return -1
}
