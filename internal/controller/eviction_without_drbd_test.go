// SPDX-License-Identifier: Apache-2.0

package controller_test

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/cockroachdb/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	controllerpkg "github.com/cozystack/blockstor/internal/controller"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/store"
)

var errGroupUnreadable = errors.New("group is unreadable")

// unreadableGroupStore fails the first read of a group. The later ones work, so
// only the reader that got the error can refuse.
type unreadableGroupStore struct {
	store.Store

	failed *atomic.Bool
}

type unreadableGroups struct {
	store.ResourceGroupStore

	failed *atomic.Bool
}

func (s unreadableGroupStore) ResourceGroups() store.ResourceGroupStore {
	return unreadableGroups{ResourceGroupStore: s.Store.ResourceGroups(), failed: s.failed}
}

func (g unreadableGroups) Get(ctx context.Context, name string) (apiv1.ResourceGroup, error) {
	if g.failed.CompareAndSwap(false, true) {
		return apiv1.ResourceGroup{}, errGroupUnreadable
	}

	return g.ResourceGroupStore.Get(ctx, name) //nolint:wrapcheck // test double
}

// Without DRBD a replacement on another node would be an empty volume. An
// evicted node keeps its replica, a lost one only loses the record of it, and
// neither gets a replacement.
func TestEvictionWithoutDRBDPlacesNothing(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		rd         apiv1.ResourceDefinition
		flag       string
		unreadable bool
		wantSource bool
		wantReason string
	}{
		"evicted": {
			rd:   apiv1.ResourceDefinition{Name: "pvc-1", ResourceGroupName: "rg"},
			flag: apiv1.NodeFlagEvicted, wantSource: true, wantReason: controllerpkg.MigrationBlockedReasonNoDRBD,
		},
		"evicted, own layers and no group": {
			rd:   apiv1.ResourceDefinition{Name: "pvc-1", LayerStack: []string{"STORAGE"}},
			flag: apiv1.NodeFlagEvicted, wantSource: true, wantReason: controllerpkg.MigrationBlockedReasonNoDRBD,
		},
		"lost": {
			rd:   apiv1.ResourceDefinition{Name: "pvc-1", ResourceGroupName: "rg"},
			flag: apiv1.NodeFlagLost, wantReason: controllerpkg.MigrationBlockedReasonNoDRBD,
		},
		"lost, group unreadable": {
			rd:   apiv1.ResourceDefinition{Name: "pvc-1", ResourceGroupName: "rg"},
			flag: apiv1.NodeFlagLost, unreadable: true, wantSource: true,
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			ctx := t.Context()
			scheme := newScheme(t)
			cli := fake.NewClientBuilder().WithScheme(scheme).WithObjects(
				&blockstoriov1alpha1.Node{
					ObjectMeta: metav1.ObjectMeta{Name: "n1"},
					Spec:       blockstoriov1alpha1.NodeSpec{Type: apiv1.NodeTypeSatellite, Flags: []string{tc.flag}},
				},
				&blockstoriov1alpha1.Resource{
					ObjectMeta: metav1.ObjectMeta{Name: "pvc-1.n1"},
					Spec:       blockstoriov1alpha1.ResourceSpec{ResourceDefinitionName: "pvc-1", NodeName: "n1"},
				},
			).Build()

			st := store.NewInMemory()

			for node, flags := range map[string][]string{"n1": {tc.flag}, "n2": nil} {
				_ = st.Nodes().Create(ctx, &apiv1.Node{Name: node, Type: apiv1.NodeTypeSatellite, Flags: flags})
				_ = st.StoragePools().Create(ctx, &apiv1.StoragePool{
					StoragePoolName: "pool", NodeName: node, ProviderKind: apiv1.StoragePoolKindLVMThin,
				})
			}

			_ = st.ResourceGroups().Create(ctx, &apiv1.ResourceGroup{
				Name: "rg", SelectFilter: apiv1.AutoSelectFilter{
					PlaceCount: 1, StoragePool: "pool", LayerStack: []string{"STORAGE"},
				},
			})
			_ = st.ResourceDefinitions().Create(ctx, &tc.rd)
			_ = st.Resources().Create(ctx, &apiv1.Resource{Name: "pvc-1", NodeName: "n1"})

			rec := &controllerpkg.NodeReconciler{Client: cli, Scheme: scheme, Store: st}
			if tc.unreadable {
				rec.Store = unreadableGroupStore{Store: st, failed: new(atomic.Bool)}
			}

			_, err := rec.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "n1"}})
			if err != nil {
				t.Fatal(err)
			}

			if _, err := st.Resources().Get(ctx, "pvc-1", "n2"); !errors.Is(err, store.ErrNotFound) {
				t.Errorf("replica on n2: %v, want none", err)
			}

			err = cli.Get(ctx, types.NamespacedName{Name: "pvc-1.n1"}, &blockstoriov1alpha1.Resource{})
			if (err == nil) != tc.wantSource {
				t.Errorf("replica on n1: %v, want it kept: %v", err, tc.wantSource)
			}

			rd, err := st.ResourceDefinitions().Get(ctx, "pvc-1")
			if err != nil || rd.Annotations[controllerpkg.AnnotationMigrationBlocked] != tc.wantReason {
				t.Errorf("reason = %q (%v), want %q", rd.Annotations[controllerpkg.AnnotationMigrationBlocked], err, tc.wantReason)
			}
		})
	}
}
