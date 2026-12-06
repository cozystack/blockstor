// SPDX-License-Identifier: Apache-2.0

package layer_test

import (
	"context"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/sharedlun/layer"
	"github.com/cozystack/blockstor/pkg/store"
)

// S25: a HolderPending hold goes at its deadline, or once the restore's
// write stands and the layer has a second holder; a hold set again since
// stays.
func TestAHoldIsLifted(t *testing.T) {
	t.Parallel()

	until := mergeNow().Add(time.Minute)

	for _, tc := range []struct {
		name   string
		now    time.Time
		holder bool
		reset  bool
		lifted bool
	}{
		{name: "before the deadline", now: mergeNow()},
		{name: "at the deadline", now: until, lifted: true},
		{name: "the restore's write stands", now: mergeNow(), holder: true, lifted: true},
		{name: "set again since", now: until, reset: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			ctx := context.Background()
			mem := mergeStore(t)
			name := layer.ObjectName(space, "0000000a")

			item, err := mem.SharedLayers().Update(ctx, name, func(l *crdv1alpha1.SharedLayer) (bool, error) {
				l.Spec.MergeHold = &crdv1alpha1.SharedLayerMergeHold{Reason: layer.MergeHoldHolderPending, Until: metav1.NewTime(until)}

				return true, nil
			})
			if err != nil {
				t.Fatal(err)
			}

			if tc.holder {
				restored := volume("vm-r-0002", "0000000a")
				if err := mem.SharedVolumes().Create(ctx, &restored); err != nil {
					t.Fatal(err)
				}
			}

			if tc.reset {
				_, err = mem.SharedLayers().Update(ctx, name, func(l *crdv1alpha1.SharedLayer) (bool, error) {
					l.Spec.MergeHold.Until = metav1.NewTime(until.Add(time.Hour))

					return true, nil
				})
				if err != nil {
					t.Fatal(err)
				}
			}

			err = layer.LiftHold(ctx, mem, &item, graphOf(t, mem), tc.now)
			if err != nil {
				t.Fatal(err)
			}

			if got := spec(t, mem, "0000000a").MergeHold; (got == nil) != tc.lifted {
				t.Fatalf("hold %+v", got)
			}
		})
	}
}

func graphOf(t *testing.T, mem *store.InMemory) *layer.Graph {
	t.Helper()

	ctx := context.Background()

	vols, err := mem.SharedVolumes().List(ctx)
	if err != nil {
		t.Fatal(err)
	}

	layers, err := mem.SharedLayers().List(ctx)
	if err != nil {
		t.Fatal(err)
	}

	return layer.Build(vols, layers, nil)
}
