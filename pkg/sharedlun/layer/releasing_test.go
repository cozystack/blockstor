// SPDX-License-Identifier: Apache-2.0

package layer_test

import (
	"context"
	"errors"
	"slices"
	"testing"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/sharedlun/attach"
	"github.com/cozystack/blockstor/pkg/sharedlun/layer"
	"github.com/cozystack/blockstor/pkg/store"
)

var errBoom = errors.New("boom")

func releasingOn(t *testing.T, mem *store.InMemory, id string, entries ...crdv1alpha1.SharedLayerRelease) crdv1alpha1.SharedLayer {
	t.Helper()

	item, err := mem.SharedLayers().Update(context.Background(), layer.ObjectName(space, id),
		func(l *crdv1alpha1.SharedLayer) (bool, error) {
			l.Spec.Releasing = entries

			return true, nil
		})
	if err != nil {
		t.Fatal(err)
	}

	return item
}

func reportsAre(reports attach.Reports) layer.ReportsOf {
	return func(context.Context, *crdv1alpha1.SharedVolume) (attach.Reports, error) { return reports, nil }
}

// 7.2: an entry leaves releasing when every node of the volume, attached
// or still releasing, reported the drop's epoch or a release at or past
// it, or was fenced, or when the volume is gone.
func TestTheReleasingOfALayerDrains(t *testing.T) {
	t.Parallel()

	entry := crdv1alpha1.SharedLayerRelease{Volume: "vm-a-0001", SinceEpoch: 5}
	second := func(v *crdv1alpha1.SharedVolume) {
		v.Spec.Attach.Releasing = []crdv1alpha1.SharedVolumeRelease{{Node: "n2", SinceEpoch: 2}}
	}
	n2 := func(observedEpoch, released int64) attach.Report {
		return attach.Report{
			Node: "n2", Online: true, Present: true, NodeExists: true,
			Shared: &crdv1alpha1.ResourceSharedStatus{ObservedEpoch: observedEpoch, ReleasedEpoch: released},
		}
	}
	both := func(a attach.Reports, b attach.Report) attach.Reports {
		out := attach.Reports{b.Node: b}
		for k, v := range a {
			out[k] = v
		}

		return out
	}

	for _, tc := range []struct {
		name    string
		vol     func(*crdv1alpha1.SharedVolume)
		entries []crdv1alpha1.SharedLayerRelease
		reports attach.Reports
		left    []crdv1alpha1.SharedLayerRelease
	}{
		{name: "observed", reports: observed(5, 0)},
		{name: "released", reports: observed(4, 5)},
		{name: "not yet", reports: observed(4, 4), left: []crdv1alpha1.SharedLayerRelease{entry}},
		{name: "no report", reports: attach.Reports{}, left: []crdv1alpha1.SharedLayerRelease{entry}},
		{name: "no shared report", reports: attach.Reports{writer: {Node: writer}}, left: []crdv1alpha1.SharedLayerRelease{entry}},
		{name: "fenced", vol: func(v *crdv1alpha1.SharedVolume) {
			v.Spec.Attach = crdv1alpha1.SharedVolumeAttach{
				Epoch: 3, Fenced: []crdv1alpha1.SharedVolumeFence{{Node: writer, Epoch: 3}},
			}
		}, reports: attach.Reports{}},
		{
			name: "a releasing node not released", vol: second, reports: both(observed(5, 0), n2(0, 2)),
			left: []crdv1alpha1.SharedLayerRelease{entry},
		},
		{name: "a releasing node released", vol: second, reports: both(observed(5, 0), n2(0, 5))},
		{
			name: "a volume gone", entries: []crdv1alpha1.SharedLayerRelease{{Volume: "vm-z-0009", SinceEpoch: 1}},
			reports: attach.Reports{},
		},
		{
			name: "one of two", entries: []crdv1alpha1.SharedLayerRelease{entry, {Volume: "vm-z-0009", SinceEpoch: 1}},
			reports: observed(4, 0), left: []crdv1alpha1.SharedLayerRelease{entry},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			var mutate []func(*crdv1alpha1.SharedVolume)
			if tc.vol != nil {
				mutate = append(mutate, tc.vol)
			}

			mem := mergeStore(t, mutate...)

			entries := tc.entries
			if entries == nil {
				entries = []crdv1alpha1.SharedLayerRelease{entry}
			}

			item := releasingOn(t, mem, "0000000b", entries...)

			left, err := layer.DrainReleasing(context.Background(), mem, &item, reportsAre(tc.reports))
			if err != nil {
				t.Fatal(err)
			}

			got := spec(t, mem, "0000000b").Releasing
			if !slices.Equal(got, tc.left) || left != (len(tc.left) > 0) {
				t.Fatalf("left %v, releasing %+v, want %+v", left, got, tc.left)
			}
		})
	}
}

// A failed read of the reports keeps the entry.
func TestTheReleasingKeepsAnEntryOnAFailedRead(t *testing.T) {
	t.Parallel()

	mem := mergeStore(t)
	item := releasingOn(t, mem, "0000000b", crdv1alpha1.SharedLayerRelease{Volume: "vm-a-0001", SinceEpoch: 5})
	left, err := layer.DrainReleasing(context.Background(), mem, &item,
		func(context.Context, *crdv1alpha1.SharedVolume) (attach.Reports, error) { return nil, errBoom })
	if !errors.Is(err, errBoom) || !left || len(spec(t, mem, "0000000b").Releasing) != 1 {
		t.Fatalf("left %v, err %v", left, err)
	}
}
