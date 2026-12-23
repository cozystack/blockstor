// SPDX-License-Identifier: Apache-2.0

package layer_test

import (
	"context"
	"errors"
	"testing"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/sharedlun/layer"
	"github.com/cozystack/blockstor/pkg/store"
)

// resultRecorded is deepStore after the result of the commit of 2 into
// 1 with 3 above: the chain dropped 2 at epoch 4 and spec.merge went,
// while 3 is still backed by 2 and the records stand on the roles given,
// the base's released first.
func resultRecorded(t *testing.T, roles []crdv1alpha1.SharedLayerMergeRole) *store.InMemory {
	t.Helper()

	mem := deepStore(t)
	merge := deepCommit("00000001", "00000002", "00000003")
	recordRoles(t, mem, merge, roles)

	_, err := mem.SharedVolumes().UpdateChain(context.Background(), "vm-a-0001",
		func(fresh *crdv1alpha1.SharedVolume) (store.ChainWrite, bool, error) {
			next := store.ChainOf(fresh)
			next.Chain = entries("00000001", "00000003", "00000004", "00000005", "00000006", "00000007")
			next.Attach = *fresh.Spec.Attach.DeepCopy()
			next.Attach.Epoch = 4

			return next, true, nil
		})
	if err != nil {
		t.Fatal(err)
	}

	return mem
}

// Stand run Z5, 8.2 after the job: a pass that rebuilds the merge from
// the top's and the above's records, the base's released already,
// finishes the result with O backed by H, never by an empty name.
func TestTheTailOfAReleaseRebacksOntoTheBase(t *testing.T) {
	t.Parallel()

	mem := resultRecorded(t, []crdv1alpha1.SharedLayerMergeRole{
		crdv1alpha1.SharedLayerMergeRoleTop, crdv1alpha1.SharedLayerMergeRoleAbove,
	})

	merge, ok := heldOf(t, mem)
	if !ok {
		t.Fatal("no records")
	}

	_, err := layer.StepMerge(context.Background(), mem, observed(4, 0), merge, mergeNow())
	if err != nil {
		t.Fatal(err)
	}

	if got := spec(t, mem, "00000003").Backing; got != name("00000001") {
		t.Fatalf("the layer above is backed by %q", got)
	}
}

// 8.2: the result moves O's backing only from C to C's backing H, read
// directly; a merge that does not name H or C, an O backed by another
// layer and a C not backed by H are refused, and O is left as it is.
func TestTheRebackOfTheLayerAboveIsChecked(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name    string
		merge   layer.Merge
		want    string
		refused bool
	}{
		{name: "the commit", merge: *deepCommit("00000001", "00000002", "00000003"), want: name("00000001")},
		{name: "no base", merge: layer.Merge{
			Volume: "vm-a-0001", Node: writer, Epoch: 3, Kind: crdv1alpha1.SharedVolumeMergeCommit,
			Into: name("00000002"), Above: name("00000003"),
		}, want: name("00000002"), refused: true},
		{
			name: "a base the top is not backed by", merge: *deepCommit("00000004", "00000002", "00000003"),
			want: name("00000002"), refused: true,
		},
		{
			name: "an above not backed by the top", merge: *deepCommit("00000001", "00000002", "00000004"),
			want: name("00000003"), refused: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			mem := deepStore(t)
			// The result rebacks O while O's record stands.
			recordRoles(t, mem, &tc.merge, []crdv1alpha1.SharedLayerMergeRole{crdv1alpha1.SharedLayerMergeRoleAbove})

			err := layer.RebackAbove(context.Background(), mem, &tc.merge)
			if tc.refused != errors.Is(err, layer.ErrRebackRefused) {
				t.Fatalf("reback: %v", err)
			}

			if got := spec(t, mem, idOf(tc.merge.Above)).Backing; got != tc.want {
				t.Fatalf("%s is backed by %q, want %q", tc.merge.Above, got, tc.want)
			}
		})
	}
}
