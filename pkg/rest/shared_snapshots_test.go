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

package rest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/sharedlun/layer"
	"github.com/cozystack/blockstor/pkg/sharedlun/take"
	"github.com/cozystack/blockstor/pkg/store"
)

const qcowLayerID = "0000000a"

// seedQcow2Definition is a definition pvc-q with one volume and one
// replica in the SHARED_LVM_QCOW2 pool san of space san-a, which nodes n1
// to n3 have; n3 is fenced. Its SharedVolume is detached; mutate, when
// set, changes it first and says whether it is created at all.
func seedQcow2Definition(t *testing.T, mutate func(*crdv1alpha1.SharedVolume) bool) *store.InMemory {
	t.Helper()

	st := store.NewInMemory()
	ctx := t.Context()

	for _, n := range []string{"n1", "n2", "n3"} {
		err := st.Nodes().Create(ctx, &apiv1.Node{
			Name: n, Type: apiv1.NodeTypeSatellite, Props: map[string]string{apiv1.SharedSpaceNodeProp("san-a"): "true"},
		})
		if err != nil {
			t.Fatal(err)
		}

		err = st.StoragePools().Create(ctx, &apiv1.StoragePool{
			StoragePoolName: "san", NodeName: n, ProviderKind: apiv1.StoragePoolKindSharedLVMQcow2,
			SharedSpaceID: "san-a", FreeCapacity: 1 << 30, TotalCapacity: 1 << 30,
		})
		if err != nil {
			t.Fatal(err)
		}
	}

	// A raw pool of the same space on n4 holds no qcow2 layer.
	err := st.Nodes().Create(ctx, &apiv1.Node{
		Name: "n4", Type: apiv1.NodeTypeSatellite, Props: map[string]string{apiv1.SharedSpaceNodeProp("san-a"): "true"},
	})
	if err != nil {
		t.Fatal(err)
	}

	err = st.StoragePools().Create(ctx, &apiv1.StoragePool{
		StoragePoolName: "san-raw", NodeName: "n4", ProviderKind: apiv1.StoragePoolKindSharedLVM, SharedSpaceID: "san-a",
	})
	if err != nil {
		t.Fatal(err)
	}

	space := &crdv1alpha1.SharedSpace{ObjectMeta: metav1.ObjectMeta{Name: "san-a"}}
	space.Spec.Members = []crdv1alpha1.SharedSpaceMember{{Node: "n3", KeyEpoch: 1, Fenced: true}}
	space.Status.ExtentSizeKib = 4096

	err = st.SharedSpaces().Create(ctx, space)
	if err != nil {
		t.Fatal(err)
	}

	err = st.ResourceDefinitions().Create(ctx, &apiv1.ResourceDefinition{Name: "pvc-q", LayerStack: []string{apiv1.LayerKindStorage}})
	if err != nil {
		t.Fatal(err)
	}

	err = st.VolumeDefinitions().Create(ctx, "pvc-q", &apiv1.VolumeDefinition{VolumeNumber: 0, SizeKib: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}

	err = st.Resources().Create(ctx, &apiv1.Resource{Name: "pvc-q", NodeName: "n1", Props: map[string]string{apiv1.KeyStorPoolName: "san"}})
	if err != nil {
		t.Fatal(err)
	}

	vol := &crdv1alpha1.SharedVolume{ObjectMeta: metav1.ObjectMeta{Name: store.SharedVolumeName("pvc-q", 0)}}
	vol.Spec = crdv1alpha1.SharedVolumeSpec{
		SharedSpaceID: "san-a", ResourceDefinition: "pvc-q", Format: crdv1alpha1.SharedVolumeFormatQcow2, VirtualSizeKib: 1 << 20,
	}

	if mutate != nil && !mutate(vol) {
		return st
	}

	err = st.SharedVolumes().Create(ctx, vol)
	if err != nil {
		t.Fatal(err)
	}

	return st
}

// docs/shared-lun-snapshots.md 13.1, S12, S32: a snapshot of a qcow2
// definition is stored without nodes and labelled with its space, and
// is listed on every member of the space that is not fenced, each with
// the space's pool.
func TestSharedSnapshotCreateAndList(t *testing.T) {
	st := seedQcow2Definition(t, nil)

	base, stop := startServerWithStore(t, st)
	defer stop()

	// S40: a node list is ignored, and the answer says so.
	code, body := sharedCall(t, http.MethodPost, base+"/v1/resource-definitions/pvc-q/snapshots", `{"name":"s1","nodes":["n1"]}`)
	if code != http.StatusCreated || !strings.Contains(body, "node list was ignored") {
		t.Fatalf("create: %d %s", code, body)
	}

	stored, err := st.Snapshots().Get(t.Context(), "pvc-q", "s1")
	if err != nil || stored.SharedSpaceID != "san-a" || len(stored.Nodes) != 0 || len(stored.Snapshots) != 0 {
		t.Fatalf("stored: %+v, %v", stored, err)
	}

	for _, path := range []string{"/v1/resource-definitions/pvc-q/snapshots/s1", "/v1/resource-definitions/pvc-q/snapshots", "/v1/view/snapshots"} {
		code, body := getCall(t, base+path)
		if code != http.StatusOK {
			t.Fatalf("%s: %d %s", path, code, body)
		}

		if !strings.HasPrefix(body, "[") {
			body = "[" + body + "]"
		}

		var snaps []apiv1.Snapshot
		if err := json.Unmarshal([]byte(body), &snaps); err != nil || len(snaps) != 1 {
			t.Fatalf("%s: %s, %v", path, body, err)
		}

		if !slices.Equal(snaps[0].Nodes, []string{"n1", "n2"}) || len(snaps[0].Snapshots) != 2 {
			t.Fatalf("%s: nodes %v, per node %+v", path, snaps[0].Nodes, snaps[0].Snapshots)
		}
	}

	shown := []apiv1.Snapshot{stored}

	srv := &Server{Store: st}
	if err := srv.showSharedSnapshotNodes(t.Context(), shown); err != nil || shown[0].Snapshots[1].StoragePool != "san" {
		t.Fatalf("pools: %+v, %v", shown[0].Snapshots, err)
	}
}

// S7, S23: a volume attached on two nodes, a volume with a pending
// chain change and a volume not created yet are answered FAIL_IN_USE,
// and nothing is written.
func TestSharedSnapshotCreateRefusals(t *testing.T) {
	cases := map[string]struct {
		mutate func(*crdv1alpha1.SharedVolume) bool
		want   string
	}{
		"attached on two nodes": {
			mutate: func(v *crdv1alpha1.SharedVolume) bool { v.Spec.Attach.Nodes = []string{"n1", "n2"}; return true },
			want:   "live migration",
		},
		"next top": {
			mutate: func(v *crdv1alpha1.SharedVolume) bool {
				v.Spec.NextTop = &crdv1alpha1.SharedVolumeTop{ID: "0b0b0b0b", LVName: layer.LVName("0b0b0b0b")}
				return true
			},
			want: "pending",
		},
		"no volume": {mutate: func(*crdv1alpha1.SharedVolume) bool { return false }, want: "not created yet"},
		// Review r4 M2: a take could never switch a full chain.
		"full chain": {
			mutate: func(v *crdv1alpha1.SharedVolume) bool {
				v.Spec.Top = &crdv1alpha1.SharedVolumeTop{ID: "0000000c", LVName: layer.LVName("0000000c")}
				for i := range crdv1alpha1.MaxChainEntries {
					id := fmt.Sprintf("1%07x", i)
					v.Spec.Chain = append(v.Spec.Chain,
						crdv1alpha1.SharedChainEntry{Layer: layer.ObjectName("san-a", id), ID: id, LVName: layer.LVName(id)})
				}

				return true
			},
			want: "the most a chain may hold",
		},
	}

	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			st := seedQcow2Definition(t, c.mutate)
			ctx := t.Context()

			base, stop := startServerWithTakes(t, st)
			defer stop()

			code, body := sharedCall(t, http.MethodPost, base+"/v1/resource-definitions/pvc-q/snapshots", `{"name":"s1"}`)

			var rcs []apiv1.APICallRc
			if code != http.StatusConflict || json.Unmarshal([]byte(body), &rcs) != nil || len(rcs) != 1 ||
				rcs[0].RetCode&apiCallRcFailInUse != apiCallRcFailInUse || !strings.Contains(rcs[0].Message, c.want) {
				t.Fatalf("%d %s", code, body)
			}

			if _, err := st.Snapshots().Get(ctx, "pvc-q", "s1"); err == nil {
				t.Fatal("a refused snapshot was written")
			}
		})
	}
}

// Review r5 MINOR 9: a full chain whose every layer a snapshot names is
// refused with FAIL_SNAPSHOTS_NOT_SUPPORTED, saying that snapshots must
// be deleted: no merge can free a slot, so FAIL_IN_USE would only be
// retried. A clone of it is refused the same way.
func TestASharedSnapshotOfASealedChainIsRefusedForGood(t *testing.T) {
	var chain []crdv1alpha1.SharedChainEntry

	st := seedQcow2Definition(t, func(v *crdv1alpha1.SharedVolume) bool {
		v.Spec.Top = &crdv1alpha1.SharedVolumeTop{ID: "0000000c", LVName: layer.LVName("0000000c")}
		for i := range crdv1alpha1.MaxChainEntries {
			id := fmt.Sprintf("1%07x", i)
			v.Spec.Chain = append(v.Spec.Chain,
				crdv1alpha1.SharedChainEntry{Layer: layer.ObjectName("san-a", id), ID: id, LVName: layer.LVName(id)})
		}

		chain = v.Spec.Chain

		return true
	})

	ctx := t.Context()

	if err := st.Snapshots().Create(ctx, &apiv1.Snapshot{Name: "old", ResourceName: "pvc-q"}); err != nil {
		t.Fatal(err)
	}

	named := make([]crdv1alpha1.SnapshotSharedLayer, 0, len(chain))
	for _, entry := range chain {
		named = append(named, crdv1alpha1.SnapshotSharedLayer{Layer: entry.Layer})
	}

	if err := st.SnapshotLayers().Set(ctx, "pvc-q", "old", named); err != nil {
		t.Fatal(err)
	}

	base, stop := startServerWithTakes(t, st)
	defer stop()

	for path, call := range map[string]struct {
		body string
		code int
	}{
		"/v1/resource-definitions/pvc-q/snapshots": {`{"name":"s1"}`, http.StatusBadRequest},
		"/v1/resource-definitions/pvc-q/clone":     {`{"name":"pvc-c"}`, http.StatusBadRequest},
		// linstor-csi takes its snapshots through the multi action, which
		// refuses the batch with LINSTOR's status for the entry's code.
		"/v1/actions/snapshot/multi": {`{"snapshots":[{"resource_name":"pvc-q","name":"s1"}]}`, http.StatusInternalServerError},
	} {
		code, got := sharedCall(t, http.MethodPost, base+path, call.body)

		// A clone answers its messages inside its own object.
		var rcs []apiv1.APICallRc
		if strings.HasPrefix(got, "{") {
			var clone struct {
				Messages []apiv1.APICallRc `json:"messages"`
			}

			_ = json.Unmarshal([]byte(got), &clone)
			rcs = clone.Messages
		} else {
			_ = json.Unmarshal([]byte(got), &rcs)
		}

		if code != call.code || len(rcs) == 0 ||
			rcs[0].RetCode&apiCallRcFailSnapshotsNotSupported != apiCallRcFailSnapshotsNotSupported ||
			!strings.Contains(rcs[0].Message, "delete snapshots") {
			t.Fatalf("%s: %d %s", path, code, got)
		}
	}

	if _, err := st.Snapshots().Get(ctx, "pvc-q", "s1"); err == nil {
		t.Fatal("a refused snapshot was written")
	}
}

// S23, review r1 M10: a snapshot of a volume with a merge in progress is
// accepted; the take cancels the merge.
func TestASharedSnapshotOfAMergingVolumeIsAccepted(t *testing.T) {
	st := seedQcow2Definition(t, func(v *crdv1alpha1.SharedVolume) bool {
		v.Spec.Top = &crdv1alpha1.SharedVolumeTop{ID: "0000000c", LVName: layer.LVName("0000000c")}
		v.Spec.Merge = &crdv1alpha1.SharedVolumeMerge{
			Kind: crdv1alpha1.SharedVolumeMergeCommit, Layer: layer.ObjectName("san-a", "0000000a"),
			Into: layer.ObjectName("san-a", "0000000b"),
		}

		return true
	})

	base, stop := startServerWithStore(t, st)
	defer stop()

	code, body := sharedCall(t, http.MethodPost, base+"/v1/resource-definitions/pvc-q/snapshots", `{"name":"s1"}`)
	if code != http.StatusCreated && code != http.StatusOK {
		t.Fatalf("%d %s", code, body)
	}

	if _, err := st.Snapshots().Get(t.Context(), "pvc-q", "s1"); err != nil {
		t.Fatalf("the snapshot was not written: %v", err)
	}
}

// failingVolumesStore fails every list of the shared volumes.
type failingVolumesStore struct{ *store.InMemory }

type failingVolumes struct{ store.SharedVolumeStore }

var errListFailed = errors.New("the list failed")

func (failingVolumes) List(context.Context) ([]crdv1alpha1.SharedVolume, error) {
	return nil, errListFailed
}

func (f failingVolumesStore) SharedVolumes() store.SharedVolumeStore {
	return failingVolumes{f.InMemory.SharedVolumes()}
}

// Review r1 minor 13: a multi-snapshot whose shared volumes cannot be read
// is answered with the read's error, not taken as if none ran. The door
// reads them only for a batch beside entries of other pools, whose mix it
// refuses before anything is written (S47); the other checks are the
// controller's.
func TestASharedMultiSnapshotThatCannotReadItsVolumesFails(t *testing.T) {
	st := seedQcow2Definition(t, nil)

	base, stop := startServerWithStore(t, failingVolumesStore{st})
	defer stop()

	code, body := sharedCall(t, http.MethodPost, base+"/v1/actions/snapshot/multi",
		`{"snapshots":[{"resource_name":"pvc-q","name":"m1"},{"resource_name":"pvc-x","name":"m1"}]}`)
	if code < http.StatusInternalServerError || code == http.StatusNotImplemented {
		t.Fatalf("%d %s", code, body)
	}

	if _, err := st.Snapshots().Get(t.Context(), "pvc-q", "m1"); err == nil {
		t.Fatal("a snapshot was written")
	}
}

// failingReplicasStore fails the listing of the replicas of one
// definition.
type failingReplicasStore struct {
	*store.InMemory

	rd string
}

type failingReplicas struct {
	store.ResourceStore

	rd string
}

func (f failingReplicas) ListByDefinition(ctx context.Context, rd string) ([]apiv1.Resource, error) {
	if rd == f.rd {
		return nil, errListFailed
	}

	return f.ResourceStore.ListByDefinition(ctx, rd) //nolint:wrapcheck // the store's own answer
}

func (f failingReplicasStore) Resources() store.ResourceStore {
	return failingReplicas{ResourceStore: f.InMemory.Resources(), rd: f.rd}
}

// Review r2 MINOR 10: an entry whose pool cannot be read answers the
// batch with the read's error; it is not taken for an entry outside a
// shared pool beside another entry's running shared volume, which the
// batch would refuse as mixed.
func TestASharedMultiSnapshotWithAnEntryThatCannotBeReadFails(t *testing.T) {
	st := seedQcow2Definition(t, func(v *crdv1alpha1.SharedVolume) bool {
		v.Spec.Attach = crdv1alpha1.SharedVolumeAttach{Epoch: 1, Nodes: []string{"n1"}, WriterNode: "n1"}

		return true
	})

	base, stop := startServerWithStore(t, failingReplicasStore{InMemory: st, rd: "pvc-x"})
	defer stop()

	code, body := sharedCall(t, http.MethodPost, base+"/v1/actions/snapshot/multi",
		`{"snapshots":[{"resource_name":"pvc-q","name":"m1"},{"resource_name":"pvc-x","name":"m1"}]}`)
	if code < http.StatusInternalServerError || code == http.StatusNotImplemented {
		t.Fatalf("%d %s", code, body)
	}

	if _, err := st.Snapshots().Get(t.Context(), "pvc-q", "m1"); err == nil {
		t.Fatal("a snapshot was written")
	}
}

// S24, 13.1: a multi-snapshot of a definition in a shared qcow2 pool is
// a shared snapshot taken outside the suspend group, with its node list
// ignored; an attached volume refuses its entry FAIL_IN_USE and writes
// nothing.
func TestSharedMultiSnapshot(t *testing.T) {
	st := seedQcow2Definition(t, nil)

	base, stop := startServerWithStore(t, st)
	defer stop()

	_, body := sharedCall(t, http.MethodPost, base+"/v1/actions/snapshot/multi",
		`{"snapshots":[{"resource_name":"pvc-q","name":"m1","nodes":["n1"]}]}`)
	if !strings.Contains(body, "snapshot created: pvc-q/m1") {
		t.Fatalf("create: %s", body)
	}

	stored, err := st.Snapshots().Get(t.Context(), "pvc-q", "m1")
	if err != nil || stored.SharedSpaceID != "san-a" || len(stored.Nodes) != 0 || stored.GroupID != "" ||
		stored.GroupSize != 0 {
		t.Fatalf("stored: %+v, %v", stored, err)
	}

	// The suspend group of a mixed batch assembles without the shared
	// entries.
	srv := &Server{Store: st}
	if n := srv.sharedMultiEntries(t.Context(), []multiSnapshotCreateEntry{{ResourceName: "pvc-q"}, {ResourceName: "other"}}); n != 1 {
		t.Fatalf("shared entries: %d", n)
	}

	attached := seedQcow2Definition(t, func(v *crdv1alpha1.SharedVolume) bool {
		v.Spec.Attach.Nodes = []string{"n1", "n2"}

		return true
	})

	base2, stop2 := startServerWithTakes(t, attached)
	defer stop2()

	_, body = sharedCall(t, http.MethodPost, base2+"/v1/actions/snapshot/multi",
		`{"snapshots":[{"resource_name":"pvc-q","name":"m1"}]}`)

	var rcs []apiv1.APICallRc
	if json.Unmarshal([]byte(body), &rcs) != nil || len(rcs) == 0 ||
		rcs[0].RetCode&apiCallRcFailInUse != apiCallRcFailInUse || !strings.Contains(rcs[0].Message, "live migration") {
		t.Fatalf("attached: %s", body)
	}

	if _, err := attached.Snapshots().Get(t.Context(), "pvc-q", "m1"); err == nil {
		t.Fatal("a refused entry was written")
	}
}

// recordingSnapshotsStore names the definition of every snapshot write,
// refused or not.
type recordingSnapshotsStore struct {
	refusingSnapshotWritesStore

	mu      *sync.Mutex
	written *[]string
}

func (r recordingSnapshotsStore) Snapshots() store.SnapshotStore {
	return recordingSnapshots{SnapshotStore: r.refusingSnapshotWritesStore.Snapshots(), mu: r.mu, written: r.written}
}

type recordingSnapshots struct {
	store.SnapshotStore

	mu      *sync.Mutex
	written *[]string
}

func (r recordingSnapshots) Create(ctx context.Context, snap *apiv1.Snapshot) error {
	r.mu.Lock()
	*r.written = append(*r.written, snap.ResourceName)
	r.mu.Unlock()

	return r.SnapshotStore.Create(ctx, snap) //nolint:wrapcheck // the store's own answer
}

// S24: a batch writes its shared entries after every other one, so a
// write refused after the check rolls back no shared snapshot, whose
// take the controller starts as soon as it is written.
func TestABatchWritesItsSharedEntriesLast(t *testing.T) {
	st := seedQcow2Definition(t, nil)

	if err := st.ResourceDefinitions().Create(t.Context(), &apiv1.ResourceDefinition{Name: "pvc-b"}); err != nil {
		t.Fatal(err)
	}

	var (
		mu      sync.Mutex
		written []string
	)

	base, stop := startServerWithStore(t, recordingSnapshotsStore{
		refusingSnapshotWritesStore: refusingSnapshotWritesStore{InMemory: st, fail: "pvc-b"},
		mu:                          &mu, written: &written,
	})
	defer stop()

	code, body := sharedCall(t, http.MethodPost, base+"/v1/actions/snapshot/multi",
		`{"snapshots":[{"resource_name":"pvc-q","name":"m1"},{"resource_name":"pvc-b","name":"m1"}]}`)
	if code < http.StatusBadRequest || !strings.Contains(body, "pvc-b/m1") {
		t.Fatalf("batch: %d %s", code, body)
	}

	mu.Lock()
	defer mu.Unlock()

	if !slices.Equal(written, []string{"pvc-b"}) {
		t.Fatalf("written %q: a shared snapshot was written before the refused write", written)
	}

	if _, err := st.Snapshots().Get(t.Context(), "pvc-q", "m1"); err == nil {
		t.Fatal("the refused batch left the shared snapshot")
	}
}

// seedTakenSnapshot adds a taken snapshot s1 of pvc-q naming a Ready
// layer, and returns the layer's name.
func seedTakenSnapshot(t *testing.T, st *store.InMemory, removing bool) string {
	t.Helper()

	ctx := t.Context()
	name := layer.ObjectName("san-a", qcowLayerID)

	err := st.SharedLayers().Create(ctx, &crdv1alpha1.SharedLayer{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: crdv1alpha1.SharedLayerSpec{
			SharedSpaceID: "san-a", ID: qcowLayerID, LVName: layer.LVName(qcowLayerID), VirtualSizeKib: 1 << 20, Removing: removing,
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	err = st.SharedLayers().PatchStatus(ctx, name, func(s *crdv1alpha1.SharedLayerStatus) { s.Phase = crdv1alpha1.SharedLayerPhaseReady })
	if err != nil {
		t.Fatal(err)
	}

	err = st.Snapshots().Create(ctx, &apiv1.Snapshot{
		ResourceName: "pvc-q", Name: "s1", SharedSpaceID: "san-a", Flags: []string{"SUCCESSFUL"},
		VolumeDefinitions: []apiv1.SnapshotVolumeDef{{VolumeNumber: 0, SizeKib: 1 << 20}},
		SharedLayers:      []apiv1.SnapshotSharedLayer{{VolumeNumber: 0, Layer: name}},
	})
	if err != nil {
		t.Fatal(err)
	}

	return name
}

// S10: the volume-definition restore creates the target's SharedVolume
// over the snapshot's layer, owned by the target definition; a layer
// being removed is answered FAIL_IN_USE (S22) and leaves no volume.
func TestSharedSnapshotRestoreVolumeDefinition(t *testing.T) {
	for _, removing := range []bool{false, true} {
		st := seedQcow2Definition(t, nil)
		from := seedTakenSnapshot(t, st, removing)

		err := st.ResourceDefinitions().Create(t.Context(), &apiv1.ResourceDefinition{Name: "pvc-r", LayerStack: []string{apiv1.LayerKindStorage}})
		if err != nil {
			t.Fatal(err)
		}

		base, stop := startServerWithRestores(t, st)

		code, body := sharedCall(t, http.MethodPost, base+"/v1/resource-definitions/pvc-q/snapshot-restore-volume-definition/s1", `{"to_resource":"pvc-r"}`)

		stop()

		vol, getErr := st.SharedVolumes().Get(t.Context(), store.SharedVolumeName("pvc-r", 0))

		if removing {
			if code != http.StatusConflict || !strings.Contains(body, "refused") || getErr == nil {
				t.Fatalf("removing layer: %d %s, volume %v", code, body, getErr)
			}

			continue
		}

		if code != http.StatusOK || getErr != nil || vol.Labels[take.LabelRestoredFrom] != from ||
			len(vol.Spec.Chain) != 1 || len(vol.OwnerReferences) != 1 || vol.OwnerReferences[0].Name != "pvc-r" {
			t.Fatalf("restore: %d %s, %+v, %v", code, body, vol, getErr)
		}
	}
}

// S10, S22, review r1 MINOR 10: a restore of a two-volume snapshot whose
// second layer is being removed refuses FAIL_IN_USE and leaves neither
// volume, so a retry starts clean.
func TestASharedRestoreRefusedForOneVolumeLeavesNone(t *testing.T) {
	st := seedQcow2Definition(t, nil)
	seedTakenSnapshot(t, st, false)

	second := layer.ObjectName("san-a", "0000000e")

	err := st.SharedLayers().Create(t.Context(), &crdv1alpha1.SharedLayer{
		ObjectMeta: metav1.ObjectMeta{Name: second},
		Spec: crdv1alpha1.SharedLayerSpec{
			SharedSpaceID: "san-a", ID: "0000000e", LVName: layer.LVName("0000000e"), VirtualSizeKib: 1 << 20, Removing: true,
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	snap, err := st.Snapshots().Get(t.Context(), "pvc-q", "s1")
	if err != nil {
		t.Fatal(err)
	}

	snap.VolumeDefinitions = append(snap.VolumeDefinitions, apiv1.SnapshotVolumeDef{VolumeNumber: 1, SizeKib: 1 << 20})
	snap.SharedLayers = append(snap.SharedLayers, apiv1.SnapshotSharedLayer{VolumeNumber: 1, Layer: second})

	if err := st.Snapshots().Update(t.Context(), &snap); err != nil {
		t.Fatal(err)
	}

	err = st.ResourceDefinitions().Create(t.Context(), &apiv1.ResourceDefinition{Name: "pvc-r", LayerStack: []string{apiv1.LayerKindStorage}})
	if err != nil {
		t.Fatal(err)
	}

	base, stop := startServerWithRestores(t, st)
	defer stop()

	code, body := sharedCall(t, http.MethodPost, base+"/v1/resource-definitions/pvc-q/snapshot-restore-volume-definition/s1", `{"to_resource":"pvc-r"}`)
	if code != http.StatusConflict || !strings.Contains(body, "refused") {
		t.Fatalf("restore: %d %s", code, body)
	}

	for vn := range int32(2) {
		if _, err := st.SharedVolumes().Get(t.Context(), store.SharedVolumeName("pvc-r", vn)); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("volume %d left behind: %v", vn, err)
		}
	}
}

// S10, S12: the resource restore onto a member node that held no replica
// places the replica in the space's pool there, over the restored volume.
func TestSharedSnapshotRestoreResource(t *testing.T) {
	st := seedQcow2Definition(t, nil)
	seedTakenSnapshot(t, st, false)

	base, stop := startServerWithRestores(t, st)
	defer stop()

	code, body := sharedCall(t, http.MethodPost, base+"/v1/resource-definitions/pvc-q/snapshot-restore-resource/s1", `{"to_resource":"pvc-r","nodes":["n2"]}`)
	if code != http.StatusCreated {
		t.Fatalf("restore: %d %s", code, body)
	}

	if _, err := st.SharedVolumes().Get(t.Context(), store.SharedVolumeName("pvc-r", 0)); err != nil {
		t.Fatalf("volume: %v", err)
	}

	res, err := st.Resources().Get(t.Context(), "pvc-r", "n2")
	if err != nil || res.Props[apiv1.KeyStorPoolName] != "san" {
		t.Fatalf("replica: %+v, %v", res, err)
	}

	// The fenced n3 is not among the snapshot's nodes.
	code, body = sharedCall(t, http.MethodPost, base+"/v1/resource-definitions/pvc-q/snapshot-restore-resource/s1", `{"to_resource":"pvc-f","nodes":["n3"]}`)
	if code != http.StatusBadRequest {
		t.Fatalf("restore onto a fenced node: %d %s", code, body)
	}

	// C16, S11: the snapshot is deleted while pvc-r, restored from it, is
	// not built yet; the restore's marker goes with it.
	resp := httpDelete(t, base+"/v1/resource-definitions/pvc-q/snapshots/s1")
	code, body = resp.StatusCode, readBody(t, resp)

	_ = resp.Body.Close()

	if code != http.StatusOK {
		t.Fatalf("delete: %d %s", code, body)
	}

	rd, err := st.ResourceDefinitions().Get(t.Context(), "pvc-r")
	if err != nil || rd.Props[store.RestoreFromSnapshotProp] != "" {
		t.Fatalf("restored definition: %+v, %v", rd.Props, err)
	}
}

func getCall(t *testing.T, url string) (int, string) {
	t.Helper()

	resp := httpGet(t, url)

	defer func() { _ = resp.Body.Close() }()

	return resp.StatusCode, readBody(t, resp)
}

// S12, S40: a node that joins the space after the snapshot was taken
// lists it and restores it; a delete naming only some of its nodes is
// refused, one naming all of them deletes it, and a repeated one finds
// it gone.
func TestSharedSnapshotNodesFollowTheSpace(t *testing.T) {
	st := seedQcow2Definition(t, nil)
	seedTakenSnapshot(t, st, false)

	err := st.Nodes().Create(t.Context(), &apiv1.Node{
		Name: "n5", Type: apiv1.NodeTypeSatellite, Props: map[string]string{apiv1.SharedSpaceNodeProp("san-a"): "true"},
	})
	if err != nil {
		t.Fatal(err)
	}

	err = st.StoragePools().Create(t.Context(), &apiv1.StoragePool{
		StoragePoolName: "san", NodeName: "n5", ProviderKind: apiv1.StoragePoolKindSharedLVMQcow2,
		SharedSpaceID: "san-a", FreeCapacity: 1 << 30, TotalCapacity: 1 << 30,
	})
	if err != nil {
		t.Fatal(err)
	}

	base, stop := startServerWithRestores(t, st)
	defer stop()

	code, body := getCall(t, base+"/v1/resource-definitions/pvc-q/snapshots/s1")

	var snap apiv1.Snapshot
	if code != http.StatusOK || json.Unmarshal([]byte(body), &snap) != nil || !slices.Equal(snap.Nodes, []string{"n1", "n2", "n5"}) {
		t.Fatalf("list: %d %s", code, body)
	}

	code, body = sharedCall(t, http.MethodPost, base+"/v1/resource-definitions/pvc-q/snapshot-restore-resource/s1", `{"to_resource":"pvc-r","nodes":["n5"]}`)
	if code != http.StatusCreated {
		t.Fatalf("restore onto a node that joined later: %d %s", code, body)
	}

	for _, c := range []struct {
		query string
		want  int
	}{{"?nodes=n1", http.StatusBadRequest}, {"?nodes=n1,n2,n5", http.StatusOK}, {"?nodes=n1", http.StatusOK}} {
		query, want := c.query, c.want

		resp := httpDelete(t, base+"/v1/resource-definitions/pvc-q/snapshots/s1"+query)
		code, body = resp.StatusCode, readBody(t, resp)

		_ = resp.Body.Close()

		if code != want || !strings.Contains(body, "s1") {
			t.Fatalf("delete%s: %d %s", query, code, body)
		}
	}
}

// D16 stays for the raw kind: its snapshot is refused as before.
func TestSharedSnapshotOfARawDefinition(t *testing.T) {
	base, stop := startServerWithStore(t, seedSharedDefinition(t))
	defer stop()

	code, body := sharedCall(t, http.MethodPost, base+"/v1/resource-definitions/pvc-s/snapshots", `{"name":"s1"}`)
	if code != http.StatusBadRequest || !strings.Contains(body, "shared pools have no snapshots") {
		t.Fatalf("%d %s", code, body)
	}
}
