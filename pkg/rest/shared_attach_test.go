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
	"encoding/json"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/store"
)

const thickVolume = "pvc-t-00000"

// seedThickDefinition is a thick shared definition pvc-t with one replica
// on n1, in pool san of space san-a on n1 and n2; n3 has a pool of the
// space but not its node property. Every node is ONLINE and the volume's
// LV exists.
func seedThickDefinition(t *testing.T) *store.InMemory {
	t.Helper()

	return seedSharedVolume(t, crdv1alpha1.SharedVolumeFormatRaw)
}

// seedSharedVolume is seedThickDefinition with the volume in format.
func seedSharedVolume(t *testing.T, format crdv1alpha1.SharedVolumeFormat) *store.InMemory {
	t.Helper()

	st := store.NewInMemory()
	ctx := t.Context()

	for _, n := range []string{"n1", "n2", "n3"} {
		props := map[string]string{}
		if n != "n3" {
			props[apiv1.SharedSpaceNodeProp("san-a")] = "true"
		}

		must(t, st.Nodes().Create(ctx, &apiv1.Node{
			Name: n, Type: apiv1.NodeTypeSatellite, Props: props, ConnectionStatus: apiv1.NodeTypeOnline,
		}))
		must(t, st.StoragePools().Create(ctx, &apiv1.StoragePool{
			StoragePoolName: "san", NodeName: n, ProviderKind: apiv1.StoragePoolKindSharedLVM,
			SharedSpaceID: "san-a", FreeCapacity: 1 << 30, TotalCapacity: 1 << 30,
		}))
	}

	must(t, st.ResourceDefinitions().Create(ctx, &apiv1.ResourceDefinition{
		Name: "pvc-t", LayerStack: []string{apiv1.LayerKindStorage},
	}))
	must(t, st.Resources().Create(ctx, &apiv1.Resource{
		Name: "pvc-t", NodeName: "n1", Props: map[string]string{apiv1.KeyStorPoolName: "san"},
		Flags: []string{apiv1.ResourceFlagInactive},
	}))
	must(t, st.SharedVolumes().Create(ctx, &crdv1alpha1.SharedVolume{
		ObjectMeta: metav1.ObjectMeta{Name: thickVolume},
		Spec: crdv1alpha1.SharedVolumeSpec{
			SharedSpaceID: "san-a", ResourceDefinition: "pvc-t", Format: format,
			VirtualSizeKib: 4096, PhysicalSizeKib: 4096,
		},
		Status: crdv1alpha1.SharedVolumeStatus{Phase: crdv1alpha1.SharedVolumePhaseReady},
	}))

	return st
}

func must(t *testing.T, err error) {
	t.Helper()

	if err != nil {
		t.Fatal(err)
	}
}

func startSharedServer(t *testing.T, st store.Store) string {
	t.Helper()

	base, stop := startServerCustom(t, &Server{
		Addr: pickFreeAddr(t), Store: st, Client: newFakeRESTClient(t), Namespace: testRESTNamespace,
		SharedAttachWait: 600 * time.Millisecond,
	})
	t.Cleanup(stop)

	return base
}

func attachOf(t *testing.T, st *store.InMemory) crdv1alpha1.SharedVolumeAttach {
	t.Helper()

	vol, err := st.SharedVolumes().Get(t.Context(), thickVolume)
	must(t, err)

	return vol.Spec.Attach
}

// reportAs writes node's satellite report about volume 0, as the satellite
// would after acting at epoch.
func reportAs(t *testing.T, st *store.InMemory, node string, state crdv1alpha1.ResourceSharedState, epoch int64, inUse bool) {
	t.Helper()

	res, err := st.Resources().Get(t.Context(), "pvc-t", node)
	must(t, err)

	res.State.InUse = &inUse
	res.Shared = []apiv1.SharedAttachment{{VolumeNumber: 0, ObservedEpoch: epoch, State: string(state)}}

	if state == crdv1alpha1.ResourceSharedStateActive {
		res.Volumes = []apiv1.Volume{{VolumeNumber: 0, DevicePath: "/dev/san_a/pvc-t_00000"}}
	} else {
		res.Shared[0].ReleasedEpoch = epoch
		res.Volumes = nil
	}

	must(t, st.Resources().Update(t.Context(), &res))
}

func setOnline(t *testing.T, st *store.InMemory, node string, online bool) {
	t.Helper()

	n, err := st.Nodes().Get(t.Context(), node)
	must(t, err)

	n.ConnectionStatus = apiv1.NodeTypeOnline
	if !online {
		n.ConnectionStatus = apiv1.NodeTypeOffline
	}

	must(t, st.Nodes().Update(t.Context(), &n))
}

func makeAvailable(t *testing.T, base, node, body string) (int, string) {
	t.Helper()

	return sharedCall(t, http.MethodPost, base+"/v1/resource-definitions/pvc-t/resources/"+node+"/make-available", body)
}

// 8.1, first row and 8.2, first attach: the node enters attach.nodes and
// the call answers once the node reports its device under the new epoch.
func TestSharedMakeAvailableFirstAttach(t *testing.T) {
	st := seedThickDefinition(t)
	base := startSharedServer(t, st)

	// The satellite of n1, played here: it reports Active with a device
	// once it sees itself in nodes.
	go func() {
		for range 50 {
			vol, err := st.SharedVolumes().Get(t.Context(), thickVolume)
			res, resErr := st.Resources().Get(t.Context(), "pvc-t", "n1")

			if err == nil && resErr == nil && slices.Contains(vol.Spec.Attach.Nodes, "n1") {
				res.Shared = []apiv1.SharedAttachment{{
					ObservedEpoch: vol.Spec.Attach.Epoch, State: string(crdv1alpha1.ResourceSharedStateActive),
				}}
				res.Volumes = []apiv1.Volume{{DevicePath: "/dev/san_a/pvc-t_00000"}}
				_ = st.Resources().Update(t.Context(), &res)

				return
			}

			time.Sleep(20 * time.Millisecond)
		}
	}()

	code, body := makeAvailable(t, base, "n1", `{"diskful":false}`)
	if code != http.StatusOK || strings.Contains(body, "no device yet") {
		t.Fatalf("got %d %s", code, body)
	}

	if cur := attachOf(t, st); cur.Epoch != 1 || !slices.Equal(cur.Nodes, []string{"n1"}) {
		t.Fatalf("attach %+v", cur)
	}

	// A repeat changes nothing.
	code, _ = makeAvailable(t, base, "n1", "")
	if cur := attachOf(t, st); code != http.StatusOK || cur.Epoch != 1 {
		t.Fatalf("repeat: %d %+v", code, cur)
	}
}

// 8.1: no replica on the node yet: one is created with the node's pool
// of the space, never DISKLESS, born INACTIVE. A thick volume active on
// an idle node gets the new node beside it: nobody is released by
// another node's call. This is the stand's race: n1 reported idle before
// kubelet opened the device for pod A, and pod B's attach on n2 moved
// the volume away from n1, whose holder kept it open for good.
func TestSharedMakeAvailableAddsBesideAnIdleNode(t *testing.T) {
	for name, body := range map[string]string{"RWO": "", "RWX": `{"auto_manage_dual_primary":true}`} {
		t.Run(name, func(t *testing.T) {
			st := seedThickDefinition(t)
			base := startSharedServer(t, st)

			code, out := makeAvailable(t, base, "n1", "")
			if code != http.StatusOK || !strings.Contains(out, "no device yet") {
				t.Fatalf("first: %d %s", code, out)
			}

			reportAs(t, st, "n1", crdv1alpha1.ResourceSharedStateActive, 1, false)

			code, out = makeAvailable(t, base, "n2", body)
			if code != http.StatusOK {
				t.Fatalf("second: %d %s", code, out)
			}

			res, err := st.Resources().Get(t.Context(), "pvc-t", "n2")
			must(t, err)

			if res.Props[apiv1.KeyStorPoolName] != "san" || slices.Contains(res.Flags, apiv1.ResourceFlagDiskless) {
				t.Fatalf("created replica %+v", res)
			}

			cur := attachOf(t, st)
			if cur.Epoch != 2 || !slices.Equal(cur.Nodes, []string{"n1", "n2"}) || len(cur.Releasing) != 0 {
				t.Fatalf("attach %+v", cur)
			}
		})
	}
}

// 8.1, "active elsewhere and in use": FAIL_IN_USE without
// auto_manage_dual_primary, and nothing is written.
func TestSharedMakeAvailableInUseElsewhere(t *testing.T) {
	st := seedThickDefinition(t)
	base := startSharedServer(t, st)

	makeAvailable(t, base, "n1", "")
	reportAs(t, st, "n1", crdv1alpha1.ResourceSharedStateActive, 1, true)

	code, body := makeAvailable(t, base, "n2", "")
	if code != http.StatusConflict || !strings.Contains(body, `"ret_code":`) || !strings.Contains(body, "in use") {
		t.Fatalf("without dual primary: %d %s", code, body)
	}

	if cur := attachOf(t, st); cur.Epoch != 1 || !slices.Equal(cur.Nodes, []string{"n1"}) {
		t.Fatalf("a refusal wrote %+v", cur)
	}
}

// 8.3, 8.2: with auto_manage_dual_primary a raw volume in use on n1 gets a
// second consumer on n2; a third node is FAIL_EXISTS_LIVE_MIGRATE; the
// first lets go once its device is closed, and the volume stays on n2.
func TestSharedSecondConsumerRaw(t *testing.T) {
	st := seedThickDefinition(t)
	base := startSharedServer(t, st)
	dual := `{"auto_manage_dual_primary":true}`

	n3, err := st.Nodes().Get(t.Context(), "n3")
	must(t, err)

	n3.Props[apiv1.SharedSpaceNodeProp("san-a")] = "true"
	must(t, st.Nodes().Update(t.Context(), &n3))

	makeAvailable(t, base, "n1", "")
	reportAs(t, st, "n1", crdv1alpha1.ResourceSharedStateActive, 1, true)

	code, body := makeAvailable(t, base, "n2", dual)
	if code != http.StatusOK {
		t.Fatalf("second consumer: %d %s", code, body)
	}

	cur := attachOf(t, st)
	if cur.Epoch != 2 || !slices.Equal(cur.Nodes, []string{"n1", "n2"}) || len(cur.Releasing) != 0 {
		t.Fatalf("attach %+v", cur)
	}

	reportAs(t, st, "n2", crdv1alpha1.ResourceSharedStateActive, 2, true)

	// A repeat for one of the two is accepted and changes nothing.
	code, _ = makeAvailable(t, base, "n2", dual)
	if again := attachOf(t, st); code != http.StatusOK || again.Epoch != 2 {
		t.Fatalf("repeat: %d %+v", code, again)
	}

	code, body = makeAvailable(t, base, "n3", dual)
	if code != http.StatusConflict || !strings.Contains(body, "multiple nodes") {
		t.Fatalf("third node: %d %s", code, body)
	}

	unmake := base + "/v1/resource-definitions/pvc-t/resources/n1/unmake-available"

	// D54: the source's inUse may be one satellite poll old when
	// linstor-csi unpublishes it after the migration; the release is
	// recorded, and n1 lets go once its device is closed.
	code, body = sharedCall(t, http.MethodPost, unmake, "")
	if code != http.StatusOK {
		t.Fatalf("unmake of a source still reported open: %d %s", code, body)
	}

	reportAs(t, st, "n1", crdv1alpha1.ResourceSharedStateActive, 2, false)

	code, body = sharedCall(t, http.MethodPost, unmake, "")
	if code != http.StatusOK {
		t.Fatalf("repeat of the unmake: %d %s", code, body)
	}

	cur = attachOf(t, st)
	if cur.Epoch != 3 || !slices.Equal(cur.Nodes, []string{"n2"}) ||
		!slices.Equal(cur.Releasing, []crdv1alpha1.SharedVolumeRelease{{Node: "n1", SinceEpoch: 3}}) {
		t.Fatalf("attach after the handover: %+v", cur)
	}
}

// docs/shared-lun-qcow2.md 9: a qcow2 volume is made available on one
// node, which becomes its writer, and then on a second one with
// auto_manage_dual_primary, as linstor-csi does for a live migration
// (row 124): both nodes are attached and the writer stays where it was.
func TestSharedQcow2MakeAvailable(t *testing.T) {
	st := seedSharedVolume(t, crdv1alpha1.SharedVolumeFormatQcow2)
	base := startSharedServer(t, st)

	code, body := makeAvailable(t, base, "n1", "")
	if code != http.StatusOK {
		t.Fatalf("n1: %d %s", code, body)
	}

	if cur := attachOf(t, st); cur.Epoch == 0 || !slices.Equal(cur.Nodes, []string{"n1"}) || cur.WriterNode != "n1" {
		t.Fatalf("after n1: %+v", cur)
	}

	reportAs(t, st, "n1", crdv1alpha1.ResourceSharedStateActive, attachOf(t, st).Epoch, true)

	code, body = makeAvailable(t, base, "n2", `{"auto_manage_dual_primary":true}`)
	if code != http.StatusOK {
		t.Fatalf("n2: %d %s", code, body)
	}

	if cur := attachOf(t, st); len(cur.Nodes) != 2 || cur.WriterNode != "n1" || len(cur.Releasing) != 0 {
		t.Fatalf("after n2: %+v", cur)
	}
}

// 9.2, D22: a node in nodes that is not ONLINE blocks every new
// activation until it is fenced; the fence write unblocks it.
func TestSharedMakeAvailableWaitsForFence(t *testing.T) {
	st := seedThickDefinition(t)
	base := startSharedServer(t, st)

	makeAvailable(t, base, "n1", "")
	reportAs(t, st, "n1", crdv1alpha1.ResourceSharedStateActive, 1, false)
	setOnline(t, st, "n1", false)

	code, body := makeAvailable(t, base, "n2", "")
	if code != http.StatusConflict || !strings.Contains(body, "fence") {
		t.Fatalf("before the fence: %d %s", code, body)
	}

	must(t, store.ForgetSharedNode(t.Context(), st, "n1"))

	code, body = makeAvailable(t, base, "n2", "")
	if code != http.StatusOK {
		t.Fatalf("after the fence: %d %s", code, body)
	}

	cur := attachOf(t, st)
	if !slices.Equal(cur.Nodes, []string{"n2"}) || len(cur.Releasing) != 0 || len(cur.Fenced) != 1 {
		t.Fatalf("attach %+v", cur)
	}
}

// D50: on a space with persistent reservations, a node whose key is not
// registered is refused with FAIL_IN_USE, and nothing is written.
func TestSharedMakeAvailableNeedsARegisteredKey(t *testing.T) {
	st := seedThickDefinition(t)
	base := startSharedServer(t, st)

	space := &crdv1alpha1.SharedSpace{ObjectMeta: metav1.ObjectMeta{Name: "san-a"}}
	space.Spec.Members = []crdv1alpha1.SharedSpaceMember{{Node: "n1", KeyEpoch: 1}, {Node: "n2", KeyEpoch: 2}}
	space.Spec.ReservationsEnforced = true
	space.Status.Reservations = crdv1alpha1.SharedSpaceReservations{
		State: crdv1alpha1.SharedSpaceReservationsEnabled,
		Nodes: []crdv1alpha1.SharedSpaceNodeReservation{
			{Node: "n1", State: crdv1alpha1.SharedSpaceNodeRegistered, KeyEpoch: 1},
			{Node: "n2", State: crdv1alpha1.SharedSpaceNodeUnregistered, KeyEpoch: 2},
		},
	}
	must(t, st.SharedSpaces().Create(t.Context(), space))

	code, body := makeAvailable(t, base, "n2", "")
	if code != http.StatusConflict || !strings.Contains(body, "reservation key") ||
		!strings.Contains(body, strconv.FormatInt(apiCallRcError|apiCallRcFailInUse, 10)) {
		t.Fatalf("an unregistered node: %d %s", code, body)
	}

	if cur := attachOf(t, st); len(cur.Nodes) != 0 {
		t.Fatalf("a refusal wrote %+v", cur)
	}

	code, body = makeAvailable(t, base, "n1", "")
	if code != http.StatusOK {
		t.Fatalf("a registered node: %d %s", code, body)
	}
}

// D26: a node that is not a member of the space gets no replica.
func TestSharedMakeAvailableOutsideTheSpace(t *testing.T) {
	st := seedThickDefinition(t)
	base := startSharedServer(t, st)

	code, body := makeAvailable(t, base, "n3", "")
	if code != http.StatusBadRequest || !strings.Contains(body, "shared space") {
		t.Fatalf("got %d %s", code, body)
	}

	if _, err := st.Resources().Get(t.Context(), "pvc-t", "n3"); err == nil {
		t.Fatal("a replica was created outside the space")
	}
}

// 8.1, D54: unmake-available moves the node to releasing even while its
// device is reported open, and its replica stays (D13); the node lets go
// once the device is closed. resource activate and deactivate are the
// same gate (6.1).
func TestSharedUnmakeAvailableAndDeactivate(t *testing.T) {
	st := seedThickDefinition(t)
	base := startSharedServer(t, st)

	code, _ := sharedCall(t, http.MethodPost, base+"/v1/resource-definitions/pvc-t/resources/n1/activate", "")
	if cur := attachOf(t, st); code != http.StatusOK || !slices.Equal(cur.Nodes, []string{"n1"}) {
		t.Fatalf("activate: %d %+v", code, cur)
	}

	reportAs(t, st, "n1", crdv1alpha1.ResourceSharedStateActive, 1, true)

	code, body := sharedCall(t, http.MethodPost, base+"/v1/resource-definitions/pvc-t/resources/n1/deactivate", "")
	if code != http.StatusOK {
		t.Fatalf("deactivate: %d %s", code, body)
	}

	cur := attachOf(t, st)
	if len(cur.Nodes) != 0 || !slices.Equal(cur.Releasing, []crdv1alpha1.SharedVolumeRelease{{Node: "n1", SinceEpoch: 2}}) {
		t.Fatalf("attach %+v", cur)
	}

	if _, err := st.Resources().Get(t.Context(), "pvc-t", "n1"); err != nil {
		t.Fatalf("the replica went: %v", err)
	}
}

// seedQcow2Pools turns the pools of seedSharedVolume into qcow2 pools,
// with the one on faulty reporting that its qsd pod cannot serve.
func seedQcow2Pools(t *testing.T, st *store.InMemory, faulty string) {
	t.Helper()

	for _, n := range []string{"n1", "n2", "n3"} {
		pool, err := st.StoragePools().Get(t.Context(), n, "san")
		must(t, err)

		pool.ProviderKind = apiv1.StoragePoolKindSharedLVMQcow2
		if n == faulty {
			pool.PoolMissing, pool.QSDFault = true, "Unhealthy: kernel modules not loaded: vduse"
		}

		must(t, st.StoragePools().Update(t.Context(), &pool))
	}
}

// Decision on the holistic review r1: an attach of a qcow2 volume on a
// node whose qcow2 pool is Faulty for its qsd pod is refused up front,
// with the condition's reason, and nothing is written; the other nodes
// attach as before.
func TestSharedQcow2MakeAvailableRefusedWithoutQSD(t *testing.T) {
	st := seedSharedVolume(t, crdv1alpha1.SharedVolumeFormatQcow2)
	seedQcow2Pools(t, st, "n2")
	base := startSharedServer(t, st)

	code, body := makeAvailable(t, base, "n2", "")
	if code != http.StatusConflict || !strings.Contains(body, "QSD Unhealthy") ||
		!strings.Contains(body, "kernel modules not loaded: vduse") {
		t.Fatalf("n2: %d %s", code, body)
	}

	var rcs []apiv1.APICallRc

	must(t, json.Unmarshal([]byte(body), &rcs))

	if len(rcs) != 1 || rcs[0].RetCode&apiv1.APICallRcFailStorPoolConfigurationError !=
		apiv1.APICallRcFailStorPoolConfigurationError || rcs[0].RetCode&apiCallRcError == 0 {
		t.Fatalf("ApiCallRc %+v", rcs)
	}

	if cur := attachOf(t, st); cur.Epoch != 0 || len(cur.Nodes) != 0 {
		t.Fatalf("the refusal wrote the attach: %+v", cur)
	}

	if _, err := st.Resources().Get(t.Context(), "pvc-t", "n2"); err == nil {
		t.Fatal("the refusal created a replica on n2")
	}

	code, body = makeAvailable(t, base, "n1", "")
	if code != http.StatusOK {
		t.Fatalf("n1: %d %s", code, body)
	}
}

// A raw volume of the same space attaches on a node whose qcow2 pool is
// Faulty for its qsd pod: the raw pool does not depend on the pod.
func TestSharedRawMakeAvailableIgnoresTheQSDFault(t *testing.T) {
	st := seedThickDefinition(t)

	must(t, st.StoragePools().Create(t.Context(), &apiv1.StoragePool{
		StoragePoolName: "thin", NodeName: "n2", ProviderKind: apiv1.StoragePoolKindSharedLVMQcow2,
		SharedSpaceID: "san-a", PoolMissing: true, QSDFault: "QSDUnreachable: the qsd pod does not answer",
	}))

	base := startSharedServer(t, st)

	code, body := makeAvailable(t, base, "n2", "")
	if code != http.StatusOK {
		t.Fatalf("n2: %d %s", code, body)
	}
}
