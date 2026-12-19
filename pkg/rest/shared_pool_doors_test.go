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
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/store"
)

// doorStore has node-a and node-b whose satellites serve the shared kinds,
// node-old whose satellite predates them, and a free /dev/sdb on each.
func doorStore(t *testing.T) *store.InMemory {
	t.Helper()

	st := store.NewInMemory()
	served := []string{apiv1.StoragePoolKindLVM, apiv1.StoragePoolKindSharedLVM, apiv1.StoragePoolKindSharedLVMQcow2}

	for _, node := range []string{"node-a", "node-b", "node-old"} {
		n := &apiv1.Node{Name: node, Type: apiv1.NodeTypeSatellite, ServedProviders: served}
		if node == "node-old" {
			n.ServedProviders = []string{apiv1.StoragePoolKindLVM}
		}

		err := st.Nodes().Create(t.Context(), n)
		if err != nil {
			t.Fatal(err)
		}

		err = st.PhysicalDevices().Create(t.Context(), &apiv1.PhysicalDevice{
			Name: node + ".sdb", NodeName: node, StableID: "sdb", DevicePath: "/dev/sdb", Phase: "Available",
		})
		if err != nil {
			t.Fatal(err)
		}
	}

	return st
}

func space(t *testing.T, st *store.InMemory, id string) (crdv1alpha1.SharedSpace, bool) {
	t.Helper()

	got, err := st.SharedSpaces().Get(t.Context(), id)

	return got, err == nil
}

func nodeProp(t *testing.T, st *store.InMemory, node, id string) bool {
	t.Helper()

	n, err := st.Nodes().Get(t.Context(), node)
	if err != nil {
		t.Fatal(err)
	}

	return apiv1.NodeInSharedSpace(n.Props, id)
}

// D55: once the operator made the shared volume group on the LUN, a plain
// `ps cdp lvm` on that device, from any node, must never reach the
// satellite's local attach, which wipes and runs pvcreate --force: the
// device carries an LVM signature, discovery marked it not free, and the
// call is refused without stamping it.
func TestDevicePoolNeverForcesAnLVMSignature(t *testing.T) {
	st := doorStore(t)

	dev, err := st.PhysicalDevices().Get(t.Context(), "node-a.sdb")
	if err != nil {
		t.Fatal(err)
	}

	free := false
	dev.Free, dev.FreeReason, dev.FreeMessage = &free, "SignatureFound", "found existing LVM2_member signature"

	err = st.PhysicalDevices().Update(t.Context(), &dev)
	if err != nil {
		t.Fatal(err)
	}

	base, stop := startServerWithStore(t, st)
	defer stop()

	code, got := sharedCall(t, http.MethodPost, base+"/v1/physical-storage/node-a",
		`{"provider_kind":"LVM","device_paths":["/dev/sdb"],"pool_name":"san_a","with_storage_pool":{"name":"san"}}`)
	if code != http.StatusConflict || !strings.Contains(got, "SignatureFound") {
		t.Fatalf("got %d %s; want 409 naming the signature", code, got)
	}

	after, _ := st.PhysicalDevices().Get(t.Context(), "node-a.sdb")
	if after.AttachTo != nil {
		t.Fatalf("the device was stamped for the local attach: %+v", after.AttachTo)
	}
}

// D48: `sp create` of a shared pool waits for the probe of persistent
// reservations and answers its result: the warning `sp l` shows, an Info
// when the probe has not finished, nothing when the reservation is held
// and persistent.
func TestSharedStoragePoolReportsTheProbe(t *testing.T) {
	for name, tc := range map[string]struct {
		state   crdv1alpha1.SharedSpaceReservationsState
		persist bool
		want    string
		mask    int64
	}{
		"unsupported":    {crdv1alpha1.SharedSpaceReservationsUnsupported, false, "does not support persistent reservations", maskWarn},
		"not persistent": {crdv1alpha1.SharedSpaceReservationsEnabled, false, "fences are lost", maskWarn},
		"persistent":     {crdv1alpha1.SharedSpaceReservationsEnabled, true, "", 0},
		"no answer":      {"", false, "has not finished", maskInfo},
	} {
		t.Run(name, func(t *testing.T) {
			st := doorStore(t)

			err := st.SharedSpaces().Create(t.Context(), &crdv1alpha1.SharedSpace{
				ObjectMeta: metav1.ObjectMeta{Name: "san-a"}, Spec: crdv1alpha1.SharedSpaceSpec{VGName: "san_a"},
			})
			if err != nil {
				t.Fatal(err)
			}

			base, stop := startServerCustom(t, &Server{
				Addr: pickFreeAddr(t), Store: st, Client: newFakeRESTClient(t), Namespace: testRESTNamespace,
				SharedProbeWait: time.Second,
			})
			defer stop()

			// The coordinator of node-a, played here: it writes the probe's
			// result.
			go func() {
				for range 20 {
					time.Sleep(100 * time.Millisecond)

					if tc.state == "" {
						return
					}

					err := st.SharedSpaces().PatchStatus(t.Context(), "san-a", func(status *crdv1alpha1.SharedSpaceStatus) {
						status.Reservations.State, status.Reservations.PersistThroughPowerLoss = tc.state, tc.persist
					})
					if err == nil {
						return
					}
				}
			}()

			code, body := sharedCall(t, http.MethodPost, base+"/v1/nodes/node-a/storage-pools",
				`{"storage_pool_name":"san","provider_kind":"SHARED_LVM","shared_space":"san-a","props":{"StorDriver/LvmVg":"san_a"}}`)
			if code != http.StatusCreated {
				t.Fatalf("sp create: %d %s", code, body)
			}

			var replies []apiv1.APICallRc

			err = json.Unmarshal([]byte(body), &replies)
			if err != nil {
				t.Fatalf("decode %s: %v", body, err)
			}

			found := false

			for _, rc := range replies {
				if strings.Contains(rc.Message, "shared space san-a") {
					found = tc.want != "" && strings.Contains(rc.Message, tc.want) && rc.RetCode == tc.mask
					if !found {
						t.Fatalf("unexpected reply %+v", rc)
					}
				}
			}

			if found != (tc.want != "") {
				t.Fatalf("want %q, got %s", tc.want, body)
			}
		})
	}
}

// 11: a node whose satellite does not report the shared kinds gets no
// shared pool and no space.
func TestSharedDoorsRefuseAnOlderSatellite(t *testing.T) {
	st := doorStore(t)

	base, stop := startServerWithStore(t, st)
	defer stop()

	code, got := sharedCall(t, http.MethodPost, base+"/v1/nodes/node-old/storage-pools",
		`{"storage_pool_name":"san","provider_kind":"SHARED_LVM","shared_space":"san-a","props":{"StorDriver/LvmVg":"san_a"}}`)
	if code != http.StatusConflict {
		t.Fatalf("sp c: %d %s", code, got)
	}

	if _, ok := space(t, st, "san-a"); ok {
		t.Fatal("a space was created for a node that cannot serve it")
	}
}

// 4.3, second door: `sp create` registers the node with the property of
// D26, checks the space's volume group, and creates a missing space for
// adoption from the node, only when the node reports the volume group.
func TestSharedStoragePoolCreate(t *testing.T) {
	const body = `{"storage_pool_name":"san","provider_kind":"SHARED_LVM","shared_space":"%s","props":{"StorDriver/LvmVg":"%s"}}`

	for name, tc := range map[string]struct {
		id, vg     string
		existing   string // the existing space's VG; "" for none
		discovered string
		code       int
		adopt      bool
	}{
		"registers":         {"san-a", "san_a", "san_a", "", http.StatusCreated, false},
		"other VG":          {"san-a", "other", "san_a", "", http.StatusConflict, false},
		"not a DNS name":    {"San_A", "san_a", "", "", http.StatusBadRequest, false},
		"adopts":            {"san-a", "san_a", "", "san_a,vg0", http.StatusCreated, true},
		"adopts unreported": {"san-a", "san_a", "", "vg0", http.StatusBadRequest, false},
	} {
		t.Run(name, func(t *testing.T) {
			st := doorStore(t)

			if tc.existing != "" {
				err := st.SharedSpaces().Create(t.Context(), &crdv1alpha1.SharedSpace{
					ObjectMeta: metav1.ObjectMeta{Name: tc.id}, Spec: crdv1alpha1.SharedSpaceSpec{VGName: tc.existing},
				})
				if err != nil {
					t.Fatal(err)
				}
			}

			if tc.discovered != "" {
				err := st.Nodes().PatchProps(t.Context(), "node-a", func(props map[string]string) error {
					props[nodePropDiscoveredVGs] = tc.discovered

					return nil
				})
				if err != nil {
					t.Fatal(err)
				}
			}

			base, stop := startServerWithStore(t, st)
			defer stop()

			code, got := sharedCall(t, http.MethodPost, base+"/v1/nodes/node-a/storage-pools", fmt.Sprintf(body, tc.id, tc.vg))
			if code != tc.code {
				t.Fatalf("got %d %s; want %d", code, got, tc.code)
			}

			created := code == http.StatusCreated
			if _, err := st.StoragePools().Get(t.Context(), "node-a", "san"); (err == nil) != created || nodeProp(t, st, "node-a", tc.id) != created {
				t.Fatalf("pool or node property out of step with %d", code)
			}

			sp, ok := space(t, st, tc.id)
			if adopting := ok && sp.Annotations[crdv1alpha1.SharedSpaceAdoptNodeAnnotation] == "node-a"; adopting != tc.adopt {
				t.Fatalf("space %+v (exists %v); want adoption %v", sp, ok, tc.adopt)
			}
		})
	}
}

// D26: the node property goes with the node's last pool of the space.
func TestSharedStoragePoolDeleteDropsTheNodeProperty(t *testing.T) {
	st := doorStore(t)

	err := st.SharedSpaces().Create(t.Context(), &crdv1alpha1.SharedSpace{
		ObjectMeta: metav1.ObjectMeta{Name: "san-a"}, Spec: crdv1alpha1.SharedSpaceSpec{VGName: "san_a"},
	})
	if err != nil {
		t.Fatal(err)
	}

	base, stop := startServerWithStore(t, st)
	defer stop()

	for _, pool := range []string{"san", "san-2"} {
		code, got := sharedCall(t, http.MethodPost, base+"/v1/nodes/node-a/storage-pools",
			`{"storage_pool_name":"`+pool+`","provider_kind":"SHARED_LVM","shared_space":"san-a","props":{"StorDriver/LvmVg":"san_a"}}`)
		if code != http.StatusCreated {
			t.Fatalf("create %s: %d %s", pool, code, got)
		}
	}

	for i, pool := range []string{"san", "san-2"} {
		resp := httpDelete(t, base+"/v1/nodes/node-a/storage-pools/"+pool)
		_ = resp.Body.Close()

		if resp.StatusCode != http.StatusOK {
			t.Fatalf("delete %s: %d", pool, resp.StatusCode)
		}

		if left := i == 0; nodeProp(t, st, "node-a", "san-a") != left {
			t.Fatalf("after deleting %s the property is %v", pool, !left)
		}
	}
}

// 4.4: query-size-info counts a shared pool only on a member node and
// reads the space's capacity, the two things autoplace places by. Two
// replicas named into san: with only n1 a member there is no room at all;
// with both, the space's free capacity, not the rows'.
func TestSharedQuerySizeInfoCountsMembers(t *testing.T) {
	for name, tc := range map[string]struct {
		members []string
		want    int64
	}{
		"one member": {[]string{"n1"}, 0},
		"two":        {[]string{"n1", "n2"}, 300},
	} {
		t.Run(name, func(t *testing.T) {
			st := store.NewInMemory()
			ctx := t.Context()

			for _, node := range []string{"n1", "n2"} {
				props := map[string]string{}
				for _, member := range tc.members {
					if member == node {
						props[apiv1.SharedSpaceNodeProp("san-a")] = "true"
					}
				}

				_ = st.Nodes().Create(ctx, &apiv1.Node{Name: node, Type: apiv1.NodeTypeSatellite, Props: props})
				_ = st.StoragePools().Create(ctx, &apiv1.StoragePool{
					StoragePoolName: "san", NodeName: node, ProviderKind: apiv1.StoragePoolKindSharedLVM,
					SharedSpaceID: "san-a", FreeCapacity: 1000, TotalCapacity: 2000,
				})
			}

			_ = st.SharedSpaces().Create(ctx, &crdv1alpha1.SharedSpace{
				ObjectMeta: metav1.ObjectMeta{Name: "san-a"}, Spec: crdv1alpha1.SharedSpaceSpec{VGName: "san_a"},
				Status: crdv1alpha1.SharedSpaceStatus{TotalCapacity: 2000, FreeCapacity: 300},
			})
			_ = st.ResourceGroups().Create(ctx, &apiv1.ResourceGroup{
				Name: "rg-san", SelectFilter: apiv1.AutoSelectFilter{PlaceCount: 2, StoragePool: "san"},
			})

			base, stop := startServerWithStore(t, st)
			defer stop()

			resp := httpPost(t, base+"/v1/resource-groups/rg-san/query-size-info", []byte(`{}`))
			defer func() { _ = resp.Body.Close() }()

			var got querySizeInfoResponse

			err := json.NewDecoder(resp.Body).Decode(&got)
			if err != nil || got.SpaceInfo.MaxVlmSizeInKib != tc.want {
				t.Fatalf("max volume %d (%v), want %d", got.SpaceInfo.MaxVlmSizeInKib, err, tc.want)
			}
		})
	}
}
