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
	"testing"

	lapi "github.com/LINBIT/golinstor/client"

	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/store"
)

// seedKindPool registers a pool of kind on node.
func seedKindPool(t *testing.T, st store.Store, node, pool, kind string) {
	t.Helper()

	if err := st.StoragePools().Create(t.Context(), &apiv1.StoragePool{
		StoragePoolName: pool, NodeName: node, ProviderKind: kind,
	}); err != nil {
		t.Fatalf("seed pool %s on %s: %v", pool, node, err)
	}
}

func seedKindReplica(t *testing.T, st store.Store, res *apiv1.Resource) {
	t.Helper()

	if err := st.Resources().Create(t.Context(), res); err != nil {
		t.Fatalf("seed replica %s on %s: %v", res.Name, res.NodeName, err)
	}
}

func seedKindNodes(t *testing.T, st store.Store, nodes ...string) {
	t.Helper()

	for _, node := range nodes {
		if err := st.Nodes().Create(t.Context(), &apiv1.Node{Name: node, ConnectionStatus: "ONLINE"}); err != nil {
			t.Fatalf("seed %s: %v", node, err)
		}
	}
}

// TestVolumeProviderKindPerPoolKind reads the resource view through
// golinstor, as linstor-csi does, and checks every volume's
// provider_kind: the pool's kind as LINSTOR clients see it, LVM and
// LVM_THIN for the shared kinds, DISKLESS on a diskless and a
// TIE_BREAKER replica, whether the satellite reported the volume or the
// view lists a placeholder for it. LINSTOR's Json.apiToVolume sets it
// from the kind of the volume's storage pool.
func TestVolumeProviderKindPerPoolKind(t *testing.T) {
	t.Parallel()

	st := store.NewInMemory()
	seedKindNodes(t, st, "n1", "n2", "n3")

	cases := []struct{ rd, pool, kind, want string }{
		{"pk-lvm", "lvm", apiv1.StoragePoolKindLVM, "LVM"},
		{"pk-lvm-thin", "lvm-thin", apiv1.StoragePoolKindLVMThin, "LVM_THIN"},
		{"pk-zfs", "zfs", apiv1.StoragePoolKindZFS, "ZFS"},
		{"pk-zfs-thin", "zfs-thin", apiv1.StoragePoolKindZFSThin, "ZFS_THIN"},
		{"pk-file", "file", apiv1.StoragePoolKindFile, "FILE"},
		{"pk-file-thin", "file-thin", apiv1.StoragePoolKindFileThin, "FILE_THIN"},
		{"pk-shared", "shared", apiv1.StoragePoolKindSharedLVM, "LVM"},
		{"pk-shared-thin", "shared-thin", apiv1.StoragePoolKindSharedLVMQcow2, "LVM_THIN"},
	}

	want := map[[2]string]string{}

	for _, tc := range cases {
		seedKindPool(t, st, "n1", tc.pool, tc.kind)
		seedRDWithVD(t, st, tc.rd, 1024)
		seedKindReplica(t, st, &apiv1.Resource{
			Name: tc.rd, NodeName: "n1", Props: map[string]string{storPoolPropKey: tc.pool},
			Volumes: []apiv1.Volume{{VolumeNumber: 0, StoragePool: tc.pool, DevicePath: "/dev/drbd1000"}},
		})

		want[[2]string{tc.rd, "n1"}] = tc.want
	}

	// A replica the satellite has not reported: the view lists a
	// placeholder in the pool on the replica's spec.
	seedRDWithVD(t, st, "pk-unreported", 1024)
	seedKindReplica(t, st, &apiv1.Resource{
		Name: "pk-unreported", NodeName: "n1", Props: map[string]string{storPoolPropKey: "shared"},
	})

	want[[2]string{"pk-unreported", "n1"}] = "LVM"

	// A reported volume that does not name its pool is in the pool on
	// the replica's spec.
	seedRDWithVD(t, st, "pk-unnamed", 1024)
	seedKindReplica(t, st, &apiv1.Resource{
		Name: "pk-unnamed", NodeName: "n1", Props: map[string]string{storPoolPropKey: "zfs"},
		Volumes: []apiv1.Volume{{VolumeNumber: 0, DevicePath: "/dev/drbd1001"}},
	})

	want[[2]string{"pk-unnamed", "n1"}] = "ZFS"

	// A pool is a node's: the same name on another node is another
	// pool, of its own kind.
	seedKindPool(t, st, "n3", "lvm", apiv1.StoragePoolKindLVMThin)
	seedKindReplica(t, st, &apiv1.Resource{
		Name: "pk-lvm", NodeName: "n3", Props: map[string]string{storPoolPropKey: "lvm"},
		Volumes: []apiv1.Volume{{VolumeNumber: 0, StoragePool: "lvm", DevicePath: "/dev/drbd1000"}},
	})

	want[[2]string{"pk-lvm", "n3"}] = "LVM_THIN"

	// A diskless replica the satellite reported, and a TIE_BREAKER
	// replica it never reports storage for.
	seedKindReplica(t, st, &apiv1.Resource{
		Name: "pk-shared", NodeName: "n2", Flags: []string{apiv1.ResourceFlagDiskless},
		Volumes: []apiv1.Volume{{VolumeNumber: 0, StoragePool: disklessStorPoolName, DevicePath: "/dev/drbd1000"}},
	})
	seedKindReplica(t, st, &apiv1.Resource{
		Name: "pk-shared", NodeName: "n3", Flags: []string{apiv1.ResourceFlagDiskless, apiv1.ResourceFlagTieBreaker},
	})

	// A volume the satellite reports in LINSTOR's diskless pool is
	// diskless before the replica's flags say so (a disk toggle on its
	// way): no node has a pool by that name to read the kind from.
	seedKindReplica(t, st, &apiv1.Resource{
		Name: "pk-lvm", NodeName: "n2",
		Volumes: []apiv1.Volume{{VolumeNumber: 0, StoragePool: disklessStorPoolName, DevicePath: "/dev/drbd1000"}},
	})

	want[[2]string{"pk-lvm", "n2"}] = "DISKLESS"

	// A diskless replica whose volume and spec name no pool at all.
	seedKindReplica(t, st, &apiv1.Resource{
		Name: "pk-zfs", NodeName: "n2", Flags: []string{apiv1.ResourceFlagDiskless},
		Volumes: []apiv1.Volume{{VolumeNumber: 0, DevicePath: "/dev/drbd1002"}},
	})

	want[[2]string{"pk-zfs", "n2"}] = "DISKLESS"
	want[[2]string{"pk-shared", "n2"}] = "DISKLESS"
	want[[2]string{"pk-shared", "n3"}] = "DISKLESS"

	// A pool that is gone leaves the kind out rather than failing the view.
	seedRDWithVD(t, st, "pk-gone", 1024)
	seedKindReplica(t, st, &apiv1.Resource{
		Name: "pk-gone", NodeName: "n1",
		Volumes: []apiv1.Volume{{VolumeNumber: 0, StoragePool: "gone"}},
	})

	want[[2]string{"pk-gone", "n1"}] = ""

	base, stop := startServerWithStore(t, st)
	defer stop()

	reses, err := newClient(t, base).Resources.GetResourceView(t.Context())
	if err != nil {
		t.Fatalf("GetResourceView: %v", err)
	}

	seen := map[[2]string]bool{}

	for i := range reses {
		key := [2]string{reses[i].Name, reses[i].NodeName}

		if len(reses[i].Volumes) != 1 {
			t.Errorf("%v: %d volumes, want 1", key, len(reses[i].Volumes))

			continue
		}

		seen[key] = true

		if got := string(reses[i].Volumes[0].ProviderKind); got != want[key] {
			t.Errorf("%v: provider_kind %q, want %q", key, got, want[key])
		}
	}

	for key := range want {
		if !seen[key] {
			t.Errorf("%v missing from the view", key)
		}
	}
}

// supportsConcurrentActivation is linstor-csi's check of the same name
// (pkg/client/linstor.go): every diskful volume of the resource is on a
// provider that can be active on several nodes at once.
func supportsConcurrentActivation(reses []lapi.ResourceWithVolumes) bool {
	diskful := false

	for i := range reses {
		for j := range reses[i].Volumes {
			kind := reses[i].Volumes[j].ProviderKind
			if kind == lapi.DISKLESS {
				continue
			}

			if !slices.Contains([]lapi.ProviderKind{lapi.LVM, "REMOTE_SPDK"}, kind) {
				return false
			}

			diskful = true
		}
	}

	return diskful
}

// seedSharedPair seeds a definition with a diskful replica on n1 in a
// pool of kind and a diskless one on n2. The nodes must exist.
func seedSharedPair(t *testing.T, st store.Store, rd, pool, kind string) {
	t.Helper()

	seedKindPool(t, st, "n1", pool, kind)
	seedRDWithVD(t, st, rd, 1024)
	seedKindReplica(t, st, &apiv1.Resource{
		Name: rd, NodeName: "n1", Props: map[string]string{storPoolPropKey: pool},
		Volumes: []apiv1.Volume{{VolumeNumber: 0, StoragePool: pool, DevicePath: "/dev/drbd1000"}},
	})
	seedKindReplica(t, st, &apiv1.Resource{
		Name: rd, NodeName: "n2", Flags: []string{apiv1.ResourceFlagDiskless},
		Volumes: []apiv1.Volume{{VolumeNumber: 0, StoragePool: disklessStorPoolName, DevicePath: "/dev/drbd1000"}},
	})
}

// TestSharedThickVolumeAllowsConcurrentActivation runs linstor-csi's
// RWX check over the view: a volume of a shared thick pool may be active
// on several nodes at once, a qcow2 volume of a shared thin pool may
// not. With no provider_kind on the wire both were refused.
func TestSharedThickVolumeAllowsConcurrentActivation(t *testing.T) {
	t.Parallel()

	st := store.NewInMemory()
	seedKindNodes(t, st, "n1", "n2")
	seedSharedPair(t, st, "pvc-thick", "shared", apiv1.StoragePoolKindSharedLVM)
	seedSharedPair(t, st, "pvc-qcow2", "shared-thin", apiv1.StoragePoolKindSharedLVMQcow2)

	base, stop := startServerWithStore(t, st)
	defer stop()

	for rd, want := range map[string]bool{"pvc-thick": true, "pvc-qcow2": false} {
		reses, err := newClient(t, base).Resources.GetResourceView(t.Context(), &lapi.ListOpts{Resource: []string{rd}})
		if err != nil {
			t.Fatalf("GetResourceView %s: %v", rd, err)
		}

		if got := supportsConcurrentActivation(reses); got != want {
			t.Errorf("%s: concurrent activation %v, want %v", rd, got, want)
		}
	}
}

// volumesOf reads the `volumes` of a REST answer that golinstor decodes
// without them (lapi.Resource has no such field): a list of replicas
// when list is set, one replica otherwise.
func volumesOf(t *testing.T, url string, list bool) []lapi.Volume {
	t.Helper()

	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, url, http.NoBody)
	if err != nil {
		t.Fatalf("request %s: %v", url, err)
	}

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}
	defer resp.Body.Close()

	type withVolumes struct {
		Volumes []lapi.Volume `json:"volumes"`
	}

	var many []withVolumes

	if list {
		err = json.NewDecoder(resp.Body).Decode(&many)
	} else {
		many = make([]withVolumes, 1)
		err = json.NewDecoder(resp.Body).Decode(&many[0])
	}

	if err != nil {
		t.Fatalf("decode %s: %v", url, err)
	}

	var out []lapi.Volume
	for i := range many {
		out = append(out, many[i].Volumes...)
	}

	return out
}

func sortedKinds(vols []lapi.Volume) []string {
	out := make([]string, 0, len(vols))
	for i := range vols {
		out = append(out, string(vols[i].ProviderKind))
	}

	slices.Sort(out)

	return out
}

// TestVolumeProviderKindOnEveryVolumeAnswer checks the other answers
// that list a replica's volumes: the definition's replicas, one replica,
// and the volume list and single volume golinstor's GetVolumes and
// GetVolume read.
func TestVolumeProviderKindOnEveryVolumeAnswer(t *testing.T) {
	t.Parallel()

	st := store.NewInMemory()
	seedKindNodes(t, st, "n1", "n2")
	seedSharedPair(t, st, "pvc-every", "shared", apiv1.StoragePoolKindSharedLVM)

	base, stop := startServerWithStore(t, st)
	defer stop()

	cli := newClient(t, base)
	rdURL := base + "/v1/resource-definitions/pvc-every/resources"

	if got := sortedKinds(volumesOf(t, rdURL, true)); !slices.Equal(got, []string{"DISKLESS", "LVM"}) {
		t.Errorf("definition's replicas: provider kinds %v, want [DISKLESS LVM]", got)
	}

	for node, want := range map[string]string{"n1": "LVM", "n2": "DISKLESS"} {
		if got := sortedKinds(volumesOf(t, rdURL+"/"+node, false)); !slices.Equal(got, []string{want}) {
			t.Errorf("replica on %s: provider kinds %v, want [%s]", node, got, want)
		}

		vols, err := cli.Resources.GetVolumes(t.Context(), "pvc-every", node)
		if err != nil {
			t.Fatalf("GetVolumes %s: %v", node, err)
		}

		if got := sortedKinds(vols); !slices.Equal(got, []string{want}) {
			t.Errorf("volume list on %s: provider kinds %v, want [%s]", node, got, want)
		}

		vol, err := cli.Resources.GetVolume(t.Context(), "pvc-every", node, 0)
		if err != nil {
			t.Fatalf("GetVolume %s: %v", node, err)
		}

		if string(vol.ProviderKind) != want {
			t.Errorf("volume 0 on %s: provider kind %q, want %q", node, vol.ProviderKind, want)
		}
	}
}

// TestPlaceholderVolumeGetCarriesProviderKind reads volume 0 of a
// replica the satellite has not reported, which GetVolume answers with a
// placeholder.
func TestPlaceholderVolumeGetCarriesProviderKind(t *testing.T) {
	t.Parallel()

	st := store.NewInMemory()
	seedKindNodes(t, st, "n1")
	seedKindPool(t, st, "n1", "shared", apiv1.StoragePoolKindSharedLVM)
	seedRDWithVD(t, st, "pvc-new", 1024)
	seedKindReplica(t, st, &apiv1.Resource{
		Name: "pvc-new", NodeName: "n1", Props: map[string]string{storPoolPropKey: "shared"},
	})

	base, stop := startServerWithStore(t, st)
	defer stop()

	vol, err := newClient(t, base).Resources.GetVolume(t.Context(), "pvc-new", "n1", 0)
	if err != nil {
		t.Fatalf("GetVolume: %v", err)
	}

	if vol.ProviderKind != lapi.LVM {
		t.Errorf("placeholder volume: provider kind %q, want LVM", vol.ProviderKind)
	}
}
