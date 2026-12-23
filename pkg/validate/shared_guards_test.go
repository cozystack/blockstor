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

package validate_test

import (
	"errors"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/validate"
)

func guardPools() []apiv1.StoragePool {
	return []apiv1.StoragePool{
		{NodeName: "n1", StoragePoolName: "san", ProviderKind: apiv1.StoragePoolKindSharedLVM, SharedSpaceID: "san-a"},
		{NodeName: "n2", StoragePoolName: "san", ProviderKind: apiv1.StoragePoolKindSharedLVM, SharedSpaceID: "san-a"},
		{NodeName: "n3", StoragePoolName: "san", ProviderKind: apiv1.StoragePoolKindSharedLVM, SharedSpaceID: "san-b"},
		{NodeName: "n1", StoragePoolName: "san-thin", ProviderKind: apiv1.StoragePoolKindSharedLVMQcow2, SharedSpaceID: "san-a"},
		{NodeName: "n1", StoragePoolName: "thin", ProviderKind: apiv1.StoragePoolKindLVMThin},
		{NodeName: "n2", StoragePoolName: "thin", ProviderKind: apiv1.StoragePoolKindLVMThin},
		{NodeName: "n3", StoragePoolName: "thin", ProviderKind: apiv1.StoragePoolKindLVMThin, SharedSpaceID: "label"},
		{NodeName: "n1", StoragePoolName: "DfltDisklessStorPool", ProviderKind: apiv1.StoragePoolKindDiskless},
	}
}

// S10, review r2 M11: an autoplace of a definition whose shared volumes
// exist must reach a pool of their space and format.
func TestAutoplaceIntoVolumes(t *testing.T) {
	t.Parallel()

	pools := guardPools()

	vol := func(space string, format crdv1alpha1.SharedVolumeFormat) []crdv1alpha1.SharedVolume {
		return []crdv1alpha1.SharedVolume{{Spec: crdv1alpha1.SharedVolumeSpec{SharedSpaceID: space, Format: format}}}
	}

	raw, qcow2 := crdv1alpha1.SharedVolumeFormatRaw, crdv1alpha1.SharedVolumeFormatQcow2
	byName := func(names ...string) *apiv1.AutoSelectFilter { return &apiv1.AutoSelectFilter{StoragePoolList: names} }
	byKind := &apiv1.AutoSelectFilter{ProviderList: []string{apiv1.StoragePoolKindSharedLVMQcow2}}

	for name, tc := range map[string]struct {
		filter *apiv1.AutoSelectFilter
		vols   []crdv1alpha1.SharedVolume
		want   error
	}{
		"no volumes":                {byName("thin"), nil, nil},
		"raw into its space":        {byName("san"), vol("san-a", raw), nil},
		"raw into another space":    {byName("san"), vol("san-c", raw), validate.ErrSharedPoolMix},
		"qcow2 into its pool":       {byName("san-thin"), vol("san-a", qcow2), nil},
		"qcow2 by kind":             {byKind, vol("san-a", qcow2), nil},
		"qcow2 into the raw pool":   {byName("san"), vol("san-a", qcow2), validate.ErrSharedPoolMix},
		"into a local pool":         {byName("thin"), vol("san-a", raw), validate.ErrSharedPoolMix},
		"into what the filter lets": {&apiv1.AutoSelectFilter{}, vol("san-a", raw), validate.ErrSharedPoolMix},
		"past a deleted one":        {byName("san"), deleting(vol("san-c", raw)), validate.ErrSharedPoolMix},
		"into a deleted one":        {byName("san"), deleting(vol("san-a", raw)), nil},
	} {
		err := validate.AutoplaceIntoVolumes(tc.filter, pools, tc.vols)
		if !errors.Is(err, tc.want) || (tc.want == nil && err != nil) {
			t.Errorf("%s: got %v, want %v", name, err, tc.want)
		}

		if deleted := err != nil && strings.Contains(err.Error(), "being deleted"); deleted != (name == "past a deleted one") {
			t.Errorf("%s: %v", name, err)
		}
	}
}

// deleting marks the volumes deleted (review r3 MINOR 6).
func deleting(vols []crdv1alpha1.SharedVolume) []crdv1alpha1.SharedVolume {
	for i := range vols {
		vols[i].DeletionTimestamp = &metav1.Time{}
	}

	return vols
}

func replica(node, pool string, flags ...string) apiv1.Resource {
	return apiv1.Resource{Name: "pvc", NodeName: node, Props: map[string]string{apiv1.KeyStorPoolName: pool}, Flags: flags}
}

func TestSharedDefinitionGuards(t *testing.T) {
	t.Parallel()

	pools := guardPools()
	shared := []apiv1.Resource{replica("n1", "san"), replica("n2", "san")}
	local := []apiv1.Resource{replica("n1", "thin"), replica("n2", "", apiv1.ResourceFlagDiskless)}
	sanN2, _ := validate.PoolNamed(pools, "n2", "san")
	thinN2, _ := validate.PoolNamed(pools, "n2", "thin")

	checks := map[string]struct {
		err  error
		want error
	}{
		"toggle-disk on a shared definition": {validate.SharedToggleDisk(shared, pools, nil), validate.ErrSharedToggleDisk},
		"toggle-disk into a shared pool":     {validate.SharedToggleDisk(local, pools, &sanN2), validate.ErrSharedToggleDisk},
		"toggle-disk between local pools":    {validate.SharedToggleDisk(local, pools, &thinN2), nil},
		"snapshot of a shared definition":    {validate.SharedSnapshot(shared, pools), validate.ErrSharedSnapshot},
		"snapshot of a local definition":     {validate.SharedSnapshot(local, pools), nil},
		"STORAGE only":                       {validate.SharedLayerStack([]string{apiv1.LayerKindStorage}), nil},
		"DRBD":                               {validate.SharedLayerStack(apiv1.DefaultLayerStack()), validate.ErrSharedLayerStack},
		"LUKS":                               {validate.SharedLayerStack([]string{apiv1.LayerKindLUKS, apiv1.LayerKindStorage}), validate.ErrSharedLayerStack},
	}

	for name, check := range checks {
		if !errors.Is(check.err, check.want) || (check.want == nil && check.err != nil) {
			t.Errorf("%s: got %v, want %v", name, check.err, check.want)
		}
	}
}

func TestSharedReplicaCreate(t *testing.T) {
	t.Parallel()

	pools := guardPools()
	storage := []string{apiv1.LayerKindStorage}
	pool := func(node, name string) *apiv1.StoragePool {
		found, ok := validate.PoolNamed(pools, node, name)
		if !ok {
			return nil
		}

		return &found
	}

	cases := map[string]struct {
		replica  apiv1.Resource
		pool     *apiv1.StoragePool
		stack    []string
		siblings []apiv1.Resource
		want     error
	}{
		"first replica in a shared pool": {replica("n1", "san"), pool("n1", "san"), storage, nil, nil},
		"second replica in the same space": {
			replica("n2", "san"), pool("n2", "san"), storage, []apiv1.Resource{replica("n1", "san")}, nil,
		},
		"the replica itself among the siblings": {
			replica("n1", "san"), pool("n1", "san"), storage, []apiv1.Resource{replica("n1", "thin")}, nil,
		},
		"DRBD": {replica("n1", "san"), pool("n1", "san"), apiv1.DefaultLayerStack(), nil, validate.ErrSharedLayerStack},
		"diskless in a shared pool": {
			replica("n1", "san", apiv1.ResourceFlagDiskless), pool("n1", "san"), storage, nil, validate.ErrSharedDiskless,
		},
		"diskless beside a shared replica": {
			replica("n3", "", apiv1.ResourceFlagDiskless), nil, storage, []apiv1.Resource{replica("n1", "san")}, validate.ErrSharedDiskless,
		},
		"another space": {
			replica("n3", "san"), pool("n3", "san"), storage, []apiv1.Resource{replica("n1", "san")}, validate.ErrSharedPoolMix,
		},
		"another shared kind": {
			replica("n2", "san"), pool("n2", "san"), storage, []apiv1.Resource{replica("n1", "san-thin")}, validate.ErrSharedPoolMix,
		},
		"the qcow2 kind": {
			replica("n1", "san-thin"), pool("n1", "san-thin"), storage, nil, nil,
		},
		"a local sibling": {
			replica("n2", "san"), pool("n2", "san"), storage, []apiv1.Resource{replica("n1", "thin")}, validate.ErrSharedPoolMix,
		},
		"a diskless sibling": {
			replica("n2", "san"), pool("n2", "san"), storage,
			[]apiv1.Resource{replica("n1", "", apiv1.ResourceFlagDiskless)},
			validate.ErrSharedPoolMix,
		},
		"local beside a shared replica": {
			replica("n3", "thin"), pool("n3", "thin"), storage, []apiv1.Resource{replica("n1", "san")}, validate.ErrSharedPoolMix,
		},
		"local with DRBD": {
			replica("n2", "thin"), pool("n2", "thin"), apiv1.DefaultLayerStack(), []apiv1.Resource{replica("n1", "thin")}, nil,
		},
		"old kind with a space label": {
			replica("n3", "thin"), pool("n3", "thin"), apiv1.DefaultLayerStack(), []apiv1.Resource{replica("n1", "thin")}, nil,
		},
	}

	for name, tc := range cases {
		err := validate.SharedReplicaCreate(&tc.replica, tc.pool, tc.stack, tc.siblings, pools)
		if !errors.Is(err, tc.want) || (tc.want == nil && err != nil) {
			t.Errorf("%s: got %v, want %v", name, err, tc.want)
		}
	}
}

func TestAutoplaceShared(t *testing.T) {
	t.Parallel()

	pools := guardPools()

	cases := map[string]struct {
		filter apiv1.AutoSelectFilter
		shared bool
		want   error
	}{
		"nothing named":           {apiv1.AutoSelectFilter{}, false, nil},
		"a local pool":            {apiv1.AutoSelectFilter{StoragePool: "thin"}, false, nil},
		"a shared pool":           {apiv1.AutoSelectFilter{StoragePool: "san"}, true, nil},
		"a shared pool in a list": {apiv1.AutoSelectFilter{StoragePoolList: []string{"san"}}, true, nil},
		"a shared kind":           {apiv1.AutoSelectFilter{ProviderList: []string{apiv1.StoragePoolKindSharedLVM}}, true, nil},
		"the qcow2 kind": {
			apiv1.AutoSelectFilter{ProviderList: []string{apiv1.StoragePoolKindSharedLVMQcow2}}, true, nil,
		},
		"a local kind": {apiv1.AutoSelectFilter{ProviderList: []string{apiv1.StoragePoolKindLVMThin}}, false, nil},
		"shared and local pools": {
			apiv1.AutoSelectFilter{StoragePoolList: []string{"san", "thin"}}, false, validate.ErrSharedPoolMix,
		},
		"shared and local kinds": {
			apiv1.AutoSelectFilter{ProviderList: []string{apiv1.StoragePoolKindSharedLVM, apiv1.StoragePoolKindLVMThin}},
			false, validate.ErrSharedPoolMix,
		},
	}

	for name, tc := range cases {
		shared, err := validate.AutoplaceShared(&tc.filter, pools)
		if shared != tc.shared || !errors.Is(err, tc.want) || (tc.want == nil && err != nil) {
			t.Errorf("%s: got %v %v, want %v %v", name, shared, err, tc.shared, tc.want)
		}
	}
}

func TestSharedNodeInSpace(t *testing.T) {
	t.Parallel()

	pools := guardPools()
	san, _ := validate.PoolNamed(pools, "n1", "san")
	thin, _ := validate.PoolNamed(pools, "n1", "thin")
	member := map[string]string{apiv1.SharedSpaceNodeProp("san-a"): "true"}

	checks := map[string]struct {
		err  error
		want error
	}{
		"member of the space":        {validate.SharedNodeInSpace(&san, member), nil},
		"no property":                {validate.SharedNodeInSpace(&san, nil), validate.ErrSharedNodeNotInSpace},
		"property of another space":  {validate.SharedNodeInSpace(&san, map[string]string{apiv1.SharedSpaceNodeProp("san-b"): "true"}), validate.ErrSharedNodeNotInSpace},
		"property not true":          {validate.SharedNodeInSpace(&san, map[string]string{apiv1.SharedSpaceNodeProp("san-a"): "false"}), validate.ErrSharedNodeNotInSpace},
		"local pool without the key": {validate.SharedNodeInSpace(&thin, nil), nil},
		"no pool":                    {validate.SharedNodeInSpace(nil, nil), nil},
	}

	for name, check := range checks {
		if !errors.Is(check.err, check.want) || (check.want == nil && check.err != nil) {
			t.Errorf("%s: got %v, want %v", name, check.err, check.want)
		}
	}
}

// S10, review r1 M11: a replica of a definition whose shared volumes
// exist, made by a restore before any replica, goes only into a pool of
// their space and format.
func TestSharedVolumesInPool(t *testing.T) {
	t.Parallel()

	pools := guardPools()
	san, _ := validate.PoolNamed(pools, "n1", "san")
	sanThin, _ := validate.PoolNamed(pools, "n1", "san-thin")
	sanB, _ := validate.PoolNamed(pools, "n3", "san")
	thin, _ := validate.PoolNamed(pools, "n1", "thin")

	vol := func(space string, format crdv1alpha1.SharedVolumeFormat) []crdv1alpha1.SharedVolume {
		return []crdv1alpha1.SharedVolume{{Spec: crdv1alpha1.SharedVolumeSpec{SharedSpaceID: space, Format: format}}}
	}

	raw, qcow2 := crdv1alpha1.SharedVolumeFormatRaw, crdv1alpha1.SharedVolumeFormatQcow2

	checks := map[string]struct {
		err  error
		want error
	}{
		"no volumes":             {validate.SharedVolumesInPool(&thin, nil), nil},
		"raw in its pool":        {validate.SharedVolumesInPool(&san, vol("san-a", raw)), nil},
		"qcow2 in its pool":      {validate.SharedVolumesInPool(&sanThin, vol("san-a", qcow2)), nil},
		"another space":          {validate.SharedVolumesInPool(&sanB, vol("san-a", raw)), validate.ErrSharedPoolMix},
		"qcow2 in a raw pool":    {validate.SharedVolumesInPool(&san, vol("san-a", qcow2)), validate.ErrSharedPoolMix},
		"raw in a qcow2 pool":    {validate.SharedVolumesInPool(&sanThin, vol("san-a", raw)), validate.ErrSharedPoolMix},
		"a local pool":           {validate.SharedVolumesInPool(&thin, vol("san-a", raw)), validate.ErrSharedPoolMix},
		"no pool, with a volume": {validate.SharedVolumesInPool(nil, vol("san-a", raw)), validate.ErrSharedPoolMix},
		"a deleted one":          {validate.SharedVolumesInPool(&sanB, deleting(vol("san-a", raw))), validate.ErrSharedPoolMix},
		"in a deleted one":       {validate.SharedVolumesInPool(&san, deleting(vol("san-a", raw))), nil},
	}

	for name, check := range checks {
		if !errors.Is(check.err, check.want) || (check.want == nil && check.err != nil) {
			t.Errorf("%s: got %v, want %v", name, check.err, check.want)
		}
	}

	if err := checks["a deleted one"].err; err == nil || !strings.Contains(err.Error(), "being deleted") {
		t.Errorf("a deleted volume is not named so: %v", err)
	}

	// Review r4 MINOR 9: a live volume elsewhere wins over one being
	// deleted, in either order.
	mixed := append(deleting(vol("san-b", raw)), vol("san-a", qcow2)...)
	for _, vols := range [][]crdv1alpha1.SharedVolume{mixed, {mixed[1], mixed[0]}} {
		if err := validate.SharedVolumesInPool(&san, vols); err == nil || strings.Contains(err.Error(), "being deleted") {
			t.Errorf("a live volume elsewhere is not named first: %v", err)
		}
	}
}
