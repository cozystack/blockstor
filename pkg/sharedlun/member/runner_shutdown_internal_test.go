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

package member

import (
	"context"
	"testing"
	"time"

	"github.com/go-logr/logr"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	kubefake "k8s.io/client-go/kubernetes/fake"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/sharedlun/coordinator"
)

// 5.1: a coordinator hands its Lease back on a clean shutdown, so a
// rolling update moves the coordinator in seconds. The runner returns
// from Start, after which the satellite process exits, only once its
// candidates have stepped down and released.
func TestRunnerReleasesTheLeaseBeforeItReturns(t *testing.T) {
	t.Parallel()

	pool := &crdv1alpha1.StoragePool{
		ObjectMeta: metav1.ObjectMeta{Name: "san.node-a"},
		Spec: crdv1alpha1.StoragePoolSpec{
			NodeName: "node-a", PoolName: "san", ProviderKind: apiv1.StoragePoolKindSharedLVM, SharedSpaceID: "san-a",
		},
	}
	sp := space(func(s *crdv1alpha1.SharedSpace) {
		s.Status.VGUUID = "vg-uuid"
		s.Status.PVUUIDs = []string{"pv-uuid"}
	})
	leases := kubefake.NewClientset().CoordinationV1()

	r := &Runner{
		Member:    Member{Node: "node-a", Client: newClient(t, pool, sp), LVM: lun(), Devices: devices{"pv-uuid": {"/dev/sdb"}}, Log: logr.Discard()},
		Processes: busy(false), Timings: coordinator.DefaultTimings(), Interval: time.Hour,
		Namespace: "default", Leases: leases, BackupDir: t.TempDir(),
	}

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	done := make(chan error, 1)

	go func() { done <- r.Start(ctx) }()

	holder := func() string {
		lease, err := leases.Leases("default").Get(t.Context(), coordinator.LeaseName("san-a"), metav1.GetOptions{})
		if err != nil || lease.Spec.HolderIdentity == nil {
			return ""
		}

		return *lease.Spec.HolderIdentity
	}

	for deadline := time.Now().Add(10 * time.Second); holder() != "node-a"; time.Sleep(20 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("node-a never took the Lease")
		}
	}

	cancel()

	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("Start did not return")
	}

	if got := holder(); got != "" {
		t.Fatalf("the Lease is still held by %q after Start returned", got)
	}
}
