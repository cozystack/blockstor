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
	"sync"
	"testing"
	"time"

	"github.com/go-logr/logr"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	kubefake "k8s.io/client-go/kubernetes/fake"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/sharedlun/coordinator"
)

// hangingDevices resolves like devices, except that a resolution of the
// PV hang blocks until release is closed, as a blkid read of a map with a
// path in recovery did on the stand (E15 d).
type hangingDevices struct {
	devices

	hang    string
	release chan struct{}

	mu    sync.Mutex
	calls int
}

func (h *hangingDevices) Resolve(ctx context.Context, uuids []string) ([]string, error) {
	if len(uuids) == 1 && uuids[0] == h.hang {
		h.mu.Lock()
		h.calls++
		h.mu.Unlock()

		<-h.release
	}

	return h.devices.Resolve(ctx, uuids)
}

func (h *hangingDevices) resolutions() int {
	h.mu.Lock()
	defer h.mu.Unlock()

	return h.calls
}

// Stand E15(d): one space's device whose reads hang held every space's
// pass of the node. Each space's pass runs on its own: the other space
// still stands, the round ends after StepWait, and the hanging space gets
// no second pass while its first has not returned.
func TestOneSpaceDoesNotHoldAnother(t *testing.T) {
	t.Parallel()

	pools := make([]*crdv1alpha1.StoragePool, 0, 2)
	for _, id := range []string{"san-a", "san-b"} {
		pools = append(pools, &crdv1alpha1.StoragePool{
			ObjectMeta: metav1.ObjectMeta{Name: id + ".node-a"},
			Spec: crdv1alpha1.StoragePoolSpec{
				NodeName: "node-a", PoolName: id, ProviderKind: apiv1.StoragePoolKindSharedLVM, SharedSpaceID: id,
			},
		})
	}

	spaceA := space(func(s *crdv1alpha1.SharedSpace) {
		s.Status.VGUUID = "vg-uuid"
		s.Status.PVUUIDs = []string{"pv-uuid"}
	})
	spaceB := space(func(s *crdv1alpha1.SharedSpace) {
		s.Name = "san-b"
		s.Spec.VGName = "san_b"
		s.Status.VGUUID = "vg-b"
		s.Status.PVUUIDs = []string{"pv-b"}
	})
	cli := newClient(t, pools[0], pools[1], spaceA, spaceB)

	devs := &hangingDevices{
		devices: devices{"pv-uuid": {"/dev/sdb"}, "pv-b": {"/dev/sdc"}}, hang: "pv-b", release: make(chan struct{}),
	}

	r := &Runner{
		Member:    Member{Node: "node-a", Client: cli, LVM: lun(), Devices: devs, Log: logr.Discard()},
		Processes: busy(false), Timings: coordinator.DefaultTimings(), Interval: time.Hour,
		StepWait: 200 * time.Millisecond, Namespace: "default", Leases: kubefake.NewClientset().CoordinationV1(),
		BackupDir: t.TempDir(),
	}

	ctx, cancel := context.WithCancel(t.Context())

	t.Cleanup(func() {
		cancel()

		r.mu.Lock()
		r.stopped = true
		r.mu.Unlock()

		close(devs.release)
		r.candidates.Wait()
	})

	for round := range 3 {
		start := time.Now()

		r.sync(ctx)

		if took := time.Since(start); took > 2*time.Second {
			t.Fatalf("round %d took %v", round, took)
		}
	}

	r.mu.Lock()
	_, standsA := r.running["san-a"]
	_, standsB := r.running["san-b"]
	r.mu.Unlock()

	if !standsA || standsB {
		t.Fatalf("san-a stands %v, san-b stands %v", standsA, standsB)
	}

	if n := devs.resolutions(); n != 1 {
		t.Fatalf("the hanging space got %d passes at once", n)
	}
}
