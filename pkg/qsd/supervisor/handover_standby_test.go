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

package supervisor_test

import (
	"context"
	"strings"
	"sync"
	"testing"

	"github.com/cozystack/blockstor/pkg/qsd/daemon"
	"github.com/cozystack/blockstor/pkg/qsd/permit"
	"github.com/cozystack/blockstor/pkg/qsd/supervisor"
)

// newArmedStandbyRig is a node whose pod, generation 1, has the rig's
// volume as an armed standby: the source VM's QEMU holds the device,
// no daemon is behind it, and requests wait in it for the image.
func newArmedStandbyRig(t *testing.T) (*rig, *pod) {
	t.Helper()

	r := &rig{t: t, w: newWorld(), root: t.TempDir()}
	r.perm = permit.In(r.root)
	r.w.lvBytes[image] = 4 * gib
	r.spec = supervisor.VolumeSpec{
		Spec:   daemon.Spec{Name: name, Image: image, Size: vsize},
		DMName: dmName,
		Policy: supervisor.DefaultPolicy(101*gib, extent),
	}

	old := r.bootPod(1, false, nil)

	if _, err := old.sup.Standby(context.Background(), &r.spec); err != nil {
		t.Fatal(err)
	}

	r.w.setOpen(dmName, 1)
	eventually(t, "the device armed, no daemon behind it", func() bool {
		st := statusOf(old, name)

		return st.Standby == supervisor.StandbyArmed && !st.Running
	})

	r.w.set(r.w.inflight, "/dev/vdz", 3)
	eventually(t, "requests waiting", func() bool { return statusOf(old, name).Waiting })

	return r, old
}

// failedOrChanged lists what since mark would fail the waiting requests
// or change the device: a drain daemon behind it, a detach, a removal,
// a suspend or a new table.
func (r *rig) failedOrChanged(mark int) []string {
	var out []string

	for _, call := range r.w.callLog()[mark:] {
		if call == "attach drain" || strings.HasPrefix(call, "detach") || call == "dm remove" ||
			strings.HasPrefix(call, "dm reload") || call == "dm suspend" || call == "dm resume" {
			out = append(out, call)
		}
	}

	return out
}

// X14 (stand, surge roll): requests wait on an armed standby device with
// no daemon behind it while the qsd pods change. The newer pod takes the
// device over as it is, the requests still waiting in it for the image,
// and neither the handover nor the older pod's SIGTERM afterwards puts
// a drain daemon behind it, which would fail them, or touches the
// device.
func TestASurgeHandsAnArmedDeviceOverWithItsRequests(t *testing.T) {
	r, old := newArmedStandbyRig(t)
	mark := len(r.w.callLog())

	next := r.bootPod(2, false, handTo(old, 2))

	eventually(t, "the armed device with its requests on the new pod", func() bool {
		st := statusOf(next, name)

		return next.sup.Ready() && st.Standby == supervisor.StandbyArmed && st.Waiting && !st.Running
	})

	if got := old.sup.Statuses(context.Background()); len(got) != 0 {
		t.Fatalf("the old pod still has %+v", got)
	}

	// The rollout deletes the old pod: SIGTERM, and every daemon quits
	// while the volumes' actors still run (cmd/qsd).
	old.sup.Shutdown(context.Background())
	old.stop()

	never(t, "the waiting requests failed or the device changed", func() bool {
		return len(r.failedOrChanged(mark)) > 0 || !statusOf(next, name).Waiting
	})

	if got := r.failedOrChanged(mark); len(got) > 0 {
		t.Fatalf("calls %v", got)
	}
}

// 5.6: the older pod answers a handover only once the volume is gone
// from it, so a newer pod is never ready while the older one still lists
// the volume.
func TestAHandOutAnswersOnceTheVolumeIsGone(t *testing.T) {
	r, old := newArmedStandbyRig(t)

	entered, release := make(chan struct{}), make(chan struct{})

	var once sync.Once

	supervisor.SetActorEnded(old.sup, func() {
		once.Do(func() { close(entered) })
		<-release
	})

	next := r.bootPod(2, false, handTo(old, 2))

	// Registered last, it runs first: the pods' shutdowns wait for the
	// held actor.
	var released sync.Once

	unblock := func() { released.Do(func() { close(release) }) }
	t.Cleanup(unblock)

	eventually(t, "the older pod's actor ended", func() bool {
		select {
		case <-entered:
			return true
		default:
			return false
		}
	})

	never(t, "the newer pod ready while the older one lists the volume", func() bool {
		return next.sup.Ready() && len(old.sup.Statuses(context.Background())) != 0
	})

	unblock()

	eventually(t, "the newer pod ready", next.sup.Ready)

	if got := old.sup.Statuses(context.Background()); len(got) != 0 {
		t.Fatalf("the old pod still has %+v", got)
	}
}

// X14: the older pod gets SIGTERM while it still has the armed device,
// before a newer pod asked for it. Its quit of every daemon leaves the
// device and the requests that wait in it for the next pod.
func TestSIGTERMLeavesTheRequestsOfAnArmedDevice(t *testing.T) {
	r, old := newArmedStandbyRig(t)
	mark := len(r.w.callLog())

	old.sup.Shutdown(context.Background())
	old.stop()

	if got := r.failedOrChanged(mark); len(got) > 0 {
		t.Fatalf("the shutdown failed the waiting requests or changed the device: %v", got)
	}

	next := r.bootPod(2, false, nil)

	eventually(t, "the armed device with its requests on the next pod", func() bool {
		st := statusOf(next, name)

		return st.Standby == supervisor.StandbyArmed && st.Waiting && !st.Running
	})

	never(t, "the waiting requests failed or the device changed", func() bool {
		return len(r.failedOrChanged(mark)) > 0
	})
}
