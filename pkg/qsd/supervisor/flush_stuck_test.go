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
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/cozystack/blockstor/pkg/qsd/daemon"
	"github.com/cozystack/blockstor/pkg/qsd/supervisor"
)

func (r *rig) flushes(path string) int {
	n := 0

	for _, call := range r.w.callLog() {
		if call == "flush "+path {
			n++
		}
	}

	return n
}

// 9.2, step 5: the page cache is dropped before the node takes the
// image, and on an armed device with no daemon behind it the flush may
// never return. It is given up after its bound like a device-mapper
// call (Q5): the takeover stops there, the image is not opened, the
// volume says why, and no second flush queues behind the first. Once
// the first returns, the next request flushes again and only then
// opens the image.
func TestAFlushThatDoesNotReturnHoldsTheTakeover(t *testing.T) {
	r := newRig(t)
	r.armAtStart = true
	r.dmTimeout = 20 * time.Millisecond
	r.stop()
	r.sup.Shutdown(context.Background())
	r.boot()
	r.standby()
	r.w.set(r.w.inflight, "/dev/vdz", 2)
	r.w.setOpen(dmName, 1)
	r.grant()

	gate := make(chan struct{})
	release := sync.OnceFunc(func() { close(gate) })
	t.Cleanup(release)

	r.w.mu.Lock()
	r.w.dmGate[devicePath] = gate
	r.w.mu.Unlock()

	if _, err := r.sup.Put(context.Background(), &r.spec); !errors.Is(err, supervisor.ErrDMStuck) {
		t.Fatalf("put: %v", err)
	}

	st := r.status()
	if !strings.HasPrefix(st.Stuck, "flush "+devicePath+" since ") || st.Blocked != "DeviceStuck" || st.Running {
		t.Fatalf("status = %+v", st)
	}

	if r.record().Standby == "" {
		t.Fatal("the record says the node has the image before its cache was dropped")
	}

	// The satellite asks again: no second flush queues on the device.
	if _, err := r.sup.Put(context.Background(), &r.spec); !errors.Is(err, supervisor.ErrDMStuck) {
		t.Fatalf("second put: %v", err)
	}

	never(t, "the image opened without the flush", func() bool {
		return slices.Contains(r.w.attachedKinds(), daemon.KindImage)
	})

	r.w.mu.Lock()
	gated := r.w.gated
	r.w.mu.Unlock()

	if gated != 1 {
		t.Fatalf("%d flushes reached the stuck device", gated)
	}

	release()
	eventually(t, "the stuck flush returned", func() bool { return r.status().Stuck == "" })

	if _, err := r.sup.Put(context.Background(), &r.spec); err != nil {
		t.Fatal(err)
	}

	eventually(t, "the image served", func() bool { return r.status().Running })

	// The flush that came back late does not count: the takeover
	// flushed again, before the image daemon started.
	calls := strings.Join(r.w.callLog(), "|")
	if r.flushes(devicePath) != 2 || r.flushes("/dev/vdz") != 1 ||
		strings.LastIndex(calls, "flush /dev/vdz") > strings.LastIndex(calls, "attach image") {
		t.Fatalf("calls = %s", calls)
	}
}
