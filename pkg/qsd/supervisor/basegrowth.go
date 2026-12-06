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

package supervisor

import (
	"context"
	"sync"
)

// The reasons a merge job is paused for (docs/shared-lun-snapshots.md
// 8.2).
const (
	// jobHoldDevice: the consumer's device is held for growth of the
	// top; a stream writes the top, and the device above the daemon
	// does not hold the job.
	jobHoldDevice = "device"
	// jobHoldBase: the base of a commit reached its second mark.
	jobHoldBase = "base"
)

// LayerGrowth is the growth loop of a frozen layer the daemon writes:
// the base of an intermediate commit (8.2), in bytes.
type LayerGrowth struct {
	ID        string `json:"id"`
	LVSize    int64  `json:"lvSize"`
	Highest   int64  `json:"highest"`
	Requested int64  `json:"requested"`
	Suspended bool   `json:"suspended"`
}

// jobHolds are the reasons the volume's merge job is paused for; the
// job runs only while there is none. Watchers set them from their own
// goroutines.
type jobHolds struct {
	mu      sync.Mutex
	reasons map[string]bool
}

// set records a reason and reports whether the job was held before and
// is held after.
func (h *jobHolds) set(reason string, hold bool) (bool, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()

	before := len(h.reasons) > 0

	if hold {
		if h.reasons == nil {
			h.reasons = map[string]bool{}
		}

		h.reasons[reason] = true
	} else {
		delete(h.reasons, reason)
	}

	return before, len(h.reasons) > 0
}

func (h *jobHolds) held() bool {
	h.mu.Lock()
	defer h.mu.Unlock()

	return len(h.reasons) > 0
}

// holdJob holds or releases the merge job of handle for reason: QEMU has
// one pause of a job, so it is paused when the first reason comes and
// resumed when the last goes. A pause or resume that failed is put right
// by the merge's next pass (followMerge).
func (v *volume) holdJob(ctx context.Context, handle Handle, reason string, hold bool) {
	before, after := v.jobs.set(reason, hold)
	if before != after {
		pauseMerge(ctx, handle, after)
	}
}

// baseWatch is the growth loop of the base of the running commit.
type baseWatch struct {
	id      string
	handle  Handle
	watcher *Watcher
	stop    func()
}

// syncBaseGrowth runs a growth loop on the base of a commit that runs
// in the daemon, and stops one that has no such commit (8.2: H grows
// like a top). The loop's first mark asks for growth of H, reported
// apart from the top's; its second pauses the job, not the device,
// which the consumer writes through the top.
func (v *volume) syncBaseGrowth(ctx context.Context) {
	layer := ""

	run := v.merge
	if run.active() && run.handle == v.handle && run.status.Kind == MergeCommit && running(v.handle) {
		layer = run.status.Layer
	}

	if v.base != nil && v.base.id == layer && v.base.handle == v.handle {
		return
	}

	v.stopBaseGrowth(ctx)

	if layer == "" {
		return
	}

	i := layerIndex(&v.graph.spec, layer)
	if i < 0 || i >= len(v.graph.layers) {
		return
	}

	handle, image := v.handle, v.graph.spec.Backing[i].Image
	w := &Watcher{
		Policy:  v.rec.Spec.Policy,
		Monitor: handle.QMP(),
		Node:    v.graph.layers[i].protocol,
		LVSize:  func() (int64, error) { return v.sup.Host.DeviceBytes(image) },
		Suspend: func(ctx context.Context, hold bool) error {
			v.holdJob(ctx, handle, jobHoldBase, hold)

			return nil
		},
		Poll:       v.sup.Poll,
		FastPoll:   v.sup.FastPoll,
		QMPTimeout: v.sup.QMPTimeout,
	}
	w.Seed(&WatchState{Image: image}, v.rec.Spec.MergeAllocated)

	wctx, cancel := context.WithCancel(ctx)
	events, unsubscribe := handle.Subscribe()
	done := make(chan struct{})

	go func() {
		defer close(done)
		defer unsubscribe()

		_ = w.Run(wctx, events)
	}()

	v.base = &baseWatch{id: layer, handle: handle, watcher: w, stop: func() {
		cancel()
		<-done
	}}
}

// stopBaseGrowth ends the growth loop of the base, and its hold of the
// job with it.
func (v *volume) stopBaseGrowth(ctx context.Context) {
	if v.base == nil {
		return
	}

	v.base.stop()
	v.holdJob(ctx, v.base.handle, jobHoldBase, false)
	v.base = nil
}

// growth is the base's growth as the status shows it; nil without a
// commit.
func (b *baseWatch) growth() []LayerGrowth {
	if b == nil {
		return nil
	}

	st := b.watcher.State()

	return []LayerGrowth{{
		ID: b.id, LVSize: st.LVSize, Highest: st.Highest, Requested: st.Requested, Suspended: st.Suspended,
	}}
}
