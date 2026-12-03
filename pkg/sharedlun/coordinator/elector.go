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

package coordinator

import (
	"context"
	"fmt"
	"sync/atomic"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	coordinationv1client "k8s.io/client-go/kubernetes/typed/coordination/v1"
	"k8s.io/client-go/tools/leaderelection"
	"k8s.io/client-go/tools/leaderelection/resourcelock"

	"github.com/cozystack/blockstor/pkg/naming"
)

// LeaseName is the Lease of a space's coordinator (D9).
func LeaseName(spaceID string) string {
	return "blockstor-shared-" + naming.Key(spaceID)
}

// Elector makes this node a candidate for the coordinator of one space and
// runs a term each time it wins.
type Elector struct {
	// Config is the coordinator's; Node is the candidate's identity.
	Config Config
	// Namespace holds the Leases.
	Namespace string
	// Leases is the coordination client the Lease lock uses.
	Leases coordinationv1client.LeasesGetter
}

// Run is a candidate until ctx ends. After a term it waits until the term
// returned, which is after its last command returned, before it releases
// the Lease or stands again: client-go does not wait for its leading
// callback, and a second term must not start beside a first one stuck in a
// command. A term stuck for good keeps this node out of the election, and
// its Lease expires.
func (e *Elector) Run(ctx context.Context) error {
	for ctx.Err() == nil {
		err := e.runOnce(ctx)
		if err != nil {
			return err
		}
	}

	return nil
}

func (e *Elector) runOnce(ctx context.Context) error {
	deadline := NewDeadline(e.Config.Timings.HolderDeadline)
	lock := &trackingLock{
		Interface: &resourcelock.LeaseLock{
			LeaseMeta:  metav1.ObjectMeta{Name: LeaseName(e.Config.SpaceID), Namespace: e.Namespace},
			Client:     e.Leases,
			LockConfig: resourcelock.ResourceLockConfig{Identity: e.Config.Node},
		},
		deadline: deadline,
	}

	termDone := make(chan struct{})

	var started atomic.Bool

	elector, err := leaderelection.NewLeaderElector(leaderelection.LeaderElectionConfig{
		Lock:          lock,
		LeaseDuration: e.Config.Timings.LeaseDuration,
		RenewDeadline: e.Config.Timings.RenewDeadline,
		RetryPeriod:   e.Config.Timings.RetryPeriod,
		Callbacks: leaderelection.LeaderCallbacks{
			OnStartedLeading: func(termCtx context.Context) {
				started.Store(true)

				defer close(termDone)

				New(&e.Config, deadline).Lead(termCtx)
			},
			OnStoppedLeading: func() {},
		},
		Name: LeaseName(e.Config.SpaceID),
	})
	if err != nil {
		return fmt.Errorf("leader election for shared space %s: %w", e.Config.SpaceID, err)
	}

	elector.Run(ctx)

	// Run returns once renewing stopped. OnStartedLeading runs in its own
	// goroutine, launched whenever the Lease was won, and may not have
	// been entered yet; a won Lease is what the deadline saw renewed.
	if started.Load() || deadline.won() {
		<-termDone

		e.release(lock) //nolint:contextcheck // the release outlives the cancelled ctx on purpose
	}

	return nil
}

// release hands the Lease back after a clean term, so the next candidate
// acquires at its next try instead of after LeaseDuration. It runs after
// the term stepped down, which is the order D30 asks for.
func (e *Elector) release(lock resourcelock.Interface) {
	ctx, cancel := context.WithTimeout(context.Background(), e.Config.Timings.RenewDeadline)
	defer cancel()

	record, _, err := lock.Get(ctx)
	if err != nil || record.HolderIdentity != e.Config.Node {
		return
	}

	now := metav1.NewTime(time.Now())

	err = lock.Update(ctx, resourcelock.LeaderElectionRecord{
		LeaderTransitions:    record.LeaderTransitions,
		LeaseDurationSeconds: 1,
		RenewTime:            now,
		AcquireTime:          now,
	})
	if err != nil {
		e.Config.Log.Info("release the coordinator Lease", "space", e.Config.SpaceID, "err", err)
	}
}
