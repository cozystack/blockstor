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
	"sigs.k8s.io/controller-runtime/pkg/client"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/naming"
	"github.com/cozystack/blockstor/pkg/sharedlun/attach"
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

	// holdUntil is when a node whose term stepped down for being unfit
	// stands again (Unix nanoseconds).
	holdUntil atomic.Int64
}

// Run is a candidate until ctx ends. After a term it waits until the term
// returned, which is after its last command returned, before it releases
// the Lease or stands again: client-go does not wait for its leading
// callback, and a second term must not start beside a first one stuck in a
// command. A term stuck for good keeps this node out of the election, and
// its Lease expires.
//
// On a space whose reservation is enforced, only a node whose key is
// registered at its member epoch stands (M5 of review r1): the coordinator
// preempts with its own key, so a node without one could not fence.
func (e *Elector) Run(ctx context.Context) error {
	for ctx.Err() == nil {
		if !e.eligible(ctx) {
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(e.Config.Timings.RetryPeriod):
			}

			continue
		}

		err := e.runOnce(ctx)
		if err != nil {
			return err
		}
	}

	return nil
}

// eligible reports whether this node may stand for the Lease. A space
// that cannot be read lets it stand; the term then finds out.
func (e *Elector) eligible(ctx context.Context) bool {
	if time.Now().UnixNano() < e.holdUntil.Load() {
		return false
	}

	if e.Config.Client == nil || e.Config.Reservations == nil {
		return true
	}

	var space crdv1alpha1.SharedSpace

	err := e.Config.Client.Get(ctx, client.ObjectKey{Name: e.Config.SpaceID}, &space)
	if err != nil {
		return true
	}

	err = attach.Registered(&space, e.Config.Node)
	if err != nil {
		e.Config.Log.V(1).Info("not standing for coordinator", "space", e.Config.SpaceID, "reason", err.Error())

		return false
	}

	return true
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

	// A term that steps down ends the election run, so the Lease is
	// released after the step-down, in D30's order.
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	elector, err := leaderelection.NewLeaderElector(leaderelection.LeaderElectionConfig{
		Lock:          lock,
		LeaseDuration: e.Config.Timings.LeaseDuration,
		RenewDeadline: e.Config.Timings.RenewDeadline,
		RetryPeriod:   e.Config.Timings.RetryPeriod,
		Callbacks: leaderelection.LeaderCallbacks{
			OnStartedLeading: func(termCtx context.Context) {
				started.Store(true)

				defer close(termDone)

				term := New(&e.Config, deadline)
				term.Lead(termCtx)

				if term.SteppedDown() {
					e.holdUntil.Store(time.Now().Add(e.Config.Timings.holdOff()).UnixNano())
					cancel()
				}
			},
			OnStoppedLeading: func() {},
		},
		Name: LeaseName(e.Config.SpaceID),
	})
	if err != nil {
		return fmt.Errorf("leader election for shared space %s: %w", e.Config.SpaceID, err)
	}

	elector.Run(runCtx)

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
