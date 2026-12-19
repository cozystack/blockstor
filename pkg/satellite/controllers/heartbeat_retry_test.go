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

package controllers_test

import (
	"context"
	"net"
	"slices"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/satellite/controllers"
)

// heartbeatSteps runs a heartbeat whose every stamp fails with stampErr
// for the given number of stamps, on a clock the test steps: each wait
// the loop asks for is recorded and then let through at once. It returns
// how many stamps were sent, how many times the connections were dropped,
// and the waits asked for after each stamp.
func heartbeatSteps(t *testing.T, stampErr error, stamps int) (int64, int64, []time.Duration) {
	t.Helper()

	scheme := runtime.NewScheme()
	_ = blockstoriov1alpha1.AddToScheme(scheme)

	var attempts, resets atomic.Int64

	cli := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(&blockstoriov1alpha1.Node{ObjectMeta: metav1.ObjectMeta{Name: "worker-1"}}).
		WithStatusSubresource(&blockstoriov1alpha1.Node{}).
		WithInterceptorFuncs(interceptor.Funcs{
			SubResourcePatch: func(context.Context, client.Client, string, client.Object, client.Patch,
				...client.SubResourcePatchOption,
			) error {
				attempts.Add(1)

				return stampErr
			},
		}).
		Build()

	hb := &controllers.HeartbeatRunnable{
		Client:           cli,
		NodeName:         "worker-1",
		Period:           time.Second,
		RetryPeriod:      10 * time.Millisecond,
		ResetConnections: func() { resets.Add(1) },
	}

	type request struct {
		wait time.Duration
		fire chan time.Time
	}

	requests := make(chan request)

	controllers.SetHeartbeatAfterForTest(hb, func(d time.Duration) <-chan time.Time {
		fire := make(chan time.Time, 1)
		requests <- request{wait: d, fire: fire}

		return fire
	})

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)

	go func() { done <- hb.Start(ctx) }()

	var waits []time.Duration

	for step := 0; step <= stamps; step++ {
		select {
		case req := <-requests:
			if step > 0 {
				waits = append(waits, req.wait)
			}

			if step < stamps {
				req.fire <- time.Time{}
			}
		case <-time.After(10 * time.Second):
			t.Fatalf("the heartbeat asked for no wait after stamp %d", step)
		}
	}

	cancel()

	err := <-done
	if err != nil {
		t.Fatalf("Start: %v", err)
	}

	return attempts.Load(), resets.Load(), waits
}

// TestHeartbeatBacksOffWhenTheAPIServerRefuses: an API server that
// answers a stamp with an error is reachable; a new connection gets
// the same answer. Every satellite redialling and resending each
// retry period would pile handshakes onto an API server that may be
// shedding load already, so the stamp keeps its connection and backs
// off.
func TestHeartbeatBacksOffWhenTheAPIServerRefuses(t *testing.T) {
	t.Parallel()

	gr := schema.GroupResource{Group: blockstoriov1alpha1.GroupVersion.Group, Resource: "nodes"}

	for name, refusal := range map[string]error{
		"429 overloaded":       apierrors.NewTooManyRequests("priority and fairness", 1),
		"403 grant revoked":    apierrors.NewForbidden(gr, "worker-1", nil),
		"422 schema mismatch":  apierrors.NewInvalid(schema.GroupKind{Group: gr.Group, Kind: "Node"}, "worker-1", nil),
		"500 internal failure": apierrors.NewInternalError(context.Canceled),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			// The wait doubles from the 10 ms retry up to the period.
			attempts, resets, waits := heartbeatSteps(t, refusal, 9)

			want := []time.Duration{
				10 * time.Millisecond, 20 * time.Millisecond, 40 * time.Millisecond, 80 * time.Millisecond,
				160 * time.Millisecond, 320 * time.Millisecond, 640 * time.Millisecond, time.Second, time.Second,
			}

			if resets != 0 {
				t.Errorf("dropped the connections %d times on an answer from the API server", resets)
			}

			if attempts != 9 || !slices.Equal(waits, want) {
				t.Errorf("%d stamps with waits %v against an API server that refuses them; want a backoff %v",
					attempts, waits, want)
			}
		})
	}
}

// TestHeartbeatRedialsWhenTheAPIServerIsUnreachable: a stamp that got
// no answer at all may be stuck on a connection to an API server that
// is gone; drop it and retry soon on a new one.
func TestHeartbeatRedialsWhenTheAPIServerIsUnreachable(t *testing.T) {
	t.Parallel()

	for name, failure := range map[string]error{
		"stamp timed out":    context.DeadlineExceeded,
		"connection refused": &net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED},
		"504 gateway":        apierrors.NewTimeoutError("etcd", 1),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			attempts, resets, waits := heartbeatSteps(t, failure, 10)

			for i, wait := range waits {
				if wait != 10*time.Millisecond {
					t.Errorf("wait %v after stamp %d; want the 10 ms retry every time", wait, i+1)
				}
			}

			if attempts != 10 || resets != attempts {
				t.Errorf("dropped the connections %d times for %d failed stamps; want every time", resets, attempts)
			}
		})
	}
}
