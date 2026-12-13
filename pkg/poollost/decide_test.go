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

package poollost

import (
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/runtime"

	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/store"
)

// countingEvents is an EventRecorder that counts the Events of each reason.
type countingEvents struct{ reasons []string }

func (c *countingEvents) Eventf(_, _ runtime.Object, _, reason, _, _ string, _ ...any) {
	c.reasons = append(c.reasons, reason)
}

// lostStore is a store with the ONLINE node n1, its LVM pool lvm, and a
// satellite that answers probes with answer (nil leaves them unanswered).
func lostStore(t *testing.T, online bool, answer func() *apiv1.PoolProbe) *store.InMemory {
	t.Helper()

	st := store.NewInMemory()
	ctx := t.Context()

	if err := st.Nodes().Create(ctx, &apiv1.Node{Name: "n1"}); err != nil {
		t.Fatal(err)
	}

	if online {
		if err := st.Nodes().SetConnectionStatus(ctx, "n1", apiv1.NodeTypeOnline); err != nil {
			t.Fatal(err)
		}
	}

	if err := st.StoragePools().Create(ctx, &apiv1.StoragePool{
		NodeName: "n1", StoragePoolName: "lvm", ProviderKind: apiv1.StoragePoolKindLVM,
	}); err != nil {
		t.Fatal(err)
	}

	if answer != nil {
		st.SetPoolProber(func(_ apiv1.StoragePool, token string) *apiv1.PoolProbe {
			probe := answer()
			probe.Token, probe.ObservedAt = token, time.Now()

			return probe
		})
	}

	return st
}

// writeRequest writes a request on n1/lvm directly into the store, as
// kubectl would.
func writeRequest(t *testing.T, st store.Store, requester string, at time.Time) {
	t.Helper()

	err := st.StoragePools().PatchStoragePoolSpec(t.Context(), "n1", "lvm", func(sp *apiv1.StoragePool) error {
		sp.LostRequest = &apiv1.StorageLostRequest{Requester: requester, At: at}

		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func poolOf(t *testing.T, st store.Store) apiv1.StoragePool {
	t.Helper()

	sp, err := st.StoragePools().Get(t.Context(), "n1", "lvm")
	if err != nil {
		t.Fatal(err)
	}

	return sp
}

func goneProbe() *apiv1.PoolProbe { return &apiv1.PoolProbe{} }

// docs/storage-pool-lost.md 3: a request written on the pool is decided
// by the controller: the loss is recorded with the request's requester,
// one Warning Event is emitted, and the answer names the request. The
// same request is not decided twice.
func TestAnswerRecordsTheLossARequestAsksFor(t *testing.T) {
	t.Parallel()

	st := lostStore(t, true, goneProbe)
	events := &countingEvents{}
	d := &Decider{Store: st, Events: events, ProbeWait: time.Second}
	at := time.Now().UTC().Truncate(time.Second)

	writeRequest(t, st, "alice", at)

	if err := d.Answer(t.Context(), "n1", "lvm"); err != nil {
		t.Fatal(err)
	}

	sp := poolOf(t, st)
	if sp.Lost == nil || sp.Lost.Requester != "alice" || sp.Lost.Pool != "n1/lvm" {
		t.Fatalf("record %+v", sp.Lost)
	}

	answer := sp.LostAnswer
	if answer == nil || answer.Result != apiv1.StorageLostDeclared || answer.Requester != "alice" || !answer.At.Equal(at) ||
		answer.Message != "storage pool lvm on node n1 declared lost" || Pending(&sp) {
		t.Fatalf("answer %+v", answer)
	}

	if err := d.Answer(t.Context(), "n1", "lvm"); err != nil {
		t.Fatal(err)
	}

	if len(events.reasons) != 1 || events.reasons[0] != EventReason {
		t.Fatalf("events %v, want one %s", events.reasons, EventReason)
	}

	// A new request on the lost pool is answered as lost already.
	writeRequest(t, st, "bob", at.Add(time.Minute))

	if err := d.Answer(t.Context(), "n1", "lvm"); err != nil {
		t.Fatal(err)
	}

	if got := poolOf(t, st).LostAnswer; got.Result != apiv1.StorageLostAlreadyLost || got.Requester != "bob" ||
		!strings.Contains(got.Message, "lost already at 20") || !strings.Contains(got.Message, "by alice") {
		t.Fatalf("answer to the second request %+v", got)
	}
}

// 4.4: a refused request records nothing and answers why, as the REST
// call words it.
func TestAnswerRefusesAndRecordsNothing(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		online bool
		answer func() *apiv1.PoolProbe
		want   string
	}{
		"node not online": {false, goneProbe, "the satellite of node n1 is not reporting, not ONLINE"},
		"backing present": {true, func() *apiv1.PoolProbe { return &apiv1.PoolProbe{BackingPresent: true} }, "the backing of n1/lvm is there"},
		"no answer":       {true, nil, "no probe answer within 300ms from n1/lvm"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			st := lostStore(t, tc.online, tc.answer)
			events := &countingEvents{}
			d := &Decider{Store: st, Events: events, ProbeWait: 300 * time.Millisecond}

			writeRequest(t, st, "alice", time.Now())

			if err := d.Answer(t.Context(), "n1", "lvm"); err != nil {
				t.Fatal(err)
			}

			sp := poolOf(t, st)
			if sp.Lost != nil || len(events.reasons) != 0 {
				t.Fatalf("a refused request recorded %+v, events %v", sp.Lost, events.reasons)
			}

			answer := sp.LostAnswer
			if answer == nil || answer.Result != apiv1.StorageLostRefused ||
				answer.Message != "storage pool lvm on node n1 is not declared lost: "+tc.want || answer.Correction == "" {
				t.Fatalf("answer %+v", answer)
			}

			rc, refused := APICallRc("n1", "lvm", answer)
			if !refused || rc.RetCode&apiv1.APICallRcMaskError == 0 || rc.Message != answer.Message || rc.Correc != answer.Correction {
				t.Fatalf("rc %+v refused=%v", rc, refused)
			}
		})
	}
}

// 3: a request written longer than the TTL ago when the controller first decides it
// is refused as expired, before any probe, and records nothing.
func TestAnswerRefusesAnExpiredRequest(t *testing.T) {
	t.Parallel()

	st := lostStore(t, true, goneProbe)
	events := &countingEvents{}
	d := &Decider{Store: st, Events: events, ProbeWait: time.Second, RequestTTL: 50 * time.Millisecond}
	at := time.Now().UTC().Truncate(time.Second)

	writeRequest(t, st, "alice", at)
	time.Sleep(100 * time.Millisecond)

	if err := d.Answer(t.Context(), "n1", "lvm"); err != nil {
		t.Fatal(err)
	}

	sp := poolOf(t, st)
	if sp.Lost != nil || len(events.reasons) != 0 || sp.Probe != nil {
		t.Fatalf("an expired request recorded %+v, events %v, probe %+v", sp.Lost, events.reasons, sp.Probe)
	}

	answer := sp.LostAnswer
	if answer == nil || answer.Result != apiv1.StorageLostRefused || !answer.At.Equal(at) ||
		!strings.HasPrefix(answer.Message, "storage pool lvm on node n1 is not declared lost: the request of alice made at ") ||
		!strings.Contains(answer.Message, "expired") || !strings.Contains(answer.Message, "within 50ms") ||
		answer.Cause == "" || !strings.Contains(answer.Correction, "write the request again") {
		t.Fatalf("answer %+v", answer)
	}
}

// 4.6: a decision that races another keeps the record the first one wrote.
func TestMarkKeepsTheFirstRecord(t *testing.T) {
	t.Parallel()

	st := lostStore(t, true, goneProbe)
	ctx := t.Context()
	pool := poolOf(t, st)
	first := &apiv1.StorageLost{At: time.Unix(1000, 0).UTC(), Requester: "first", Pool: "n1/lvm"}

	if err := markPoolLost(ctx, st, &pool, first); err != nil {
		t.Fatal(err)
	}

	if err := markPoolLost(ctx, st, &pool, &apiv1.StorageLost{At: time.Now(), Requester: "second", Pool: "n1/lvm"}); err != nil {
		t.Fatal(err)
	}

	if got := poolOf(t, st).Lost; got == nil || got.Requester != "first" || !got.At.Equal(first.At) {
		t.Fatalf("record %+v", got)
	}
}

// 3: a door whose request the controller does not answer in time is
// refused with what to look at, and the request stays on the pool.
func TestRequestSaysTheControllerHasNotAnswered(t *testing.T) {
	t.Parallel()

	st := lostStore(t, true, goneProbe)

	answer, _, err := Request(t.Context(), st, "n1", "lvm", "alice", 300*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}

	if answer.Result != apiv1.StorageLostRefused ||
		!strings.Contains(answer.Message, "the controller has not answered the request within 300ms") ||
		!strings.Contains(answer.Correction, "StoragePool lvm.n1") {
		t.Fatalf("answer %+v", answer)
	}

	sp := poolOf(t, st)
	if sp.LostRequest == nil || sp.LostRequest.Requester != "alice" || !Pending(&sp) || sp.Lost != nil {
		t.Fatalf("pool %+v %+v", sp.LostRequest, sp.Lost)
	}
}

// 3: a new request is later than the one on the pool, even within the
// same second, so it is never taken for one answered already.
func TestRequestTimeIsLaterThanThePendingOne(t *testing.T) {
	t.Parallel()

	if got := requestTime(nil); got.Nanosecond() != 0 || time.Since(got) > 2*time.Second {
		t.Fatalf("first request at %v", got)
	}

	future := time.Now().Add(time.Hour).Truncate(time.Second)
	if got := requestTime(&apiv1.StorageLostRequest{At: future}); !got.Equal(future.Add(time.Second)) {
		t.Fatalf("after a request at %v: %v", future, got)
	}
}
