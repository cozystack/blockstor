// SPDX-License-Identifier: Apache-2.0

package controllers

import (
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/go-logr/logr"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/events"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/luks"
	intent "github.com/cozystack/blockstor/pkg/satellite/intent"
)

// drain returns the Events recorded so far.
func drain(recorder *events.FakeRecorder) []string {
	var out []string

	for {
		select {
		case ev := <-recorder.Events:
			out = append(out, ev)
		default:
			return out
		}
	}
}

// A replica whose tenant key Secret was deleted is retried every half
// minute for as long as the volume exists. Its TenantKeyMissing Event is
// recorded once, when it starts; a failure of another kind, a refusal
// under another reason, or an apply that went through in between starts
// over. A failure that is not a refusal keeps one Event per pass.
func TestARefusalIsReportedOncePerStateChange(t *testing.T) {
	t.Parallel()

	res := &blockstoriov1alpha1.Resource{ObjectMeta: metav1.ObjectMeta{Name: "pvc-1.node-a"}}
	recorder := events.NewFakeRecorder(64)
	r := &ResourceReconciler{Config: Config{Recorder: recorder}}

	fail := func(message string) {
		_, _ = r.recordPerResourceFailures(res, []*intent.ResourceApplyResult{{Name: "pvc-1", Message: message}}, logr.Discard())
	}

	missing := errors.Wrap(luks.ErrTenantKeyMissing, "luks volume 0: resource pvc-1").Error()
	mismatch := errors.Wrap(luks.ErrTenantKeyMismatch, "luks volume 0").Error()
	adjust := "adjust pvc-1: drbdadm adjust pvc-1: Failure: (103) Remote address(port) already in use"

	for range 5 {
		fail(missing)
	}

	if got := drain(recorder); len(got) != 1 {
		t.Fatalf("five passes without the key recorded %d Events, want 1: %v", len(got), got)
	}

	fail(mismatch)
	fail(mismatch)

	if got := drain(recorder); len(got) != 1 {
		t.Errorf("a refusal under another reason recorded %d Events, want 1: %v", len(got), got)
	}

	fail(adjust)
	fail(adjust)

	if got := drain(recorder); len(got) != 2 {
		t.Errorf("two failures that are not refusals recorded %d Events, want 2: %v", len(got), got)
	}

	fail(missing)

	if got := drain(recorder); len(got) != 1 {
		t.Errorf("the refusal after another failure recorded %d Events, want 1: %v", len(got), got)
	}

	r.failures.forget(res.Name) // the apply went through (nextPass)
	fail(missing)

	if got := drain(recorder); len(got) != 1 {
		t.Errorf("the refusal after an apply that went through recorded %d Events, want 1: %v", len(got), got)
	}
}

// The satellite does not watch a tenant key Secret, so a replica waiting
// for its key is retried at most every 30 seconds: a Secret put back opens
// the volume within that, not after the five minutes other failures back
// off to. Any other failure in the pass keeps the usual back-off.
func TestAReplicaWaitingForItsTenantKeyIsRetriedEveryHalfMinute(t *testing.T) {
	t.Parallel()

	missing := []*intent.ResourceApplyResult{{Name: "pvc-1", Message: errors.Wrap(luks.ErrTenantKeyMissing, "luks volume 0").Error()}}
	other := []*intent.ResourceApplyResult{{Name: "pvc-1", Message: "adjust pvc-1: drbdadm adjust pvc-1: exit status 10"}}

	for name, tc := range map[string]struct {
		results []*intent.ResourceApplyResult
		want    []time.Duration
	}{
		"tenant key missing": {missing, []time.Duration{5 * time.Second, 10 * time.Second, 20 * time.Second, 30 * time.Second, 30 * time.Second}},
		"another failure":    {other, []time.Duration{5 * time.Second, 10 * time.Second, 20 * time.Second, 40 * time.Second, 80 * time.Second}},
	} {
		r := &ResourceReconciler{}
		now := time.Unix(0, 0)
		r.retries.now = func() time.Time { return now }

		for i, want := range tc.want {
			got := r.retryAfterApply("pvc-1.node-a", tc.results, true, false)
			if got != want {
				t.Fatalf("%s: retry %d after %v, want %v", name, i+1, got, want)
			}

			now = now.Add(got)
		}
	}
}
