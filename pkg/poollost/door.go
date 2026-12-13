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
	"context"
	"time"

	"github.com/cockroachdb/errors"

	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/store"
)

// DefaultAnswerWait bounds how long a door waits for the controller's
// answer to its request: the controller's wait for the probe answers,
// and the time to pick the request up and write the answer
// (docs/storage-pool-lost.md 3).
const DefaultAnswerWait = DefaultProbeWait + 10*time.Second

// answerPoll is how often a door looks for the answer.
const answerPoll = 200 * time.Millisecond

// The ret_code bits of the answers, as the REST layer spells them
// (pkg/rest): an info entry, an error entry, and the in-use failure.
const (
	maskInfo    = int64(0x0001_0000_0000)
	failInUse   = int64(997)
	objRefNode  = "Node"
	objRefStorP = "StorPool"
)

// ErrOutdatedCRD is returned when the API dropped the request written:
// the StoragePool CRD installed predates spec.lostRequest.
var ErrOutdatedCRD = errors.New("the StoragePool CRD installed does not know spec.lostRequest and dropped the request; " +
	"apply the CRDs of this blockstor version")

// ErrDecisionFailed is returned when the controller could not decide the
// request: reading or writing the cluster state failed.
var ErrDecisionFailed = errors.New("the decision failed")

// Request asks the controller to declare the storage of the pool
// node/pool lost on behalf of requester, and waits for the answer, at
// most wait (zero means DefaultAnswerWait). A pool that is lost already
// is answered at once, with no request. The answer is to the request
// written or to a later one; past the wait it is a refusal that says
// the controller has not answered. The pool comes back as the store
// spells it. An error is the store's, returned at once.
func Request(
	ctx context.Context, st store.Store, node, poolName, requester string, wait time.Duration,
) (*apiv1.StorageLostAnswer, apiv1.StoragePool, error) {
	pool, err := st.StoragePools().Get(ctx, node, poolName)
	if err != nil {
		return nil, pool, errors.Wrapf(err, "read storage pool %s/%s", node, poolName)
	}

	if pool.Lost != nil {
		answer := AlreadyLost(&pool)

		return answer, pool, nil
	}

	req := apiv1.StorageLostRequest{Requester: requester}

	err = st.StoragePools().PatchStoragePoolSpec(ctx, pool.NodeName, pool.StoragePoolName, func(sp *apiv1.StoragePool) error {
		req.At = requestTime(sp.LostRequest)
		sp.LostRequest = &req

		return nil
	})
	if err != nil {
		return nil, pool, errors.Wrapf(err, "write the lost request on storage pool %s/%s", node, poolName)
	}

	written, err := st.StoragePools().Get(ctx, pool.NodeName, pool.StoragePoolName)
	if err != nil {
		return nil, pool, errors.Wrapf(err, "read storage pool %s/%s", node, poolName)
	}

	if written.LostRequest == nil {
		return nil, pool, ErrOutdatedCRD
	}

	if wait <= 0 {
		wait = DefaultAnswerWait
	}

	answer, err := awaitAnswer(ctx, st, &pool, &req, wait)
	if err == nil && answer.Result == apiv1.StorageLostFailed {
		return nil, pool, errors.Wrap(ErrDecisionFailed, answer.Message)
	}

	return answer, pool, err
}

// requestTime is the time of a new request: now, to the second as the
// API keeps it, and later than the request already on the pool, so the
// new one is never taken for one answered already.
func requestTime(prev *apiv1.StorageLostRequest) time.Time {
	at := time.Now().UTC().Truncate(time.Second)
	if prev != nil && !at.After(prev.At) {
		at = prev.At.UTC().Truncate(time.Second).Add(time.Second)
	}

	return at
}

// awaitAnswer waits for the answer to req or to a later request.
func awaitAnswer(
	ctx context.Context, st store.Store, pool *apiv1.StoragePool, req *apiv1.StorageLostRequest, wait time.Duration,
) (*apiv1.StorageLostAnswer, error) {
	deadline := time.Now().Add(wait)

	for {
		got, err := st.StoragePools().Get(ctx, pool.NodeName, pool.StoragePoolName)
		if err != nil {
			return nil, errors.Wrapf(err, "read storage pool %s/%s", pool.NodeName, pool.StoragePoolName)
		}

		if answersRequest(&got, req) {
			return got.LostAnswer, nil
		}

		if ctx.Err() != nil {
			return nil, errors.Wrap(ctx.Err(), "wait for the answer to the lost request")
		}

		if time.Now().After(deadline) {
			return refusedAnswer(pool, &refusal{
				message: "the controller has not answered the request within " + wait.String(),
				cause:   "the blockstor controller decides the request: it probes the satellites and checks their answers",
				correction: "check that the blockstor controller runs; the request stays on StoragePool " +
					ObjectName(pool.NodeName, pool.StoragePoolName) + " and is decided when it does: its answer is in " +
					"status.lostRequest, or call again",
			}), nil
		}

		select {
		case <-ctx.Done():
		case <-time.After(answerPoll):
		}
	}
}

// answersRequest tells whether the pool's answer is to req, or to a later
// request that is the one on the pool now: an answer that names neither
// is not taken.
func answersRequest(pool *apiv1.StoragePool, req *apiv1.StorageLostRequest) bool {
	answer := pool.LostAnswer
	if answer.Answers(req) {
		return true
	}

	return answer != nil && pool.LostRequest != nil && answer.Answers(pool.LostRequest) &&
		answer.At.Truncate(time.Second).After(req.At.Truncate(time.Second))
}

// APICallRc is the answer as the REST call gives it, and whether it is
// a refusal (HTTP 409) rather than a success (HTTP 200).
func APICallRc(node, pool string, answer *apiv1.StorageLostAnswer) (apiv1.APICallRc, bool) {
	refused := answer.Result == apiv1.StorageLostRefused

	retCode := maskInfo | apiv1.APICallRcMaskStorPool
	if refused {
		retCode = apiv1.APICallRcMaskError | apiv1.APICallRcMaskStorPool | failInUse
	}

	return apiv1.APICallRc{
		RetCode: retCode,
		Message: answer.Message,
		Details: answer.Details,
		Cause:   answer.Cause,
		Correc:  answer.Correction,
		ObjRefs: map[string]string{objRefNode: node, objRefStorP: pool},
	}, refused
}
