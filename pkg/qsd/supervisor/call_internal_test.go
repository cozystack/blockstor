// SPDX-License-Identifier: Apache-2.0

package supervisor

import (
	"context"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
)

// An actor that ended, but is still in the map, takes no request: a call
// to it answers at once instead of waiting for the caller's deadline,
// which for a pull is the life of the supervisor.
func TestCallToAnEndedActor(t *testing.T) {
	t.Parallel()

	sup := &Supervisor{ctx: context.Background()}
	vol := &volume{sup: sup, reqs: make(chan request), gone: make(chan struct{})}
	close(vol.gone)

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	res := vol.call(ctx, request{op: opStop})
	if !errors.Is(res.err, errGone) {
		t.Fatalf("err = %v", res.err)
	}

	if gone(res.err) != nil {
		t.Fatal("a stop of a gone volume failed")
	}
}
