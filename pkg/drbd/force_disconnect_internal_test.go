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

package drbd

import (
	"context"
	"errors"
	"io"
	"slices"
	"testing"
	"time"
)

// errHangKilled is what a command killed by its context's end returns.
var errHangKilled = errors.New("signal: killed")

// hangingExec records every command and blocks each until its context
// ends, as a drbdsetup waiting on a wedged link does.
type hangingExec struct {
	calls chan []string
}

func (e hangingExec) Run(ctx context.Context, name string, args ...string) ([]byte, error) {
	return e.RunWithStdin(ctx, nil, name, args...)
}

func (e hangingExec) RunWithStdin(ctx context.Context, _ io.Reader, name string, args ...string) ([]byte, error) {
	e.calls <- append([]string{name}, args...)

	<-ctx.Done()

	return nil, errHangKilled
}

// A forced disconnect names the peer by node id, and one that does not
// return is cut off by its bound instead of holding the workaround pass.
func TestForceDisconnectPeerIsBounded(t *testing.T) {
	t.Parallel()

	exec := hangingExec{calls: make(chan []string, 1)}
	adm := NewAdm(exec)
	adm.forceDisconnectTimeout = 20 * time.Millisecond

	done := make(chan error, 1)

	go func() { done <- adm.ForceDisconnectPeer(t.Context(), "pvc-stall", "n1", 2) }()

	select {
	case err := <-done:
		if err == nil {
			t.Error("a forced disconnect that never returned reported success")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("forced disconnect still waiting after 5s")
	}

	if got, want := <-exec.calls, []string{"drbdsetup", "disconnect", "pvc-stall", "2", "--force"}; !slices.Equal(got, want) {
		t.Errorf("command = %q, want %q", got, want)
	}
}
