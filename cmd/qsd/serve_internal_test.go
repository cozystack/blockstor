// SPDX-License-Identifier: Apache-2.0

package main

import (
	"log/slog"
	"os"
	"path/filepath"
	"testing"
)

// The pod drops a connection no request uses: a satellite that leaked a
// client per reconcile grew the pod by a socket a pass until it was
// OOM-killed, and the pod must not depend on every client closing.
func TestTheAPIClosesIdleConnections(t *testing.T) {
	t.Parallel()

	// A short directory: a unix socket path is limited to ~100 bytes, and
	// t.TempDir can exceed it.
	dir, err := os.MkdirTemp("", "qsd") //nolint:usetesting // see above
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() { _ = os.RemoveAll(dir) })

	api, err := serve(t.Context(), dir, filepath.Join(dir, "api.sock"), false, nil, nil, slog.Default(), func() {})
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() { _ = api.Close() })

	if api.IdleTimeout <= 0 || api.IdleTimeout > apiIdleTimeout {
		t.Fatalf("the API keeps idle connections for %v, want at most %v", api.IdleTimeout, apiIdleTimeout)
	}
}
