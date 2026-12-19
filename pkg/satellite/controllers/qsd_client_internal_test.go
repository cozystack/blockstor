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

package controllers

import (
	"context"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/cozystack/blockstor/pkg/qsd/server"
)

// TestQSDClientReusesConnection guards the leak seen on the stand: every
// reconcile built its own transport, and each one kept an idle
// connection to the qsd pod open for good, so both processes grew by a
// socket per pass until they were OOM-killed.
func TestQSDClientReusesConnection(t *testing.T) {
	// A short directory: a unix socket path is limited to ~100 bytes, and
	// t.TempDir can exceed it.
	dir, err := os.MkdirTemp("", "qsd") //nolint:usetesting // see above
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() { _ = os.RemoveAll(dir) })

	listener, err := (&net.ListenConfig{}).Listen(context.Background(), "unix", filepath.Join(dir, server.SocketName))
	if err != nil {
		t.Fatal(err)
	}

	var (
		mu   sync.Mutex
		open int
	)

	srv := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{}`))
		}),
		ConnState: func(_ net.Conn, state http.ConnState) {
			mu.Lock()
			defer mu.Unlock()

			switch state { //nolint:exhaustive // only opening and closing count
			case http.StateNew:
				open++
			case http.StateClosed, http.StateHijacked:
				open--
			}
		},
	}

	go func() { _ = srv.Serve(listener) }()

	t.Cleanup(func() { _ = srv.Close() })

	cfg := &Config{QSDStateDir: dir}

	const passes = 20

	for range passes {
		_, err = qsdClient(cfg).Visibility(t.Context())
		if err != nil {
			t.Fatal(err)
		}
	}

	mu.Lock()
	defer mu.Unlock()

	if open > 1 {
		t.Fatalf("%d passes left %d connections open to the qsd pod, want at most 1", passes, open)
	}
}
