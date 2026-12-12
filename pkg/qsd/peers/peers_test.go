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

package peers_test

import (
	"net"
	"net/http"
	"os"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/cozystack/blockstor/pkg/qsd/peers"
)

// dir is a peers directory under a short path: a unix socket path is
// limited to 108 bytes, which t.TempDir can exceed.
func dir(t *testing.T) peers.Dir {
	t.Helper()

	root, err := os.MkdirTemp("", "qp") //nolint:usetesting // t.TempDir can exceed sun_path
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() { _ = os.RemoveAll(root) })

	return peers.In(root)
}

// recorder is a pod's API that records the handovers it is asked for.
type recorder struct {
	mu   sync.Mutex
	got  []string
	open int
}

func (r *recorder) listen(t *testing.T, sock string) {
	t.Helper()

	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "unix", sock)
	if err != nil {
		t.Fatal(err)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/handover/{name}", func(w http.ResponseWriter, req *http.Request) {
		r.mu.Lock()
		r.got = append(r.got, req.PathValue("name")+"@"+req.URL.Query().Get("generation"))
		r.mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	})

	srv := &http.Server{Handler: mux, ConnState: func(_ net.Conn, state http.ConnState) {
		r.mu.Lock()
		defer r.mu.Unlock()

		switch state { //nolint:exhaustive // only opening and closing count
		case http.StateNew:
			r.open++
		case http.StateClosed, http.StateHijacked:
			r.open--
		}
	}}

	go func() { _ = srv.Serve(listener) }()

	t.Cleanup(func() { _ = srv.Close() })
}

func (r *recorder) conns() int {
	r.mu.Lock()
	defer r.mu.Unlock()

	return r.open
}

func (r *recorder) calls() []string {
	r.mu.Lock()
	defer r.mu.Unlock()

	return slices.Clone(r.got)
}

// A handover closes its connection to the older pod: a client left with
// an idle connection per call grew both processes by a socket each time.
func TestHandOverLeavesNoConnectionOpen(t *testing.T) {
	t.Parallel()

	d := dir(t)

	var old recorder

	if _, err := d.Join("pod-old"); err != nil {
		t.Fatal(err)
	}

	old.listen(t, d.Socket("pod-old"))

	self, err := d.Join("pod-self")
	if err != nil {
		t.Fatal(err)
	}

	for range 5 {
		err = peers.Peers{Dir: d, Self: self}.HandOver(t.Context(), "bsq-v")
		if err != nil {
			t.Fatal(err)
		}
	}

	deadline := time.Now().Add(2 * time.Second)
	for old.conns() > 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}

	if n := old.conns(); n > 0 {
		t.Fatalf("5 handovers left %d connections open to the older pod", n)
	}
}

// 5.6: every pod gets a generation above all before it and keeps it
// across restarts; a retirement survives a restart too.
func TestJoin(t *testing.T) {
	t.Parallel()

	d := dir(t)

	first, err := d.Join("pod-a")
	if err != nil || first.Generation != 1 || first.Retired {
		t.Fatalf("first %+v %v", first, err)
	}

	second, err := d.Join("pod-b")
	if err != nil || second.Generation != 2 {
		t.Fatalf("second %+v %v", second, err)
	}

	if err = d.Retire("pod-a"); err != nil {
		t.Fatal(err)
	}

	again, err := d.Join("pod-a")
	if err != nil || again.Generation != 1 || !again.Retired {
		t.Fatalf("restart %+v %v", again, err)
	}

	if _, err = d.Join("../x"); err == nil {
		t.Fatal("a bad id joined")
	}
}

// 5.6: a newer pod asks only the older pods that answer, with its
// generation, and sees whether a newer one runs.
func TestHandOverAsksTheOlderPods(t *testing.T) {
	t.Parallel()

	d := dir(t)
	ctx := t.Context()

	var old, newer recorder

	for _, id := range []string{"pod-old", "pod-dead", "pod-self", "pod-newer"} {
		if _, err := d.Join(id); err != nil {
			t.Fatal(err)
		}
	}

	old.listen(t, d.Socket("pod-old"))
	newer.listen(t, d.Socket("pod-newer"))

	// A socket nobody listens on is a pod that is restarting.
	if err := os.WriteFile(d.Socket("pod-dead"), nil, 0o600); err != nil {
		t.Fatal(err)
	}

	self, err := d.Join("pod-self")
	if err != nil {
		t.Fatal(err)
	}

	err = peers.Peers{Dir: d, Self: self}.HandOver(ctx, "bsq-v")
	if err != nil {
		t.Fatal(err)
	}

	if got := old.calls(); !slices.Equal(got, []string{"bsq-v@3"}) {
		t.Fatalf("the older pod was asked %v", got)
	}

	if got := newer.calls(); len(got) != 0 {
		t.Fatalf("the newer pod was asked %v", got)
	}

	if found, err := d.Newer(ctx, self); err != nil || !found {
		t.Fatalf("newer %v %v", found, err)
	}

	newest, err := d.Join("pod-newer")
	if err != nil {
		t.Fatal(err)
	}

	if found, err := d.Newer(ctx, newest); err != nil || found {
		t.Fatalf("newer than the newest %v %v", found, err)
	}
}
