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

package stream

import (
	"context"
	"errors"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/cozystack/blockstor/pkg/clonetransform"
)

// serveWithVault is serve with the clone transform path mounted on vault.
func serveWithVault(t *testing.T, files TLSFiles, vault *clonetransform.Vault) string {
	t.Helper()

	var lc net.ListenConfig

	probe, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("probe port: %v", err)
	}

	addr := probe.Addr().String()
	_ = probe.Close()

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	go func() { _ = ListenAndServe(ctx, addr, NewServer(noSnapshots{}).WithTransformVault(vault), files) }()

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		var dialer net.Dialer

		conn, dialErr := dialer.DialContext(t.Context(), "tcp", addr)
		if dialErr == nil {
			_ = conn.Close()

			return addr
		}

		time.Sleep(20 * time.Millisecond)
	}

	t.Fatalf("stream server did not come up on %s", addr)

	return ""
}

// The apiserver's certificate delivers keys, which land in the vault under
// the job and target; a satellite's certificate does not.
func TestTransformKeysAreTakenFromTheAPIServerOnly(t *testing.T) {
	t.Parallel()

	ca := newTestCA(t)
	vault := clonetransform.NewVault(0)
	addr := serveWithVault(t, ca.issue(t, ServerName), vault)

	keys := clonetransform.Keys{Source: []byte("source key"), Target: []byte("target key")}

	err := NewClient(ca.issue(t, APIServerClientName)).PushTransformKeys(t.Context(), addr, "pvc-dst", "job1", keys)
	if err != nil {
		t.Fatalf("push from the apiserver: %v", err)
	}

	got, ok, err := vault.Get("job1")
	if err != nil || !ok || string(got.Source) != "source key" || string(got.Target) != "target key" {
		t.Fatalf("vault holds %q/%q (%v, %v)", got.Source, got.Target, ok, err)
	}

	if vault.Jobs()["job1"] != "pvc-dst" {
		t.Errorf("job's target %q", vault.Jobs()["job1"])
	}

	err = NewClient(ca.issue(t, ServerName)).PushTransformKeys(t.Context(), addr, "pvc-dst", "job2", keys)
	if !errors.Is(err, ErrTransformRefused) {
		t.Fatalf("push from a satellite's certificate: %v, want ErrTransformRefused", err)
	}

	if _, ok, _ := vault.Get("job2"); ok {
		t.Fatal("a satellite's certificate delivered keys")
	}
}

// The apiserver's certificate does not fetch snapshots.
func TestSnapshotsAreServedToSatellitesOnly(t *testing.T) {
	t.Parallel()

	ca := newTestCA(t)
	addr := serveWithVault(t, ca.issue(t, ServerName), clonetransform.NewVault(0))

	_, err := NewClient(ca.issue(t, APIServerClientName)).Fetch(t.Context(), addr, "rd", "snap", 0)
	if err == nil || strings.Contains(err.Error(), "has no snapshot") {
		t.Fatalf("the apiserver's certificate reached the snapshot handler: %v", err)
	}
}

// Without stream TLS keys are not sent.
func TestTransformKeysNeedStreamTLS(t *testing.T) {
	t.Parallel()

	err := NewClient(TLSFiles{}).PushTransformKeys(t.Context(), "127.0.0.1:1", "t", "j", clonetransform.Keys{Target: []byte("k")})
	if !errors.Is(err, ErrStreamDisabled) {
		t.Fatalf("push without TLS: %v, want ErrStreamDisabled", err)
	}
}
