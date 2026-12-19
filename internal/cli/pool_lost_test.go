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

package cli_test

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/poollost"
	"github.com/cozystack/blockstor/pkg/poollost/poollosttest"
	"github.com/cozystack/blockstor/pkg/store"

	"github.com/cozystack/blockstor/internal/cli"
)

// lostCLI is the in-memory store with the ONLINE node n1 and its LVM
// pool lvm, and the controller deciding the requests on it, with the
// satellite answering probes with backingPresent.
func lostCLI(t *testing.T, backingPresent bool) *store.InMemory {
	t.Helper()

	st := store.NewInMemory()
	ctx := t.Context()

	if err := st.Nodes().Create(ctx, &apiv1.Node{Name: "n1"}); err != nil {
		t.Fatal(err)
	}

	if err := st.Nodes().SetConnectionStatus(ctx, "n1", apiv1.NodeTypeOnline); err != nil {
		t.Fatal(err)
	}

	if err := st.StoragePools().Create(ctx, &apiv1.StoragePool{
		NodeName: "n1", StoragePoolName: "lvm", ProviderKind: apiv1.StoragePoolKindLVM,
	}); err != nil {
		t.Fatal(err)
	}

	st.SetPoolProber(func(_ apiv1.StoragePool, token string) *apiv1.PoolProbe {
		return &apiv1.PoolProbe{Token: token, ObservedAt: time.Now(), BackingPresent: backingPresent}
	})

	poollosttest.Serve(t, &poollost.Decider{Store: st, ProbeWait: time.Second})

	return st
}

type lostRun struct {
	exit           int
	stdout, stderr string
}

func runLost(t *testing.T, st store.Store, whoAmI func(context.Context) (string, error), args ...string) lostRun {
	t.Helper()

	var out, errBuf bytes.Buffer

	app := &cli.App{
		Out:      &out,
		Err:      &errBuf,
		StoreFor: func(context.Context) (store.Store, error) { return st, nil },
		WhoAmI:   whoAmI,
		LostWait: 10 * time.Second,
	}

	exit := app.Run(t.Context(), args)

	return lostRun{exit: exit, stdout: out.String(), stderr: errBuf.String()}
}

func alice(context.Context) (string, error) { return "alice", nil }

// docs/storage-pool-lost.md 3: `blockstor sp lost` writes the request on
// the StoragePool for the caller's Kubernetes username, and prints the
// controller's answer as the REST call gives it.
func TestSPLostWritesTheRequestOnTheCRD(t *testing.T) {
	t.Parallel()

	st := lostCLI(t, false)

	run := runLost(t, st, alice, "sp", "lost", "n1", "lvm")
	if run.exit != 0 || !strings.Contains(run.stdout, "SUCCESS:\n    storage pool lvm on node n1 declared lost\n") ||
		!strings.Contains(run.stdout, "Details:\n    no replica uses the pool") {
		t.Fatalf("exit %d, stdout %q, stderr %q", run.exit, run.stdout, run.stderr)
	}

	sp, err := st.StoragePools().Get(t.Context(), "n1", "lvm")
	if err != nil {
		t.Fatal(err)
	}

	if sp.LostRequest == nil || sp.LostRequest.Requester != "alice" || sp.Lost == nil || sp.Lost.Requester != "alice" {
		t.Fatalf("request %+v, record %+v", sp.LostRequest, sp.Lost)
	}

	// A second call answers at once that the pool is lost already.
	run = runLost(t, st, alice, "sp", "lost", "n1", "lvm", "-o", "json")

	var rcs []apiv1.APICallRc
	if err := json.Unmarshal([]byte(run.stdout), &rcs); err != nil || run.exit != 0 || len(rcs) != 1 ||
		!strings.Contains(rcs[0].Message, "is lost already") || !strings.Contains(rcs[0].Message, "by alice") {
		t.Fatalf("second call: exit %d, stdout %q, %v", run.exit, run.stdout, err)
	}
}

// A refusal is an API failure: exit 10 with the controller's reason, its
// cause and its correction, and nothing recorded.
func TestSPLostRefusalFails(t *testing.T) {
	t.Parallel()

	st := lostCLI(t, true)

	run := runLost(t, st, alice, "sp", "lost", "n1", "lvm")
	if run.exit != 10 {
		t.Fatalf("exit %d, stdout %q", run.exit, run.stdout)
	}

	for _, part := range []string{
		"ERROR:\n    storage pool lvm on node n1 is not declared lost: the backing of n1/lvm is there",
		"Cause:\n    the satellite's probe found the VG",
		"Correction:\n    a pool whose storage is there is not lost",
	} {
		if !strings.Contains(run.stdout, part) {
			t.Errorf("stdout %q lacks %q", run.stdout, part)
		}
	}

	if sp, _ := st.StoragePools().Get(t.Context(), "n1", "lvm"); sp.Lost != nil {
		t.Fatalf("a refused request recorded %+v", sp.Lost)
	}
}

// The command needs a node and a pool, and the caller's name.
func TestSPLostNeedsItsArgumentsAndTheCaller(t *testing.T) {
	t.Parallel()

	st := lostCLI(t, false)

	if run := runLost(t, st, alice, "sp", "lost", "n1"); run.exit != 2 {
		t.Fatalf("one argument: exit %d", run.exit)
	}

	run := runLost(t, st, nil, "sp", "lost", "n1", "lvm")
	if run.exit == 0 || !strings.Contains(run.stderr, "names its caller") {
		t.Fatalf("no identity: exit %d, stderr %q", run.exit, run.stderr)
	}

	if sp, _ := st.StoragePools().Get(t.Context(), "n1", "lvm"); sp.LostRequest != nil {
		t.Fatalf("a call that could not name its caller wrote %+v", sp.LostRequest)
	}
}
