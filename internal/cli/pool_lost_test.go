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
	"net/http"
	"strings"
	"testing"

	"github.com/cozystack/blockstor/pkg/store"

	"github.com/cozystack/blockstor/internal/cli"
)

type fakeREST struct {
	status        int
	body          string
	method, path  string
	closed        bool
	target        cli.RESTTarget
	storeOpened   bool
	exit          int
	stdout, stder string
}

func (f *fakeREST) Do(_ context.Context, method, path string, _ []byte) (int, []byte, error) {
	f.method, f.path = method, path

	return f.status, []byte(f.body), nil
}

func (f *fakeREST) Close() error {
	f.closed = true

	return nil
}

func runLost(t *testing.T, fake *fakeREST, args ...string) {
	t.Helper()

	var out, errBuf bytes.Buffer

	app := &cli.App{
		Out: &out,
		Err: &errBuf,
		StoreFor: func(context.Context) (store.Store, error) {
			fake.storeOpened = true

			return store.NewInMemory(), nil
		},
		RESTFor: func(_ context.Context, target cli.RESTTarget) (cli.RESTCaller, error) {
			fake.target = target

			return fake, nil
		},
	}

	fake.exit = app.Run(t.Context(), args)
	fake.stdout, fake.stder = out.String(), errBuf.String()
}

// docs/storage-pool-lost.md 3: `blockstor sp lost` calls the REST
// endpoint and opens no store; --controllers and the certificate flags
// pick the apiserver, as in the linstor client.
func TestSPLostCallsTheRESTEndpoint(t *testing.T) {
	t.Parallel()

	fake := &fakeREST{
		status: http.StatusOK,
		body:   `[{"ret_code":1,"message":"storage pool lvm on node n1 declared lost"}]`,
	}

	runLost(t, fake, "sp", "lost", "n1", "lvm", "--controllers", "https://ctl:3371", "--certfile", "c", "--keyfile", "k", "--cafile", "a")

	if fake.exit != 0 || fake.method != http.MethodDelete || fake.path != "/v1/nodes/n1/storage-pools/lvm/lost" {
		t.Fatalf("exit %d, %s %s, stderr %q", fake.exit, fake.method, fake.path, fake.stder)
	}

	if fake.storeOpened || !fake.closed {
		t.Errorf("store opened %v, caller closed %v", fake.storeOpened, fake.closed)
	}

	want := cli.RESTTarget{Controllers: "https://ctl:3371", CertFile: "c", KeyFile: "k", CAFile: "a"}
	if fake.target != want {
		t.Errorf("target %+v", fake.target)
	}

	if !strings.Contains(fake.stdout, "SUCCESS:\n    storage pool lvm on node n1 declared lost") {
		t.Errorf("stdout %q", fake.stdout)
	}

	if strings.Contains(fake.stder, "ignored") {
		t.Errorf("--controllers reported ignored: %q", fake.stder)
	}
}

// A refusal is an API failure: exit 10 with the reason printed.
func TestSPLostRefusalFails(t *testing.T) {
	t.Parallel()

	fake := &fakeREST{
		status: http.StatusConflict,
		body:   `[{"ret_code":-4611686018426076187,"message":"not declared lost","cause":"the backing is there","correction":"use sp d"}]`,
	}

	runLost(t, fake, "sp", "lost", "n1", "lvm")

	if fake.exit != 10 {
		t.Fatalf("exit %d", fake.exit)
	}

	for _, part := range []string{"ERROR:\n    not declared lost", "Cause:\n    the backing is there", "Correction:\n    use sp d"} {
		if !strings.Contains(fake.stdout, part) {
			t.Errorf("stdout %q lacks %q", fake.stdout, part)
		}
	}

	// An error entry fails the command even under a 200.
	fake = &fakeREST{status: http.StatusOK, body: `[{"ret_code":-4611686018426076187,"message":"no"}]`}
	runLost(t, fake, "sp", "lost", "n1", "lvm")

	if fake.exit != 10 {
		t.Fatalf("error entry under 200: exit %d", fake.exit)
	}

	// An error status fails it even without an error entry.
	fake = &fakeREST{status: http.StatusInternalServerError, body: `[]`}
	runLost(t, fake, "sp", "lost", "n1", "lvm")

	if fake.exit != 10 {
		t.Fatalf("HTTP 500: exit %d", fake.exit)
	}

	fake = &fakeREST{status: http.StatusOK}
	runLost(t, fake, "sp", "lost", "n1")

	if fake.exit != 2 || fake.method != "" {
		t.Fatalf("one argument: exit %d, called %q", fake.exit, fake.method)
	}
}
