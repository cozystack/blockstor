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

package cli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"

	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"

	"github.com/cozystack/blockstor/internal/cli/command"
)

// RESTCaller sends one request to the REST apiserver. The commands that
// need a check only the apiserver can make use it, and so do the
// snapshot verbs on a definition in a shared qcow2 pool, whose take and
// restore live behind the REST door alone; every other command reads
// and writes the CRDs directly.
type RESTCaller interface {
	// Do sends method on path with body, a JSON document or nil, and
	// returns the status and the answer.
	Do(ctx context.Context, method, path string, body []byte) (int, []byte, error)
	// Close releases the connection, such as a port-forward.
	Close() error
}

// RESTTarget is how the operator pointed the client at the apiserver:
// --controllers with the client certificate flags, as the linstor
// client takes them. Empty fields leave the choice to RESTFor.
type RESTTarget struct {
	Controllers string
	CertFile    string
	KeyFile     string
	CAFile      string
}

// ErrNoREST is returned when the invocation was not wired with a way to
// reach the REST apiserver.
var ErrNoREST = errors.New("this command calls the REST apiserver, and this client was built without a way to reach it")

// errLostRefused carries the apiserver's refusal of sp lost.
var errLostRefused = errors.New("storage pool not declared lost")

// cmdStoragePoolLost calls the REST apiserver instead of the CRDs: the
// checks of docs/storage-pool-lost.md 4.4 need fresh answers from the
// satellites and live in one place.
const cmdStoragePoolLost = "storage-pool lost"

// restOnly names the commands that open no store: they reach the cluster
// through the REST apiserver only.
//
//nolint:gochecknoglobals // a fixed, tiny set matched in one place
var restOnly = map[string]bool{
	cmdStoragePoolLost: true,
}

func restTargetOf(flags *flagSet) RESTTarget {
	return RESTTarget{
		Controllers: flags.Values["controllers"],
		CertFile:    flags.Values["certfile"],
		KeyFile:     flags.Values["keyfile"],
		CAFile:      flags.Values["cafile"],
	}
}

// storagePoolLost declares the storage of a pool lost
// (docs/storage-pool-lost.md): DELETE /v1/nodes/{node}/storage-pools/{pool}/lost.
func storagePoolLost(ctx context.Context, run *runContext) error {
	const wantArgs = 2

	if len(run.Flags.Positionals) < wantArgs {
		return fmt.Errorf("%w: storage-pool lost needs a node and a pool name", command.ErrUsage)
	}

	if run.REST == nil {
		return ErrNoREST
	}

	node, pool := run.Flags.Positionals[0], run.Flags.Positionals[1]

	caller, err := run.REST(ctx)
	if err != nil {
		return fmt.Errorf("reach the REST apiserver: %w", err)
	}

	defer func() { _ = caller.Close() }()

	path := "/v1/nodes/" + url.PathEscape(node) + "/storage-pools/" + url.PathEscape(pool) + "/lost"

	status, body, err := caller.Do(ctx, http.MethodDelete, path, nil)
	if err != nil {
		return fmt.Errorf("storage-pool lost %s %s: %w", node, pool, err)
	}

	return writeAPICallRcs(run.Out, run.Flags.Machine, status, body, errLostRefused)
}

// writeAPICallRcs prints the apiserver's answer: the list as it came with
// -o json, else one block per entry. An error entry or an error status
// fails the command with refused.
func writeAPICallRcs(out io.Writer, machine bool, status int, body []byte, refused error) error {
	answers, decodeErr := decodeAPICallRcs(body)

	if machine {
		_, err := out.Write(append(body, '\n'))
		if err != nil {
			return fmt.Errorf("write: %w", err)
		}
	} else if decodeErr == nil {
		for i := range answers {
			writeAPICallRc(out, &answers[i])
		}
	}

	if decodeErr != nil {
		return fmt.Errorf("%w: HTTP %d: %s", refused, status, body)
	}

	failed := status >= http.StatusBadRequest

	for i := range answers {
		failed = failed || answers[i].RetCode&apiv1.APICallRcMaskError == apiv1.APICallRcMaskError
	}

	if failed {
		return fmt.Errorf("%w: HTTP %d", refused, status)
	}

	return nil
}

// decodeAPICallRcs reads an answer: the ApiCallRc list most endpoints
// send, or the object of a started clone, whose messages are the list.
func decodeAPICallRcs(body []byte) ([]apiv1.APICallRc, error) {
	var answers []apiv1.APICallRc

	err := json.Unmarshal(body, &answers)
	if err == nil {
		return answers, nil
	}

	var started struct {
		Messages *[]apiv1.APICallRc `json:"messages"`
	}

	if json.Unmarshal(body, &started) != nil || started.Messages == nil {
		return nil, fmt.Errorf("decode the answer: %w", err)
	}

	return *started.Messages, nil
}

func writeAPICallRc(out io.Writer, answer *apiv1.APICallRc) {
	label := "SUCCESS"
	if answer.RetCode&apiv1.APICallRcMaskError == apiv1.APICallRcMaskError {
		label = "ERROR"
	}

	fmt.Fprintf(out, "%s:\n    %s\n", label, answer.Message)

	for _, part := range []struct{ name, text string }{
		{"Cause", answer.Cause}, {"Details", answer.Details}, {"Correction", answer.Correc},
	} {
		if part.text != "" {
			fmt.Fprintf(out, "%s:\n    %s\n", part.name, part.text)
		}
	}
}
