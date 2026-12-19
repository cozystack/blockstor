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

	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/poollost"

	"github.com/cozystack/blockstor/internal/cli/command"
)

// errLostRefused is returned when the controller refused the request.
var errLostRefused = errors.New("storage pool not declared lost")

// ErrNoIdentity is returned when the invocation was not wired with a way
// to learn the caller's Kubernetes username.
var ErrNoIdentity = errors.New("this command names its caller, and this client was built without a way to learn who that is")

// cmdStoragePoolLost declares the storage of a pool lost.
const cmdStoragePoolLost = "storage-pool lost"

// storagePoolLost declares the storage of a pool lost
// (docs/storage-pool-lost.md 3): it writes the request on the pool's
// StoragePool for the caller's Kubernetes username, waits for the
// controller's answer, and prints it as the REST call gives it. A
// refusal fails the command.
func storagePoolLost(ctx context.Context, run *runContext) error {
	const wantArgs = 2

	if len(run.Flags.Positionals) < wantArgs {
		return fmt.Errorf("%w: storage-pool lost needs a node and a pool name", command.ErrUsage)
	}

	if run.WhoAmI == nil {
		return ErrNoIdentity
	}

	node, pool := run.Flags.Positionals[0], run.Flags.Positionals[1]

	requester, err := run.WhoAmI(ctx)
	if err != nil {
		return fmt.Errorf("learn who you are from the Kubernetes API: %w", err)
	}

	answer, sp, err := poollost.Request(ctx, run.Store, node, pool, requester, run.LostWait)
	if err != nil {
		return fmt.Errorf("storage-pool lost %s %s: %w", node, pool, err)
	}

	rc, refused := poollost.APICallRc(sp.NodeName, sp.StoragePoolName, answer)

	err = writeAPICallRcs(run.Out, run.Flags.Machine, []apiv1.APICallRc{rc})
	if err != nil {
		return err
	}

	if refused {
		return errLostRefused
	}

	return nil
}

// writeAPICallRcs prints the answer: the list as the REST call gives it
// with -o json, else one block per entry.
func writeAPICallRcs(out io.Writer, machine bool, answers []apiv1.APICallRc) error {
	if machine {
		body, err := json.Marshal(answers)
		if err != nil {
			return fmt.Errorf("encode: %w", err)
		}

		_, err = out.Write(append(body, '\n'))
		if err != nil {
			return fmt.Errorf("write: %w", err)
		}

		return nil
	}

	for i := range answers {
		writeAPICallRc(out, &answers[i])
	}

	return nil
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
