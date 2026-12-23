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

package storage

import (
	"io"
	"os/exec"
	"strings"
	"sync"

	"github.com/cockroachdb/errors"
)

// ProcessReader adapts a streaming child process's stdout into an
// io.ReadCloser that surfaces the process's exit status. A plain stdout
// pipe reaches EOF when the child closes it, which is indistinguishable
// from a successful completion unless the caller waits for the process.
// Snapshot senders must not let a failed `zfs send` / `dd` look like a
// complete stream.
type ProcessReader struct {
	cmd    *exec.Cmd
	stdout io.ReadCloser
	stderr processStderr

	once    sync.Once
	waitErr error
}

// StartProcessReader starts cmd, streams its stdout and captures bounded
// diagnostics from stderr for commands without a stderr writer.
func StartProcessReader(cmd *exec.Cmd) (*ProcessReader, error) {
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, errors.Wrap(err, "open snapshot sender stdout")
	}

	reader := &ProcessReader{cmd: cmd, stdout: stdout}
	if cmd.Stderr == nil {
		cmd.Stderr = &reader.stderr
	}

	err = cmd.Start()
	if err != nil {
		return nil, errors.Wrap(err, "start snapshot sender process")
	}

	return reader, nil
}

// Read forwards stdout. On EOF it reaps the child and returns the child's
// exit error, if any, so a truncated/failed sender is not reported as a
// clean end of stream.
func (r *ProcessReader) Read(p []byte) (int, error) {
	n, err := r.stdout.Read(p)
	if err == io.EOF {
		r.wait()

		if r.waitErr != nil {
			message := strings.TrimSpace(string(r.stderr.data[:r.stderr.used]))
			if message != "" {
				return n, errors.Wrapf(r.waitErr, "snapshot sender process failed: %s", message)
			}

			return n, errors.Wrap(r.waitErr, "snapshot sender process failed")
		}
	}

	return n, err //nolint:wrapcheck // io contract preserves err shape
}

// Close terminates the child if it is still running and reaps it. It is
// safe after Read has already reaped a normally exited child.
func (r *ProcessReader) Close() error {
	_ = r.stdout.Close()

	if r.cmd.Process != nil {
		_ = r.cmd.Process.Kill()
	}

	r.wait()

	return nil
}

func (r *ProcessReader) wait() {
	r.once.Do(func() {
		r.waitErr = r.cmd.Wait()
	})
}

const maxProcessStderr = 4096

// processStderr drains all writes and retains only the prefix.
type processStderr struct {
	data [maxProcessStderr]byte
	used int
}

func (s *processStderr) Write(p []byte) (int, error) {
	s.used += copy(s.data[s.used:], p)

	return len(p), nil
}
