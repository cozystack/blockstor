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

package daemon

import (
	"os"
	"os/exec"

	"github.com/cockroachdb/errors"
)

// DefaultBinary is the storage daemon of the QSD image.
const DefaultBinary = "qemu-storage-daemon"

const logFileMode = 0o600

// Command is one process to launch.
type Command struct {
	Path string
	Args []string
	// Env is added to the launcher's own environment.
	Env []string
	// LogFile receives stdout and stderr, appended.
	LogFile string
}

// Process is a launched daemon.
type Process interface {
	Pid() int
	// Wait blocks until the process exits and returns how it exited.
	// It is called exactly once.
	Wait() error
	Signal(sig os.Signal) error
}

// Launcher starts processes; tests replace it.
type Launcher interface {
	Launch(cmd *Command) (Process, error)
}

// ExecLauncher starts real processes with os/exec. The process is not
// tied to any context: a daemon outlives the call that started it.
type ExecLauncher struct{}

type execProcess struct {
	cmd *exec.Cmd
	log *os.File
}

// Launch starts cmd.
func (ExecLauncher) Launch(cmd *Command) (Process, error) {
	logFile, err := os.OpenFile(cmd.LogFile, os.O_CREATE|os.O_WRONLY|os.O_APPEND, logFileMode)
	if err != nil {
		return nil, errors.Wrap(err, "qsd: open log")
	}

	proc := exec.Command(cmd.Path, cmd.Args...) //nolint:gosec,noctx // the daemon must outlive any request context.
	proc.Env = append(os.Environ(), cmd.Env...)
	proc.Stdout = logFile
	proc.Stderr = logFile

	err = proc.Start()
	if err != nil {
		_ = logFile.Close()

		return nil, errors.Wrapf(err, "qsd: start %s", cmd.Path)
	}

	return &execProcess{cmd: proc, log: logFile}, nil
}

func (p *execProcess) Pid() int { return p.cmd.Process.Pid }

func (p *execProcess) Wait() error {
	err := p.cmd.Wait()
	_ = p.log.Close()

	if err != nil {
		return errors.Wrap(err, "qsd: daemon exited")
	}

	return nil
}

func (p *execProcess) Signal(sig os.Signal) error {
	err := p.cmd.Process.Signal(sig)
	if err != nil {
		return errors.Wrap(err, "qsd: signal daemon")
	}

	return nil
}
