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
	"runtime"
	"strings"
	"testing"
)

// TestProcessReaderSurfacesSenderExitError proves a failed streaming child
// is not reported as a clean EOF. Snapshot senders must fail the receive
// when `zfs send` / `dd` exits non-zero after writing partial bytes.
func TestProcessReaderSurfacesSenderExitError(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("requires a POSIX shell")
	}

	const diagnostic = "sender I/O error"

	stderr := diagnostic + strings.Repeat("x", maxProcessStderr) + "discarded suffix"
	cmd := exec.CommandContext(t.Context(), "sh", "-c", `printf partial; printf '%s' "$1" >&2; exit 7`, "snapshot-sender", stderr)

	reader, err := StartProcessReader(cmd)
	if err != nil {
		t.Fatalf("StartProcessReader: %v", err)
	}

	defer reader.Close()

	data, err := io.ReadAll(reader)
	if err == nil {
		t.Fatal("expected the child's exit error, got clean EOF")
	}

	if string(data) != "partial" {
		t.Fatalf("read %q, want partial bytes before the error", data)
	}

	if !strings.Contains(err.Error(), "snapshot sender process failed") {
		t.Fatalf("error %q does not identify the sender failure", err)
	}

	if !strings.Contains(err.Error(), diagnostic) || strings.Contains(err.Error(), "discarded suffix") {
		t.Fatal("sender failure did not report the bounded stderr prefix")
	}
}

// TestProcessReaderCleanEOFOnSuccess proves a successful child still
// reaches ordinary EOF.
func TestProcessReaderCleanEOFOnSuccess(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("requires a POSIX shell")
	}

	cmd := exec.CommandContext(t.Context(), "sh", "-c", "printf ok; printf warning >&2")

	reader, err := StartProcessReader(cmd)
	if err != nil {
		t.Fatalf("StartProcessReader: %v", err)
	}

	defer reader.Close()

	data, err := io.ReadAll(reader)
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}

	if string(data) != "ok" {
		t.Fatalf("read %q, want ok", data)
	}
}
