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

// Package layer is the model of the frozen layers of shared qcow2 volumes
// (docs/shared-lun-snapshots.md): names and tags (S4), direct dependants
// and holders (S14), the two-phase removal and the reference check (S22),
// and the guard on writable layers (S5). It runs no command.
package layer

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"io"
	"strings"
)

const (
	// idBytes is the size of a layer id: 8 hex digits.
	idBytes = 4
	// LVPrefix starts the name of every LV this phase creates.
	LVPrefix = "bsl_"
	// BackingPrefix starts the backing string written into a header
	// (S4). No QEMU protocol resolves it, so an image opened without an
	// explicit backing fails instead of following its header.
	BackingPrefix = "blockstor-layer:"
)

// NewID returns a random layer id, 8 hex digits, read from r; nil means
// crypto/rand.
func NewID(r io.Reader) (string, error) {
	if r == nil {
		r = rand.Reader
	}

	buf := make([]byte, idBytes)

	_, err := io.ReadFull(r, buf)
	if err != nil {
		return "", fmt.Errorf("layer id: %w", err)
	}

	return hex.EncodeToString(buf), nil
}

// LVName is the name of the LV of a new top or layer: bsl_<id>.
func LVName(id string) string { return LVPrefix + id }

// ObjectName is the SharedLayer's name: <space>.<id>.
func ObjectName(spaceID, id string) string { return spaceID + "." + id }

// SplitObjectName returns the space and the id of a SharedLayer's name.
func SplitObjectName(name string) (string, string, bool) {
	i := strings.LastIndexByte(name, '.')
	if i <= 0 || i == len(name)-1 {
		return "", "", false
	}

	return name[:i], name[i+1:], true
}

// Backing is the backing string of the layer id.
func Backing(id string) string { return BackingPrefix + id }

// NodeNames are the block graph's node names of a layer (S4): they derive
// from the id, so they stay valid when a top is frozen.
func NodeNames(id string) (string, string) { return "proto-" + id, "fmt-" + id }
