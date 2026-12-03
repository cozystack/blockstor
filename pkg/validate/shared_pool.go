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

package validate

import (
	"errors"
	"fmt"
	"regexp"

	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
)

// ErrExternalLocking refuses LINSTOR's external_locking flag. It tells
// LINSTOR that something outside it (cLVM, lvmlockd) arbitrates access
// to a shared VG. blockstor arbitrates itself and has no such mode, so
// accepting the flag would promise one (docs/shared-lun.md, D6).
var ErrExternalLocking = errors.New(
	"external_locking is not supported: blockstor arbitrates shared storage itself and has no external lock manager mode")

// ErrSharedQcow2NotServed refuses the qcow2 kind of a shared pool: this
// release serves thick volumes on a shared LUN only; qcow2 over a shared
// LUN comes with its own design.
var ErrSharedQcow2NotServed = errors.New("provider kind " + apiv1.StoragePoolKindSharedLVMQcow2 +
	" (qcow2 volumes on a shared LUN) is not served yet; use " + apiv1.StoragePoolKindSharedLVM + " for thick volumes")

// SharedPoolKindServed refuses the shared pool kinds this release does
// not serve.
func SharedPoolKindServed(kind string) error {
	if kind == apiv1.StoragePoolKindSharedLVMQcow2 {
		return ErrSharedQcow2NotServed
	}

	return nil
}

// ErrSharedSpaceID refuses a shared pool kind without a usable space id.
var ErrSharedSpaceID = errors.New("invalid shared space id")

// MaxSharedSpaceIDLen is the longest shared space id. The id is the name
// of the SharedSpace object and the name part of the node property that
// becomes a topology key, so it has to fit a label key's name part.
const MaxSharedSpaceIDLen = 63

// sharedSpaceIDPattern is the CRD's pattern for a shared space id: a
// cluster-scoped object name that is also a label key's name part.
var sharedSpaceIDPattern = regexp.MustCompile(`^[a-z0-9]([-a-z0-9.]*[a-z0-9])?$`)

// StoragePoolCreate checks the shared-storage invariants of a pool about
// to be created, on every door that creates one (REST and the native
// CLI); the StoragePool CRD carries the same rules for kubectl.
//
//   - external_locking is refused on every kind;
//   - the qcow2 kind is not served (SharedPoolKindServed);
//   - the shared kinds require a shared space id that can name a
//     SharedSpace.
//
// An old kind with a sharedSpaceID is left alone: there the id is an
// anti-affinity label and may be any string.
func StoragePoolCreate(kind, sharedSpaceID string, externalLocking bool) error {
	if externalLocking {
		return ErrExternalLocking
	}

	if !apiv1.IsSharedPoolKind(kind) {
		return nil
	}

	err := SharedPoolKindServed(kind)
	if err != nil {
		return err
	}

	if sharedSpaceID == "" {
		return fmt.Errorf("%w: provider kind %s requires a shared space (shared_space)", ErrSharedSpaceID, kind)
	}

	if len(sharedSpaceID) > MaxSharedSpaceIDLen || !sharedSpaceIDPattern.MatchString(sharedSpaceID) {
		return fmt.Errorf("%w: %q must be at most %d lowercase alphanumeric characters, '-' or '.', starting and ending alphanumeric",
			ErrSharedSpaceID, sharedSpaceID, MaxSharedSpaceIDLen)
	}

	return nil
}
