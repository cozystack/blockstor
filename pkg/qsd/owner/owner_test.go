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

package owner_test

import (
	"testing"

	"github.com/cockroachdb/errors"

	"github.com/cozystack/blockstor/pkg/qsd/owner"
)

// Two holders of one volume are impossible, even in one process: the
// lock belongs to the open file. Released, it can be taken again.
func TestOneHolder(t *testing.T) {
	t.Parallel()

	dir := owner.In(t.TempDir())

	first, err := dir.TryLock("pvc-1_00000")
	if err != nil {
		t.Fatal(err)
	}

	_, err = dir.TryLock("pvc-1_00000")
	if !errors.Is(err, owner.ErrHeld) {
		t.Fatalf("second holder: %v", err)
	}

	other, err := dir.TryLock("pvc-2_00000")
	if err != nil {
		t.Fatalf("another volume: %v", err)
	}

	_ = other.Close()

	err = first.Close()
	if err != nil {
		t.Fatal(err)
	}

	again, err := dir.TryLock("pvc-1_00000")
	if err != nil {
		t.Fatalf("after the release: %v", err)
	}

	_ = again.Close()

	_, err = dir.TryLock("../x")
	if !errors.Is(err, owner.ErrBadName) {
		t.Fatalf("bad name: %v", err)
	}
}
