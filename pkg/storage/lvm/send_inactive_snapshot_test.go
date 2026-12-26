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

package lvm_test

import (
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/cozystack/blockstor/pkg/storage"
	"github.com/cozystack/blockstor/pkg/storage/lvm"
)

var errActivate = errors.New("exit status 5: Volume group vg is locked by another process")

const sentSnapshotLV = "pvc-1_snap-1_00000"

func activateSnapshot() string {
	return "lvchange " + strings.Join(lvm.ArgsUdevless("--activate", "y", "--ignoreactivationskip", "vg/"+sentSnapshotLV), " ")
}

func sendFixture() (*storage.FakeExec, *lvm.Thin) {
	fx := storage.NewFakeExec()
	fx.Expect(lvsName(sentSnapshotLV), storage.FakeResponse{Stdout: []byte(sentSnapshotLV + "\n")})

	return fx, lvm.NewThin(lvm.ThinConfig{VolumeGroup: "vg", ThinPool: "thin"}, fx)
}

// LVM leaves a thin snapshot inactive, with no device node. A send that reads
// it as it is gets nothing, and the peer never receives the volume.
func TestThinSendSnapshotActivatesIt(t *testing.T) {
	t.Parallel()

	fx, thin := sendFixture()

	body, err := thin.SendSnapshot(t.Context(), storage.Snapshot{ResourceName: "pvc-1", SnapshotName: "snap-1"})
	if err != nil {
		t.Fatalf("SendSnapshot: %v", err)
	}

	_ = body.Close()

	if !slices.Contains(fx.CommandLines(), activateSnapshot()) {
		t.Fatalf("the snapshot was not activated before the send; ran %q", fx.CommandLines())
	}
}

// A snapshot that cannot be activated fails the send before any byte of it is
// on the wire. It is not ErrNotFound: a peer that hears that from every node
// takes the snapshot for gone and creates a blank volume.
func TestThinSendSnapshotActivationFailureIsAnError(t *testing.T) {
	t.Parallel()

	fx, thin := sendFixture()
	fx.Expect(activateSnapshot(), storage.FakeResponse{Err: errActivate})

	_, err := thin.SendSnapshot(t.Context(), storage.Snapshot{ResourceName: "pvc-1", SnapshotName: "snap-1"})
	if err == nil || errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("SendSnapshot of a snapshot that does not activate: got %v", err)
	}
}
