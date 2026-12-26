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

package zfs_test

import (
	"testing"

	"github.com/cozystack/blockstor/pkg/storage"
	"github.com/cozystack/blockstor/pkg/storage/zfs"
)

// A restore that stopped after `zfs clone` or `zfs recv` is told from a zvol
// that was there before it.
func TestRestoreUnfinished(t *testing.T) {
	t.Parallel()

	const (
		target   = "tank/pvc-clone_00000"
		snapshot = "tank/pvc-src_00000@snap-1"
	)

	for name, tc := range map[string]struct {
		thin                             bool
		received, origin, refreservation string
		want                             bool
	}{
		"clone without the space guarantee": {origin: snapshot, refreservation: "none", want: true},
		"clone with it":                     {origin: snapshot, refreservation: "1048576"},
		"thin clone, one step":              {thin: true, origin: snapshot, refreservation: "none"},
		"clone of another snapshot":         {origin: "tank/pvc-src_00000@snap-2", refreservation: "none"},
		"blank zvol":                        {origin: "-", refreservation: "none"},
		"receive not cleaned up":            {received: "snap-1", origin: "-", refreservation: "none", want: true},
		"thin receive not cleaned up":       {thin: true, received: "snap-1", origin: "-", want: true},
		"receive of another snapshot":       {received: "snap-2", origin: "-", refreservation: "none"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			fx := storage.NewFakeExec()
			answer := func(cmd, out string) { fx.Expect(cmd, storage.FakeResponse{Stdout: []byte(out + "\n")}) }
			answer("zfs get -H -o value -s local blockstor:received_snapshot "+target, tc.received)
			answer("zfs get -H -o value origin "+target, tc.origin)
			answer("zfs list -H -o name "+snapshot, snapshot)
			answer("zfs get -Hp -o value volsize "+target, "1048576")
			answer("zfs get -Hp -o value refreservation "+target, tc.refreservation)

			prov := zfs.NewProvider(zfs.Config{Pool: "tank", Thin: tc.thin}, fx)

			got, err := prov.RestoreUnfinished(t.Context(), storage.Volume{ResourceName: "pvc-clone"},
				storage.Snapshot{ResourceName: "pvc-src", SnapshotName: "snap-1"})
			if err != nil || got != tc.want {
				t.Errorf("RestoreUnfinished = %v, %v; want %v", got, err, tc.want)
			}
		})
	}
}
