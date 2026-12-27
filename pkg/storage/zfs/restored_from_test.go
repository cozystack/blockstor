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
func TestRestoredFrom(t *testing.T) {
	t.Parallel()

	const (
		target   = "tank/pvc-clone_00000"
		snapshot = "tank/pvc-src_00000@snap-1"
	)

	for name, tc := range map[string]struct {
		received, unfinished, origin string
		want                         bool
	}{
		"clone":                       {origin: snapshot, want: true},
		"clone of another snapshot":   {origin: "tank/pvc-src_00000@snap-2"},
		"blank zvol":                  {origin: "-"},
		"receive":                     {received: "pvc-src:snap-1", origin: "-", want: true},
		"receive of another snapshot": {received: "pvc-src:snap-2", origin: "-"},
		"unfinished receive by an older satellite":      {unfinished: "snap-1", origin: "-", want: true},
		"unfinished receive of another by an older one": {unfinished: "snap-2", origin: "-"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			fx := storage.NewFakeExec()
			answer := func(cmd, out string) { fx.Expect(cmd, storage.FakeResponse{Stdout: []byte(out + "\n")}) }
			answer("zfs get -H -o value -s local blockstor:restored_from "+target, tc.received)
			answer("zfs get -H -o value -s local blockstor:received_snapshot "+target, tc.unfinished)
			answer("zfs get -H -o value origin "+target, tc.origin)
			answer("zfs list -H -o name "+snapshot, snapshot)

			prov := zfs.NewProvider(zfs.Config{Pool: "tank"}, fx)

			got, err := prov.RestoredFrom(t.Context(), storage.Volume{ResourceName: "pvc-clone"},
				storage.Snapshot{ResourceName: "pvc-src", SnapshotName: "snap-1"})
			if err != nil || got != tc.want {
				t.Errorf("RestoredFrom = %v, %v; want %v", got, err, tc.want)
			}
		})
	}
}
