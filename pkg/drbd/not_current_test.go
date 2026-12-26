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

package drbd_test

import (
	"slices"
	"strings"
	"testing"

	"github.com/cozystack/blockstor/pkg/drbd"
	"github.com/cozystack/blockstor/pkg/storage"
)

func TestKernelStatusNotCurrent(t *testing.T) {
	t.Parallel()

	const (
		upToDate = `{"volume":0,"disk-state":"UpToDate","quorum":true}`
		n2       = `{"name":"n2","connection-state":"Connected","peer_devices":[{"volume":0,"replication-state":"Established"}]}`
	)

	n3 := func(conn, repl string) string {
		return `{"name":"N3","connection-state":"` + conn + `","peer_devices":[{"volume":0,"replication-state":"` + repl + `"}]}`
	}

	for name, tc := range map[string]struct {
		device, connections string
		peers               []string
		want                string
	}{
		"in sync":                    {upToDate, n2 + "," + n3("Connected", "Established"), []string{"n2", "n3"}, ""},
		"source of a peer's resync":  {upToDate, n2 + "," + n3("Connected", "SyncSource"), []string{"n2", "n3"}, ""},
		"single replica":             {upToDate, "", nil, ""},
		"no quorum reported":         {`{"volume":0,"disk-state":"UpToDate"}`, n2, []string{"n2"}, ""},
		"a peer outside the take":    {upToDate, n2 + "," + n3("Connecting", "Off"), []string{"n2"}, ""},
		"outside peer, handshake":    {upToDate, n2 + "," + n3("Connected", "Off"), []string{"n2"}, "volume 0 is Off"},
		"outside peer has more data": {upToDate, n2 + "," + n3("Connected", "WFBitMapT"), []string{"n2"}, "WFBitMapT"},
		"cut off, still UpToDate":    {`{"volume":0,"disk-state":"UpToDate","quorum":false}`, n2, []string{"n2"}, "no quorum"},
		"peer not connected":         {upToDate, n2 + "," + n3("Connecting", "Off"), []string{"n2", "n3"}, "'N3' is Connecting"},
		"handshake not over":         {upToDate, n2 + "," + n3("Connected", "Off"), []string{"n2", "n3"}, "volume 0 is Off"},
		"about to become the target": {upToDate, n2 + "," + n3("Connected", "WFBitMapT"), []string{"n2", "n3"}, "WFBitMapT"},
		"peer unknown to the kernel": {upToDate, n2, []string{"n2", "n3"}, "no connection to node 'n3'"},
		"resync target":              {`{"volume":0,"disk-state":"Inconsistent"}`, n2, []string{"n2"}, "Inconsistent"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			res := kernelStatus(t, `[{"name":"pvc-1","devices":[`+tc.device+`],"connections":[`+tc.connections+`]}]`)

			got := res[0].NotCurrent(tc.peers)
			if (tc.want == "") != (got == "") || !strings.Contains(got, tc.want) {
				t.Errorf("NotCurrent = %q, want %q", got, tc.want)
			}
		})
	}
}

// TestDataPeersWithoutQuorum: only a resource that does not enforce quorum
// has peers whose absence the quorum flag does not answer for, and a peer
// configured without a disk is not one of them.
func TestDataPeersWithoutQuorum(t *testing.T) {
	t.Parallel()

	const connections = `"connections":[` +
		`{"net":{"_name":"n2"},"volumes":[{"volume_nr":0,"disk":{"bitmap":true}}]},` +
		`{"net":{"_name":"n3"},"volumes":[{"volume_nr":0,"disk":{"bitmap":false}}]},` +
		`{"net":{"_name":"n4"},"volumes":[{"volume_nr":0,"disk":{}}]}]`

	for quorum, want := range map[string][]string{"majority": nil, "off": {"n2", "n4"}} {
		fx := storage.NewFakeExec()
		fx.Expect("drbdsetup show pvc-1 --json", storage.FakeResponse{
			Stdout: []byte(`[{"resource":"pvc-1","options":{"quorum":"` + quorum + `"},` + connections + `}]`),
		})

		got, err := drbd.NewAdm(fx).DataPeersWithoutQuorum(t.Context(), "pvc-1")
		if err != nil {
			t.Fatal(err)
		}

		if !slices.Equal(got, want) {
			t.Errorf("quorum %s: peers = %v, want %v", quorum, got, want)
		}
	}
}
