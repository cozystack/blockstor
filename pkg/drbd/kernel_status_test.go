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
	"errors"
	"fmt"
	"slices"
	"testing"

	"github.com/cozystack/blockstor/pkg/drbd"
	"github.com/cozystack/blockstor/pkg/storage"
)

const kernelStatusKey = "drbdsetup status --json"

// errExit10 is drbdsetup's exit on a kernel with no resource.
var errExit10 = errors.New("exit status 10")

// kernelStatusSample is `drbdsetup status --json` of three resources in
// the shapes the workarounds look for, field spelling as drbd-utils 9.36
// prints it.
const kernelStatusSample = `[
{"name":"pvc-idle","node-id":0,"role":"Primary","suspended":false,"force-io-failures":false,
 "devices":[{"volume":0,"minor":1000,"disk-state":"UpToDate","client":false,"open":false,"quorum":true}],
 "connections":[]},
{"name":"pvc-stall","node-id":2,"role":"Secondary","suspended":false,"force-io-failures":false,
 "devices":[{"volume":0,"minor":1001,"disk-state":"Inconsistent","client":false,"open":false,"quorum":true}],
 "connections":[
  {"peer-node-id":0,"name":"n1","connection-state":"Connected","peer-role":"Secondary",
   "peer_devices":[{"volume":0,"replication-state":"SyncTarget","peer-disk-state":"UpToDate","resync-suspended":"no",
     "received":113448,"sent":0,"out-of-sync":14592,"pending":0,"unacked":542,"percent-in-sync":42.17}]},
  {"peer-node-id":1,"name":"n2","connection-state":"Connected","peer-role":"Secondary",
   "peer_devices":[{"volume":0,"replication-state":"PausedSyncT","peer-disk-state":"UpToDate","resync-suspended":"dependency",
     "received":11840,"sent":0,"out-of-sync":2122972,"pending":0,"unacked":70,"percent-in-sync":0.58}]}]},
{"name":"pvc-failio","node-id":1,"role":"Secondary","suspended":false,"force-io-failures":true,
 "devices":[{"volume":0,"minor":1002,"disk-state":"Outdated","client":false,"open":false,"quorum":true}],
 "connections":[]}
]`

func kernelStatus(t *testing.T, stdout string) []drbd.KernelResource {
	t.Helper()

	fx := storage.NewFakeExec()
	fx.Expect(kernelStatusKey, storage.FakeResponse{Stdout: []byte(stdout)})

	resources, err := drbd.NewAdm(fx).KernelStatus(t.Context())
	if err != nil {
		t.Fatalf("KernelStatus: %v", err)
	}

	return resources
}

func TestKernelStatusReadsTheWorkaroundShapes(t *testing.T) {
	t.Parallel()

	resources := kernelStatus(t, kernelStatusSample)
	if len(resources) != 3 {
		t.Fatalf("%d resources, want 3", len(resources))
	}

	idle, stall, failio := &resources[0], &resources[1], &resources[2]

	if !idle.IdlePrimary() || stall.IdlePrimary() || failio.IdlePrimary() {
		t.Errorf("IdlePrimary: %v, %v, %v, want idle true, stall false, failio false",
			idle.IdlePrimary(), stall.IdlePrimary(), failio.IdlePrimary())
	}

	if !failio.UnusedSecondaryFailingIO() || idle.UnusedSecondaryFailingIO() || stall.UnusedSecondaryFailingIO() {
		t.Errorf("UnusedSecondaryFailingIO: %v, %v, %v, want idle false, stall false, failio true",
			idle.UnusedSecondaryFailingIO(), stall.UnusedSecondaryFailingIO(), failio.UnusedSecondaryFailingIO())
	}

	dep, ok := stall.ResyncDependency()

	want := drbd.ResyncDependency{
		Volume: 0, Active: "n1", Paused: "n2", PercentInSync: 42.17,
		OutOfSync: 14592, Received: 113448, Outstanding: 542, PausedOutstanding: 70, PausedConnected: true,
	}
	if !ok || dep != want {
		t.Errorf("ResyncDependency = %+v, %v; want %+v", dep, ok, want)
	}

	if id, ok := stall.PeerNodeID("n2"); !ok || id != 1 {
		t.Errorf("PeerNodeID(n2) = %d, %v; want 1, true", id, ok)
	}

	if _, ok := stall.PeerNodeID("n9"); ok {
		t.Error("PeerNodeID of a peer with no connection reported one")
	}

	if _, ok := idle.ResyncDependency(); ok {
		t.Error("an UpToDate resource has a resync dependency")
	}

	if !stall.Inconsistent() || idle.Inconsistent() {
		t.Errorf("Inconsistent: stall %v, idle %v; want true, false", stall.Inconsistent(), idle.Inconsistent())
	}
}

// drbd-utils releases that print flags as "yes"/"no" read the same.
func TestKernelStatusReadsYesNoFlags(t *testing.T) {
	t.Parallel()

	resources := kernelStatus(t, `[{"name":"r","role":"Secondary","force-io-failures":"yes",
 "devices":[{"volume":0,"disk-state":"UpToDate","open":"no"}]},
{"name":"s","role":"Primary","force-io-failures":"no","devices":[{"volume":0,"disk-state":"UpToDate","open":"yes"}]}]`)

	if !resources[0].UnusedSecondaryFailingIO() {
		t.Error(`"yes"/"no" flags: the Secondary failing I/O is not seen`)
	}

	if resources[1].IdlePrimary() {
		t.Error(`"yes"/"no" flags: an open Primary reads as idle`)
	}
}

// A resource in use is never idle, never a Secondary to take down, and a
// resync nothing waits on, or one drbd-utils reports no statistics of, is
// not the stall shape.
func TestKernelStatusLeavesResourcesInUseAlone(t *testing.T) {
	t.Parallel()

	resources := kernelStatus(t, `[
{"name":"open-primary","role":"Primary","devices":[{"volume":0,"disk-state":"UpToDate","open":false},{"volume":1,"disk-state":"UpToDate","open":true}]},
{"name":"open-failio","role":"Secondary","force-io-failures":true,"devices":[{"volume":0,"disk-state":"Outdated","open":true}]},
{"name":"lone-resync","role":"Secondary","devices":[{"volume":0,"disk-state":"Inconsistent","open":false}],
 "connections":[{"name":"n1","peer_devices":[{"volume":0,"replication-state":"SyncTarget","resync-suspended":"no","out-of-sync":8,"percent-in-sync":10}]}]},
{"name":"no-statistics","role":"Secondary","devices":[{"volume":0,"disk-state":"Inconsistent","open":false}],
 "connections":[{"name":"n1","peer_devices":[{"volume":0,"replication-state":"SyncTarget","resync-suspended":"no"}]},
  {"name":"n2","peer_devices":[{"volume":0,"replication-state":"PausedSyncT","resync-suspended":"peer,dependency"}]}]}
]`)

	if resources[0].IdlePrimary() {
		t.Error("a Primary with one open volume reads as idle")
	}

	if resources[1].UnusedSecondaryFailingIO() {
		t.Error("a Secondary failing I/O to an opener reads as unused")
	}

	if _, ok := resources[2].ResyncDependency(); ok {
		t.Error("a resync no other peer waits on reads as the stall shape")
	}

	if _, ok := resources[3].ResyncDependency(); ok {
		t.Error("a SyncTarget without out-of-sync reads as the stall shape")
	}
}

func TestKernelStatusEmptyKernel(t *testing.T) {
	t.Parallel()

	fx := storage.NewFakeExec()
	fx.Expect(kernelStatusKey, storage.FakeResponse{
		Stdout: []byte("No currently configured DRBD found.\n"),
		Err:    errExit10,
	})

	resources, err := drbd.NewAdm(fx).KernelStatus(t.Context())
	if err != nil || len(resources) != 0 {
		t.Errorf("KernelStatus on an empty kernel = %v, %v; want nothing", resources, err)
	}
}

func TestPeerConnectionVerbs(t *testing.T) {
	t.Parallel()

	fx := storage.NewFakeExec()
	adm := drbd.NewAdm(fx)

	if err := adm.DisconnectPeer(t.Context(), "pvc-stall", "n1"); err != nil {
		t.Fatal(err)
	}

	if err := adm.ConnectPeer(t.Context(), "pvc-stall", "n1"); err != nil {
		t.Fatal(err)
	}

	got := fx.CommandLines()
	if len(got) != 2 || got[0] != "drbdadm disconnect pvc-stall:n1" || got[1] != "drbdadm connect pvc-stall:n1" {
		t.Errorf("commands = %q", got)
	}
}

// A Primary peer that reaches no other UpToDate disk depends on this
// replica; one with an UpToDate disk of its own, or another UpToDate
// peer, or one not connected, does not.
func TestKernelStatusSoleUpToDateOfAPrimaryPeer(t *testing.T) {
	t.Parallel()

	resources := kernelStatus(t, `[
{"name":"sole","role":"Secondary","devices":[{"volume":0,"disk-state":"UpToDate"}],
 "connections":[{"name":"n1","connection-state":"Connected","peer-role":"Primary",
  "peer_devices":[{"volume":0,"peer-disk-state":"Diskless"}]},
  {"name":"n2","connection-state":"Connecting","peer-role":"Unknown",
  "peer_devices":[{"volume":0,"peer-disk-state":"DUnknown"}]}]},
{"name":"primary-has-disk","role":"Secondary","devices":[{"volume":0,"disk-state":"UpToDate"}],
 "connections":[{"name":"n1","connection-state":"Connected","peer-role":"Primary",
  "peer_devices":[{"volume":0,"peer-disk-state":"UpToDate"}]}]},
{"name":"other-source","role":"Secondary","devices":[{"volume":0,"disk-state":"UpToDate"}],
 "connections":[{"name":"n1","connection-state":"Connected","peer-role":"Primary",
  "peer_devices":[{"volume":0,"peer-disk-state":"Diskless"}]},
  {"name":"n2","connection-state":"Connected","peer-role":"Secondary",
  "peer_devices":[{"volume":0,"peer-disk-state":"UpToDate"}]}]},
{"name":"stale-here","role":"Secondary","devices":[{"volume":0,"disk-state":"Outdated"}],
 "connections":[{"name":"n1","connection-state":"Connected","peer-role":"Primary",
  "peer_devices":[{"volume":0,"peer-disk-state":"Diskless"}]}]},
{"name":"no-primary","role":"Secondary","devices":[{"volume":0,"disk-state":"UpToDate"}],
 "connections":[{"name":"n1","connection-state":"Connected","peer-role":"Secondary",
  "peer_devices":[{"volume":0,"peer-disk-state":"Diskless"}]}]}
]`)

	want := []bool{true, false, false, false, false}
	for i := range resources {
		if got := resources[i].SoleUpToDateOfAPrimaryPeer(); got != want[i] {
			t.Errorf("%s: SoleUpToDateOfAPrimaryPeer = %v, want %v", resources[i].Name, got, want[i])
		}
	}
}

// The resync dependency is read per volume: a SyncTarget of one volume
// and a dependency pause of another are not the shape.
func TestKernelStatusResyncDependencyIsPerVolume(t *testing.T) {
	t.Parallel()

	resources := kernelStatus(t, `[{"name":"r","role":"Secondary",
 "devices":[{"volume":0,"disk-state":"Inconsistent"},{"volume":1,"disk-state":"Inconsistent"}],
 "connections":[
  {"name":"n1","peer_devices":[{"volume":0,"replication-state":"SyncTarget","resync-suspended":"no","out-of-sync":8},
   {"volume":1,"replication-state":"Established","resync-suspended":"no","out-of-sync":0}]},
  {"name":"n2","peer_devices":[{"volume":0,"replication-state":"Established","resync-suspended":"no","out-of-sync":0},
   {"volume":1,"replication-state":"PausedSyncT","resync-suspended":"dependency","out-of-sync":8}]}]}]`)

	if dep, ok := resources[0].ResyncDependency(); ok {
		t.Errorf("volumes mixed into one dependency: %+v", dep)
	}
}

// A Primary is ruled out only when this node is Secondary and sees every
// configured peer Connected and Secondary: a peer that is not connected
// may be Primary for all it knows.
func TestKernelStatusPrimaryRuledOut(t *testing.T) {
	t.Parallel()

	resources := kernelStatus(t, `[
{"name":"secondaries","role":"Secondary",
 "connections":[{"name":"a","connection-state":"Connected","peer-role":"Secondary"},
  {"name":"b","connection-state":"Connected","peer-role":"Secondary"}]},
{"name":"primary-peer","role":"Secondary",
 "connections":[{"name":"a","connection-state":"Connected","peer-role":"Primary"},
  {"name":"b","connection-state":"Connected","peer-role":"Secondary"}]},
{"name":"local-primary","role":"Primary",
 "connections":[{"name":"a","connection-state":"Connected","peer-role":"Secondary"}]},
{"name":"peer-away","role":"Secondary",
 "connections":[{"name":"a","connection-state":"Connected","peer-role":"Secondary"},
  {"name":"b","connection-state":"StandAlone","peer-role":"Unknown"}]}
]`)

	for i, want := range []bool{true, false, false, false} {
		if got := resources[i].PrimaryRuledOut(); got != want {
			t.Errorf("%s: PrimaryRuledOut() = %v, want %v", resources[i].Name, got, want)
		}
	}
}

// A reconnect of a peer this node dropped rules a Primary out over every
// other link: only that peer's link is skipped, and any other link that
// is not Connected to a Secondary, a second StandAlone one included, may
// lead to a Primary.
func TestKernelStatusPrimaryRuledOutBesides(t *testing.T) {
	t.Parallel()

	resources := kernelStatus(t, `[
{"name":"dropped-peer","role":"Secondary",
 "connections":[{"name":"a","connection-state":"Connected","peer-role":"Secondary"},
  {"name":"b","connection-state":"StandAlone","peer-role":"Unknown"}]},
{"name":"other-link-connecting","role":"Secondary",
 "connections":[{"name":"a","connection-state":"Connecting","peer-role":"Unknown"},
  {"name":"b","connection-state":"StandAlone","peer-role":"Unknown"}]},
{"name":"other-link-standalone","role":"Secondary",
 "connections":[{"name":"a","connection-state":"StandAlone","peer-role":"Unknown"},
  {"name":"b","connection-state":"StandAlone","peer-role":"Unknown"}]},
{"name":"primary-peer","role":"Secondary",
 "connections":[{"name":"a","connection-state":"Connected","peer-role":"Primary"},
  {"name":"b","connection-state":"StandAlone","peer-role":"Unknown"}]},
{"name":"local-primary","role":"Primary",
 "connections":[{"name":"b","connection-state":"StandAlone","peer-role":"Unknown"}]},
{"name":"only-link","role":"Secondary",
 "connections":[{"name":"b","connection-state":"StandAlone","peer-role":"Unknown"}]}
]`)

	for i, want := range []bool{true, false, false, false, false, true} {
		if got := resources[i].PrimaryRuledOutBesides("b"); got != want {
			t.Errorf("%s: PrimaryRuledOutBesides(b) = %v, want %v", resources[i].Name, got, want)
		}
	}

	if !resources[2].StandAlone("a") || resources[0].StandAlone("a") || resources[0].StandAlone("c") {
		t.Errorf("StandAlone: want a StandAlone only in other-link-standalone, c in none")
	}

	if got := resources[2].StandAlonePeers(); !slices.Equal(got, []string{"a", "b"}) {
		t.Errorf("StandAlonePeers() = %v, want [a b]", got)
	}
}

// The active peer of a resync dependency holds the only copy when the
// paused peer, connected like this node, has no UpToDate disk of the
// volume: the shape of an initial sync. An UpToDate paused peer is a
// second copy. A paused peer stuck connecting has a disk this node
// cannot read, and on the stand it was UpToDate while a wedged link to
// the active peer held its connect back: not an initial sync.
func TestKernelStatusResyncDependencyActiveOnlyCopy(t *testing.T) {
	t.Parallel()

	shape := `{"name":"r","role":"Secondary","devices":[{"volume":0,"disk-state":"Inconsistent"}],
 "connections":[
  {"name":"a","connection-state":"Connected","peer-role":"Primary","peer_devices":[{"volume":0,
   "replication-state":"SyncTarget","peer-disk-state":"UpToDate","resync-suspended":"no","out-of-sync":8}]},
  {"name":"b",%s,"peer_devices":[{"volume":0,
   "replication-state":"%s","peer-disk-state":"%s","resync-suspended":"dependency","out-of-sync":8}]}]}`

	connected := `"connection-state":"Connected","peer-role":"Secondary"`

	for name, tc := range map[string]struct {
		link, replication, disk string
		want                    bool
	}{
		"Inconsistent": {link: connected, replication: "PausedSyncS", disk: "Inconsistent", want: true},
		"UpToDate":     {link: connected, replication: "PausedSyncT", disk: "UpToDate", want: false},
		"stuck connecting": {
			link:        `"connection-state":"Connecting","peer-role":"Unknown"`,
			replication: "Off", disk: "DUnknown", want: false,
		},
	} {
		resources := kernelStatus(t, "["+fmt.Sprintf(shape, tc.link, tc.replication, tc.disk)+"]")
		disk, want := name, tc.want

		dep, ok := resources[0].ResyncDependency()
		if !ok || dep.ActiveOnlyCopy != want {
			t.Errorf("paused peer %s: dependency %+v, %v, want ActiveOnlyCopy %v", disk, dep, ok, want)
		}
	}
}

func TestKernelStatusSourceRuledOutBesides(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		conn string
		want bool
	}{
		"StandAlone":           {`"connection-state":"StandAlone"`, true},
		"Connected diskless":   {`"connection-state":"Connected","peer_devices":[{"volume":0,"peer-disk-state":"Diskless"}]`, true},
		"Connected UpToDate":   {`"connection-state":"Connected","peer_devices":[{"volume":0,"peer-disk-state":"UpToDate"}]`, false},
		"Connected Outdated":   {`"connection-state":"Connected","peer_devices":[{"volume":0,"peer-disk-state":"Outdated"}]`, false},
		"Connecting":           {`"connection-state":"Connecting","peer_devices":[{"volume":0,"peer-disk-state":"DUnknown"}]`, false},
		"Connected, no volume": {`"connection-state":"Connected"`, false},
	} {
		raw := `[{"name":"r","role":"Secondary","devices":[{"volume":0,"disk-state":"Inconsistent"}],"connections":[
 {"name":"p","connection-state":"StandAlone"},{"name":"x",` + tc.conn + `}]}]`

		res := kernelStatus(t, raw)

		if got := res[0].SourceRuledOutBesides("p"); got != tc.want {
			t.Errorf("%s: SourceRuledOutBesides = %v, want %v", name, got, tc.want)
		}

		if !res[0].SourceRuledOutBesides("p", "x") {
			t.Errorf("%s: a peer named besides counted", name)
		}
	}
}

func TestKernelStatusSyncTargetOf(t *testing.T) {
	t.Parallel()

	raw := `[{"name":"r","role":"Secondary","devices":[{"volume":0,"disk-state":"Inconsistent"}],"connections":[
 {"name":"a","connection-state":"Connected","peer_devices":[{"volume":0,"replication-state":"SyncTarget"}]},
 {"name":"b","connection-state":"Connected","peer_devices":[{"volume":0,"replication-state":"PausedSyncT"}]}]}]`

	res := kernelStatus(t, raw)

	if !res[0].SyncTargetOf("a") || res[0].SyncTargetOf("b") || res[0].SyncTargetOf("c") {
		t.Errorf("SyncTargetOf a, b, c = %v, %v, %v; want true, false, false",
			res[0].SyncTargetOf("a"), res[0].SyncTargetOf("b"), res[0].SyncTargetOf("c"))
	}
}
