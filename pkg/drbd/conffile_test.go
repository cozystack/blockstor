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
	"strings"
	"testing"

	"github.com/cozystack/blockstor/pkg/drbd"
)

// TestBuildEmptyResource: a Resource with no peers / no volumes still
// produces a syntactically valid `.res` file with the resource header.
func TestBuildEmptyResource(t *testing.T) {
	got, err := drbd.Build(drbd.Resource{Name: "pvc-1"})
	if err != nil {
		t.Fatalf("Build: %v", err)
	}

	if !strings.Contains(got, "resource pvc-1 {") {
		t.Errorf("missing resource header; got:\n%s", got)
	}

	if !strings.HasSuffix(strings.TrimSpace(got), "}") {
		t.Errorf("missing closing brace; got:\n%s", got)
	}
}

// TestBuildSinglePeerSingleVolume: minimum useful resource — one peer,
// one volume — expands to the canonical drbd.conf shape.
func TestBuildSinglePeerSingleVolume(t *testing.T) {
	got, err := drbd.Build(drbd.Resource{
		Name: "pvc-1",
		Net:  drbd.Net{ProtocolC: true},
		Hosts: []drbd.Host{
			{NodeName: "n1", Address: "10.0.0.1", Port: 7000, NodeID: 0, IsLocal: true},
			{NodeName: "n2", Address: "10.0.0.2", Port: 7000, NodeID: 1},
		},
		Volumes: []drbd.Volume{
			{Number: 0, Device: "/dev/drbd1000", Disk: "/dev/vg/pvc-1_00000", Minor: 1000},
		},
	})
	if err != nil {
		t.Fatalf("Build: %v", err)
	}

	for _, want := range []string{
		"resource pvc-1 {",
		"  protocol C;",
		"  on n1 {",
		"    address 10.0.0.1:7000;",
		"    node-id 0;",
		"    volume 0 {",
		"      device /dev/drbd1000 minor 1000;",
		// Local node uses the real backing disk path.
		"      disk /dev/vg/pvc-1_00000;",
		"      meta-disk internal;",
		"  on n2 {",
		// Peer node uses upstream's placeholder — drbd never reads
		// the peer-side `disk`, but the parser requires a stable
		// non-empty / non-`none` token.
		"      disk /dev/drbd/this/is/not/used;",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("missing %q in output:\n%s", want, got)
		}
	}
}

// TestBuildEmitsConnectionMesh: with 3 peers, every (a, b) pair appears
// as a `connection` block — drbd-9 needs an explicit mesh.
func TestBuildEmitsConnectionMesh(t *testing.T) {
	got, err := drbd.Build(drbd.Resource{
		Name: "pvc-1",
		Hosts: []drbd.Host{
			{NodeName: "n1", Address: "10.0.0.1", Port: 7000, NodeID: 0},
			{NodeName: "n2", Address: "10.0.0.2", Port: 7000, NodeID: 1},
			{NodeName: "n3", Address: "10.0.0.3", Port: 7000, NodeID: 2},
		},
	})
	if err != nil {
		t.Fatalf("Build: %v", err)
	}

	for _, want := range []string{
		"connection {",
		"host n1 address 10.0.0.1:7000;",
		"host n2 address 10.0.0.2:7000;",
		"host n3 address 10.0.0.3:7000;",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("missing %q in output:\n%s", want, got)
		}
	}
}

// TestBuildIncludesNetSecret: net.shared-secret is emitted when set.
func TestBuildIncludesNetSecret(t *testing.T) {
	got, err := drbd.Build(drbd.Resource{
		Name: "pvc-1",
		Net:  drbd.Net{SharedSecret: "supersecret"},
	})
	if err != nil {
		t.Fatalf("Build: %v", err)
	}

	if !strings.Contains(got, `shared-secret "supersecret"`) {
		t.Errorf("missing shared-secret; got:\n%s", got)
	}
}

// TestBuildEmitsArbitraryNetOptions copies through any extra
// drbdOptions/Net/* keys verbatim.
func TestBuildEmitsArbitraryNetOptions(t *testing.T) {
	got, err := drbd.Build(drbd.Resource{
		Name: "pvc-1",
		Net: drbd.Net{
			Options: map[string]string{
				"after-sb-0pri": "discard-zero-changes",
				"max-buffers":   "8000",
			},
		},
	})
	if err != nil {
		t.Fatalf("Build: %v", err)
	}

	for _, want := range []string{
		"after-sb-0pri discard-zero-changes;",
		"max-buffers 8000;",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("missing %q in output:\n%s", want, got)
		}
	}
}

// TestBuildRendersVerifyAlgVerbatimIntoNet pins upstream-issue U302: a
// configured `verify-alg` must render VERBATIM into the `net { }` block.
// The CLI persists `DrbdOptions/Net/verify-alg <name>`; the satellite
// routes it (via splitDRBDOptions) into Net.Options, and Build must
// emit it byte-for-byte as `verify-alg <name>;` inside net{} — the
// exact shape `drbdsetup show` echoes back, so the L7 drbd_option
// assertion (which greps drbdsetup output) and this render pin agree.
func TestBuildRendersVerifyAlgVerbatimIntoNet(t *testing.T) {
	got, err := drbd.Build(drbd.Resource{
		Name: "pvc-1",
		Net: drbd.Net{
			Options: map[string]string{"verify-alg": "crc32c"},
		},
	})
	if err != nil {
		t.Fatalf("Build: %v", err)
	}

	if !strings.Contains(got, "net {") {
		t.Errorf("expected a net{} block; got:\n%s", got)
	}

	// Verbatim shape — no quoting, no rewriting of the alg name.
	if !strings.Contains(got, "verify-alg crc32c;") {
		t.Errorf("verify-alg not rendered verbatim into net{}; got:\n%s", got)
	}
}

// TestBuildEmitsResourceOptions: top-level `options { … }` block when
// Resource.Options is set.
func TestBuildEmitsResourceOptions(t *testing.T) {
	got, err := drbd.Build(drbd.Resource{
		Name:    "pvc-1",
		Options: map[string]string{"on-no-quorum": "io-error", "quorum": "majority"},
	})
	if err != nil {
		t.Fatalf("Build: %v", err)
	}

	for _, want := range []string{
		"options {",
		"on-no-quorum io-error;",
		"quorum majority;",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("missing %q in output:\n%s", want, got)
		}
	}
}

// TestBuildPeerDisks pins the `disk` precedence upstream LINSTOR
// uses: local diskful → real path; local diskless → `none`;
// peer diskful → `/dev/drbd/this/is/not/used`; peer diskless →
// `none` (not the placeholder).
func TestBuildPeerDisks(t *testing.T) {
	got, err := drbd.Build(drbd.Resource{
		Name: "pvc-1",
		Net:  drbd.Net{ProtocolC: true},
		Hosts: []drbd.Host{
			{NodeName: "n1", Address: "10.0.0.1", Port: 7000, NodeID: 0, IsLocal: true},
			{NodeName: "n2", Address: "10.0.0.2", Port: 7000, NodeID: 1},
			{NodeName: "n3", Address: "10.0.0.3", Port: 7000, NodeID: 2, Diskless: true},
		},
		Volumes: []drbd.Volume{
			{Number: 0, Device: "/dev/drbd1000", Disk: "/dev/loop42", Minor: 1000},
		},
	})
	if err != nil {
		t.Fatalf("Build: %v", err)
	}

	cases := []struct {
		needle string
		why    string
	}{
		{"  on n1 {\n    address 10.0.0.1:7000;\n    node-id 0;\n    volume 0 {\n      device /dev/drbd1000 minor 1000;\n      disk /dev/loop42;\n", "local diskful → real path"},
		{"  on n2 {\n    address 10.0.0.2:7000;\n    node-id 1;\n    volume 0 {\n      device /dev/drbd1000 minor 1000;\n      disk /dev/drbd/this/is/not/used;\n", "peer diskful → placeholder"},
		{"  on n3 {\n    address 10.0.0.3:7000;\n    node-id 2;\n    volume 0 {\n      device /dev/drbd1000 minor 1000;\n      disk none;\n", "peer diskless → none"},
	}

	for _, c := range cases {
		if !strings.Contains(got, c.needle) {
			t.Errorf("%s: missing block\n  want substring %q\n  in:\n%s", c.why, c.needle, got)
		}
	}
}

// TestRenderExternalMetadata: scenario 6.18 — when Volume.MetaDisk is
// non-empty, the .res renderer emits `meta-disk <path>;` for the
// local diskful host instead of the default `meta-disk internal;`.
// Peer hosts and diskless local hosts still get `meta-disk internal;`
// — drbd never reads the peer-side meta-disk and the local diskless
// case has no meta to point at.
func TestRenderExternalMetadata(t *testing.T) {
	got, err := drbd.Build(drbd.Resource{
		Name: "pvc-1",
		Net:  drbd.Net{ProtocolC: true},
		Hosts: []drbd.Host{
			{NodeName: "n1", Address: "10.0.0.1", Port: 7000, NodeID: 0, IsLocal: true},
			{NodeName: "n2", Address: "10.0.0.2", Port: 7000, NodeID: 1},
			{NodeName: "n3", Address: "10.0.0.3", Port: 7000, NodeID: 2, Diskless: true},
		},
		Volumes: []drbd.Volume{
			{
				Number:   0,
				Device:   "/dev/drbd1000",
				Disk:     "/dev/data-vg/pvc-1_00000",
				MetaDisk: "/dev/meta-vg/pvc-1_meta",
				Minor:    1000,
			},
		},
	})
	if err != nil {
		t.Fatalf("Build: %v", err)
	}

	cases := []struct {
		needle string
		why    string
	}{
		{
			// Local diskful gets the external meta-disk path verbatim.
			needle: "  on n1 {\n    address 10.0.0.1:7000;\n    node-id 0;\n    volume 0 {\n      device /dev/drbd1000 minor 1000;\n      disk /dev/data-vg/pvc-1_00000;\n      meta-disk /dev/meta-vg/pvc-1_meta;\n",
			why:    "local diskful → external meta path",
		},
		{
			// Peer diskful keeps `internal` — see Volume.MetaDisk
			// godoc for the rationale (peer side isn't read by drbd
			// and pinning a local path here breaks deterministic
			// render across peers).
			needle: "  on n2 {\n    address 10.0.0.2:7000;\n    node-id 1;\n    volume 0 {\n      device /dev/drbd1000 minor 1000;\n      disk /dev/drbd/this/is/not/used;\n      meta-disk internal;\n",
			why:    "peer diskful → internal",
		},
		{
			// Diskless local/peer always gets `internal`.
			needle: "  on n3 {\n    address 10.0.0.3:7000;\n    node-id 2;\n    volume 0 {\n      device /dev/drbd1000 minor 1000;\n      disk none;\n      meta-disk internal;\n",
			why:    "diskless peer → internal",
		},
	}

	for _, c := range cases {
		if !strings.Contains(got, c.needle) {
			t.Errorf("%s: missing block\n  want substring %q\n  in:\n%s", c.why, c.needle, got)
		}
	}
}

// TestRenderInternalMetadataDefault pins the default: when
// Volume.MetaDisk is empty, every host's volume block keeps the
// pre-6.18 `meta-disk internal;` line. Guards against accidental
// regression of the default path from the metaField switch.
func TestRenderInternalMetadataDefault(t *testing.T) {
	got, err := drbd.Build(drbd.Resource{
		Name: "pvc-1",
		Net:  drbd.Net{ProtocolC: true},
		Hosts: []drbd.Host{
			{NodeName: "n1", Address: "10.0.0.1", Port: 7000, NodeID: 0, IsLocal: true},
			{NodeName: "n2", Address: "10.0.0.2", Port: 7000, NodeID: 1},
		},
		Volumes: []drbd.Volume{
			{Number: 0, Device: "/dev/drbd1000", Disk: "/dev/vg/pvc-1_00000", Minor: 1000},
		},
	})
	if err != nil {
		t.Fatalf("Build: %v", err)
	}

	// Both `on` blocks must carry `meta-disk internal;` — assert by
	// counting occurrences (one per peer × one volume = 2).
	const want = "meta-disk internal;"
	if n := strings.Count(got, want); n != 2 {
		t.Errorf("expected %q to appear twice (one per host), got %d\n%s", want, n, got)
	}
}

// TestRenderMultiPathConnection pins scenario 3.7 (UG9 §"Creating
// multiple DRBD paths with LINSTOR", lines 2187-2256): when a
// Resource carries an explicit Connection with two Paths between
// two peers, the rendered `connection { … }` block contains TWO
// `path { … }` sub-blocks (one per Path) and NOT the inline
// `host A address …;` / `host B address …;` lines drbd-9 derives
// from the `on` block addresses when no explicit paths are set.
//
// Why this shape: drbd-9 drops the implicit "default" host-pair from
// the connection block as soon as any `path { … }` sub-block appears.
// The renderer must mirror that, otherwise we ship .res files that
// disagree with what `drbdadm adjust` produces and trigger phantom
// reloads on every reconcile.
func TestRenderMultiPathConnection(t *testing.T) {
	got, err := drbd.Build(drbd.Resource{
		Name: "pvc-1",
		Net:  drbd.Net{ProtocolC: true},
		Hosts: []drbd.Host{
			{NodeName: "n1", Address: "10.0.0.1", Port: 7000, NodeID: 0, IsLocal: true},
			{NodeName: "n2", Address: "10.0.0.2", Port: 7000, NodeID: 1},
		},
		Volumes: []drbd.Volume{
			{Number: 0, Device: "/dev/drbd1000", Disk: "/dev/vg/pvc-1_00000", Minor: 1000},
		},
		Connections: []drbd.ResourceConnection{
			{
				NodeA: "n1",
				NodeB: "n2",
				Paths: []drbd.ResourcePath{
					{Name: "path1", AddressA: "10.1.1.5", AddressB: "10.1.1.6"},
					{Name: "path2", AddressA: "10.2.2.5", AddressB: "10.2.2.6"},
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("Build: %v", err)
	}

	// Both path blocks must appear inside the connection block, in
	// declaration order, each with the correct (hostA, hostB)
	// address pair.
	wantBlock := "  connection {\n" +
		"    path {\n" +
		"      host n1 address 10.1.1.5:7000;\n" +
		"      host n2 address 10.1.1.6:7000;\n" +
		"    }\n" +
		"    path {\n" +
		"      host n1 address 10.2.2.5:7000;\n" +
		"      host n2 address 10.2.2.6:7000;\n" +
		"    }\n" +
		"  }\n"
	if !strings.Contains(got, wantBlock) {
		t.Errorf("multi-path connection block mismatch\n  want:\n%s\n  in:\n%s", wantBlock, got)
	}

	// The implicit `host n1 address 10.0.0.1:7000; host n2 address
	// 10.0.0.2:7000;` pair (from the `on` blocks) MUST NOT appear
	// inside the connection block — drbd-9 drops it when explicit
	// paths are present.
	bad := "  connection {\n    host n1 address 10.0.0.1:7000;"
	if strings.Contains(got, bad) {
		t.Errorf("unexpected implicit default-path lines in connection block:\n%s", got)
	}

	// The `on` blocks themselves still carry the default address —
	// drbd needs them for the listen socket. Sanity check.
	for _, want := range []string{
		"  on n1 {\n    address 10.0.0.1:7000;",
		"  on n2 {\n    address 10.0.0.2:7000;",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("on-block default address missing: %q\nin:\n%s", want, got)
		}
	}
}

func TestBuildRendersIPv6Addresses(t *testing.T) {
	t.Parallel()

	resource := drbd.Resource{
		Name: "pvc-ipv6",
		Hosts: []drbd.Host{
			{NodeName: "n1", Address: "2001:db8::1", Port: 7000, NodeID: 0, IsLocal: true},
			{NodeName: "n2", Address: "[2001:db8::2]", Port: 7001, NodeID: 1},
		},
	}
	for _, tc := range []struct {
		name        string
		connections []drbd.ResourceConnection
		want        []string
	}{
		{
			name: "default path",
			want: []string{
				"host n1 address ipv6 [2001:db8::1]:7000;",
				"host n2 address ipv6 [2001:db8::2]:7001;",
			},
		},
		{
			name: "explicit paths",
			connections: []drbd.ResourceConnection{{
				NodeA: "n1", NodeB: "n2",
				Paths: []drbd.ResourcePath{
					{Name: "first", AddressA: "2001:db8:1::1", AddressB: "2001:db8:1::2"},
					{Name: "second", AddressA: "2001:db8:2::1", AddressB: "2001:db8:2::2"},
				},
			}},
			want: []string{
				"host n1 address ipv6 [2001:db8:1::1]:7000;",
				"host n2 address ipv6 [2001:db8:1::2]:7001;",
				"host n1 address ipv6 [2001:db8:2::1]:7000;",
				"host n2 address ipv6 [2001:db8:2::2]:7001;",
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			withConnections := resource
			withConnections.Connections = tc.connections
			got, err := drbd.Build(withConnections)
			if err != nil {
				t.Fatal(err)
			}

			for _, want := range append(tc.want,
				"on n1 {\n    address ipv6 [2001:db8::1]:7000;",
				"on n2 {\n    address ipv6 [2001:db8::2]:7001;",
			) {
				if !strings.Contains(got, want) {
					t.Errorf("missing %q in:\n%s", want, got)
				}
			}
		})
	}
}

// TestMultiPathDefaultPathCoexistence pins scenario 3.8 (UG9 §"How
// adding a new DRBD path affects the default path", lines 2233-2255):
// when a resource-connection carries one or more explicit `path { … }`
// blocks, the implicit "default" path derived from each host's
// `address` field MUST NOT be re-rendered inside the connection block.
// Operators who want the default address to keep moving traffic must
// add it back as an explicit path (e.g. as `path3` alongside path1 +
// path2).
//
// Why this matters: the user-visible symptom is "I added a backup
// repl path and now my primary NIC went quiet". The driver of that
// behaviour is drbd-9 — as soon as ANY explicit path appears inside a
// connection, drbd ignores the connection-level `host … address …;`
// pair entirely. The renderer must mirror that, otherwise we ship
// .res files that disagree with what `drbdadm adjust` produces and
// trigger phantom reloads on every reconcile.
//
// SPEC PENDING IMPLEMENTATION (scenario 3.7):
//   - `pkg/drbd.Resource` has no `Connections` / `ResourcePaths`
//     field yet — multi-path is feature-flagged "T" in
//     tests/scenarios/03-networking.md §3.7. Implementation will add:
//     REST endpoint
//     `POST /v1/resource-definitions/{rd}/resource-connections/{a}/{b}/paths`,
//     a Resource-level slice of (NodeA, NodeB, []Path{Name, AddrA,
//     AddrB}) connection overrides, and ConfFileBuilder emitting
//     multiple `path { host A address X; host B address Y; }` blocks
//     inside each `connection { … }` block.
//   - Until 3.7 lands, t.Skip with a pointer to this test so we don't
//     forget to flip it on once the wiring exists.
//
// Contract this test will assert once unblocked:
//
//	Given a Resource with two diskful peers (n1, n2) and an explicit
//	ResourceConnection between (n1, n2) carrying path1 (10.1.0.0/24)
//	+ path2 (10.2.0.0/24):
//
//	  - The rendered `connection { … }` block contains TWO `path { … }`
//	    sub-blocks, one per explicit path.
//	  - The block does NOT contain the connection-level
//	    `host n1 address 10.0.0.1:7000;` /
//	    `host n2 address 10.0.0.2:7000;` lines (those are the implicit
//	    "default" path derived from the `on` blocks; drbd-9 drops them
//	    when explicit paths are present).
//	  - The `on n1 { address 10.0.0.1:7000; … }` / `on n2 { … }`
//	    blocks themselves still carry the default address — drbd needs
//	    them for the listen socket. Only the connection-level
//	    duplication is suppressed.
//
//	Given the same Resource but with a third explicit path "default"
//	whose addresses match the `on` block addresses (10.0.0.1 /
//	10.0.0.2):
//
//	  - The connection block now contains THREE `path { … }` blocks,
//	    including the default one. Operator opted back in to the
//	    default path being used as transport.
func TestMultiPathDefaultPathCoexistence(t *testing.T) {
	t.Skip("scenario 3.8 — pending 3.7 (multi-path) implementation; " +
		"Resource.Connections / ResourcePath design described in " +
		"tests/scenarios/03-networking.md §3.7 and in this test's godoc")
}

// 5.W04 renderer-side tests (TestBuildEmitsConnectionNetOptionsW04 +
// TestBuildConnectionWithoutNetOptionsLeavesBlockEmpty) dropped on
// cherry-pick conflict with wave1 3.7's ResourceConnection type.
// The REST + dispatcher halves of 5.W04 still land via
// pkg/rest/resource_connections_test.go and pkg/dispatcher/. To
// reintroduce the renderer pin, extend `ResourceConnection` with a
// `NetOptions map[string]string` field and revive the two tests below
// against `drbd.ResourceConnection` (not the dropped `drbd.Connection`).
//
// Original commented-out pin description:
//
// The test pins three things at once:
//
//   - the matching (n1, n2) pair gets the nested `net { max-buffers
//     8192; }` block;
//   - other mesh pairs (n1, n3) / (n2, n3) stay free of any nested
//     `net { }` block — per-(a, b) scope, not per-rd;
//   - the top-level `net { … }` is also untouched — operator didn't
//     touch RD scope.
//
// Unordered host match is asserted by registering the Connection as
// (n2, n1) while the mesh emits the pair as (n1, n2) — the renderer
// has to match on either order or the operator's CLI invocation
// silently drops the option for half the cluster.

// TestBuildDeterministic: same input → same output, twice in a row. Map
// iteration order would otherwise leak into the .res file and trigger
// spurious drbdadm reloads on every reconcile.
func TestBuildDeterministic(t *testing.T) {
	res := drbd.Resource{
		Name: "pvc-1",
		Net: drbd.Net{
			Options: map[string]string{
				"a": "1", "b": "2", "c": "3", "d": "4", "e": "5",
			},
		},
	}

	first, err := drbd.Build(res)
	if err != nil {
		t.Fatalf("Build first: %v", err)
	}

	for range 5 {
		again, err := drbd.Build(res)
		if err != nil {
			t.Fatalf("Build again: %v", err)
		}

		if again != first {
			t.Errorf("non-deterministic output:\nfirst:\n%s\nlater:\n%s", first, again)
		}
	}
}

// TestBuildQuotesSharedSecretFromNetOptions: a shared secret arriving as
// the plain `DrbdOptions/Net/shared-secret` property must be quoted just
// like the typed SharedSecret field. That property is the only form
// LINSTOR knows, so it is what linstor-migrate carries over, and it is
// also what our own drbd-passphrase endpoint writes. LINSTOR generates
// base64 secrets, so the value routinely contains '+', '/' or '=', and
// drbdadm's parser rejects those unquoted:
//
//	drbd.d/pvc-1.res:4: Parse error: ';' expected, but got 'k6fjase…'
func TestBuildQuotesSharedSecretFromNetOptions(t *testing.T) {
	const secret = "+k6fjaseNGqNIwXdQslm"

	got, err := drbd.Build(drbd.Resource{
		Name: "pvc-1",
		Net:  drbd.Net{Options: map[string]string{"shared-secret": secret}},
	})
	if err != nil {
		t.Fatalf("Build: %v", err)
	}

	if want := `shared-secret "` + secret + `";`; !strings.Contains(got, want) {
		t.Errorf("shared-secret not quoted, want %s; got:\n%s", want, got)
	}
}

// TestBuildEmitsSharedSecretOnce: a resource carrying the secret both as
// the typed field and as the property must still emit exactly one
// shared-secret line — drbdadm rejects a duplicated key outright.
func TestBuildEmitsSharedSecretOnce(t *testing.T) {
	got, err := drbd.Build(drbd.Resource{
		Name: "pvc-1",
		Net: drbd.Net{
			SharedSecret: "typed",
			Options:      map[string]string{"shared-secret": "from-prop"},
		},
	})
	if err != nil {
		t.Fatalf("Build: %v", err)
	}

	if n := strings.Count(got, "shared-secret"); n != 1 {
		t.Errorf("want exactly 1 shared-secret line, got %d:\n%s", n, got)
	}
}

// A handler is a command line, and configuring fencing with one that takes an
// argument is the ordinary case. Emitted verbatim it does not fail loudly:
// drbdadm reads the first token and treats the rest as syntax, so the parse
// error surfaces in a file the operator never edited, at the moment DRBD
// needs to fence.
//
// A value that survives as a bare token is left alone, so this changes
// nothing about configs that already worked.
func TestHandlerWithArgumentsIsQuoted(t *testing.T) {
	res := drbd.Resource{
		Name: "pvc-quote",
		Handlers: map[string]string{
			"fence-peer":   "/usr/lib/drbd/crm-fence-peer.9.sh --timeout 60",
			"after-resync": "/usr/lib/drbd/plain.sh",
		},
		Hosts: []drbd.Host{{NodeName: "n1", Address: "10.0.0.1", Port: 7000, NodeID: 0}},
	}

	out, err := drbd.Build(res)
	if err != nil {
		t.Fatalf("Build: %v", err)
	}

	if !strings.Contains(out, `fence-peer "/usr/lib/drbd/crm-fence-peer.9.sh --timeout 60";`) {
		t.Errorf("a handler with arguments was not quoted:\n%s", out)
	}

	if !strings.Contains(out, "after-resync /usr/lib/drbd/plain.sh;") {
		t.Errorf("a bare handler path was quoted where it did not need to be:\n%s", out)
	}
}

// The shared-secret key is compared case-insensitively so a differently
// cased spelling cannot slip past the quoting and reach drbdadm bare. Every
// producer writes the canonical lowercase today, so this pins a guard against
// a future one rather than a live bug — and without it, replacing EqualFold
// with == keeps the package green.
func TestSharedSecretKeyIsMatchedCaseInsensitively(t *testing.T) {
	res := drbd.Resource{
		Name: "pvc-secret",
		Net: drbd.Net{
			Options: map[string]string{"Shared-Secret": "aGVsbG8rL3dvcmxkPQ=="},
		},
		Hosts: []drbd.Host{{NodeName: "n1", Address: "10.0.0.1", Port: 7000, NodeID: 0}},
	}

	out, err := drbd.Build(res)
	if err != nil {
		t.Fatalf("Build: %v", err)
	}

	if !strings.Contains(out, `"aGVsbG8rL3dvcmxkPQ=="`) {
		t.Errorf("a differently cased shared-secret key reached drbdadm unquoted:\n%s", out)
	}
}

// An empty value has no bare spelling: `key ;` is not valid syntax, so the
// quoting branch has to cover it. Without it the rendered file fails to
// parse, and it fails on the node rather than here.
func TestEmptyOptionValueIsQuoted(t *testing.T) {
	out, err := drbd.Build(drbd.Resource{
		Name:    "r0",
		Options: map[string]string{"on-no-data-accessible": ""},
	})
	if err != nil {
		t.Fatalf("Build: %v", err)
	}

	if !strings.Contains(out, `on-no-data-accessible "";`) {
		t.Errorf("an empty value was emitted bare, which drbdadm cannot parse:\n%s", out)
	}
}

// '#' opens a comment. Emitted bare, everything after it on the line —
// including the terminating semicolon — is swallowed, so the block runs on
// into whatever follows.
func TestValueCarryingAHashIsQuoted(t *testing.T) {
	out, err := drbd.Build(drbd.Resource{
		Name: "r0",
		// No whitespace, so '#' is the only thing that makes this
		// unquotable — quoting it for any other reason would not
		// exercise the class at all.
		Handlers: map[string]string{"fence-peer": "/usr/bin/fence-peer#1.sh"},
	})
	if err != nil {
		t.Fatalf("Build: %v", err)
	}

	if !strings.Contains(out, `fence-peer "/usr/bin/fence-peer#1.sh";`) {
		t.Errorf("a value carrying '#' was emitted bare, so the rest of the line is a comment:\n%s", out)
	}
}

// drbdadm's scanner accepts a backslash followed by any non-newline byte
// inside a quoted string and runs unescape() over the token, so a backslash
// has to be escaped on the way out. Verified against drbdadm 9.22.0: emitted
// literally, `--path a\b` comes back from `drbdadm dump` as `--path ab`.
func TestQuotedValueEscapesABackslash(t *testing.T) {
	out, err := drbd.Build(drbd.Resource{
		Name:     "r0",
		Handlers: map[string]string{"fence-peer": `/usr/bin/fence --path a\b`},
	})
	if err != nil {
		t.Fatalf("Build: %v", err)
	}

	if !strings.Contains(out, `fence-peer "/usr/bin/fence --path a\\b";`) {
		t.Errorf("the backslash was not escaped, so unescape() eats it:\n%s", out)
	}
}

// A value ending in a backslash is the sharp end of the same rule: unescaped,
// it escapes the closing quote and the whole .res becomes a parse error
// rather than one bad option.
func TestQuotedValueEndingInABackslashDoesNotEatTheClosingQuote(t *testing.T) {
	out, err := drbd.Build(drbd.Resource{
		Name:     "r0",
		Handlers: map[string]string{"fence-peer": `/bin/fence --dir a\`},
	})
	if err != nil {
		t.Fatalf("Build: %v", err)
	}

	if !strings.Contains(out, `fence-peer "/bin/fence --dir a\\";`) {
		t.Errorf("the trailing backslash escaped the closing quote:\n%s", out)
	}
}

// A quote HAS a spelling — drbd-utils' own esc() writes it as \" and drbdadm
// reads it back. An earlier revision refused the value outright, which turned
// away input drbdadm handles and broke every reconcile on a cluster already
// carrying one.
func TestQuotedValueEscapesAQuoteRatherThanRefusingIt(t *testing.T) {
	out, err := drbd.Build(drbd.Resource{
		Name:     "r0",
		Handlers: map[string]string{"fence-peer": `/bin/fence --tag "x"`},
	})
	if err != nil {
		t.Fatalf("a value carrying a quote was refused, but drbdadm round-trips it: %v", err)
	}

	if !strings.Contains(out, `fence-peer "/bin/fence --tag \"x\"";`) {
		t.Errorf("the quote was not escaped:\n%s", out)
	}
}

// What genuinely has no spelling: a newline ends the string in the scanner's
// own grammar, a carriage return lands inside the value on the node, and NUL
// truncates it in the C lexer.
func TestBuildRefusesAValueWithNoSpelling(t *testing.T) {
	for name, r := range map[string]drbd.Resource{
		"newline":         {Name: "r0", Options: map[string]string{"on-no-data-accessible": "a\nb"}},
		"carriage return": {Name: "r0", Handlers: map[string]string{"fence-peer": "/bin/f\ra"}},
		"nul":             {Name: "r0", Net: drbd.Net{SharedSecret: "se\x00cret"}},
	} {
		out, err := drbd.Build(r)
		if err == nil {
			t.Errorf("%s: a value with no drbd.conf spelling was rendered anyway:\n%s", name, out)

			continue
		}

		if !errors.Is(err, drbd.ErrUnrepresentableValue) {
			t.Errorf("%s: unexpected error: %v", name, err)
		}
	}
}

// The secret goes out through writeNet's own emitters rather than
// writeOption, so it needs its own pin: it is quoted by name, and its
// contents are escaped by the same rule.
func TestSharedSecretIsEscapedOnBothNetPaths(t *testing.T) {
	typed, err := drbd.Build(drbd.Resource{
		Name: "r0",
		Net:  drbd.Net{SharedSecret: `s3cr3t\with\slash`},
	})
	if err != nil {
		t.Fatalf("Build (typed field): %v", err)
	}

	if !strings.Contains(typed, `shared-secret "s3cr3t\\with\\slash";`) {
		t.Errorf("the typed shared secret was not escaped, so the two ends of the "+
			"mesh authenticate with different strings:\n%s", typed)
	}

	fromProps, err := drbd.Build(drbd.Resource{
		Name: "r0",
		Net:  drbd.Net{Options: map[string]string{"shared-secret": `s3cr3t\with\slash`}},
	})
	if err != nil {
		t.Fatalf("Build (net option): %v", err)
	}

	if !strings.Contains(fromProps, `shared-secret "s3cr3t\\with\\slash";`) {
		t.Errorf("the shared secret arriving as a net option was not escaped:\n%s", fromProps)
	}
}

// drbdadm's bare-token rule is an allow-list — [a-zA-Z0-9/._-], up to 80
// characters — not a deny-list of dangerous punctuation. An enumerated list
// of characters to quote looked equivalent and let '+', '=', ',' and '%'
// through, so a base64-ish handler value went out as
// `fence-peer abcDEF+/=;` and drbdadm answered "Parse error: ';' expected",
// which takes down the whole .res on that node at the next reconcile.
//
// The values here are the corpus that was fed to drbdadm 9.22.0: the first
// group failed to parse when emitted bare, the second was read back
// unquoted and must stay that way.
func TestNeedsQuotingFollowsTheBareTokenRule(t *testing.T) {
	quoted := map[string]string{
		"base64 padding": "abcDEF+/=",
		"comma":          "a,b",
		"percent":        "50%",
		"colon":          "10.0.0.1:7000",
		"space":          "/usr/bin/fence --tag x",
		"hash":           "/usr/bin/fence-peer#1.sh",
		"over 80 chars":  strings.Repeat("a", 81),
		"empty":          "",
	}

	for name, value := range quoted {
		out, err := drbd.Build(drbd.Resource{
			Name:     "r0",
			Handlers: map[string]string{"fence-peer": value},
		})
		if err != nil {
			t.Fatalf("%s: Build: %v", name, err)
		}

		if !strings.Contains(out, `fence-peer "`) {
			t.Errorf("%s: %q was emitted bare, which drbdadm cannot parse:\n%s", name, value, out)
		}
	}

	bare := map[string]string{
		"keyword":     "detach",
		"number":      "60",
		"path":        "/usr/lib/drbd/crm-fence-peer.9.sh",
		"algorithm":   "sha1",
		"size suffix": "10240k",
		"decimal":     "1.5",
		"negative":    "-1",
		"exactly 80":  strings.Repeat("a", 80),
	}

	for name, value := range bare {
		out, err := drbd.Build(drbd.Resource{
			Name:     "r0",
			Handlers: map[string]string{"fence-peer": value},
		})
		if err != nil {
			t.Fatalf("%s: Build: %v", name, err)
		}

		if !strings.Contains(out, "fence-peer "+value+";") {
			t.Errorf("%s: %q gained quotes it does not need:\n%s", name, value, out)
		}
	}
}

// TestVolumeOptionsRenderInsideTheLocalVolume: a volume's own disk
// options (LINSTOR's volume-definition DrbdOptions/Disk/*, block-size
// first among them) belong in a `disk { }` block inside that volume,
// where LINSTOR's ConfFileBuilder writes them. Rendered anywhere else
// they either apply to every volume or, on a peer's block, to nothing.
func TestVolumeOptionsRenderInsideTheLocalVolume(t *testing.T) {
	got, err := drbd.Build(drbd.Resource{
		Name: "pvc-1",
		Hosts: []drbd.Host{
			{NodeName: "n1", Address: "10.0.0.1", Port: 7000, NodeID: 0, IsLocal: true},
			{NodeName: "n2", Address: "10.0.0.2", Port: 7000, NodeID: 1},
		},
		Volumes: []drbd.Volume{
			{
				Number: 0, Device: "/dev/drbd1000", Disk: "/dev/zvol/p/pvc-1_00000", Minor: 1000,
				Options: map[string]string{"block-size": "4096", "discard-zeroes-if-aligned": "yes"},
			},
			{Number: 1, Device: "/dev/drbd1001", Disk: "/dev/zvol/p/pvc-1_00001", Minor: 1001},
		},
	})
	if err != nil {
		t.Fatalf("Build: %v", err)
	}

	want := "    volume 0 {\n" +
		"      device /dev/drbd1000 minor 1000;\n" +
		"      disk /dev/zvol/p/pvc-1_00000;\n" +
		"      meta-disk internal;\n" +
		"      disk {\n" +
		"        block-size 4096;\n" +
		"        discard-zeroes-if-aligned yes;\n" +
		"      }\n" +
		"    }\n" +
		"    volume 1 {\n" +
		"      device /dev/drbd1001 minor 1001;\n" +
		"      disk /dev/zvol/p/pvc-1_00001;\n" +
		"      meta-disk internal;\n" +
		"    }\n"
	if !strings.Contains(got, want) {
		t.Errorf("volume 0 must carry its own disk block and volume 1 none; got:\n%s", got)
	}

	if strings.Count(got, "block-size") != 1 {
		t.Errorf("block-size must render once, in the local volume only; got:\n%s", got)
	}
}

// TestVolumeOptionValueWithNoSpellingIsRefused: a volume's options go
// through the same value check as every other block.
func TestVolumeOptionValueWithNoSpellingIsRefused(t *testing.T) {
	_, err := drbd.Build(drbd.Resource{
		Name:  "pvc-1",
		Hosts: []drbd.Host{{NodeName: "n1", Address: "10.0.0.1", Port: 7000, IsLocal: true}},
		Volumes: []drbd.Volume{{
			Number: 0, Device: "/dev/drbd1000", Disk: "/dev/x", Minor: 1000,
			Options: map[string]string{"block-size": "4096\n}"},
		}},
	})
	if !errors.Is(err, drbd.ErrUnrepresentableValue) {
		t.Fatalf("Build = %v, want ErrUnrepresentableValue", err)
	}
}
