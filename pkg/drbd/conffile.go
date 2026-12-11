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

// Package drbd builds drbd-9 `.res` files and (later) wraps drbdadm /
// drbdsetup. The Builder produces deterministic output — same input →
// byte-identical file — so a reconciler can `cmp -s` against the on-disk
// version and skip a noisy `drbdadm adjust` when nothing changed.
package drbd

import (
	"fmt"
	"sort"
	"strings"

	"github.com/cockroachdb/errors"

	"github.com/cozystack/blockstor/pkg/naming"
)

// Resource is the top-level drbd-9 resource definition. It maps 1:1 to
// the contents of `/etc/drbd.d/<name>.res`.
type Resource struct {
	// Name is the resource name (typically the LINSTOR resource
	// definition name, e.g. "pvc-1"). Required.
	Name string

	// Net configures the `net { ... }` section.
	Net Net

	// Hosts lists every peer participating in this resource. The full
	// set is emitted as `on <node> { ... }` blocks plus a complete
	// connection mesh.
	Hosts []Host

	// Volumes are the data volumes attached to this resource. A
	// resource may have N volumes (multi-volume support); each gets
	// its own `volume <n> { ... }` block under every `on` block.
	Volumes []Volume

	// Options is a passthrough for top-level drbd `options { ... }`
	// keys — e.g. `on-no-quorum`, `quorum`, `auto-promote`. Sorted
	// before emission for stable output.
	Options map[string]string

	// Disk carries DrbdOptions/Disk/* values (e.g. `on-io-error`,
	// `c-plan-ahead`) and renders as a resource-scope `disk { ... }`
	// block. drbd-9 rejects these keys inside `options{}` — they
	// must live in their own block. See Bug 258.
	Disk map[string]string

	// Handlers carries DrbdOptions/Handlers/* values (e.g.
	// `fence-peer`, `after-resync-target`) and renders as a
	// resource-scope `handlers { ... }` block. Same rationale as
	// Disk — drbd-9 has a dedicated section for these.
	Handlers map[string]string

	// PeerDevice carries DrbdOptions/PeerDevice/* values (e.g.
	// `c-fill-target`, `c-max-rate`) and renders as a `disk { ... }`
	// sub-block INSIDE each `connection { ... }` block — drbd-9's
	// scope for peer-device-flavour options. The same map applies to
	// every connection; per-peer overrides aren't surfaced here
	// today (matches upstream LINSTOR's fallback path when no
	// per-resource-connection prop override exists).
	PeerDevice map[string]string

	// Connections carries explicit per-peer-pair overrides used by
	// the multi-path-DRBD feature (scenario 3.7, UG9 §"Creating
	// multiple DRBD paths with LINSTOR"). For any (NodeA, NodeB)
	// pair present here with a non-empty Paths slice, the rendered
	// `connection { … }` block emits one `path { host A address …;
	// host B address …; }` sub-block per Path INSTEAD of the
	// default `host A address …; host B address …;` lines derived
	// from each Host's Address. drbd-9 drops the implicit default
	// path as soon as any explicit path is present, so the renderer
	// mirrors that.
	//
	// Pairs missing from Connections (or present with no Paths)
	// keep the default render: a single connection block with the
	// two implicit host-address lines. Pair ordering inside a
	// ResourceConnection is logical, not lexicographic — the
	// renderer always emits the entry whose NodeA matches the
	// lexicographically-smaller host as `host A` of each path.
	Connections []ResourceConnection
}

// ResourceConnection is one peer-pair override used to render
// multi-path DRBD connections. See Resource.Connections.
type ResourceConnection struct {
	// NodeA, NodeB identify the two endpoints — must match the
	// NodeName of two entries in Resource.Hosts.
	NodeA string
	NodeB string
	// Paths is the explicit list of replication paths. Empty slice
	// means "fall back to the default render" (renderer treats it
	// the same as the connection not being present).
	Paths []ResourcePath
	// Net carries the `net { … }` options of this one connection
	// (allow-two-primaries, protocol, …). drbd-9 applies them over the
	// resource-wide `net` section for this peer pair only, which is how
	// a live migration opens a single connection to two Primaries.
	Net map[string]string
}

// ResourcePath is one `path { … }` sub-block inside a multi-path
// connection.
type ResourcePath struct {
	// Name is the operator-facing identifier (path1, path2, …).
	// drbd-9 does not write it to the .res file — DRBD identifies
	// paths positionally — but we keep it on the Go struct so the
	// REST layer can do idempotent UPSERT and per-path DELETE.
	Name string
	// AddressA, AddressB are the IPv4/IPv6 host addresses for the
	// `host <NodeA> address …;` / `host <NodeB> address …;` lines
	// inside the path block. Port is reused from each Host's Port
	// — drbd uses one port per connection, not per path.
	AddressA string
	AddressB string
}

// Net mirrors the drbd-9 `net { ... }` section.
type Net struct {
	// ProtocolC selects synchronous replication. drbd-9 supports A/B/C
	// but in practice we always run C; a bool keeps the API tight.
	ProtocolC bool

	// SharedSecret is the cluster-internal authentication secret. When
	// non-empty it is emitted as `shared-secret "<value>";`.
	SharedSecret string

	// Options are arbitrary `net` knobs (after-sb-0pri, max-buffers,
	// rcvbuf-size, …). Keys are sorted before emission.
	Options map[string]string
}

// Host is one node participating in the resource.
type Host struct {
	// NodeName matches the LINSTOR Node name and the `on <name>`
	// header drbd uses for routing.
	NodeName string

	// Address is the IPv4 or IPv6 address DRBD binds to.
	Address string

	// Port is the TCP port for replication; identical across all
	// peers of a single resource.
	Port int

	// NodeID is the drbd-9 node identifier (0..31). Must be unique
	// within the resource's host list.
	NodeID int

	// IsLocal marks this host as the satellite rendering the .res
	// file (only one host per resource has this true). Peer hosts
	// get a placeholder `disk` value upstream LINSTOR uses
	// (`/dev/drbd/this/is/not/used`) — drbd never reads the peer
	// host's `disk` field, but the parser refuses an empty one and
	// treats `none` as DISKLESS, so a constant placeholder is what
	// upstream emits.
	IsLocal bool

	// Diskless marks the host as a DRBD diskless replica — `disk`
	// must be rendered as the literal `none`. Same value on local
	// vs. peer hosts: a peer that's diskless still gets `none`,
	// not the placeholder.
	Diskless bool
}

// Volume is one data volume on the resource.
type Volume struct {
	// Number is the drbd volume index (0-based). Stable across peers.
	Number int

	// Device is the consumer-side device node path (typically
	// `/dev/drbdNNNN`).
	Device string

	// Disk is the backing block device on this peer (the LV / zvol /
	// loop file produced by the storage provider).
	Disk string

	// Minor is the kernel minor number that backs Device. drbd
	// assigns these globally on the node, so it is the controller's
	// job to allocate one and pin it here.
	Minor int

	// MetaDisk, when non-empty, routes DRBD activity-log + bitmap +
	// generation-id state to a SEPARATE backing block device — the
	// upstream LINSTOR `StorPoolNameDrbdMeta` feature (UG9
	// §"Using external DRBD metadata"). The renderer emits
	// `meta-disk <MetaDisk>;` for the local diskful host instead of
	// the default `meta-disk internal;` line. Empty value → internal
	// metadata (the default, where metadata lives at the tail of the
	// data device).
	//
	// Peer hosts still get `meta-disk internal;` rendered — drbd
	// never reads the peer-side meta-disk path, and emitting a real
	// path here would tie every peer's .res to this satellite's
	// local meta-pool layout, breaking the deterministic render
	// across peers.
	MetaDisk string

	// Options are the volume's own disk options: what LINSTOR keeps
	// under DrbdOptions/Disk/* on the volume definition, block-size
	// above all. They render as a `disk { }` block inside the local
	// host's `volume N { }`, the place LINSTOR's ConfFileBuilder puts
	// them, and override the resource-scope `disk { }` for this volume
	// only. Keys are bare option names, without the DrbdOptions/Disk/
	// prefix.
	//
	// A peer's block does not carry them: drbdadm applies a volume's
	// options to the local device only, and a peer's volume options are
	// that peer's to render.
	Options map[string]string
}

// Build renders r into a drbd-9 `.res` file body. The output is
// deterministic: map keys are sorted, host order follows Hosts as
// passed, and the connection mesh emits pairs in lexicographic (i, j)
// order with i < j.
//
//nolint:gocritic // value receiver matches the upstream LINSTOR builder API and ergonomic for one-shot callers.
func Build(r Resource) (string, error) {
	if r.Name == "" {
		return "", errors.New("drbd: resource name is required")
	}

	err := checkValues(&r)
	if err != nil {
		return "", err
	}

	var b strings.Builder

	fmt.Fprintf(&b, "resource %s {\n", r.Name)

	// Emit the top-level `protocol …;` clause only when the user has
	// NOT supplied an explicit `DrbdOptions/Net/protocol` override.
	// Any `Net.Options["protocol"]` value lands inside `net { … }`
	// via writeNet; stamping a second clause at the resource top
	// level would let drbd pick the outer (default) value and
	// silently ignore the operator's choice.
	if r.Net.ProtocolC && r.Net.Options["protocol"] == "" {
		b.WriteString("  protocol C;\n")
	}

	writeNet(&b, r.Net)
	writeOptions(&b, r.Options)
	writeNamedBlock(&b, "disk", r.Disk)
	writeNamedBlock(&b, "handlers", r.Handlers)

	for i := range r.Hosts {
		writeOnBlock(&b, &r.Hosts[i], r.Volumes)
	}

	writeConnectionMesh(&b, r.Hosts, r.Connections, r.PeerDevice)

	b.WriteString("}\n")

	return b.String(), nil
}

// writeOption emits one `key value;` line, quoting the value when drbdadm's
// grammar needs it.
//
// Most option values are bare keywords or numbers and must stay unquoted, so
// this quotes what would not survive as a bare token. That set is much wider
// than whitespace and punctuation: drbdadm's bare-token rule accepts only
// [a-zA-Z0-9/._-], so '+', '=', ',' and '%' all end the token early and the
// file fails to parse. See needsQuoting.
//
// Emitting such a value verbatim does not fail loudly. drbdadm reads the
// first token and treats the rest as syntax, so a fence-peer handler with a
// --timeout argument becomes a parse error in a file the operator never
// edited, and it surfaces at the moment DRBD needs to fence rather than at
// configuration time.
func writeOption(b *strings.Builder, indent, key, value string) {
	if needsQuoting(value) {
		fmt.Fprintf(b, "%s%s %s;\n", indent, key, quoteValue(value))

		return
	}

	fmt.Fprintf(b, "%s%s %s;\n", indent, key, value)
}

// quoteValue wraps a value in the quotes drbd's grammar uses, escaping the
// two bytes its lexer treats specially.
//
// drbdadm's scanner accepts a backslash followed by any non-newline byte
// inside a double-quoted string (`DQSTRING` in drbdadm_scanner.fl) and runs
// `unescape()` over the token, which drops the backslash and copies the next
// byte verbatim. drbd-utils' own writer, `esc()` in shared_tool.c, therefore
// escapes `"` and `\` and nothing else. This mirrors it.
//
// Emitting the value literally instead is what an earlier revision did, and
// it corrupts two shapes: `--path a\b` reaches the handler as `--path ab`,
// and a value ending in a backslash escapes the closing quote, which makes
// the whole .res a parse error rather than one bad option.
func quoteValue(value string) string {
	var out strings.Builder

	out.Grow(len(value) + 2)
	out.WriteByte('"')

	for i := range len(value) {
		if value[i] == '"' || value[i] == '\\' {
			out.WriteByte('\\')
		}

		out.WriteByte(value[i])
	}

	out.WriteByte('"')

	return out.String()
}

// ErrUnrepresentableValue refuses a value drbd.conf cannot spell. Exported
// so a caller validating operator input can tell it from a malformed
// resource and report which value was rejected.
var ErrUnrepresentableValue = errors.New("drbd: value cannot be represented in drbd.conf")

// ValidateOptionValue refuses a value that has no spelling in a drbd.conf
// string at all.
//
// That is a much smaller set than an earlier revision assumed. A quote and a
// backslash both have one — quoteValue escapes them the way drbd-utils does,
// and drbdadm reads them back. What is left with no spelling is a newline,
// which ends the string in the scanner's own grammar; a carriage return,
// which survives the parse but lands inside the value on the node; and NUL,
// which the C lexer treats as end-of-string and silently truncates the value
// there.
//
// Refusing here names the option at the moment the config is built, rather
// than shipping a file that parses into something else.
//
// Exported so an API handler can refuse operator input at the edge. Build
// refuses it too, but that happens on the node at reconcile time, by which
// point the value is stored and the resource simply fails to configure.
func ValidateOptionValue(block, key, value string) error {
	i := strings.IndexAny(value, "\n\r\x00")
	if i < 0 {
		return nil
	}

	return fmt.Errorf("%w: %s option %q carries %q", ErrUnrepresentableValue, block, key, value[i:i+1])
}

// optionBlock is one named set of options checkValues walks.
type optionBlock struct {
	name string
	opts map[string]string
}

// checkValues walks every free-form value a resource carries. Blocks are
// visited in a fixed order so the same resource always names the same option.
func checkValues(r *Resource) error {
	err := ValidateOptionValue(SectionNet, sharedSecretOption, r.Net.SharedSecret)
	if err != nil {
		return err
	}

	blocks := []optionBlock{
		{SectionNet, r.Net.Options},
		{SectionOptions, r.Options},
		{SectionDisk, r.Disk},
		{SectionHandlers, r.Handlers},
		{SectionPeerDevice, r.PeerDevice},
	}

	for _, vol := range r.Volumes {
		blocks = append(blocks, optionBlock{fmt.Sprintf("volume %d %s", vol.Number, SectionDisk), vol.Options})
	}

	for i := range r.Connections {
		blocks = append(blocks, optionBlock{SectionNet, r.Connections[i].Net})
	}

	for _, block := range blocks {
		for _, key := range sortedKeys(block.opts) {
			err := ValidateOptionValue(block.name, key, block.opts[key])
			if err != nil {
				return err
			}
		}
	}

	return nil
}

// needsQuoting reports whether a value would not survive as a bare drbd
// token.
//
// The rule is drbd-utils' own, from esc() in shared_tool.c: a value is
// emitted bare only when every byte is in [a-zA-Z0-9/._-] and it is at most
// 80 characters. Everything else gets quotes.
//
// An enumerated list of "dangerous" characters looked equivalent and was not.
// It covered whitespace, quotes, braces, semicolons and '#', and let through
// '+', '=', ',' and '%' — so a base64-ish handler value went out as
// `fence-peer abcDEF+/=;` and drbdadm answered "Parse error: ';' expected".
// That takes down the whole .res on that node, not one option, at the next
// reconcile. Allow-listing what is known to be safe cannot fail that way: a
// character nobody thought about gets quoted, which is always valid.
//
// An empty value is quoted too: `key ;` is not valid syntax.
func needsQuoting(value string) bool {
	if value == "" || len(value) > bareTokenMaxLen {
		return true
	}

	for i := range len(value) {
		if !isBareTokenByte(value[i]) {
			return true
		}
	}

	return false
}

// bareTokenMaxLen is the length past which drbd-utils quotes regardless of
// content.
const bareTokenMaxLen = 80

// isBareTokenByte reports whether a byte may appear in an unquoted drbd
// token: [a-zA-Z0-9/._-].
func isBareTokenByte(c byte) bool {
	switch {
	case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9':
		return true
	case c == '/', c == '.', c == '_', c == '-':
		return true
	default:
		return false
	}
}

// sharedSecretOption is the drbd net option carrying the peer
// authentication secret. Unlike every other net option, its value is a
// quoted string.
const sharedSecretOption = "shared-secret"

// DefaultCramHMACAlg is the digest LINSTOR writes next to the shared
// secret of every resource it authenticates. The renderer never adds it
// on its own: DRBD authenticates peers only once cram-hmac-alg is set,
// and a satellite that started doing so for a resource whose peers have
// not been rolled yet fails every handshake with them. It is written as
// DrbdOptions/Net/cram-hmac-alg, by the LINSTOR converter for a
// definition LINSTOR authenticated and by an operator for any other.
const DefaultCramHMACAlg = "sha1"

// writeNet emits the `net { … }` block when there is anything to emit
// (a shared secret or any free-form option). drbd treats an empty `net
// {}` as legal but noisy, so we skip it entirely when unused.
//
// cram-hmac-alg is rendered only as an option like any other, never
// inferred from a shared secret; see DefaultCramHMACAlg.
func writeNet(b *strings.Builder, n Net) {
	if n.SharedSecret == "" && len(n.Options) == 0 {
		return
	}

	b.WriteString("  net {\n")

	if n.SharedSecret != "" {
		fmt.Fprintf(b, "    %s %s;\n", sharedSecretOption, quoteValue(n.SharedSecret))
	}

	for _, option := range sortedKeys(n.Options) {
		// shared-secret is the one net option drbd's grammar spells as
		// a quoted string; every other value is a bare keyword or a
		// number and must stay verbatim. LINSTOR generates the secret
		// in base64, so it routinely carries '+', '/' or '=', which
		// drbdadm rejects unquoted. The typed field above wins when a
		// resource carries the secret both ways, so drbdadm never sees
		// the key twice.
		// Compared case-insensitively for the same reason the metadata
		// probe is: a key that arrives spelled differently must not
		// slip past the quoting and reach drbdadm bare. Every producer
		// writes the canonical lowercase today, so this is a guard
		// against a future one, not a fix for a live bug.
		if strings.EqualFold(option, sharedSecretOption) {
			if n.SharedSecret == "" {
				fmt.Fprintf(b, "    %s %s;\n", option, quoteValue(n.Options[option]))
			}

			continue
		}

		writeOption(b, "    ", option, n.Options[option])
	}

	b.WriteString("  }\n")
}

// writeOptions emits the top-level `options { … }` block. Empty map →
// no block; matches drbd's "absent means default" semantics.
func writeOptions(b *strings.Builder, opts map[string]string) {
	if len(opts) == 0 {
		return
	}

	b.WriteString("  options {\n")

	for _, k := range sortedKeys(opts) {
		writeOption(b, "    ", k, opts[k])
	}

	b.WriteString("  }\n")
}

// writeNamedBlock emits a resource-scope `<name> { … }` block from a
// sorted key/value map. Empty map → no block. Used for the `disk { }`
// and `handlers { }` sections that Bug 258 routed away from the
// catch-all `options { }` block. Indentation matches the existing
// `options { }` block at the resource level.
func writeNamedBlock(b *strings.Builder, name string, opts map[string]string) {
	if len(opts) == 0 {
		return
	}

	fmt.Fprintf(b, "  %s {\n", name)

	// Quoted only where a bare token would not survive. A handler that is
	// just a path stays as it was; one carrying arguments — the ordinary
	// way to configure fencing — gets the quotes it has always needed.
	for _, k := range sortedKeys(opts) {
		writeOption(b, "    ", k, opts[k])
	}

	b.WriteString("  }\n")
}

// writeOnBlock emits one `on <node> { … }` block including every volume
// definition for this peer. The `disk` value follows upstream LINSTOR's
// ConfFileBuilder:
//   - DISKLESS host (local or peer) → `none`
//   - local diskful host → the real backing path (Volume.Disk)
//   - peer diskful host → the literal placeholder `/dev/drbd/this/is/not/used`
//
// The peer placeholder exists because drbd never reads the peer's
// `disk` field but the parser rejects empty / requires a stable
// non-`none` token; using each peer's actual backing path would
// also clash when a peer is mid-conversion from diskless and its
// path is reported as `none`.
const peerDiskPlaceholder = "/dev/drbd/this/is/not/used"

func formatDRBDAddress(address string, port int) string {
	if strings.Contains(address, ":") {
		return fmt.Sprintf("ipv6 [%s]:%d", strings.Trim(address, "[]"), port)
	}

	return fmt.Sprintf("%s:%d", address, port)
}

func writeOnBlock(b *strings.Builder, host *Host, vols []Volume) {
	fmt.Fprintf(b, "  on %s {\n", host.NodeName)
	fmt.Fprintf(b, "    address %s;\n", formatDRBDAddress(host.Address, host.Port))
	fmt.Fprintf(b, "    node-id %d;\n", host.NodeID)

	for _, vol := range vols {
		fmt.Fprintf(b, "    volume %d {\n", vol.Number)
		fmt.Fprintf(b, "      device %s minor %d;\n", vol.Device, vol.Minor)
		fmt.Fprintf(b, "      disk %s;\n", diskField(host, vol))
		fmt.Fprintf(b, "      meta-disk %s;\n", metaField(host, vol))

		if host.IsLocal && len(vol.Options) > 0 {
			b.WriteString("      disk {\n")

			for _, k := range sortedKeys(vol.Options) {
				writeOption(b, "        ", k, vol.Options[k])
			}

			b.WriteString("      }\n")
		}

		b.WriteString("    }\n")
	}

	b.WriteString("  }\n")
}

// diskField picks the `disk` value to render for one (host, volume)
// pair. See writeOnBlock for the precedence.
func diskField(host *Host, vol Volume) string {
	switch {
	case host.Diskless:
		return "none"
	case host.IsLocal:
		return vol.Disk
	default:
		return peerDiskPlaceholder
	}
}

// metaField picks the `meta-disk` value to render. For the local
// diskful host with a non-empty Volume.MetaDisk we emit the external
// path (scenario 6.18 — `StorPoolNameDrbdMeta`); for everyone else
// (diskless, peers, local with empty MetaDisk) we emit `internal`.
//
// Note: drbd's `meta-disk` accepts `internal`, `<device>`, or
// `<device> [<index>]`. We render only the `internal` and bare-
// device forms — indexed external metadata isn't on the surface yet
// and upstream LINSTOR's StorPoolNameDrbdMeta path always carves a
// per-volume LV/zvol rather than packing multiple replicas into one
// metadata device.
func metaField(host *Host, vol Volume) string {
	if host.IsLocal && !host.Diskless && vol.MetaDisk != "" {
		return vol.MetaDisk
	}

	return "internal"
}

// writeConnectionMesh emits one `connection { … }` block per (i, j)
// host pair with i < j. drbd-9 requires the mesh to be explicit; with
// N>2 peers an implicit "everyone talks to everyone" doesn't exist.
//
// When `conns` carries an entry whose (NodeA, NodeB) matches the
// pair (in either order) AND has at least one Path, the connection
// block emits one `path { host A address …; host B address …; }`
// sub-block per Path instead of the default inline
// `host A address …; host B address …;` pair. drbd-9 ignores the
// implicit default path as soon as any explicit path appears, so we
// drop the default lines from the connection block in that case —
// otherwise drbdadm-adjust would silently rewrite our .res and
// trigger phantom reloads on every reconcile.
func writeConnectionMesh(b *strings.Builder, hosts []Host, conns []ResourceConnection, peerDevice map[string]string) {
	if len(hosts) < minMeshPeers {
		return
	}

	for i := range hosts {
		for k := i + 1; k < len(hosts); k++ {
			writeOneConnection(b, &hosts[i], &hosts[k], conns, peerDevice)
		}
	}
}

// writeOneConnection emits a single `connection { … }` block for the
// (hostA, hostB) pair. Either a multi-path block (when conns has an
// entry with at least one Path) or the default two-line inline pair.
// When peerDevice is non-empty it is rendered as a `disk { … }`
// sub-block — drbd-9's scope for peer-device-flavour options like
// `c-fill-target` / `c-max-rate`. Bug 258 routed these out of the
// resource-scope `options{}` block; this emits them at the correct
// scope so drbdadm accepts the .res.
func writeOneConnection(b *strings.Builder, hostA, hostB *Host, conns []ResourceConnection, peerDevice map[string]string) {
	b.WriteString("  connection {\n")

	conn := lookupConnection(conns, hostA.NodeName, hostB.NodeName)

	if paths := conn.Paths; len(paths) > 0 {
		writePathBlocks(b, hostA, hostB, paths)
	} else {
		fmt.Fprintf(b, "    host %s address %s;\n", hostA.NodeName, formatDRBDAddress(hostA.Address, hostA.Port))
		fmt.Fprintf(b, "    host %s address %s;\n", hostB.NodeName, formatDRBDAddress(hostB.Address, hostB.Port))
	}

	if len(conn.Net) > 0 {
		b.WriteString("    net {\n")

		for _, k := range sortedKeys(conn.Net) {
			writeOption(b, "      ", k, conn.Net[k])
		}

		b.WriteString("    }\n")
	}

	if len(peerDevice) > 0 {
		b.WriteString("    disk {\n")

		for _, k := range sortedKeys(peerDevice) {
			writeOption(b, "      ", k, peerDevice[k])
		}

		b.WriteString("    }\n")
	}

	b.WriteString("  }\n")
}

// lookupConnection returns the per-pair override for the (a, b) host
// pair, matching either (NodeA=a, NodeB=b) or the swapped form, or the
// zero ResourceConnection when there is none. The returned Paths are
// oriented so each Path's AddressA belongs to `a` (the
// lexicographically-first host of the rendered mesh pair), regardless
// of which order the operator stored on the ResourceConnection — keeps
// the rendered `host a address …;` line consistent with the on-block
// address we'd otherwise emit. Net options are symmetric and returned
// as stored.
//
// A connection and a host may spell one node differently, so they are
// matched as the store addresses nodes.
func lookupConnection(conns []ResourceConnection, a, b string) ResourceConnection {
	for i := range conns {
		switch {
		case naming.Same(conns[i].NodeA, a) && naming.Same(conns[i].NodeB, b):
			return conns[i]
		case naming.Same(conns[i].NodeA, b) && naming.Same(conns[i].NodeB, a):
			swapped := conns[i]
			swapped.Paths = swapPathSides(conns[i].Paths)

			return swapped
		}
	}

	return ResourceConnection{}
}

// swapPathSides returns a copy of paths with AddressA/AddressB
// flipped on every entry. Used when the operator stored a
// ResourceConnection as (b, a) but the mesh walks (a, b).
func swapPathSides(paths []ResourcePath) []ResourcePath {
	if len(paths) == 0 {
		return nil
	}

	out := make([]ResourcePath, len(paths))
	for i, p := range paths {
		out[i] = ResourcePath{Name: p.Name, AddressA: p.AddressB, AddressB: p.AddressA}
	}

	return out
}

// writePathBlocks emits one `path { host hostA … host hostB … }`
// sub-block per Path. Port is taken from each Host (drbd uses one
// port per connection, not per path).
func writePathBlocks(b *strings.Builder, hostA, hostB *Host, paths []ResourcePath) {
	for _, p := range paths {
		b.WriteString("    path {\n")
		fmt.Fprintf(b, "      host %s address %s;\n", hostA.NodeName, formatDRBDAddress(p.AddressA, hostA.Port))
		fmt.Fprintf(b, "      host %s address %s;\n", hostB.NodeName, formatDRBDAddress(p.AddressB, hostB.Port))
		b.WriteString("    }\n")
	}
}

// sortedKeys returns the keys of m in deterministic order. We don't
// bother with a heap or anything fancy — option maps are tiny (a
// dozen keys at most).
func sortedKeys(m map[string]string) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}

	sort.Strings(keys)

	return keys
}

const minMeshPeers = 2
