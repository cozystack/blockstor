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

package drbd

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/cockroachdb/errors"

	"github.com/cozystack/blockstor/pkg/naming"
)

// KernelResource is one resource of `drbdsetup status --json`, reduced to
// what the satellite's DRBD workarounds read: who holds the device open,
// the role and forced I/O failures, and how each peer's resync is going.
type KernelResource struct {
	Name            string             `json:"name"`
	Role            string             `json:"role"`
	ForceIOFailures yesNo              `json:"force-io-failures"`
	Devices         []KernelDevice     `json:"devices"`
	Connections     []KernelConnection `json:"connections"`
}

// KernelDevice is one local volume of a KernelResource.
type KernelDevice struct {
	Volume    int32  `json:"volume"`
	DiskState string `json:"disk-state"`
	Open      yesNo  `json:"open"`
	// Quorum is nil when drbd-utils did not report it.
	Quorum *yesNo `json:"quorum"`
}

// KernelConnection is one peer of a KernelResource. PeerNodeID is nil
// when drbd-utils did not report it.
type KernelConnection struct {
	Name            string             `json:"name"`
	PeerNodeID      *int32             `json:"peer-node-id"`
	ConnectionState string             `json:"connection-state"`
	PeerRole        string             `json:"peer-role"`
	PeerDevices     []KernelPeerDevice `json:"peer_devices"`
}

// KernelPeerDevice is one volume of a peer connection. PercentInSync and
// OutOfSync are nil when drbd-utils did not report them. Received and
// OutOfSync are in KiB: the kernel reports both in sectors
// (peer_dev_received is recv_cnt in drbd_nl.c), and drbdsetup halves
// them when it prints the JSON (user/v9/drbdsetup.c). Pending counts the
// requests this node sent the peer that wait for its answer, Unacked the
// ones the peer sent this node that this node has not completed yet (the
// kernel's ap_pending+rs_pending and unacked_cnt).
type KernelPeerDevice struct {
	Volume           int32    `json:"volume"`
	ReplicationState string   `json:"replication-state"`
	PeerDiskState    string   `json:"peer-disk-state"`
	ResyncSuspended  string   `json:"resync-suspended"`
	PercentInSync    *float64 `json:"percent-in-sync"`
	Received         int64    `json:"received"`
	OutOfSync        *int64   `json:"out-of-sync"`
	Pending          int64    `json:"pending"`
	Unacked          int64    `json:"unacked"`
}

// yesNo is a drbd-utils flag: a JSON boolean, or "yes"/"no" as some
// releases print it.
type yesNo bool

// UnmarshalJSON accepts true/false and "yes"/"no"/"true"/"false".
func (b *yesNo) UnmarshalJSON(raw []byte) error {
	switch strings.Trim(string(bytes.TrimSpace(raw)), `"`) {
	case "true", wireYes:
		*b = true
	default:
		*b = false
	}

	return nil
}

// KernelStatus reads every DRBD resource the kernel holds in one
// `drbdsetup status --json` call. A kernel with none reads as empty. The
// call is bounded like every other status query: the workaround loop
// reads it on every pass and again while it holds a resource, so a
// wedged dump would otherwise stop the loop and that resource's applies.
func (a *Adm) KernelStatus(ctx context.Context) ([]KernelResource, error) {
	return a.kernelStatus(ctx, "--json")
}

// KernelResourceStatus reads the same kernel view, scoped to one resource.
func (a *Adm) KernelResourceStatus(ctx context.Context, name string) ([]KernelResource, error) {
	return a.kernelStatus(ctx, name, "--json")
}

// DisconnectPeer drops this node's connection to peer for resource,
// `drbdadm disconnect <resource>:<peer>`. Nothing on disk changes.
func (a *Adm) DisconnectPeer(ctx context.Context, resource, peer string) error {
	return a.run(ctx, "disconnect", resource+":"+peer)
}

// ForceDisconnectTimeout bounds one forced disconnect. On the stand it
// returned within 3 s where the plain one hit drbdadm's 10 s limit.
const ForceDisconnectTimeout = 30 * time.Second

// ForceDisconnectPeer drops this node's connection to peer, whose node id
// is peerNodeID, for resource with `drbdsetup disconnect <resource>
// <peer-node-id> --force`: the link goes down without waiting for the
// cluster-wide state change a plain disconnect waits on, which never
// commits while a peer stops draining the link. Nothing on disk changes,
// here or on the peer. Bounded by ForceDisconnectTimeout.
func (a *Adm) ForceDisconnectPeer(ctx context.Context, resource, peer string, peerNodeID int32) error {
	timeout := a.forceDisconnectTimeout
	if timeout <= 0 {
		timeout = ForceDisconnectTimeout
	}

	callCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	_, err := a.exec.Run(callCtx, "drbdsetup", "disconnect", resource, strconv.Itoa(int(peerNodeID)), "--force")
	if err != nil {
		return errors.Wrapf(err, "drbdsetup disconnect %s %d --force (%s)", resource, peerNodeID, peer)
	}

	return nil
}

// ConnectPeer connects this node to peer for resource again, `drbdadm
// connect <resource>:<peer>`.
func (a *Adm) ConnectPeer(ctx context.Context, resource, peer string) error {
	return a.run(ctx, "connect", resource+":"+peer)
}

// IdlePrimary reports a resource that is Primary on this node while none
// of its volumes is open: nobody uses it, so demoting it loses nothing.
func (r *KernelResource) IdlePrimary() bool {
	return r.Role == string(RolePrimary) && len(r.Devices) > 0 && r.unused()
}

// UnusedSecondaryFailingIO reports a Secondary that still forces I/O
// failures while none of its volumes is open.
func (r *KernelResource) UnusedSecondaryFailingIO() bool {
	return r.Role == "Secondary" && bool(r.ForceIOFailures) && len(r.Devices) > 0 && r.unused()
}

// SoleUpToDateOfAPrimaryPeer reports a resource a connected peer is
// Primary of while, for some volume, this node's disk is UpToDate and no
// connected peer reports an UpToDate disk of its own: that Primary's
// I/O depends on this replica, so taking it down, even for a moment, can
// leave the Primary without good data or quorum.
func (r *KernelResource) SoleUpToDateOfAPrimaryPeer() bool {
	primaryPeer := slices.ContainsFunc(r.Connections, func(c KernelConnection) bool {
		return c.ConnectionState == string(ConnectionStateConnected) && c.PeerRole == string(RolePrimary)
	})
	if !primaryPeer {
		return false
	}

	return slices.ContainsFunc(r.Devices, func(d KernelDevice) bool {
		return d.DiskState == string(DiskStateUpToDate) && !r.peerUpToDate(d.Volume)
	})
}

// Inconsistent reports whether some local volume of the resource is
// Inconsistent.
func (r *KernelResource) Inconsistent() bool {
	return slices.ContainsFunc(r.Devices, func(d KernelDevice) bool {
		return d.DiskState == string(DiskStateInconsistent)
	})
}

// InconsistentSecondary reports whether the resource is Secondary here
// and every local volume is Inconsistent: no Primary's I/O runs through
// this node, and it holds nothing a resync could take as its source, a
// resync only ever targets an Inconsistent disk (LINBIT/drbd#153).
func (r *KernelResource) InconsistentSecondary() bool {
	return r.Role == string(RoleSecondary) && len(r.Devices) > 0 &&
		!slices.ContainsFunc(r.Devices, func(d KernelDevice) bool {
			return d.DiskState != string(DiskStateInconsistent)
		})
}

// PeerNodeID is the node id of this node's connection to peer, as
// `drbdsetup` names a connection, and false when the status did not
// report it.
func (r *KernelResource) PeerNodeID(peer string) (int32, bool) {
	i := slices.IndexFunc(r.Connections, func(c KernelConnection) bool { return c.Name == peer && c.PeerNodeID != nil })
	if i < 0 {
		return 0, false
	}

	return *r.Connections[i].PeerNodeID, true
}

// PeerPrimary reports whether this node's connection to peer is
// Connected to a Primary.
func (r *KernelResource) PeerPrimary(peer string) bool {
	return slices.ContainsFunc(r.Connections, func(c KernelConnection) bool {
		return c.Name == peer && c.ConnectionState == string(ConnectionStateConnected) &&
			c.PeerRole == string(RolePrimary)
	})
}

// SyncTargetOf reports whether some local volume of the resource is
// SyncTarget of peer, over a Connected link.
func (r *KernelResource) SyncTargetOf(peer string) bool {
	return slices.ContainsFunc(r.Connections, func(c KernelConnection) bool {
		return c.Name == peer && c.ConnectionState == string(ConnectionStateConnected) &&
			slices.ContainsFunc(c.PeerDevices, func(p KernelPeerDevice) bool {
				return p.ReplicationState == string(ReplicationStateSyncTarget)
			})
	})
}

// SourceRuledOutBesides reports whether no connection but the ones to
// peers can bring this node a resync source: every other one is
// StandAlone, or Connected to a peer whose every volume is Diskless. A
// link still connecting, or down and retrying, may lead to a peer with
// an UpToDate disk, and its handshake can complete as soon as another
// link of the resource drops; a Connected peer with a disk may be one
// already.
func (r *KernelResource) SourceRuledOutBesides(peers ...string) bool {
	return !slices.ContainsFunc(r.Connections, func(c KernelConnection) bool {
		if slices.Contains(peers, c.Name) || c.ConnectionState == string(ConnectionStateStandAlone) {
			return false
		}

		if c.ConnectionState != string(ConnectionStateConnected) || len(c.PeerDevices) == 0 {
			return true
		}

		return slices.ContainsFunc(c.PeerDevices, func(p KernelPeerDevice) bool {
			return p.PeerDiskState != string(DiskStateDiskless)
		})
	})
}

// ResyncDependency is the shape of a resync that can stall on another
// peer: a local Inconsistent volume of the resource is SyncTarget of one
// peer (Active) while its resync from another one (Paused) waits on it
// (resync-suspended:dependency). ok is false when the resource is not in
// that shape, or drbd-utils did not report out-of-sync for the active
// peer.
func (r *KernelResource) ResyncDependency() (ResyncDependency, bool) {
	for _, dev := range r.Devices {
		if dev.DiskState != string(DiskStateInconsistent) {
			continue
		}

		dep := ResyncDependency{Volume: dev.Volume}

		for _, conn := range r.Connections {
			for _, peerDevice := range conn.PeerDevices {
				if peerDevice.Volume != dev.Volume {
					continue
				}

				switch {
				case dep.Active == "" && peerDevice.ReplicationState == "SyncTarget" && peerDevice.OutOfSync != nil:
					dep.Active = conn.Name
					dep.OutOfSync = *peerDevice.OutOfSync
					dep.Received = peerDevice.Received
					dep.Outstanding = peerDevice.Pending + peerDevice.Unacked

					if peerDevice.PercentInSync != nil {
						dep.PercentInSync = *peerDevice.PercentInSync
					}
				case dep.Paused == "" && slices.Contains(strings.Split(peerDevice.ResyncSuspended, ","), "dependency"):
					dep.Paused = conn.Name
					dep.PausedConnected = conn.ConnectionState == string(ConnectionStateConnected)
					dep.PausedOutstanding = peerDevice.Pending + peerDevice.Unacked
				}
			}
		}

		if dep.Active != "" && dep.Paused != "" {
			dep.ActiveOnlyCopy = dep.PausedConnected && !r.peerUpToDateExcept(dev.Volume, dep.Active)

			return dep, true
		}
	}

	return ResyncDependency{}, false
}

// ResyncDependency is one volume resyncing from Active while its resync
// from Paused waits on it, with how far the resync from Active got.
// OutOfSync and Received are in KiB; Outstanding is the resync requests
// and replies of the Active link not completed yet (pending + unacked).
// PausedOutstanding is the same count on the Paused link: resync
// requests sent to that peer before it was paused that it never
// answered, the ones the active resync's replies can defer to.
// PausedConnected is whether the Paused link is Connected; one that is
// not holds no requests (a disconnect drops them) and has a disk this
// node cannot read. ActiveOnlyCopy is whether Active holds the only
// UpToDate disk of the volume this node sees, the Paused peer connected
// and lacking the data too: the shape of an initial sync, where the data
// exists on its source alone. A Paused peer stuck connecting is not
// taken for an empty one: a wedged link to Active holds the two-phase
// commit of its connect back, and it can be UpToDate all the while.
type ResyncDependency struct {
	Volume            int32
	Active            string
	Paused            string
	PercentInSync     float64
	OutOfSync         int64
	Received          int64
	Outstanding       int64
	PausedOutstanding int64
	PausedConnected   bool
	ActiveOnlyCopy    bool
}

// PrimaryRuledOut reports whether this node can tell that no replica of
// the resource is Primary: it is Secondary itself, and every configured
// connection is Connected to a Secondary. A peer that is not connected
// may be Primary for all this node knows.
func (r *KernelResource) PrimaryRuledOut() bool {
	return r.PrimaryRuledOutBesides("")
}

// PrimaryRuledOutBesides is PrimaryRuledOut over every connection but the
// one to peer: the peer a reconnect would connect, whose role cannot be
// read while it is StandAlone. The Primary that matters to that reconnect
// is a third node writing to both ends, and any other link that is not
// Connected, StandAlone ones included, may lead to one.
func (r *KernelResource) PrimaryRuledOutBesides(peer string) bool {
	return r.Role == string(RoleSecondary) && !slices.ContainsFunc(r.Connections, func(c KernelConnection) bool {
		return c.Name != peer &&
			(c.ConnectionState != string(ConnectionStateConnected) || c.PeerRole != string(RoleSecondary))
	})
}

// StandAlone reports whether this node's connection to peer is
// configured and StandAlone: dropped, and connected again by nothing but
// a `drbdadm connect` or adjust.
func (r *KernelResource) StandAlone(peer string) bool {
	return slices.ContainsFunc(r.Connections, func(c KernelConnection) bool {
		return c.Name == peer && c.ConnectionState == string(ConnectionStateStandAlone)
	})
}

// StandAlonePeers is the peers whose connection is StandAlone.
func (r *KernelResource) StandAlonePeers() []string {
	var peers []string

	for _, c := range r.Connections {
		if c.ConnectionState == string(ConnectionStateStandAlone) {
			peers = append(peers, c.Name)
		}
	}

	return peers
}

// peerUpToDate reports whether a connected peer has an UpToDate disk of
// volume.
func (r *KernelResource) peerUpToDate(volume int32) bool {
	return r.peerUpToDateExcept(volume, "")
}

// peerUpToDateExcept reports whether a connected peer other than skip has
// an UpToDate disk of volume.
func (r *KernelResource) peerUpToDateExcept(volume int32, skip string) bool {
	return slices.ContainsFunc(r.Connections, func(c KernelConnection) bool {
		return c.Name != skip && c.ConnectionState == string(ConnectionStateConnected) &&
			slices.ContainsFunc(c.PeerDevices, func(p KernelPeerDevice) bool {
				return p.Volume == volume && p.PeerDiskState == string(DiskStateUpToDate)
			})
	})
}

// unused reports whether no local volume of the resource is open.
func (r *KernelResource) unused() bool {
	return !slices.ContainsFunc(r.Devices, func(d KernelDevice) bool { return bool(d.Open) })
}

func (a *Adm) kernelStatus(ctx context.Context, args ...string) ([]KernelResource, error) {
	out, err := a.status(ctx, args...)
	if err != nil {
		if isResourceNotLoadedErr(err, out) {
			return nil, nil
		}

		return nil, errors.Wrap(err, "drbdsetup status --json")
	}

	var resources []KernelResource

	if len(bytes.TrimSpace(out)) == 0 {
		return nil, nil
	}

	err = json.Unmarshal(out, &resources)
	if err != nil {
		return nil, errors.Wrap(err, "parse drbdsetup status --json")
	}

	return resources, nil
}

// NotCurrent says why this node's replica cannot be taken for a current
// copy of the data, or "" when it can. peers are the nodes whose replicas
// it has to agree with.
//
// The disk state alone does not answer that. A replica cut off from its
// peers stays UpToDate for as long as it is alone, whatever they write
// meanwhile, and only the handshake after it reconnects tells it that it
// is behind. So every one of peers has to be connected, and no connected
// node, one of peers or not, may still have the handshake ahead of it or
// be a source this replica is to copy from. A node that is not one of
// peers may be away as long as this side has quorum; with quorum off that
// says nothing, see DataPeersWithoutQuorum.
func (r *KernelResource) NotCurrent(peers []string) string {
	if len(r.Devices) == 0 {
		return "the kernel reports no volume"
	}

	for i := range r.Devices {
		dev := &r.Devices[i]

		if DiskState(dev.DiskState) != DiskStateUpToDate {
			return fmt.Sprintf("volume %d is %s", dev.Volume, dev.DiskState)
		}

		if dev.Quorum != nil && !bool(*dev.Quorum) {
			return fmt.Sprintf("volume %d has no quorum", dev.Volume)
		}
	}

	for _, peer := range peers {
		if !slices.ContainsFunc(r.Connections, func(c KernelConnection) bool { return naming.Same(c.Name, peer) }) {
			return "no connection to node '" + peer + "'"
		}
	}

	for i := range r.Connections {
		conn := &r.Connections[i]

		if !conn.connected() && !slices.ContainsFunc(peers, func(p string) bool { return naming.Same(p, conn.Name) }) {
			continue
		}

		if reason := conn.behind(); reason != "" {
			return reason
		}
	}

	return ""
}

// Writers lists the connected nodes on which the resource is Primary.
func (r *KernelResource) Writers() []string {
	var writers []string

	for i := range r.Connections {
		if r.Connections[i].connected() && Role(r.Connections[i].PeerRole) == RolePrimary {
			writers = append(writers, r.Connections[i].Name)
		}
	}

	return writers
}

// Away lists the nodes this one is not connected to.
func (r *KernelResource) Away() []string {
	var away []string

	for i := range r.Connections {
		if !r.Connections[i].connected() {
			away = append(away, r.Connections[i].Name)
		}
	}

	return away
}

func (c *KernelConnection) connected() bool {
	return ConnectionState(c.ConnectionState) == ConnectionStateConnected
}

// behind says why the local replica may lack data this peer has, or ""
// when the handshake with it settled that it does not.
func (c *KernelConnection) behind() string {
	if !c.connected() {
		return "connection to node '" + c.Name + "' is " + c.ConnectionState
	}

	if len(c.PeerDevices) == 0 {
		return "node '" + c.Name + "' reports no volume"
	}

	for i := range c.PeerDevices {
		dev := &c.PeerDevices[i]

		//nolint:exhaustive // any other state, a new one included, leaves it open which side is behind
		switch ReplicationState(dev.ReplicationState) {
		case ReplicationStateEstablished, ReplicationStateSyncSource, ReplicationStatePausedSyncS,
			ReplicationStateStartingSyncS, ReplicationStateWFBitMapS, ReplicationStateVerifyS,
			ReplicationStateVerifyT, ReplicationStateAhead:
		default:
			return fmt.Sprintf("volume %d is %s with node '%s'", dev.Volume, dev.ReplicationState, c.Name)
		}
	}

	return ""
}
