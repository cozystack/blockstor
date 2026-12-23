---
title: "Compatibility with LINSTOR"
linkTitle: "Compatibility with LINSTOR"
weight: 80
description: "Where blockstor behaves differently from LINSTOR, and what is not there."
---

Blockstor implements the LINSTOR REST API, so `linstor-csi`, `piraeus-operator`, `ha-controller`, `golinstor` and the `linstor` client work against it. This page lists the differences an operator can notice. The full list, kept for the project's parity tests, is in [`docs/cli-parity-known-deltas.md`](https://github.com/cozystack/blockstor/blob/main/docs/cli-parity-known-deltas.md).

## Not implemented

| Feature | What happens |
|---|---|
| Backups, backup shipping, remotes such as S3 | The API answers `501 Not Implemented`. Use snapshots and restore inside the cluster. |
| Schedules | The API answers `501 Not Implemented`. |
| `advise` | Not available. |
| In-place snapshot rollback | Refused on purpose, because it destroys every newer snapshot. Restore the snapshot into a new volume instead. |
| Per-connection DRBD peer options (`resource-connection drbd-peer-options`) | Not available. |
| External DRBD metadata (`StorPoolNameDrbdMeta`) | Not supported yet. |
| Other providers: SPDK, NVMe-oF, OpenFlex, Exos | Not supported. |

## Behaves differently

| Area | LINSTOR | Blockstor |
|---|---|---|
| Active network interface | `linstor node interface modify --active` switches the satellite's connection to another interface. | Has no effect. DRBD uses the address picked in the order described in [Networking and ports](../networking/#which-address-replication-uses), not an active flag. A change of address reaches DRBD after the node's satellite pod restarts. |
| Default action on lost quorum | `on-no-quorum io-error` | `on-no-quorum suspend-io`: I/O blocks until quorum returns and then resumes, so a replica that was cut off does not get stuck after the network heals. |
| Shrinking a volume | Allowed for stacks that support it. | Refused. `--force` lowers the size in the definition only; the backing devices and DRBD keep their size. |
| DRBD ports and minors | Ports from 7000, minors from 1000. | Ports from 20000 to 20999, minors from 20000. Blockstor can run on the same nodes as LINSTOR without collisions. Change the port range per node with the `DrbdOptions/TcpPortRange` property. |
| Spawning more replicas than there are nodes | Fails and places nothing. | Places as many replicas as it can, reports the shortfall, and adds the rest when more nodes join. |
| Turning a tiebreaker into a replica with data | Can skip the initial sync. | Runs a full sync, to avoid a DRBD split where both sides refuse to connect. |
| Removing a replica below quorum | Removes the quorum options from the definition and prints a note. | Sets `quorum off` explicitly, with the same effect on DRBD. |
| DRBD option values | Validated against the DRBD schema. | Not validated: a wrong value is stored and fails later on the node. Check values before you set them. |
| Autoplacer weights | `MaxFreeSpace` is 1, the other weights 0. | All four weights default to 1. |
| `controller version` | Reports a git commit hash. | Through the REST API, release images report the commit they were built from. A development build that was not given one reports a placeholder instead. |
| `node info` | Shows OS, CPU and memory. | These fields are empty. |
| `volume-definition delete` while a satellite is offline | Removes the volume definition anyway, with a warning that the satellite is not connected. That node's volume stays on disk, and nothing deletes it later. | Keeps the volume definition, flagged `DELETE`, until every replica's satellite has deleted its volume, and warns which nodes it is waiting for. The controller removes the definition once they have. For a node that is gone for good, `node lost` removes its replicas and lets the delete finish. With every satellite running, the delete works as in LINSTOR, apart from the quorum recompute in the next row. |
| `volume-definition delete` on a resource with quorum | Leaves the replica that removes the volume last holding its remaining volumes: with `on-no-quorum suspend-io` their I/O stays suspended, with `io-error` a Primary's requests fail, although every volume left has quorum. It lasts until another DRBD state change or a manual `drbdsetup resume-io`. | On a Secondary whose remaining volumes have quorum and no opener, the satellite removes the volume itself before `drbdadm adjust` would, with `on-no-quorum` set to `io-error` for the removal and back afterwards, so the resource is never suspended; should the resource be promoted or a remaining volume opened meanwhile, `suspend-io` is set back at once. Wherever the volume is removed another way, the satellite switches `on-no-quorum` to the other policy and back once the volume is out of DRBD, which has DRBD recompute quorum from the volumes left and lifts no other suspension; it does so only when every volume left has quorum. |
| Snapshots on local thick LVM | Not supported. | Supported. A replica whose volume still has snapshots cannot be deleted until they are, since removing the volume would remove them. |
| Shared storage pools | `storage-pool create lvm` or `lvmthin` with `--shared-space` makes a pool whose volumes are activated on several nodes. | `--shared-space` on `lvm` and `lvmthin` keeps only its meaning as a free space manager name. Pools on a shared LUN are created with `blockstor storage-pool create shared-lvm` or `shared-lvm-qcow2` on a volume group you created, and show as `LVM` or `LVM_THIN` with a shared space. `physical-storage create-device-pool` with a shared space is refused. See [Shared-LUN storage](../shared-lun/). |
| A volume of a shared pool on two nodes | Both nodes activate the volume and write. | The same on a `shared-lvm` pool. On a `shared-lvm-qcow2` pool the two nodes take turns: one of them has the image at a time, which serves a live migration. A third node is refused. |
| Snapshots of a shared pool | Listed on the nodes they were taken on. | On a `shared-lvm-qcow2` pool, listed on every node of the space that is not fenced; `--nodes` on create is ignored, and on delete must name every listed node. A clone deletes its internal snapshot once it is complete. A `shared-lvm` pool has no snapshots. |
| Declaring a pool's storage lost | No such call. A pool whose storage is gone keeps its replicas in `DELETING` until `node lost`, or `vgcreate` of an empty volume group with the old name. | `blockstor storage-pool lost` and `DELETE /v1/nodes/{node}/storage-pools/{pool}/lost`. The `linstor` client cannot send it. See [Operations](../operations/#declaring-a-pools-storage-lost). |

## Using the `linstor` client

The `linstor` client works against blockstor's API server. Port-forward the plain HTTP port and point the client at it. That port has no authentication. It listens on the pod's loopback address, so a port-forward reaches it and other pods do not; see [Networking and ports](../networking/#the-api-server).

```sh
kubectl -n blockstor-system port-forward deploy/blockstor-apiserver 3370:3370
linstor --controllers http://localhost:3370 node list
```

For everyday work the [`blockstor` CLI](../cli/) is simpler: it needs no port-forward and no certificates, and it accepts the same commands.
