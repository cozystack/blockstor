---
title: "Shared-LUN storage"
linkTitle: "Shared-LUN storage"
weight: 55
description: "One LVM volume group on a SAN LUN that several nodes see: thick and qcow2 volumes, live migration, snapshots."
---

A shared-LUN pool is one LVM volume group on a block device that several nodes see at once: a SAN LUN over iSCSI or Fibre Channel, or a cloud volume attached to several instances. There is one copy of the data and no DRBD. A volume in the pool can be attached on any node that sees the LUN, so a pod or a KubeVirt VM can move between those nodes without copying data.

Use it when your storage already lives on a SAN and you want Kubernetes volumes on it: VM disks that live-migrate between nodes, or volumes that must follow their pod to any node of a rack. Use the [replicated pools](../layer-stack/) when your data lives on the nodes' own disks.

A shared pool gives no redundancy of its own. The LUN is a single point of failure, and its durability is the SAN's business.

## Two pool kinds over one volume group

| Pool kind | `linstor` shows | A volume is | Snapshots and clones | Two nodes at once |
|---|---|---|---|---|
| `SHARED_LVM` | `LVM` with a shared space | a thick LV, the size you asked for | no | both nodes read and write the LV |
| `SHARED_LVM_QCOW2` | `LVM_THIN` with a shared space | a qcow2 image on an LV that grows as it is written, served by `qemu-storage-daemon` over VDUSE | yes | the nodes take turns: only for a live migration |

Both kinds can sit on the same volume group. Register two pools per node, for example `san` and `san-thin`, with the same volume group and the same shared space id, and pick one per StorageClass. The capacity of the volume group is counted once.

## How it works

- **A shared space** is the LUN. blockstor keeps one `SharedSpace` object per space, named by its id, with the identity of the volume group and its capacity. Each node that sees the LUN has its own pool row in the space.
- **One writer of LVM metadata.** One satellite at a time, the holder of a Kubernetes Lease, creates, extends and removes LVs. The other nodes only activate, refresh and deactivate the LVs they attach. The Kubernetes API is the channel between nodes: while the API server is unreachable nothing is created, resized or attached, and attached volumes keep running.
- **Attachments, not replicas.** A volume has one row in `linstor resource list` per node that attached it at some point. No row owns the data. A node may map a volume only while the volume's `SharedVolume` object names it, and a node that may still be writing is never left out of that decision: an attach elsewhere waits until the node lets go or there is evidence that it is down.
- **Fencing in the storage.** When the LUN supports SCSI-3 persistent reservations, every node registers its own key, and a node declared down has its key preempted before its volumes move, so the storage rejects its writes even if the declaration was wrong. Without reservations the declaration is trusted as given. See [Nodes, failures and removal](operations/).

## What is not available

- DRBD and LUKS in the layer stack of a shared pool. A volume's stack is `STORAGE` alone.
- Snapshots and clones on `SHARED_LVM`. CDI clones such volumes with its host-assisted copy; see [Snapshots and clones](snapshots/#raw-pools-and-cdi).
- In-place snapshot rollback, backups and snapshot shipping, as for every pool kind.
- Reclaiming space from a qcow2 volume whose guest freed it: its LV never shrinks.

## Pages in this section

- [Setting up a shared space](setup/): host requirements, the volume group, the pools and the StorageClass.
- [qcow2 volumes](qcow2/): the thin kind, how volumes grow, live migration.
- [Snapshots and clones](snapshots/) of qcow2 volumes.
- [Nodes, failures and removal](operations/): what you see, node loss and fencing, removing a space, a LUN that is gone.

The design documents in the repository explain every rule on these pages: [`docs/shared-lun.md`](https://github.com/cozystack/blockstor/blob/main/docs/shared-lun.md) for the pool, attachments and fencing, [`docs/shared-lun-qcow2.md`](https://github.com/cozystack/blockstor/blob/main/docs/shared-lun-qcow2.md) for qcow2 volumes, and [`docs/shared-lun-snapshots.md`](https://github.com/cozystack/blockstor/blob/main/docs/shared-lun-snapshots.md) for snapshots.
