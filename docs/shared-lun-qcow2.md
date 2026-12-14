# Shared-LUN pools, phase 2: qcow2 volumes on a shared volume group

Status: implemented through stage 5.5 of section 17 and validated in L1 and envtest, and on a 3-node Talos stand with an LIO target. The stages were built ahead of their gates; the stand then ran the experiments of section 15 against the implementation: X1 to X12 and X14, with the live migrations of X9 through linstor-csi in soaks of 12 h and 4 h (96 of 96 migrations succeeded, no acknowledged write lost, `qemu-img check` clean). Section 15 lists the results, the fixes they led to, and what was not run, among it a surge rollout of the QSD DaemonSet over a supervisor whose volume worker hangs, which is covered by unit tests only. Before the implementation, a hand-driven prototype of the takeover ran (X9, 9.2: one takeover per migration, no error, no data mismatch), and so did the data-path measurements of 2.3 on a file. Phase 1 (`docs/shared-lun.md`: thick volumes on a shared LVM volume group) is its own pull request; this phase is a second pull request stacked on it, and carries the edits of the phase 1 document that it implies. This document replaces the thin-volume parts of the phase 1 document: sections 6.3, 6.4, 7.1 to 7.4 and 8.4, the qcow2 bullet of 6.6, the `SHARED_LVM_QCOW2` column of 4.2, the qcow2 row of the table in 8.1, stages 5 and 6 of section 12, and decisions D14 to D19, D21, D33 and D37. From phase 1 it uses the pool, the LV service and the volume lock, and nothing else; section 2.1 summarises them and section 2.5 says what the lock is in phase 1's code and how this document uses it, so that this document can be read alone. Section 19 says how to deploy it.

A qcow2 volume is a thin-provisioned volume of a shared-LUN pool: a qcow2 image written straight onto a logical volume of the shared, thick volume group. The LV starts small and is extended ahead of the writes. One `qemu-storage-daemon` (QSD) per attached volume opens the image and exports it to the node as a block device over VDUSE. The image has exactly one opener at any time; while a second node is attached, which a KubeVirt live migration needs for a while, that node has a device and nothing else, and the image moves to it when it has I/O.

Every choice where another option was reasonable is marked **Decision (Qn)** with the option taken and why. Choices that add API surface, change what LINSTOR clients see, or trade safety against availability are marked **Decision (QNn)**; they were taken by the owner. Both lists are in section 18. The document keeps three kinds of statement apart: measured on the stand, read in a source, and assumed. Section 15 lists what is assumed and the experiment that settles each.

Decided by the owner:

- two pull requests: shared thick LVM first (phase 1), qcow2 over shared LVM through VDUSE second (this document), stacked on the first;
- the pool kind is `SHARED_LVM_QCOW2`, shown to LINSTOR clients as `LVM_THIN` with `shared_space`;
- no NBD forwarding for the second node of a qcow2 volume; the image moves between the two nodes (section 9);
- blockstor does not fence nodes; that is the work of medik8s, piraeus-ha-controller and the like. What blockstor provides is an exclusive-access lock on a volume, enforced on the storage itself and not only in API state, the way DRBD's quorum is. A node that was deleted from the cluster and still has a volume open keeps blocking it. The lock belongs to phase 1, and so does the choice of what carries it; phase 1 decided it: the exclusion is API state and the fence is a SCSI-3 persistent reservation (`docs/shared-lun.md`, D40 to D52). This document states what it needs of the lock (2.5).

One premise is carried over from phase 1: LVM snapshots are never used. Snapshots as qcow2 chains are a follow-up, and this design must not close the door on them (section 13.1).

## 1. What the operator gets

- A second pool over the same LUN. `san` (kind `SHARED_LVM`) gives raw LVs; `san-thin` (kind `SHARED_LVM_QCOW2`) gives volumes that take space as they are written. Which one a workload gets is the StorageClass's `storagePool`; that is the raw-or-qcow2 switch, per pool.
- The consumer sees an ordinary block device of the full virtual size, `/dev/mapper/bs-<definition>_<number>`, usable by a container (filesystem or raw block) and by a KubeVirt VM (as a raw disk).
- A volume that outruns its LV is paused, not failed: the device is suspended until the LV has grown. This holds when the LV service is away, when the Kubernetes API is away and when the VG is full.
- A storage daemon that dies, and a QSD pod that is replaced for an upgrade, pause the volumes concerned and lose nothing that was acknowledged.
- Live migration of a VM on a qcow2 volume (stage 5.5, QN4): the image moves to the target node at the switchover (section 9).

Not in this phase: snapshots and clones, LUKS, reclaiming space from a volume that shrank, a direct vhost-vdpa path for VMs (section 13).

## 2. Where we start

### 2.1 What phase 1 provides

| Thing | What it is | Where |
|---|---|---|
| `SharedSpace` | one per LUN: VG identity, capacity, policy | `api/v1alpha1/sharedspace_types.go:208` |
| The LV service | creates, extends and removes LVs of the shared VG: the coordinator, the satellite that holds the Lease of the space and is the only writer of VG metadata (phase 1, D9). This document says "coordinator" for it | `pkg/sharedlun/coordinator/coordinator.go` |
| `SharedVolume` | one per LV: `format` (`raw` or `qcow2`), `virtualSizeKib`, `physicalSizeKib`, `maxPhysicalSizeKib`, and `spec.attach`: the nodes that are meant to have the volume (at most two) and `writerNode`, the one meant to have the image open | `api/v1alpha1/sharedvolume_types.go:115-161` |
| `Resource.status.shared[]` | a node's report per volume: state, device path, the LV size it has refreshed to, the size it asks for | `api/v1alpha1/resource_types.go:429-478` |
| The volume lock | the exclusive right to a volume, with a fence on the storage behind it (2.5) | phase 1: the exclusion is API state, `SharedVolume.spec.attach` with its epoch and the epoch-qualified reports (D31, D39); the fence is a SCSI-3 persistent reservation (`docs/shared-lun.md`, D40 to D52) |

The exclusion is read from the API server directly, not from a cache, immediately before every act (phase 1, 6.1). The fence is on the LUN.

Four rules hold everywhere below:

1. An LV of the shared VG is created, resized and removed only through the LV service.
2. A daemon opens an image only on a node that holds the volume's lock, and the supervisor starts it only while the satellite's permit for that volume exists (5.3).
3. A node whose lock went to another node without its release can no longer write to the LUN. That is the fence's guarantee (2.5) and not something the node does; what the node does afterwards is cleanup (8.4).
4. A node that does not answer is assumed to hold whatever the lock says it holds.

What phase 1 left open for qcow2; section 14 lists how this phase closed each:

| Left open | Where in phase 1 |
|---|---|
| The coordinator does not create a qcow2 volume: it parks it in `Creating` with `Created=False, reason NotServed` | `pkg/sharedlun/coordinator/volumes.go:111-119` |
| The controller gives a qcow2 volume `physicalSizeKib` equal to its virtual size and no `maxPhysicalSizeKib` | `internal/controller/shared_volume_controller.go:164-198` |
| The coordinator's extend ignores what attachments ask for | `pkg/sharedlun/coordinator/volumes.go:293-296` |
| A qcow2 member of `nodes` that is not the writer maps nothing | `pkg/sharedlun/attach/node.go:120-124` |
| The second consumer of a qcow2 volume is refused | `pkg/sharedlun/attach/attach.go:197-205`, `pkg/rest/shared_attach.go:65` |
| The kind was spelled `SHARED_LVM_THIN` | `pkg/api/v1/storage_pool.go:127-128` |

### 2.2 The building blocks written before this phase

| Package | What it does | Where |
|---|---|---|
| `pkg/qsd/qmp` | QMP client: exports, block nodes, node statistics, `block_resize`, write threshold, NBD server, `quit`, events | `pkg/qsd/qmp/commands.go:31-125` |
| `pkg/qsd/vdpa` | `vdpa dev add` and `del`, `driver_override` to `virtio_vdpa`, finding the disk of a device, leftovers, `VDUSE_DESTROY_DEV` | `pkg/qsd/vdpa/vdpa.go:119-236`, `pkg/qsd/vdpa/destroy_linux.go:43` |
| `pkg/qsd/daemon` | one daemon per volume: the command line, start, reattach to a surviving kernel device, ordered teardown, `quit` that keeps the kernel device, kill | `pkg/qsd/daemon/spec.go:143-193`, `pkg/qsd/daemon/daemon.go:92-235` |
| `pkg/qsd/dm` | the consumer's `dm-linear`: create, remove, resize, error target, and suspend with a set of reasons | `pkg/qsd/dm/dm.go:75-194`, `pkg/qsd/dm/suspend.go:52-131` |
| `pkg/qsd/supervisor` | a loop converging running daemons to a desired set; the size policy; the watcher turning write offsets into growth requests and suspend decisions | `pkg/qsd/supervisor/supervisor.go:128-264`, `policy.go:50-95`, `watcher.go:67-146` |
| `pkg/qsd/server`, `client`, `cmd/qsd` | the pod's binary and its unix-socket API: list, start, stop, kill, format an image | `pkg/qsd/server/server.go:199-207`, `cmd/qsd/main.go:72-129` |

Before this phase nothing outside `pkg/qsd` and `cmd/qsd` imported these packages, and there was no QSD image and no DaemonSet manifest. Section 14 lists what this phase changed in them; the image and the manifest are in section 19.

### 2.3 Measured on the stand

Three nodes, Talos v1.14.2, kernel 6.18.54, Debian trixie `qemu-storage-daemon` 10.0.13 in a privileged pod, a qcow2 on a file (not yet on an LV of a shared VG).

| Measured | Result |
|---|---|
| `modprobe` from a privileged container on Talos | refused; `vdpa`, `vduse`, `virtio_vdpa` load through the machine configuration, without a reboot |
| `vdpa` netlink from a pod network namespace | fails; works with host network |
| `vduse-blk` export, `vdpa dev add`, 64 MiB written and read back with O_DIRECT | works |
| bus driver with `vhost_vdpa` loaded as well | the device binds to `vhost_vdpa` and no disk appears; `driver_override` to `virtio_vdpa` and a rebind give `/dev/vdX` |
| `block_resize` on the qcow2 node | the host disk shows the new size at once |
| `block-set-write-threshold` on the protocol node | `BLOCK_WRITE_THRESHOLD` fires on the first write past it |
| SIGKILL of the daemon, restart with the same export name and `TMPDIR` | reattaches; a read issued while no daemon ran completed |
| the same with QEMU's cache defaults | 8 of 32 MiB of acknowledged writes lost; `qemu-img check` clean |
| the same with `cache.direct=on` and export `writethrough=on` | nothing lost in three rounds of 64 MiB |
| removing the vDPA device of a daemon that died | hangs while requests are in flight to the device, and blocks the `vdpa` netlink of the whole host meanwhile (`pkg/qsd/daemon/daemon.go:164-176`) |
| swapping the consumer's device to the error target while its daemon is dead | does not complete until a daemon serves the device again (`pkg/qsd/daemon/fallback.go:37-43`) |

### 2.4 Prior art used

- **oVirt vdsm.** A thin volume is a qcow2 on an LV of a VG that one host at a time manages. Growth: a 2560 MiB chunk when less than 2048 MiB is free, capped at 1.1 times the virtual size, triggered by `BLOCK_WRITE_THRESHOLD` with a 2 s poll behind it. A late extension pauses the VM (`werror=enospc`). Snapshots are qcow2 chains, one LV per layer (`doc/thin-provisioning.md`, `lib/vdsm/virt/thinp.py`, read for behaviour only).
- **The LVM+qcow2 CSI driver article** (https://blog.deckhouse.io/lvm-qcow-csi-driver-shared-san-kubernetes-81455201590e, the one `README.md:51` links): qcow2 on LVs of a shared VG, exported by `qemu-storage-daemon` over VDUSE, with a vDPA device for VMs and for containers, and snapshots as chains. Taken from it: the data path. Its text was not re-read for this document, so nothing more is attributed to it.
- **QEMU.** `vduse-blk` since 7.1; `blockdev-set-active` and export `allow-inactive` since 10.0, which only the NBD export supports: any other export refuses `allow-inactive` and activates the node it is put on (`block/export/export.c:143-161`, v10.0.0). A failed write in an export is answered with `VIRTIO_BLK_S_IOERR`: there is no pause on ENOSPC as a VM has.
- **KubeVirt** attaches a PVC as `driver type="raw"` and will not open a qcow2 on a PVC (`pkg/virt-launcher/virtwrap/converter/storage/volume.go`), so the qcow2 has to be hidden below the block device.

### 2.5 The volume lock, as this document needs it

Phase 2 uses the lock as phase 1 decided it (D39 to D52): the exclusion is API state, and the fence is a persistent reservation on the LUN. There is no acquire or release call; this document uses three words for what the code does:

| Word | What it is in the code | Used for |
|---|---|---|
| acquire | the intent write: the node's report `Activating` with `imageOpenEpoch` at the current epoch, acknowledged; then the direct read (`mayMap`, `pkg/sharedlun/attacher`): the node is the writer at that epoch and `Decide` maps, its entry of the space is `Registered` on an enforced space (D50), and no attachment that is not fenced reports the image open (`NobodyElse`, `pkg/sharedlun/attach`) | attach (8.2); taking the image during a live migration (9.2) |
| release | the permit removed, the daemon gone and the LV deactivated, and then the report: `Active` with `imageOpenEpoch` empty at the current epoch when the node gives the image up (9.2), `Inactive` with `releasedEpoch` when it detaches (8.3) | detach (8.3); handing the image over (9.2) |
| lost | the node is in `attach.fenced`: on an enforced space only after its keys were preempted, the preempt verified (D45) and the target drained (D57): while the coordinator's entry says `Fenced` and `settling`, the node keeps the volume | cleanup (8.4) |

The controller moves `writerNode` only on a report of the current epoch that says the image is closed (`MoveWriter`), and the new writer's direct read refuses while any other attachment reports it open, so a stale cache in the controller or in a satellite cannot make two openers.

There is no shared mode and no conversion: section 9 does not need them, because the second node holds nothing until it takes the image.

The lock has two parts:

- **The exclusion, per volume.** One LV, one holder. It decides who may acquire. Between healthy nodes it is all that is ever used: a holder releases, the next one acquires.
- **The fence.** A lock is taken from node N, as opposed to released by it, only together with a fence: N can no longer write to the LUN, because the storage rejects its writes, the ones already queued included. Telling N is not enough. Writes that a daemon has submitted are in the kernel, in the initiator's queue or in a multipath queue, and neither a SIGKILL nor anything else on N can call them back; and a lock is typically taken when a path stalls, which is exactly when writes sit in those queues and land late. The fence has the granularity its mechanism has. It may be wider than one volume, and then "lost" is an event for everything the fence covers.

Further required:

- **A holder that is cut off keeps blocking.** While N is not fenced, nobody else acquires what N holds, whether the Kubernetes API is reachable from N or not and whether N's node object exists or not.
- **Nobody in blockstor decides that a node is dead.** Whoever does (a fencing agent, an operator) says so, and phase 1 fences the node (the evidence, then the preempt). Until then an attach elsewhere waits.

Every safety argument below ends in "the other node acquired the lock", and that sentence is worth what the fence makes it worth.

**Decision (QN11): qcow2 volumes are served on a space without a held reservation, as raw volumes are, and a fence on false evidence is the operator's responsibility, as in phase 1.** Phase 1 serves spaces whose reservation is not held (`Unsupported`, `Disabled`, `Enabling`, and `Enabled` without persistence through power loss) with the evidence trusted as given (phase 1, 9.2), and a `SHARED_LVM_QCOW2` pool of such a space is served the same way: neither the pool nor an attach is refused. The operator sees what phase 1 shows for such a space (phase 1, D48): the Warning in the pool's `reports`, which `linstor sp l` shows in State, the space's `Reservations` condition, and `blockstor_shared_space_reservations`. On a qcow2 pool the Warning adds what a false fence costs there: "on this qcow2 pool such a statement made while the node still runs lets a second daemon open an image the first still writes, which can corrupt the image's metadata beyond what qemu-img check repairs". An out-of-service taint or `node lost` given while the node still runs lets a second daemon open an image whose first daemon still writes from its in-memory L1, L2 and refcount tables: the image's metadata is corrupted, not only the data of the writes in flight, and `qemu-img check -r` cannot be relied on to repair it. On a raw volume the same mistake costs the writes in flight. The alternative, refusing qcow2 pools on spaces that are not enforced, was declined: it would make qcow2 unusable on targets without persistent reservations, which phase 1 serves, and the evidence is the operator's in both kinds. Every qcow2 run on the stand's istgt target, which has no persistent reservations, exercises the API lock only.

What the stand has shown about candidates:

| Candidate | Measured | Against the requirement |
|---|---|---|
| lvmlockd with sanlock, no watchdog | a second activation is refused as long as the lock daemons of both nodes are healthy. When the holder's lock daemons were killed, another node got the lock 142 s later; after a restart of their container, 16 s later. In both cases the old holder's mapping stayed in place and writable, and a write from it landed in the LV the new holder had | fails: the lock lapses by timeout and nothing stops the old holder's I/O |
| lvmlockd with sanlock and a watchdog | not run. By its documentation the host is reset when its lease cannot be renewed and its LVs are still active after a grace time. In a container that means: every end of the lock container with LVs active resets the node | meets it, at the price of node resets on a rollout, an OOM kill or a stall of the LUN |
| SCSI-3 persistent reservations (a write-exclusive reservation among registrants) | after a preempt-and-abort of a node's key, that node's writes were rejected at once with RESERVATION CONFLICT, which the block layer returns as `EBADE`: raw, through a device-mapper device that was already active, and as a bare SCSI command. Reads still worked. The operations took 2 to 8 ms. The preempted node could register a new key by itself and write again. Not run: a preempt while the node has writes queued behind a stalled path | the fence, for a whole node on a whole LUN and not for one LV. It holds as long as a fenced node does not register again and the target keeps its reservation state |

**What phase 1 provides**, and what phase 2 relies on (`docs/shared-lun.md`, D40 to D52):

- **A key per node and per fence epoch**, the same on every path of the node, so that one preempt removes the node and a stale registration cannot be taken for a current one.
- **Registration only with permission.** A satellite registers its key only after a direct read of the API shows its node as a member of the space and not fenced. A node that cannot reach the API cannot register.
- **No self-registration after a preempt.** A component that finds its node's key gone never registers again by itself. The measurement above shows that the storage does not stop it; the rule does. Nothing in phase 2 registers keys at all: the supervisor and the daemons do not, and the satellite's qcow2 code does not.
- **A check after every change of the iSCSI session.** A registration belongs to the initiator port, and a re-login may give the node a new one (measured: the node was unregistered after it, with its writes rejected). The satellite checks its registration after any session or path change and registers again only through the same permission check.
- **The fence is per node and per space.** Fencing N because of one volume takes every volume of that space from N. For qcow2 volumes that is all of them at once (8.4).
- **Reservations that survive a restart of the target.** A production LUN has to offer persistence through power loss (APTPL); without it a restart of the target lets every fenced node back in. The stand's target does not offer it and is good for tests only.
- **A node that is cut off from the API and not fenced** keeps its registration and its volumes, and the exclusion in the API keeps everybody else out, because nothing releases for it. That is the second requirement above, carried by API state and the rule that only a fence takes a lock.

**Decision (QN9): the fence is per node and per LUN, and that width is accepted.** It is the width of the fences that clusters on shared SCSI storage already use: `fence_scsi` in Pacemaker removes a node's key from each shared device, and a Windows Server failover cluster defends its disks with a persistent reservation per disk against a node, not per file or volume on it. A fence for one volume would need a reservation per LV, which SCSI does not have, or a fence in software above the LUN, which is the kind of exclusion that the measurement of sanlock without a watchdog showed lapsing (above). The cost is the one named: a node fenced because of one volume loses every volume of the space and goes through the cleanup of 8.4 for all of them, the ones nobody else wanted included; they attach again elsewhere at once, or on the node once phase 1 lets it back in. An operator who wants a smaller blast radius uses more spaces: one LUN per group of volumes that may be fenced together.

Elsewhere this document says "the lock", "acquire", "release" and "lost" in the meaning of the table above.

What phase 2 needs to learn about the storage target, as X13:

| Question | Why |
|---|---|
| Does the fence hold against queued writes: stall a holder's path with writes in flight, fence it and let another node acquire and allocate, release the stall. `qemu-img check` and a data checksum afterwards | it is the whole safety of sections 8 and 9, and the one case the stand has not run |
| After a fence, what becomes of a volume of the same node that nobody took: its writes fail, and `qemu-img check` on it afterwards reports leaks at most | the fence is wider than the volume it was made for |
| How long do a release and an acquire take between two healthy nodes | it is part of every takeover (9.3) |
| What does a node see when it was fenced: I/O errors from the LUN, a notification, a reset | decides how 8.4 starts |
| A cooperative release with no fence: stall the path under a daemon with writes in flight, `quit`, then SIGKILL. Does the process stay until its I/O has completed, and does `lvchange -an` wait for the I/O below the LV | 8.3 and 9.2 release without a fence and rely on both |

### 2.6 Why qcow2, and not a thin pool or ZFS per volume

A shared LUN can carry a thin format in three ways: qcow2 on a thick LV served by a storage daemon (this document), an LVM thin pool per volume, or a ZFS pool per volume on its own LV. A thin pool or a zpool per node is not an option: its metadata is held by one host, so one volume cannot move without moving every volume of the node, and live migration of a single VM is impossible. lvmlockd allows a thin pool only in exclusive mode for the same reason.

**What was measured.** fio, the eight jobs of the project's earlier benchmarks (4K random write and read at queue depth 1 with fsync, at 128, and 4 jobs × 128; 4M sequential write and read, 60 s each), on one bare-metal node (Xeon W-2295, 36 threads, kernel 6.18, DRBD 9.3.4, ZFS 2.4.4, QEMU 8.2). The backing device was a 40 GiB file in tmpfs behind a loop device, so the figures are the cost of each layer, not of a disk; volumes were 30 GiB. qcow2 was served by `qemu-storage-daemon` over VDUSE with 4 queues, `cache.direct=on,aio=native`, default 64 KiB clusters, measured both on a fresh image and after the whole image was written once. ZVOLs were thick, `volblocksize` 16K, `ashift=12`. CPU is the node's busy time during the run minus an idle sample taken before it, divided by IOPS, fio itself included.

IOPS as a share of the bare device (no DRBD; qcow2 fully allocated):

| | sync write QD1 | write QD128 | write 4×128 | read QD1 | read QD128 | read 4×128 | seq write | seq read |
|---|---|---|---|---|---|---|---|---|
| thick LV | 84% | 94% | 83% | 89% | 91% | 83% | 100% | 97% |
| thin LV | 12% | 75% | 65% | 71% | 76% | 73% | 86% | 71% |
| qcow2 over VDUSE | 14% | 44% | 59% | 18% | 46% | 62% | 55% | 47% |
| ZVOL | 12% | 19% | 42% | 17% | 69% | 90% | 23% | 41% |

Latency in µs, mean / p99 (sync write: the whole write-plus-fsync cycle):

| | sync write QD1 | read QD1 | write QD128 | write 4×128 |
|---|---|---|---|---|
| thick LV | 40 | 21 / 27 | 587 / 1319 | 2198 / 3654 |
| thin LV | 273 | 26 / 27 | 736 / 1958 | 2817 / 16318 |
| qcow2 over VDUSE | 250 | 104 / 230 | 1238 / 3719 | 3104 / 23986 |
| ZVOL | 277 | 107 / 285 | 2949 / 147849 | 4359 / 177209 |

Resources at 4 jobs × 128: CPU per I/O, write / read, was 13 / 13 µs on a thick LV, 21 / 17 µs on a thin LV, 28–31 / 26–28 µs for qcow2 with DRBD on either side of it, and 161 / 63 µs for a ZVOL under DRBD. A storage daemon held 48–78 MiB resident per volume. The ARC grew to its configured maximum (16 GiB) during the ZVOL runs.

What follows from it:

- The three thin formats pay the same for a flush, about 250–280 µs per write-plus-fsync cycle against 40 µs on a thick LV: each commits its metadata.
- A thin LV is the fastest of them everywhere else. qcow2 over VDUSE adds about 75–80 µs to every request, the round trip through user space: a fourfold loss at queue depth 1 on memory, and much less on a real SAN whose own latency is 200–500 µs, where the same 75 µs is 15–35%.
- A ZVOL is the worst: the lowest write throughput, five times the CPU per write, the ARC competing with guests for memory, and p99 write latency of 150–180 ms under load, pauses of the transaction group sync.
- First writes after a snapshot copy a whole chunk or cluster on a thin LV and on qcow2 (64 KiB per 4 KiB written); on memory that copy is free, so this run does not show the cost of snapshots. It is measured separately on a disk.

**Decision (QN12): qcow2 on a thick LV, not a thin pool or a zpool per volume.** The reason is not speed, where a thin pool per volume wins, but what a snapshot is. A thin snapshot and every clone made from it are thin LVs of the same pool and share its metadata and blocks; the pool is active on one node, so a clone runs only where the source runs, and a clone on another node needs a full copy. The same holds for a ZFS clone, which leaves its pool only by `zfs send`. A qcow2 snapshot freezes a layer as a read-only LV that every node of the space can read at once, and every clone is a new top layer over it that runs, and migrates, on any node independently of the source and of the other clones; one golden image serves any number of VMs on any node without a copy (the snapshot design, S12). A thin pool per volume would also break the rule that only the coordinator writes the space's VG metadata: a thin snapshot is created where the pool is active, on the writer's node; a crashed writer leaves a pool that needs `thin_check` before another node takes it; and every volume costs three LVs (data, metadata, spare) in the shared VG. The price of qcow2 is the latency of the user-space path and a daemon's memory per attached volume; both are recorded in 13.3 (vhost-vdpa for VMs) and in the cap (4.3).

| Alternative | Why not |
|---|---|
| a thin pool or a zpool per node | its metadata is held by one host; one volume cannot move without all the others of its node |
| a thin pool per volume | faster, but snapshots and clones stay on the writer's node; snapshots written by the writer, not the coordinator; `thin_check` on takeover after a crash; three LVs per volume in the shared VG |
| a zpool per volume | slowest writes, five times the CPU, ARC pressure, 150 ms write tails; an export and import on every move; per-pool kernel threads on every node |

**Local storage (no shared LUN).** Whether blockstor should also offer qcow2 under DRBD on local disks, in place of a ZVOL or a thin LV under DRBD, is left open by the owner. What was measured: one node, an NVMe through a file on xfs behind a loop device, DRBD with one replica and no network, one run per point.

Against a ZVOL under DRBD, qcow2 under DRBD measured:

| | qcow2 + DRBD | ZVOL + DRBD |
|---|---|---|
| write, 4K QD128 | 77K IOPS | 50K IOPS |
| write, 4K 4×128 | 111K IOPS | 41K IOPS |
| write, QD1 with fsync | 3.4K IOPS | 2.4K IOPS |
| CPU per write | 41 µs | 228 µs |
| write p99 at QD128, on a ramdisk | 3.7 ms | 148 ms |
| read, QD1 | 5.2K IOPS | 9.5K IOPS |
| read, 4×128 | 149K IOPS | 320K IOPS, served from the ARC |
| after a snapshot, QD1 with fsync | 1.3K IOPS | 2.6K IOPS |
| after a snapshot, the first 15 s at 4×128 | 23K IOPS | 40K IOPS |
| after the copy phase, from second 30 | 109K IOPS | 37K IOPS |

Against a thin LV under DRBD there is no clean win: the thin LV is faster at QD1 with fsync and at QD1 reads, qcow2 at parallel writes and after a snapshot. What closes the question is a run on two nodes with DRBD over the network, on a bare NVMe, with volumes larger than the ARC.

Where qcow2 sits against DRBD matters apart from speed. The owner's arguments for writing the image into the DRBD device, rather than putting DRBD on top of the VDUSE device:

- Live migration: every layer sits on a DRBD device, which any node can open, a diskless one too, so the target node opens the same chain the same way it does on a shared LUN.
- Chains across backends: one chain can reference layers on different storage backends, for example a golden base on the shared LUN and a writable top on local disks under DRBD.
- With DRBD on top of VDUSE the image is visible only on its own node, so neither of the two works.

On the ramdisk the two placements measured within ±15% of each other, with no consistent winner. These are arguments for the placement, not a decision: whether local qcow2 is built stays open.

## 3. The model

![qcow2 volume on a shared volume group: data path on the writer, a second consumer, the coordinator](img/shared-lun-qcow2.png)

<!-- Diagram source: img/shared-lun-qcow2.d2; build: d2 --pad 30 shared-lun-qcow2.d2 shared-lun-qcow2.png -->

Three processes on a node take part, and each has one job:

| Process | Lives in | Job | Talks to |
|---|---|---|---|
| satellite | the satellite pod | everything that needs the Kubernetes API, LVM or the lock: acquiring and releasing the volume lock, `lvchange -ay`, `--refresh`, `-an`, the permit (5.3), relaying growth requests | the API; the supervisor's socket |
| supervisor (`blockstor-qsd`) | the QSD pod | everything on the data path that must work without the API: start and restart daemons, the vDPA bus, the consumer's device-mapper device, watching write offsets, suspending | each daemon's QMP socket |
| `qemu-storage-daemon` | the QSD pod, one per attached volume | open the image, serve the VDUSE device | the LV |

The satellite decides whether a volume may be open here. The supervisor keeps open what the satellite asked for, for as long as the satellite's permit is there, and protects it. That split is the main change against phase 1's text, where the satellite drove each daemon over QMP itself, and section 5.2 gives the reason.

## 4. The pool and the volume

### 4.1 Objects

```yaml
apiVersion: blockstor.org/v1alpha1
kind: SharedSpace
metadata:
  name: san-a
spec:
  vgName: san_a
  qcow2:                           # replaces spec.thin; section 7, defaults shown
    extendBelowMiB: 2048           # vdsm's free-space limit
    suspendBelowMiB: 1024
    minExtendStepMiB: 2560         # vdsm's chunk; equal bounds give a fixed step
    maxExtendStepMiB: 2560
    extendHorizonSeconds: 60       # used only when the step range is widened
    growthReservePercent: 0        # off; section 10
---
apiVersion: blockstor.org/v1alpha1
kind: StoragePool
metadata:
  name: san-thin.node-a
spec:
  nodeName: node-a
  poolName: san-thin
  providerKind: SHARED_LVM_QCOW2   # renamed from SHARED_LVM_THIN
  sharedSpaceID: san-a
  props:
    StorDriver/LvmVg: san_a
---
apiVersion: blockstor.org/v1alpha1
kind: SharedVolume
metadata:
  name: pvc-6a1f-00000
spec:
  sharedSpaceID: san-a
  resourceDefinition: pvc-6a1f
  volumeNumber: 0
  format: qcow2
  virtualSizeKib: 104857600        # 100 GiB, what the consumer sees
  physicalSizeKib: 4718592         # floor of the LV size; starts at 4.5 GiB
  maxPhysicalSizeKib: 105922560    # the cap, section 4.3
  attach: {nodes: [node-a], writerNode: node-a}
status:
  phase: Ready
  physicalSizeKib: 15728640        # the LV now
  lvUUID: 0aQ9cF-...
```

and, on the writer's `Resource`, one new field next to the existing ones:

```yaml
status:
  shared:
  - volumeNumber: 0
    state: Active
    refreshedSizeKib: 15728640
    requestedPhysicalSizeKib: 15728640
    allocatedKib: 11534336         # new: highest offset the image has written to
  volumes:
  - volumeNumber: 0
    devicePath: /dev/mapper/bs-pvc-6a1f_00000
    allocatedKib: 15728640         # the LV: what the pool has given up (10)
```

The shared report keeps `allocatedKib` across releases, and a new attach on any node seeds its growth loop from the largest value any node reported (7.4, 9.2).

The conditions are `ImageFull`, `ExtendFailed` and `Contended` on the `SharedVolume` (4.3, 7.4, 9.5) and `GrowthStarved` on the `SharedSpace` (10).

**Decision (QN1): the API surface is as above.** `Resource.status.shared[].allocatedKib` is the one new status field. `SharedSpace.spec.qcow2` replaces `spec.thin` with the six fields of section 7 and 10, each defaulted by the API server and checked by CEL: `suspendBelowMiB < extendBelowMiB`, `minExtendStepMiB <= maxExtendStepMiB`, `suspendBelowMiB >= 64`, `growthReservePercent` between 0 and 90. No object with `spec.thin` holds data (2.1). The satellite turns the fields into the supervisor's policy in one function (`pkg/sharedlun/thin/policy.go`), which the controller uses for the initial size as well.

**Decision (Q1): the kind is `SHARED_LVM_QCOW2`, one pool kind per format over one VG.** The name says what is on the LV; "thin" in LVM's vocabulary means a thin pool, which this is not. A node that wants both formats registers two pools with the same VG and the same `sharedSpaceID`; both report the same free space manager name, so the VG is counted once. Everything in blockstor and LINSTOR that depends on thinness is keyed by pool kind (`pkg/rest/oversubscription.go:56-66`, `pkg/placer/oversub.go:149-158`), and linstor-csi selects by `storagePool`, so a per-volume format property would need a second way to say all of that. The rename touches the enum and its CEL rules (`api/v1alpha1/storagepool_types.go:50-69`), `pkg/api/v1/storage_pool.go:127-170`, `pkg/satellite/factory.go:45-98` and the two oversubscription lists. No object of the old name can hold data: the coordinator never created a qcow2 volume (2.1).

**Decision (Q2): a qcow2 volume is one LV with one image and no backing file.** The LV is named `<definition>_<number>` and tagged with definition, volume number and format, as a raw one (`pkg/sharedlun/vg/vg.go:47-53`). The image is created with 64 KiB clusters, `compat=1.1`, `lazy_refcounts=off` (`pkg/qsd/server/server.go:162-170`), so it is consistent after a crash apart from leaked clusters. The daemon opens it with an explicit driver and `backing: null`: the format is never probed and a header can never make the daemon open another file.

### 4.2 Sizes

| Size | Meaning | Set by |
|---|---|---|
| `spec.virtualSizeKib` | the disk the consumer sees | the volume definition |
| `spec.physicalSizeKib` | floor of the LV size; never decreases | the controller: the initial size at create |
| `spec.maxPhysicalSizeKib` | the cap: the LV never needs to be larger | the controller, from the virtual size (4.3) |
| `status.physicalSizeKib` | the LV now | the coordinator |
| `Resource.status.shared[].requestedPhysicalSizeKib` | what the writer asks for | the writer's satellite |
| `Resource.status.shared[].allocatedKib` | how far into the LV the image has written | the writer's satellite, from the supervisor |
| `Resource.status.volumes[].allocatedKib` | the LV's size, served as `allocated_size_kib` | the writer's satellite |

The initial size is `min(cap, extendBelowMiB + minExtendStepMiB)`, 4.5 GiB with the defaults. vdsm starts a new disk at one chunk, 2.5 GiB, and asks for the next chunk after 512 MiB of writes; this start leaves a full step before the first request. A volume whose cap is below that is fully allocated from the start and never grows. The first LV is never below `suspendBelowMiB`, which the cap keeps as headroom (4.3), so a volume group smaller than the first LV of a one-extent volume, about 1 GiB with the defaults, holds no qcow2 volume at all. The policy is not shrunk to fit: below `suspendBelowMiB` a write could fail instead of pausing (7.4). The coordinator sets the condition `Qcow2PolicyFits` false with reason `PolicyLargerThanSpace` on such a space that has a qcow2 pool, with a Warning Event naming both sizes, and the placer's refusal of a qcow2 volume names the LV it would start with instead of its virtual size. The way out is a larger LUN or a lower `suspendBelowMiB`, which must still exceed what the device's queues can hold in flight.

### 4.3 The cap

**Decision (Q3): the cap is the fully allocated image size plus headroom for leaked clusters, computed in Go.** A fully allocated image needs its data clusters plus L1, L2 and refcount structures. With 64 KiB clusters that is the header, one L2 table per 512 MiB, an L1 table, one refcount block per 2 GiB of image and a refcount table: 107 390 828 544 bytes for 100 GiB, which is what `qemu-img measure` printed (10 GiB: 10 739 318 784; 1 TiB: 1 099 679 662 080; 10 TiB: 10 996 794 392 576). The controller that writes the spec has no `qemu-img`, so the number is computed by a pure function and pinned in a unit test to those four measured values and, on the stand, to `qemu-img measure` over a grid of sizes.

The headroom is `max(1 % of the virtual size, suspendBelowMiB)`, rounded up to an extent; with the defaults that is 1 GiB up to 100 GiB of virtual size and 1 % above. The cap is only a ceiling, not an allocation, so a larger headroom costs nothing until leaked clusters use it. It is never below `suspendBelowMiB` so that the final mark at the cap leaves that much for what is in flight below the device, the same as the second mark does below the cap (below). A daemon killed between the write of a refcount and the write of the L2 entry that uses it leaks that cluster: the image stays consistent and the cluster stays taken until a repair. The leak per kill is bounded by the allocations in flight, megabytes in practice. Phase 1 had one extent of headroom, which one kill under load can exceed; vdsm has 10 %, sized for internal snapshots and bitmaps that are not used here. The 1 % is an assumption until X7 measures the leak. The coordinator sets the condition `ImageFull` on a volume whose LV is at the cap and whose image has written past the size of a fully allocated image (`allocatedKib` above the measured size): leaked clusters are taking the headroom. `qemu-img check -r leaks` on the detached volume frees them. Doing that repair automatically is a follow-up.

**At the cap the volume pauses, it does not fail.** The supervisor arms a final mark at `cap - suspendBelowMiB`, but never below the fully allocated image (`Policy.FullImage`, from the same measurement), which a healthy image does not pass. Only clusters leaked by killed daemons take a volume past it. There the device is suspended as at the second mark, the supervisor reports the volume blocked as `ImageFull`, and the coordinator's condition says why; the volume resumes when its cap grows with a resize or when a repair has freed the clusters and the volume is attached again. Because the headroom is at least `suspendBelowMiB`, the final mark is `cap - suspendBelowMiB` and is never below the fully allocated image, so the promise holds at every size: lack of space pauses a volume and never fails a write. The floor at the fully allocated image only matters for a volume whose `suspendBelowMiB` was raised after its cap was set; the controller recomputes the cap from the current policy at the next resize.

The cap bounds the LV, not the node: every attached volume also costs the memory of its storage daemon, 48–78 MiB resident per volume as measured in 2.6.

| Alternative | Why not |
|---|---|
| `qemu-img measure` at create | needs a call to a QSD pod before the object can be written; the function is thirty lines and exact |
| Keep the cap, or the virtual size, in LVM metadata as an LV tag | the virtual size is already in the qcow2 header and the cap follows from it, so a tag is a third copy that every virtual resize has to keep in step through one more metadata write by the coordinator. The tags that exist (definition, number, format) are enough to rebuild the API objects from a LUN; the sizes are read from the header then |
| vdsm's 1.1 times the virtual size | 10 % of every volume reserved for features this design does not use |

## 5. The storage daemons

### 5.1 One daemon per attached volume

**Decision (Q4): one `qemu-storage-daemon` process per attached qcow2 volume.**

| Option | Why not |
|---|---|
| One daemon per node, every volume an export in it, one QMP socket | A node that lost the lock of one volume has to get that volume's daemon out of the way with SIGKILL, because a graceful close flushes into a LUN that rejects the node's writes and may wait on it (8.4). A shared daemon cannot be killed for one volume. Besides that: one crash or one hung image stalls every volume of the node, and memory is not accounted per volume |
| One Pod per volume | attach would wait for the scheduler and the kubelet and add an object and seconds per volume |

The price is a process per volume. Its memory is not measured (X5): QEMU's qcow2 L2 cache is at most 32 MiB per image by default, which maps 256 GiB of virtual disk without a miss, and each VDUSE device has a kernel bounce buffer of up to 64 MiB. Cache sizes stay at QEMU's defaults until X5 says otherwise (`pkg/qsd/daemon/spec.go:141-142`).

### 5.2 The QSD pod and who does what

**Decision (Q5): the daemons live in their own DaemonSet, `blockstor-qsd`, with a supervisor as the container's main process.**

- Privileged; hostPath `/dev` (for `/dev/vduse/control` and the LVs) and `/run/blockstor/qsd` (shared with the satellite: sockets, specs, each daemon's `TMPDIR`); host network, because the `vdpa` netlink family is reachable only from the host network namespace (measured).
- `updateStrategy: RollingUpdate` with `maxSurge: 1` and `maxUnavailable: 0` (5.6), a priority class of its own, high but below the system classes and with `preemptionPolicy: Never`, no memory limit (a limit on the pod would let the kernel kill any daemon in it), `terminationGracePeriodSeconds: 60`, no node affinity (in Cozystack the nodes that run VMs are often control-plane nodes too).
- Its own image: Debian's `qemu-system-common` and `qemu-utils` (`qemu-storage-daemon` and `qemu-img` 10.0), `iproute2` for `vdpa`, `dmsetup`, and the `qsd` binary. The satellite image gains nothing.
- `/run` is right for the state: the reconnect file `vduse-blk-<name>` must survive a pod restart and must not survive a reboot, after which the kernel devices are gone. After a reboot nothing of a volume is open on the node.

**Decision (Q6): the supervisor owns the whole local data path; the satellite owns LVM and the API.** Phase 1's text had the satellite create the device-mapper device, watch the write offsets over QMP and suspend. The built code already leans the other way: the watcher and the policy are in `pkg/qsd/supervisor`. This design finishes the move:

| Action | Phase 1 text | Now |
|---|---|---|
| start, restart, stop, kill a daemon; vDPA bus | supervisor | supervisor |
| create, resize, remove `/dev/mapper/bs-*` | satellite | supervisor |
| watch write offsets, arm thresholds | satellite, over QMP | supervisor |
| suspend and resume for growth | satellite | supervisor |
| park a device and notice I/O waiting on it (section 9) | not in phase 1 | supervisor |
| `block_resize` for a virtual resize | satellite, over QMP | supervisor, from the spec |
| `lvchange`, the attach protocol, growth requests to the coordinator | satellite | satellite |

The reason is the one failure phase 1 admitted it could not handle: "if the satellite itself is down when the space runs out, nothing suspends and the consumer does get the error". A satellite restarts for every upgrade and after every crash; the QSD pod is the part that is built to stay. A suspend needs no API, only QMP and `dmsetup`, so it belongs where the daemons are. It also gives a useful coupling: a daemon can only write while the process that would suspend it is alive, because both die with the same container. The satellite no longer speaks QMP at all.

The supervisor has no access to the Kubernetes API and no knowledge of the lock. It is told what to run through the socket, and it runs it until told otherwise.

### 5.3 The socket API

`/run/blockstor/qsd/supervisor.sock`, HTTP over a unix socket, as built (`pkg/qsd/server/server.go:199-207`), with these additions:

| Call | Today | Change |
|---|---|---|
| `GET /v1/health` | absent | kernel modules present, QEMU version. The satellite reports a `SHARED_LVM_QCOW2` pool as `Ok` only when this answers and the modules are there; otherwise `Faulty`, with the pool's condition `QSD` False and the pod's answer as its message (`NoQSD` without the state directory, `QSDUnreachable`, `Unhealthy`), and the placer skips the node. `make-available` and `resource activate`, over REST and in the native CLI, refuse a qcow2 volume on that node before anything is written: 409 with `FAIL_STOR_POOL_CONFIGURATION_ERROR` and the condition's reason and message. Raw volumes of the same space are not concerned |
| `PUT /v1/daemons/{name}[?standby=true]` | spec: name, image, driver, aio, queues | the spec also carries the device-mapper name, the virtual size, the growth policy and the cap. Without the query the image is served; with `standby=true` the device is a standby (9.2), and a node that serves the image gives it up. A drain daemon is never asked for: the supervisor starts one itself. Answers with the consumer's device path, not the raw disk. A repeat with a larger virtual size resizes |
| `GET /v1/daemons` | name, running, restarts | adds device path, open count, LV size seen, highest offset, requested size, suspend reasons, the state of a standby device and whether I/O is waiting on it, and a `dmsetup` call on the device that does not return (6.1) |
| `DELETE /v1/daemons/{name}[?kill=true]` | orderly stop, or SIGKILL | the kill also swaps the consumer's device to the error target and tears down through a drain daemon (8.4) |
| `POST /v1/images` | format a qcow2 on a path | unchanged; used by the coordinator's satellite |
| `GET /v1/changes?since=N` | absent | a long poll on the supervisor's change counter: it answers when the counter differs from `N`, or after 25 s with the same one. The counter moves when a volume's kind or standby state changes, a daemon starts or ends, or requests start or stop waiting on an armed device (9.3) |

The satellite polls `GET /v1/daemons` every second for the volumes it has attached; that poll is how a growth request and the allocated size reach the API. It also follows `GET /v1/changes` and looks at its shared replicas at once when the counter moves; a takeover does not wait for the poll.

**Decision (Q18): the supervisor opens an image only while a permit for it exists.** The supervisor restarts daemons by itself, after a crash and after its own restart, and it knows nothing of the lock. So that it cannot bring an image daemon back on a node that has given the volume up, the permission to run one is a file that only the satellite writes: `/run/blockstor/qsd/permit/<name>`. The satellite creates it, with an fsync of the file and of the directory, after it holds the lock and has activated the LV, and removes it, with the same fsync, before it asks for a standby, a stop or a kill and before it deactivates or releases. The supervisor checks for it before every start of a daemon on an image: the first, the restart after an exit (5.4) and the start from its recorded set (5.5). Without the permit it starts no image daemon and says so in `GET /v1/daemons`. A device whose daemon exited or was killed without the permit gets a drain daemon (5.4); a device whose image daemon was never started is left without one. A change of a volume's kind is written to the supervisor's state before the daemon is told to quit, so that a restart of the supervisor in between finds a standby and not an image. The permit is a file and not a call because it has to hold while the supervisor is restarting. The check and the start are not two separate moments that a removal could fall between: the supervisor handles one volume's permit checks, starts, and requests to stand by or stop one after the other, and it answers a request to stand by or stop only when no daemon has the image open. As a backstop, `lvchange -an` refuses an LV that something still has open, and a refused deactivation ends the procedure before the release (8.3).

### 5.4 When a daemon dies

The kernel VDUSE device and the device-mapper device stay; I/O waits in the virtqueue without a timeout. The supervisor starts a daemon with the same name and `TMPDIR`; the export reattaches and resubmits what was in flight (measured, 2.3). Nothing acknowledged is lost, because the export is write-through (section 6.3). It does so only while the volume's permit exists (5.3). Without the permit it starts a drain daemon on the device instead, and keeps it until the permit is back: what was in flight fails with EIO, which is right since nothing may write, rather than waiting in the kernel for a daemon that never comes, which a later `vdpa dev del` would hang on (Q19). When the permit returns, the drain daemon quits and the image daemon starts behind the same device. The pause is the restart time: the supervisor reacts to the exit of the process, not to its 5 s tick as it does today (`cmd/qsd/main.go:51`, `pkg/qsd/supervisor/supervisor.go:239-264`).

The watcher's state must not be lost with the daemon. `wr_highest_offset` is a statistic of the process and restarts at zero, and a device that was suspended for growth must stay suspended. The supervisor therefore keeps, per volume, the highest offset it has seen and the suspend reasons in a file in the state directory, applies the reasons to the device before it starts a daemon, and uses the larger of the recorded and the polled offset.

A VDUSE device must also survive the time without a daemon. The kernel gives a daemon 30 s to answer a control message (a change of the device's status, a request for a queue's state, an update of the memory map) and after that marks the device broken for good: a daemon that reconnects is refused, and the device can only be destroyed (`drivers/vdpa/vdpa_user/vduse_dev.c:47`, `:205-213`, `:233-236`, Linux v6.18). Requests do not have that limit, control messages do. The supervisor therefore writes 0 into `msg_timeout` of every device when it is created (`:1767-1789`), which makes a control message wait for a daemon instead. The other side of that setting: whatever sent the message (an unbind, `vdpa dev del`) hangs until a daemon answers. Every teardown in this document puts a daemon behind the device first, a drain daemon if no other may run, and X1 and X8 check a control message that arrives while none is there.

### 5.5 When the supervisor or the pod restarts

The daemons are children of the supervisor in one container. When the supervisor exits, the container ends and the runtime kills every process in it. So a supervisor crash, an OOM kill of the container and a pod replacement are the same event: every qcow2 volume of the node pauses, the new supervisor reads the desired set from its state directory (`pkg/qsd/server/server.go:59-99`) and restarts each daemon that has a permit, and each reattaches. The comment in `cmd/qsd/main.go:116-117` and the message of commit `c666e61d3` say the daemons outlive the supervisor; inside a container they do not, and the comment is corrected.

**Decision (Q7): accept that coupling, and make the planned case clean.**

- On SIGTERM the supervisor sends `quit` to every daemon in parallel and waits. `quit` drains the requests in flight, flushes and closes the image, and leaves the device on the vDPA bus (`pkg/qsd/daemon/daemon.go:206-231`). A planned restart therefore leaks no clusters and has nothing to resubmit. Today the supervisor just exits and the daemons are killed.
- The new supervisor starts the daemons concurrently, not one after another as `Reconcile` does today (`pkg/qsd/supervisor/supervisor.go:145-152`).

| Alternative | Why not |
|---|---|
| Daemons as children of the satellite | the data path dies with every satellite upgrade |
| Move the daemons out of the pod's cgroup onto the host | works against the container runtime; Talos has no host service manager to hand them to |
| A minimal launcher as the main process and the supervisor as its restartable child | removes only "the supervisor's own code crashed" from the list; the container still ends on OOM and on every replacement, and an adopt path for running daemons would have to be written (`pkg/qsd/daemon/daemon.go:241-257` refuses a live socket today) |

### 5.6 Upgrading the QSD image

**Decision (QN3, replaces the pod-replacement upgrade of Q8): the new pod takes the volumes over from the old one, one volume at a time.** The DaemonSet is `RollingUpdate` with `maxSurge: 1` and `maxUnavailable: 0`. On each node the new pod starts beside the old one, and two supervisors share the state directory for a while:

1. The new supervisor gets a generation, larger than every generation given before on the node and kept across restarts of its container (`pkg/qsd/peers`, a file per pod UID under `/run/blockstor/qsd/sup`). It listens on a socket of its own and moves the satellite's socket name onto it with one rename, so the satellite's calls go to the new pod from then on.
2. For each recorded volume it takes the volume's ownership (below). The old supervisor holds it, so the new one asks the old one over its socket to hand the volume over and names its generation; volumes only ever move to a newer generation.
3. The old supervisor stops the volume's watcher (its state is on disk), sends `quit` to the daemon, which drains what is in flight, flushes and closes the image, and leaves the VDUSE device and the device-mapper device in place. A daemon that does not quit is killed. Only when no daemon of the old pod has the image open does it give the ownership up and answer.
4. The new supervisor takes the ownership, reads the volume's record again as the old one left it, and starts a daemon on the existing device by the revive path of 5.4, with the permit checked as for every start. Requests that arrived meanwhile waited in the device and are served now.
5. Handovers run one at a time, so each volume pauses only for its own quit and start. The new pod is ready once it serves every recorded volume; only then does the DaemonSet delete the old pod, which by then serves nothing.

From its first handover on, the old supervisor takes no new volume and leaves a marker, so that a restart of its container serves nothing. An old pod that restarts while a newer one runs is retired as well. Both rules keep volumes from moving back to the older pod, which the DaemonSet is about to delete.

**Decision (QN10): the ownership of a volume among the supervisors of a node is an exclusive `flock` on `/run/blockstor/qsd/owner/<name>`, separate from the permit.** A daemon starts on an image only while the supervisor holds both: the permit, the satellite's grant under the volume lock (Q18), and the ownership. The permit is not used as the token between supervisors because only the satellite may write it. If the supervisors removed and recreated it to pass a volume on, a satellite that revokes the permit at the same moment, to stop the volume or to give it to another node, could see its revoke undone by the supervisor that recreates the file, and a daemon would open an image the node no longer holds the lock for. A lock of the kernel has neither problem: one open file holds it at a time, so two supervisors never serve one volume, and it goes with the process, so a crash leaves no stale owner behind.

What fails during a handover, and what follows:

| Failure | What happens |
|---|---|
| the old pod dies before or during the quit | its daemons die with its container and the kernel frees its locks; the new supervisor takes the volume and revives it on the device (5.4); clusters may leak as for any kill (4.3) |
| the new pod dies after the old one gave a volume up | the volume has no daemon, its requests wait in the device; the new pod's container restarts with the same generation and revives it; the old pod keeps the volumes it still holds |
| the new pod gives up waiting for a slow quit | it asks again later; the old supervisor keeps the ownership until its daemon is gone, so the new one cannot start a second daemon on the image |
| the old pod does not answer a handover (its worker of the volume is stuck) | after `HandoverWait`, 3 minutes, the new pod gives that handover up its turn and goes on in the background: it takes every other volume over and waits for this one only, never opening the image while the old pod may hold it. The volume is blocked as `HandoverStuck`; the node's qcow2 pools turn `QSDHandover` False with reason `QSDHandoverStuck` and the volumes named, a Warning Event of that reason is emitted, and `blockstor_qsd_handover_stuck_volumes` counts them. The new pod stays unready and the rollout stops on the node. The operator deletes the old pod (`kubectl delete pod` of the older `blockstor-qsd` pod on the node); its daemons and ownership locks go with it, and the new pod revives the volumes on their devices (5.4) |
| the new pod never becomes ready (a bad image) | the rollout stops on that node with `maxUnavailable: 0`; the volumes handed over so far are with the new pod, the rest stay with the old one; a rollback starts a newer pod that takes them all |

A pause has a limit that comes from the consumers: a guest disk on virtio-scsi has a 30 s command timeout by default (Linux SCSI; a virtio-blk guest disk and a host filesystem have none). A handover pauses one volume for one `quit` and one start, which the design expects to be well under a second (X14). Replacing a pod without a surge, by deleting it, still works: every qcow2 volume of the node pauses for the replacement, as Q7 describes, and X1 measures that case.

| Alternative | Why not |
|---|---|
| `OnDelete` and a pod replacement with the volumes attached (the earlier Q8) | a node-wide pause of every qcow2 volume for each QEMU update, bounded by the 30 s guest timeout only by estimate |
| The permit as the token between supervisors | a satellite's revoke can be undone by a supervisor that recreates the file (above) |
| The old pod exits by itself once it holds nothing | the kubelet restarts an exited container, and the old pod would come back; the DaemonSet deleting it after the new one is ready is the end that does not race |
| Handovers in parallel | one volume pausing at a time keeps the pause of each short and the load of the starts small |
| Upgrade only with the node drained | makes every QEMU security update a node drain |

### 5.7 Kernel

Modules `vdpa`, `vduse`, `virtio_vdpa`, in the Talos base image since v1.12.0, loaded through the machine configuration:

```yaml
machine:
  kernel:
    modules: [{name: vdpa}, {name: vduse}, {name: virtio_vdpa}]
```

`vhost_vdpa` is not asked for. The attach does not rely on its absence: after `vdpa dev add` it writes `virtio_vdpa` into `driver_override` and rebinds when the device is bound elsewhere (`pkg/qsd/vdpa/vdpa.go:174-202`).

## 6. The consumer's path

### 6.1 Containers

`consumer -> /dev/mapper/bs-<definition>_<number> (dm-linear) -> /dev/vdX (virtio-blk on virtio_vdpa) -> VDUSE -> daemon -> qcow2 -> LV`.

**Decision (Q9): the device a consumer gets is a `dm-linear` over the VDUSE disk.** The VDUSE disk's name changes between attachments. The device-mapper device gives a path that is the same on every node and every attach, an open count for `inUse`, and suspend and resume, which growth (7.4) depends on. The cost is one remapping per request. linstor-csi takes the path from the volume's `device_path` and uses it as is: it mounts it for a filesystem volume and hands it to the kubelet for a block volume.

The VDUSE device is named `bsq-<LV name>`, the LV name built from the key of the definition's name so that every spelling of it names the same device, shortened with a hash when it would not fit (`pkg/qsd/daemon/name.go:52-68`); four queues of 256 by default (`pkg/qsd/daemon/spec.go:58-62`). The supervisor runs `dmsetup` with `--noudevsync`: inside the pod there is no udev to answer the cookie that `dmsetup` would otherwise wait for.

**The consumer's device is changed only while a daemon serves its disk.** A new table is loaded with `dmsetup reload` and made live with `dmsetup resume`, and that resume suspends the device, which waits for every request below it. On an armed standby device no daemon is behind the disk, and the requests that wait there are answered by nothing: the suspend never returns. On the stand that hung the volume's handling in the pod, and with it every request of the satellite for the volume, while a migrating VM waited for the image. So:

- the table names the disk by its device number (`252:0`), which is how `dmsetup table` prints it back, so that a device that is in place compares equal and is left alone (`pkg/qsd/dm`, `DeviceNumber`). A table written with the disk's path never compared equal and was reloaded on every pass;
- a standby device keeps the table it has. Its disk has the size the first daemon gave it, which only the image daemon grows; the table follows in the same step, under that daemon (8.5, 9.2 step 5);
- a new table is loaded only while a daemon runs behind the disk, and the growth watcher's suspend only while its daemon runs; otherwise the supervisor refuses (`ErrUnserved`) and leaves the device as it is. An image daemon that starts after a restart of the pod takes over the device a drain daemon created, with its table, without a suspend (X8);
- every suspend and every resume runs with `--nolockfs`. A resume of a device that is not suspended suspends it to swap in the loaded table, and without the flag that suspend freezes a filesystem on the device: with ext4 on a volume whose image daemon had been killed, the freeze waited uninterruptibly in the journal commit for the daemon that was gone. The consumer's filesystem is never frozen from below;
- a recorded hold is applied only while a daemon serves the disk, and a changing call made under a daemon is given up at once when that daemon exits: `dmsetup` is killed, the call is shown as stuck until it returns, and the daemon is started again first, which is what lets the call finish;
- every `dmsetup` call runs under a bound, `DMTimeout`, one minute by default. A call that has not returned by then is cancelled, which kills `dmsetup` and interrupts a suspend that waits (the kernel waits interruptibly there). One that still does not return within another minute is left behind: `GET /v1/daemons` shows it in `stuck`, with the call and since when, the device takes no other changing call until it returns, and the volume's handling and every other volume go on.

The host must leave these devices alone. An exported disk may contain a guest's own partition table and LVM PVs, and host LVM or udev activating them would hold the device open and block detach. The host's LVM `global_filter` rejects `/dev/mapper/bs-*` and the LVs of the shared VG, as phase 1 requires for thick volumes; how to name "VDUSE disks" in a filter on a node whose own disks are also `/dev/vd*`, and what Talos's udev does with a new `bs-*` device, is X12.

### 6.2 KubeVirt VMs

**Decision (Q10): a VM gets the same block device, through CSI, as a raw disk.** The PVC is `volumeMode: Block`, the kubelet passes `/dev/mapper/bs-*` into the virt-launcher pod, and QEMU opens it as `raw`. The guest's I/O then crosses two userspace processes, the VM's QEMU and the storage daemon, with the host block layer between them. What that costs against a raw LV is not measured (X11).

The shorter path exists in QEMU: bind the vDPA device to `vhost_vdpa` and give the VM `/dev/vhost-vdpa-N`, so the guest's virtqueues are served by the storage daemon directly. It is a follow-up, for four reasons, each read or known and none worked around:

- KubeVirt has no disk type for a vhost-vdpa device, and a CSI block volume must be a block device; `/dev/vhost-vdpa-N` is a character device. It would take a domain hook and a second way to hand the device into the pod.
- A vDPA device binds to one bus driver. The attach would have to know whether a VM or a container will consume the volume, and linstor-csi's `make-available` does not say.
- Without the block device there is no device-mapper layer, and with it goes the suspend for growth. The pause would have to be rebuilt inside the daemon.
- Live migration of a VM with a vhost-vdpa block device is a separate problem from everything in section 9.

### 6.3 Durability and cache modes

**Decision (Q11): every export is write-through over an image opened with O_DIRECT, and neither is configurable.** The daemon is started with `cache.direct=on` on the protocol node and `writethrough=on` on the export (`pkg/qsd/daemon/spec.go:151-180`).

qcow2 keeps updated L2 and refcount entries in the daemon's memory and writes them at a flush; `cache.direct=on` does not change that. With the export's write cache on, a write the consumer was told is complete can have its cluster mapping only in memory. Section 5.4 keeps the kernel device across a daemon's death and tells the consumer nothing, so without write-through a daemon's death is a power loss the consumer never notices: its next flush succeeds over data that is gone.

| Mode | Daemon killed, restarted, data read back |
|---|---|
| QEMU defaults: `cache.direct=off`, write cache on | the last 8 MiB of 32 MiB acknowledged writes differ; `qemu-img check` reports nothing |
| `cache.direct=on`, `writethrough=on` | three rounds of 64 MiB, nothing lost |

Three rounds on a file are a result, not a proof; X7 repeats it on an LV, under a filesystem, many times. The cost of a flush per write is not measured (X2).

| Alternative | Why not |
|---|---|
| Page cache for a single attachment, O_DIRECT only while two nodes are attached | a node crash loses acknowledged writes in the first mode, and the second is not what makes two nodes safe: each daemon still has its own qcow2 metadata cache (section 9) |
| Write cache on, and treat a daemon's death as a device failure: error target, the consumer restarts | the fallback if X2 shows write-through is too slow. Not offered per volume: the wrong choice is silent loss |

Discard: the image is opened with `discard=unmap`, so clusters a guest trims are reused by later allocations instead of growing the image. The LV itself never shrinks while attached. Whether the export offers discard to the host disk in this QEMU build is X10.

## 7. Growth

### 7.1 Marks and events

Two marks below the end of the LV, both in the space's policy:

| Mark | Default | When the highest written offset passes it |
|---|---|---|
| `extendBelowMiB` | 2048 | the writer asks for an extension |
| `suspendBelowMiB` | 1024 | the consumer's device is suspended until the LV has grown |

**Decision (Q12): both marks are event-driven.** The supervisor arms `block-set-write-threshold` on the protocol node at `LV size - extendBelow`. When it fires, the supervisor records a growth request and arms the threshold again at `LV size - suspendBelow`. When that fires, it suspends. A 2 s poll of `wr_highest_offset` and of the LV's size (`BLKGETSIZE64` on the LV, no LVM call) stands behind the events, and runs every 250 ms while a request is open, so that the supervisor notices the grown LV quickly, releases the suspend and arms the first mark again. An LV that is at its cap asks for nothing; it has one final mark, where it is suspended for good (4.3).

Today the suspend decision is taken only when the watcher runs, on the first event and then every 2 s (`pkg/qsd/supervisor/watcher.go:80-146`). At 500 MiB/s a writer crosses the whole 1 GiB between the two marks between two polls, and at 1 GiB/s the 1 GiB after it as well: the write fails before anyone looked. The second threshold closes that.

### 7.2 The step

How much to ask for. The numbers below are for a 200 GiB volume with 10 GiB written that takes a 50 GiB database load at 200 MiB/s, and for a 1 TiB restore at 1 GiB/s.

| Policy | 50 GiB at 200 MiB/s | 1 TiB at 1 GiB/s | Unused space left behind |
|---|---|---|---|
| fixed 1 GiB | 50 extensions, one every 5 s | 1024, one per second | up to 3 GiB |
| fixed 2560 MiB (vdsm) | 20, one every 13 s | 410, one every 2.5 s | up to 4.5 GiB |
| fixed 4096 MiB (phase 1 D14) | 13, one every 20 s | 256, one every 4 s | up to 6 GiB |
| doubling on every extension: 1, 2, 4, ... | 6 | 11 | up to half the volume, and the step never comes back down: a volume that grew through six doublings in a year takes 64 GiB for its next megabyte |
| rate times horizon, 1 GiB to 32 GiB, 60 s | 6: one of 1 GiB, then 12 GiB every 60 s | 33: one every 32 s | up to 3 GiB at rest, up to 34 GiB right after a burst |

Extensions are not free in this design. Each is a VG metadata write, and one coordinator performs them for every volume of the space, one at a time, with a metadata check before each. Fifty volumes restoring at 200 MiB/s each with a fixed 4 GiB step ask for an extension every 0.4 s in total; what the coordinator can do per second is not measured (X3), and when it cannot keep up, volumes reach their suspend mark and pause. A fixed step large enough for the fast case wastes space on every idle volume, and thin provisioning exists for the idle ones.

**Decision (Q13): the step can follow the write rate, between a minimum and a bounded maximum.**

```
rate    = (highest offset now - highest offset at the previous request) / time since then
step    = clamp(rate * extendHorizonSeconds, minExtendStepMiB, maxExtendStepMiB)
request = round up to an extent(highest offset + extendBelowMiB + step), at most the cap
```

For the first request after an attach the previous point is the attach. Under a steady load a volume asks about once per horizon whatever its rate, so the coordinator's load is bounded by the number of busy volumes divided by the horizon and not by how fast they write. When the load stops, the next request, whenever it comes, sees a low rate and takes the minimum. The step is a pure function of four numbers and is tested as a table.

The previous point moves with every request that raises the size asked for, the ones repeated at each poll while an extension is pending included, and to the release when the device was suspended at the second mark: time held is not time without writes. Counted, it would make every request after a pause take the minimum when the marks are close together, since a writer is then held after nearly every request for the whole extension round trip. A new allocation the satellite reports does not restart the growth loop; a new policy or size does. The rate is that of allocation, the highest written offset, not of the bytes written: a writer that rewrites clusters it already has asks for nothing. Within the default range below, the step is the minimum whatever the rate: a writer allocating 13 MiB/s asks for 780 MiB over a 60 s horizon, under the 2560 MiB floor. The rate only shows once `maxExtendStepMiB` is raised and a writer allocates faster than `minExtendStepMiB / extendHorizonSeconds`. A watcher test drives a synthetic writer through both ranges and through a space's spec.qcow2 sent as the satellite sends it, with pauses of a minute per extension.

Against a doubling step: this one reaches the right size in one extension instead of approaching it through several, and it comes back down when the write rate does. Setting `minExtendStepMiB` equal to `maxExtendStepMiB` gives a fixed step.

**Decision (QN2): the default is oVirt's policy, a fixed step of 2560 MiB asked for when less than 2048 MiB is free; the rate is an opt-in.** The defaults are `minExtendStepMiB = maxExtendStepMiB = 2560` and `extendBelowMiB = 2048`, so the formula above reduces to vdsm's and the rate and the horizon change nothing until an operator widens the step range. The numbers are vdsm's shipped ones, which oVirt has run on block storage domains for years:

- `lib/vdsm/common/config.py.in`, section `[irs]`: `volume_utilization_chunk_mb = 2560`, `volume_utilization_percent = 20`. The percent is the utilisation of a chunk, not its free share: the free-space limit is the other 80 %.
- `lib/vdsm/virt/vmdevices/storage.py`, class `Drive`: `VOLWM_FREE_PCT = 100 - volume_utilization_percent`, `watermarkLimit = VOLWM_FREE_PCT * volExtensionChunk // 100` (2048 MiB), `getNextVolumeSize = round(physical + volExtensionChunk, MiB)`, at most `capacity * 1.1`. `lib/vdsm/virt/thinp.py` extends when `physical - allocation < watermarkLimit`.
- These defaults date from vdsm commit a90335c (2022-02-22, "config: Increase thin provisioning threshold"), which raised them from 1024 MiB and 50 % (an extension at 512 MiB free). The reason given: an extension took 2.2 to 6.2 s, 3.7 s on average, so a guest writing faster than about 138 MiB/s paused; the cost accepted was that a new empty disk takes 2.5 GiB instead of 1 GiB.

At the first mark the request is `highest + 2048 MiB + 2560 MiB = LV size + 2560 MiB`, vdsm's next size. The difference to vdsm is the second mark: vdsm lets the guest run until the LV is full and relies on QEMU pausing the VM on `ENOSPC`, while here requests already below the device-mapper device cannot be held (7.4), so the device is suspended while there is still room for them.

**`suspendBelowMiB` defaults to 1024, half of the first mark.** Three things bound it. It must stay below `extendBelowMiB`, and the gap between the two is the time an extension has before a volume pauses: `(extendBelow - suspendBelow) / rate`, 1 GiB of writes, so 5 s at 200 MiB/s and about 3.7 s, vdsm's average round trip, at 277 MiB/s. It must exceed what can be in flight below the device: the supervisor keeps that at three quarters of it, 768 MiB, by lowering the disk's `max_sectors_kb` from the kernel's 1280 KiB to 768 KiB for four queues of 256 (7.4). A smaller value, 512, would halve the request size again and buys only 512 MiB more of time before the pause; a larger one, 1536, takes that time away. A LUN that sustains more than a few hundred MiB/s per volume raises `extendBelowMiB`, as vdsm's own commit did; X3 gives the round trip to compare against.

| Alternative | Why not |
|---|---|
| Rate-following by default, 1 GiB to 32 GiB over 60 s | less space held by idle volumes (3 GiB instead of 4.5), fewer extensions under a burst, but not run in production anywhere; available by setting the range |
| vdsm's numbers before 2022, 1024 MiB at 50 % | vdsm itself replaced them because guests paused at 138 MiB/s |
| An extension at 1280 MiB free (2560 at 50 %) | not a combination vdsm ever shipped |

### 7.3 The round trip

The coordinator runs `lvextend`, as the one writer of VG metadata (phase 1, D9); the lock does not live inside LVM, so no other node needs a say in it:

1. The supervisor records the request; the satellite reads it in its next poll of `GET /v1/daemons` and writes `requestedPhysicalSizeKib` and `allocatedKib` into its `Resource` status.
2. The coordinator computes the target: the larger of `spec.physicalSizeKib` and the request of the node that is `attach.writerNode`, at most `maxPhysicalSizeKib`. A request from any other node is ignored. It runs `lvextend` and writes `status.physicalSizeKib`. Extensions are served before creates and deletes in a pass: a volume waiting for one is about to pause a workload.
3. The writer's satellite sees the new size, runs `lvchange --refresh` and reports `refreshedSizeKib`.
4. The supervisor sees the larger device in its poll, releases the growth suspend if it was held, and arms the first mark.

The daemon is told nothing: QEMU writes past the old end of a `host_device` once the device is larger. That is vdsm's behaviour with QEMU in a VM and is assumed for the storage daemon (X6). Only the node that has the image open has the LV active, so there is one node whose device has to grow, also while two nodes are attached (section 9).

### 7.4 When the extension does not come

**Decision (Q14): the device is suspended at the second mark and stays suspended until the LV has grown. No write is failed for lack of space.** `dmsetup suspend --nolockfs` on the consumer's device: new I/O queues in the kernel without error and without timeout, requests already below the device complete into the remaining space (`pkg/qsd/dm/dm.go:113-121`). `--nolockfs` because a filesystem freeze would first write back dirty pages, an amount nothing here bounds, into exactly the space that is running out. Suspends do not queue behind each other: a suspend waits for the requests below its device, and when that device's daemon happens to be dead it waits until the daemon is back, which must not delay the suspend of another volume.

| Why the extension is late | What happens |
|---|---|
| the coordinator is busy | a short pause |
| the coordinator's satellite restarts or hands over cleanly | seconds |
| the coordinator's node died | VG metadata is frozen until phase 1 lets another node take the LV service over; volumes pause as they reach the mark and resume afterwards |
| the Kubernetes API is unreachable | the same, until it is back |
| this node's satellite is down | the supervisor still suspends; the request leaves when the satellite is back |
| the VG is full | `ExtendFailed` on the `SharedVolume`, a Warning Event `ExtendFailed` on it when the condition turns True or its cause changes, and `blockstor_shared_volume_extend_failures_total{volume}` on the coordinator's satellite; paused until space appears, when the condition turns False (`Extended`) |
| the image reached the cap with leaked clusters | `ImageFull`; paused at the final mark until the cap grows or a repair (4.3) |

In all of them the workload is paused, not corrupted, and not told about an error it would have to handle.

What can still reach the LV after the suspend returns is what was in flight below the device: at most hardware queues times queue depth times the largest request. `suspendBelowMiB` must exceed that. With four queues of 256 and the kernel's default 1280 KiB request limit the bound is 1280 MiB, above the 1 GiB default. So the supervisor, when it creates the device, reads the queue limits of the VDUSE disk and lowers its `max_sectors_kb` until the bound is at most three quarters of `suspendBelowMiB`, and refuses a policy for which it cannot. The remaining quarter covers what completes between the event and the suspend. X4 checks the bound under a mounted filesystem with a full page cache and under a VM.

Two things remain outside the guarantee, stated plainly.

**Decision (QN6): a hung supervisor remains the one case where a full LV fails a write with an I/O error, and the liveness probe bounds how long it can last.** A supervisor that is alive but whose watcher does not get through an observation suspends nothing; a write that reaches the end of the LV in that time fails with an I/O error: a filesystem goes read-only, KubeVirt pauses the VM under its error policy. This is not closed further in this phase. What bounds it is two stages, one per volume and one for the pod.

The per-volume stage handles a daemon that does not answer, a frozen one: each QMP call of an observation is bounded by 5 s (`Supervisor.QMPTimeout`), and a daemon whose calls have run out of that bound, or whose observation has been under way, for over 10 s (`Supervisor.DaemonStall`) is killed by the supervisor's stall check, which runs every 2 s, alone and once. The kill ends it like a crash: the volume's actor starts a new image daemon at once while the permit exists, which resubmits what was in flight, and a drain daemon otherwise (5.4). No other volume is touched and the liveness probe does not fail for it. Each such kill is logged at Info (`daemon does not answer; killed`) and counted in the volume's status (`stallKills`). Before, a frozen daemon with writes in flight was ended only by the liveness probe; on the stand that restarted the whole container 76 s after the daemon was stopped, and every qcow2 volume of the node got a write gap of about 10 s, once a minute for as long as the daemon stayed frozen.

The pod stage is the liveness probe: `qsd --probe=live` asks `GET /v1/live` on the pod's own socket, which answers 503 only when the supervisor itself no longer works: its state cannot be read within 2 s, its stall check has not run for 40 s (`Supervisor.Stall`, 30 s, plus `DaemonStall`; tested with both bounds shortened), or a watcher still observes 30 s after its daemon was killed, which means that what holds it is below the supervisor (the size of the LV, a suspend) and no kill of a daemon ends it. A watcher that waits for its next poll is not hung. After three failed checks, ten seconds apart, the kubelet restarts the container: every daemon of the node ends with it, the new supervisor revives each volume on its device (5.5), and the new watcher seeds from the recorded offset and suspends if the volume is past its second mark. The cost is the node-wide pause of 5.5 for every qcow2 volume of the node; a supervisor that is really hung has stopped serving all of them anyway.

| Alternative | Why not |
|---|---|
| A watchdog thread in the supervisor that kills a hung daemon | a hang in the supervisor's own code is not seen by a thread of the same process that can hang the same way; the kubelet is outside it |
| A probe that only checks that the socket answers | the HTTP server keeps answering while a watcher hangs in a call |
| Suspend every device pre-emptively when a watcher is late | a suspend is itself one of the calls that can hang, and a suspend without the event would pause healthy volumes |

And after a node reboot the recorded offset is gone; the new attach seeds the watcher from `allocatedKib` and asks for an extension at once when that is within `extendBelowMiB` of the LV size, which covers a volume that was close to its marks when the node went down.

| Alternative | Why not |
|---|---|
| Fail the write and rely on the margin | turns a slow coordinator failover into I/O errors in guests |
| A throttle filter in the daemon that slows writes as space runs out | depends on runtime control of throttle groups in the storage daemon, unverified, and still ends in an error when the space is gone |
| Extend every volume to its cap at attach, so that growth never depends on the coordinator | that is a thick pool |
| Extend a volume to its cap while two nodes are attached | every volume is thick after its first live migration, a node drain fills the VG at once, and a migration fails when the VG is fairly full. It is not needed: only the node with the image open needs the LV's size (9.1) |

## 8. Volume lifecycle

### 8.1 Create

1. REST and the controller create the `SharedVolume`: `format: qcow2`, the virtual size, the initial `physicalSizeKib` and the cap. Today the controller writes the virtual size into both (`internal/controller/shared_volume_controller.go:182-190`).
2. The coordinator: `lvcreate --activate n` of the initial size under a temporary name with the creating tag; write `status.creatingNode`, which keeps every other node off the new LV (phase 1, 5.3); when that is acknowledged, activate the LV; ask the QSD pod of its own node to format it (`POST /v1/images`); deactivate; clear `creatingNode`; rename; tag; `Ready`. This is the raw create of phase 1 with a format step in place of `wipefs` (`pkg/sharedlun/coordinator/volumes.go:108-161`).
3. Nothing is attached and `attach.nodes` is empty. Attachments are born inactive.

A coordinator on a node without a working QSD pod cannot format. It leaves the volume in `Creating` with a condition and retries; the volume is not handed to another node, because only the coordinator may create.

An `lvcreate` that fails sets the `Created` condition False on the volume and records a Warning Event `CreateFailed` when the reason or its message changes: `InsufficientSpace` when the volume group has less free space than the LV needs, read from the volume group at the time and naming both sizes, and `LVCreateFailed` with LVM's error otherwise. The create is tried again on every pass. An attach that waits for the volume quotes the condition in its error.

### 8.2 Attach

`make-available` on node A, the volume attached nowhere: `nodes: [A]`, `writerNode: A`.

1. A's satellite acquires (2.5): its intent, then the direct read. If another node may still have the image open, the attach does not happen: `make-available` answers that the volume is in use, linstor-csi retries, and nothing is forced.
2. `lvchange -ay`. Activation reads the VG metadata, so the device has the LV's current size.
3. The satellite writes the permit (5.3).
4. `PUT /v1/daemons/<name>` with the spec. The supervisor checks the permit, starts the daemon, puts the device on the vDPA bus and binds it, limits the request size (7.4), resizes the image if the spec's virtual size is larger, creates the `dm-linear`, seeds the watcher with the volume's last `allocatedKib`, arms the first mark, and answers with the path.
5. A filesystem volume (`FileSystem/Type`, which linstor-csi writes for a `Filesystem` PVC) is formatted here, at its first activation, by the rule of a thick volume (phase 1, 6.2): only a volume created empty, never one whose definition carries the restore marker of a restore or a clone, nor a volume a restore or a clone created over a frozen layer, whose `SharedVolume` keeps the `blockstor.org/restored-from` label after the marker is gone; only by the sole node in `nodes` with `releasing` empty, which here is the writer; not when any replica of the definition carries `FilesystemFormatted`; and only when `blkid -p` reads the device as empty. The difference is the device: the LV holds the image and is never formatted. `mkfs` runs on the consumer's device, and only while the pod reports the image daemon running under the permit behind it with nothing blocked and the recorded graph confirmed, and nobody has the device open. What `mkfs` writes goes through the daemon into the image and grows it under the growth watcher, which already runs; the class's `FileSystem/MkfsParams` are passed as for a thick volume. A failed `mkfs` leaves the intent in place, the device unreported, and the next pass tries again.
6. The satellite reports `Active`, the device path and `refreshedSizeKib`.

`make-available` answers when the path is reported, within the 10 s bound it already has; linstor-csi retries past it. Whether the steps fit routinely is part of X1.

### 8.3 Detach and move

Detach, when the device's open count is zero, in this order:

1. The satellite removes the permit.
2. `DELETE /v1/daemons/<name>`: remove the device-mapper device; `quit` the image daemon (flush and close), killed when it has not exited within its stop timeout; start a drain daemon behind the device; once no request is in flight to the device, take it off the vDPA bus behind the drain daemon, delete the export and quit the drain daemon (Q19).
3. The satellite writes the final `allocatedKib` into its report.
4. `lvchange -an`. Deactivation is taken to wait for the I/O below the LV's device, so that when it returns nothing of this node is on its way to the LV (X13). If it is refused because the LV is still open, the procedure stops here: the lock is not released, and the satellite retries from step 2.
5. Report `Inactive` with `releasedEpoch`: that is the release (2.5).

A move from idle A to B is `nodes: [B]`, `writerNode: B`, with A in `releasing`. It is made only on A's report under an epoch the call asked for, `Active` and not in use (docs/shared-lun.md D59): an idle report from before the call may predate a consumer that opened A's device since. A detaches as above; B maps once `releasing` is empty, which it is only after A's report, and not before.

### 8.4 A node that was fenced

By the time another node has a lock that this node did not release, this node's writes are rejected at the LUN or the node has been reset (2.5). Nothing below makes anything safe. It gets dead devices out of the consumers' way and frees the node's resources. A node that is merely cut off from the Kubernetes API has lost nothing: it keeps its locks, its volumes run on, and everybody else waits.

Phase 1's fence covers the node for the whole space, so the cleanup is for **every qcow2 volume of that space on the node at once**, the ones nobody else wanted included. Their daemons get write errors from the LUN from the moment of the preempt; each export passes them on, and a VM is paused by KubeVirt's default error policy or its guest sees the error. Reads still work, which changes nothing here. The satellite acts on the API: a volume whose `attach.fenced` names its node is killed as below, on every pass of the volume and in the orphan sweep. Its registration check (phase 1, D44) finds a lost key sooner and keeps the node from registering, which costs nothing further; write errors from the LUN are not watched. For each such volume:

1. It does not register its key again (2.5), and it starts nothing on that space until phase 1's rule lets the node back in.
2. It removes the permits of all the space's volumes, so that no restart brings a daemon back.
3. For each: `DELETE /v1/daemons/<name>?kill=true`, a SIGKILL to the daemon. A `quit` would try to flush into a LUN that rejects it and could wait on that.
4. For each, the supervisor starts a **drain daemon** under the same VDUSE name: a graph that fails every request and never opens the LV. It exists because a kernel device whose daemon is dead cannot be torn down: the requests in flight wait for a daemon, and both the error-target swap and `vdpa dev del` hang on them (measured, 2.3). Today `Detach` revives the dead daemon on the image itself for this (`pkg/qsd/daemon/daemon.go:388-399`), which reopens an image the node no longer owns.
5. The requests in flight fail; each consumer's device gets the error target; when it is closed, the supervisor removes it and tears the device down in order.
6. The satellite runs `lvchange -an` for each, forced if I/O to the LUN is stuck, and reports `Inactive`. This is the one place where a deactivation may be forced: the fence has already happened.

A volume that was killed this way and that no other node opened is intact apart from leaked clusters: what its daemon acknowledged was written through before the fence, and nothing after it reached the LUN (X13). It attaches again, here after the node is let back in or elsewhere at once.

**Decision (Q15): teardown after a kill goes through a drain daemon.** The graph is `blkdebug` with error injection over `null-co`, and its export has exactly the parameters of the volume's image export: the length is the virtual size, and the number of queues, the queue size and the logical block size are the same. A daemon that attaches to an existing VDUSE device compares nothing (the reviewer's reading of QEMU's `libvduse`, not re-read here), and the kernel device keeps what its first daemon gave it; a standby device is created by a drain daemon and served by an image daemon later (9.2). That it reattaches to the device of a killed daemon and fails its requests, and that an image daemon attaches to a device a drain daemon created, is X8. If it does not, the alternative is to leave the device with waiting I/O until the node reboots, which holds the consumer's process in the kernel.

**Decision (Q19): a device is removed only behind a drain daemon and with nothing in flight.** `vdpa dev del` waits in the kernel (`del_gendisk`, in `blk_mq_freeze_queue_wait`) until every request in flight to the device has completed, and while it waits it holds the generic netlink lock of the node: every `vdpa` call and every `drbdsetup` call on the node, other tenants' DRBD included, hangs behind it. A request in flight to a daemon that does not answer (one that is frozen, or whose image does not complete I/O) never completes, so such a removal hangs for good; on the stand a stopped image daemon held the node's `drbdsetup` calls for twelve minutes, until a drain daemon was started by hand. So the supervisor never removes a device behind an image daemon. The image daemon quits first, and is killed when it does not exit within its stop timeout. A drain daemon then fails whatever it left in flight, and the device is removed once `inflight` and the flushes the disk holds are zero; while they are not after `DMTimeout`, the device stays, the volume is `Draining` and the call is retried. Until the stop is retried, the volume's actor converges as for any volume without a daemon: while the volume's permit exists it starts the image daemon again over the device, which is right, since the volume is still the node's and serving it completes what was in flight; the next stop drains again. Without the permit nothing restarts and the drain daemon stays. The removal itself is bounded like a device-mapper call (Q5): one that has not returned after twice `DMTimeout` is left behind, shown as `stuck` (`vdpa del since ...`), the volume is `DeviceStuck`, and no second removal of the device starts until it has returned. A drain daemon that exits while the removal waits is replaced at once by the volume's actor, which waits for the removal beside the daemon's exit rather than behind it: the removal waits for what only a daemon answers. Every exit and start of a daemon is logged at Info, with its kind, the end of the drain daemon with its removed device included. To exercise a removal that cannot drain on a stand, the `qsd` binary has a test-only fault: `--test-only-stall-drain=<VDUSE name>` makes the drain daemon of that device inject no error and delay every request by a day, so nothing in flight completes. It takes effect only with `BLOCKSTOR_QSD_TEST_FAULTS=i-break-volumes-on-purpose` in the container's environment; the flag without it stops the pod at start, so a flag copied into a manifest by mistake breaks no volume. The DaemonSet manifest has neither, and production must never set them.

### 8.5 Resize

Growing the virtual size: the controller raises `spec.virtualSizeKib` and the cap with it. The writer's satellite repeats `PUT /v1/daemons/<name>` with the new size; the supervisor runs `block_resize` on the qcow2 node, the export announces the new capacity (measured), and the `dm-linear` is reloaded with the new length (`pkg/qsd/dm/dm.go:175-182`). A volume attached nowhere is resized by the next attach, which compares the image's size with the spec. The wire shows the new size as soon as the spec has it.

Refused: shrinking, as everywhere in blockstor; and a resize while two nodes are attached, because a standby device (section 9) does not learn of a new size. The call answers `FAIL_IN_USE` and linstor-csi's resizer retries.

The LV is not shrunk when a guest frees space. Reclaiming is a follow-up (13.4).

### 8.6 Delete

As for a raw volume: only when the object is being deleted and `attach.nodes` and `attach.releasing` are empty (phase 1, 5.3). Then `lvremove`, `Removed=True`, and the controller drops the finalizer. A volume in use is refused with `FAIL_IN_USE`. Nothing is specific to qcow2: there is no daemon for a volume that is attached nowhere.

A qcow2 volume cannot show a new tenant old data, because unallocated clusters read as zeros. The reverse can happen: a raw LV created over extents a qcow2 volume used shows that image's bytes, which is what phase 1's zero-on-create option (N6) is for.

## 9. A second node and live migration

KubeVirt needs the volume on two nodes at once. What happens on the target node before the guest runs there, read in the sources:

| Who | What it does to the device | Source |
|---|---|---|
| kubelet | maps the block volume into the pod and attaches a loop device to it, to keep it open for the life of the pod. The device's open count is therefore never zero while the pod exists, on the source as well | Kubernetes v1.33.0, `pkg/volume/util/util.go:456-460`, `pkg/volume/util/volumepathhandler/volume_path_handler_linux.go:38-49` |
| host udev | may probe a new block device, and a device-mapper device again after every change of its table | not read; X12 |
| KubeVirt | gives a disk on a block volume `cache=none` unless the VM asks otherwise. Its own check opens the device with O_DIRECT, reads nothing and closes it. A disk without an error policy gets `stop`: on an I/O error the VM is paused | KubeVirt v1.5.0, `pkg/virt-launcher/virtwrap/converter/converter.go:371-422`, `:255-290`, `:230-233` |
| libvirt | the source launcher makes one peer-to-peer migration call. The target's libvirt starts the target QEMU inside that call, and the memory copy follows directly: nothing waits in between for an answer through the Kubernetes API | KubeVirt v1.5.0, `pkg/virt-launcher/virtwrap/live-migration-source.go:99-100`, `:992`; libvirt's side from knowledge, not read |
| QEMU, at open | with O_DIRECT it probes the alignment with `pread` at offset 0. Any outcome but EINVAL counts as success, an I/O error included. The format is given as raw, so nothing is probed for it | QEMU v10.0.0, `block/file-posix.c:396-470`, `raw_is_io_aligned` at `:375-394` |
| QEMU, until the switchover | no disk I/O: the disks of an incoming VM stay inactive until the migration ends | from knowledge of the migration code, not re-read; X9 |

At the switchover the source QEMU flushes its disks, inactivates them and stops; the target activates its disks and the guest runs there. In a pre-copy migration the source QEMU exits soon after; in a post-copy migration it lives on until the last page is sent. The volume is unpublished on the source only after the source pod is gone, seconds to tens of seconds later. Nothing tells the storage layer when the switchover happens.

So on the target there is one read at open whose result does not matter, then silence for as long as the memory copy takes, which for a small idle VM on a fast link may be well under a second, then the guest's I/O, which must see every byte the source wrote.

### 9.1 Two nodes attached, one of them has the volume

Bypassing the host page cache is necessary and not sufficient. A daemon that has a qcow2 open keeps, in its own memory: the header and the L1 table, read once at open; a cache of L2 tables and of refcount blocks; and the position from which it searches for free clusters. None of it is re-read. The source writes into a region the image has never touched: its daemon allocates a new L2 table, writes it, and updates one L1 entry on the LUN. A daemon on the target that opened the image earlier still has the old L1 in memory. It reads that region as zeros. When it writes, it allocates from refcounts it read earlier, hands out clusters the source has used since, and overwrites them. O_DIRECT changes nothing here, on either node.

**Decision (Q16): of two attached nodes, one has the volume: the lock, the active LV, the permit and the daemon. The other has a device and nothing else. The image moves to it on its first request after it is armed, by a release on one node and an acquire on the other.** A daemon is started on a node only after that node acquired the lock, and the lock is granted only after the previous holder is out (2.5). So everything a daemon knows it read from the LUN after the last write of the one before it. There is no cache to invalidate, because there is no cache yet.

`make-available` for B while A has the volume: `nodes: [A, B]`, `writerNode: A`. B's satellite takes no lock and activates nothing. It asks its supervisor for a standby device, which needs the volume's name and virtual size and not the LV, and reports `Active` with the device path. Nothing changes on A, and the coordinator is not involved.

Growth goes on as in section 7, for the node that has the image. The LV keeps the size it has; extending it to its cap for the time two nodes are attached is rejected (7.4). A volume is as thin after a migration as before it. The node that takes the image activates the LV at that moment and so maps it at its current size.

When one of the two is unpublished: a standby is removed (9.2). If it is the node that has the image, which is what happens after a migration whose target guest has not yet done any I/O, it detaches as in 8.3 and the remaining node becomes `writerNode` and takes the image at once, as in an attach (8.2), without waiting for a request.

Every daemon opens the LV with `cache.direct=on`, as always (Q11), so no host page cache holds blocks of the image below the daemon on either node.

### 9.2 The standby device and the takeover

The consumer's device on the second node is the same `dm-linear` over a VDUSE disk as on any node, created once. Its table never changes. What changes is what is behind the VDUSE disk:

| State | Behind the VDUSE disk | A request | Leaves the state when |
|---|---|---|---|
| **refusing** | a drain daemon (8.4), which does not open the LV | fails at once. QEMU's probe at open accepts that; a udev probe and the kernel's partition scan end quickly; a failed read leaves nothing in the page cache | the supervisor arms the device, by the rule below |
| **armed** | nothing: the kernel device exists, no daemon is attached | waits in the virtqueue, without error and without timeout (`msg_timeout` is 0, 5.4), and asks for the image while something holds the device (R2 below) | the node has the image; or nothing but the kubelet's loop devices has held the device for 200 ms, and it refuses again (R2) |
| **serving** | a daemon on the image | served | the node gives the image up, or detaches |

Arming is: quit the drain daemon. The kernel device stays (measured), and that a request to a device without a daemon waits and is served by the next daemon is measured too (2.3). Because no device-mapper table is loaded and no device is added or resized, at arming or when the image arrives, the kernel sends no uevent and udev has no reason to read the device. Swapping an `error` table for a linear one here would make udev's rules for device-mapper probe the freshly armed device and take the image from the running source in every migration.

**When to arm.** The wanted moment is "the target QEMU has finished opening the disk". No event at the block layer marks it: QEMU's last read at open and the guest's first read after the switchover differ in nothing but time. The rule is therefore about who has the device open: **arm when an opener other than the kubelet's loop devices has held the device for 100 ms without a break.** The supervisor polls the open count of standby devices every 20 ms and subtracts the loop devices backed by the device. KubeVirt's own check and a udev probe open and close within milliseconds; QEMU opens and stays. No refused request is needed for it, so a VM without O_DIRECT, whose QEMU reads nothing at open, is armed the same way.

It can be wrong in both directions, and neither loses data:

- Armed before QEMU's probe (a QEMU that probes later than 100 ms after its open, or some other process that holds the device): the probe waits and takes the image from the running source, and the source takes it back with its own next request. That is two takeovers and a stall of the source guest, once.
- Armed after the switchover: the guest's first request is refused. With KubeVirt's default error policy the VM is paused and stays so until somebody resumes it; with `errorPolicy: report` the guest sees the error. For this the whole memory copy has to fit into the 100 to 120 ms after the target QEMU's open. X9 measures the shortest time between that open and the guest's first request, with the smallest idle VM and the migration bandwidth unlimited.

**The fallback is deterministic: a standby that is armed from the start**, with no refusing state, no rule and no timer. Every reader of the device then takes the image: QEMU's probe always, so every migration begins with two takeovers and one stall of the source guest of up to 2 T, and a udev probe as well unless the host is kept from it (X12). Such a device is still created behind a drain daemon, which answers the driver's bind and the kernel's partition scan and is quit right after them: with `msg_timeout` at 0 a bind without any daemon would hang. The fallback is a switch of the qsd pod, `--arm-at-start`, off by default, so a stand changes it without a new build. With it the pod does not read QEMU's locks (below) and reports no holder state, so every waiting request asks for the image as X9 measured the fallback: QN8 and an armed-from-start device do not combine, because the target QEMU's open-time requests and the kubelet's flush would wait on the armed device with nothing asking, until the 30 s bound fails them, at every migration.

**Decision (QN8): QEMU's write lock decides who asks for the image.** The arming rule decides only whether a standby device queues requests or refuses them. Whether queued requests ask for the image is decided by QEMU's image lock. QEMU's `file-posix` driver takes one-byte shared OFD locks on the device it opens: byte 100 plus the bit of each permission it holds, byte 200 plus the bit of each permission it refuses to share (`RAW_LOCK_PERM_BASE`, `RAW_LOCK_SHARED_BASE` in `block/file-posix.c`); the write permission is bit 1, so a QEMU that may write holds byte 101. KubeVirt runs QEMU with locking on for block PVCs. X9 recorded, over 9 migrations: the incoming target QEMU holds the device without any lock until the switchover and takes byte 101 1 to 24 ms after it; the source QEMU drops all its locks 0.21 to 0.31 s before the switchover (its inactivation, after the last flush) and closes the device 34 to 57 ms after it; the two never overlap, and the source does no I/O after the switchover.

The qsd pod reads the locks. For each consumer's device it finds the processes that hold it (`/proc/*/fd` against the device number) and their locks (`lock:` lines of `/proc/<pid>/fdinfo/<fd>`, `pkg/qsd/holders`); only OFD locks count, and POSIX locks, which QEMU takes where OFD locks are missing. The locks of the holders it knows are read every 20 ms. Every process is walked only when there is a reason: a new device, a change of a standby device's open count (which the arming watch reads anyway; a serving device's would cost a `dmsetup` call per poll), a known holder that closed or lost its write lock, and otherwise every 5 s; a node without qcow2 devices walks nothing. A state that leaves `WriteLocked` is published only after it held for 60 ms, with walks in between: QEMU swaps its descriptor when its permissions change, and the gap must not read as the end of a guest. What the holders did before the locks of the moment (a write lock they dropped, any lock at all) is kept in the pod's state directory and read back by the next pod, for as long as a recorded process still holds the device under the same device number: without it a restarted pod read a migration source after its inactivation as `Unlocked` and then `NoLocksSeen` (inc1 of the soak of 2026-12-05). The pod reports one state per device, which the satellite copies into its report (`holder`):

| State | Meaning |
|---|---|
| `NoHolder` | nothing but the kubelet's loop devices holds the device |
| `WriteLocked` | a holder has byte 101: a QEMU that runs the guest |
| `WriteReleased` | the holder had byte 101 and dropped it, and still holds the device: a migration source after its inactivation |
| `Unlocked` | held without byte 101: a migration target before the switchover, or a probe |
| `NoLocksSeen` | held for 5 s without any lock ever seen: QEMU with `locking=off`, or a consumer that is not QEMU |
| `Unknown` | on a node that sees the holders otherwise, the holders or the locks of this device could not be read: a read failed. Retried on the next pass |
| `Pending` | the pod reads the locks but has not read them for this device yet |

The rules (`pkg/sharedlun/attach/takeover.go`):

- A member asks for the image when requests wait on its device and its holder is `WriteLocked`. A probe on the target before the switchover waits on the armed device and asks for nothing. Nobody asks a writer whose own holder is `WriteLocked`: two QEMUs never hold the lock at once in a migration, and between two consumers that both write the image would change hands on every request.
- The writer gives the image up when the other member asks, and also when its own holder is `WriteReleased` while the other member is attached. The source gives the image up at its inactivation, 0.2 to 0.3 s before the switchover, so the takeover's API round trips run before the target's first request instead of after it.
- A writer that gave the image up at the current epoch takes it back only when its own holder is `WriteLocked` again: a migration cancelled after the source's inactivation, where the source QEMU retakes its locks. If the source QEMU is gone (`NoHolder`) and the target never locks, the image stays released, and whoever opens the device next takes it: by taking the write lock on the source node, or by asking on the other.
- Once the writer reports at the current epoch that it gave the image up (Active, image closed), requests that wait on the other member ask for it whatever the two holders say, unless the writer's holder is `WriteLocked` again. Nothing is taken from anybody then, and this is what bounds the switchover window. Without it a target whose requests wait before its QEMU takes the write lock hangs together with a source that gave the image up at its inactivation: in the soak of 2026-12-05 one migration waited 17 minutes that way. It ended only when a restart of the source's qsd pod lost the source's lock history (`WriteReleased` became `Unlocked`), and the 30 s bound then failed the target's requests and paused the VM with an I/O error. The move still waits for the writer's closed report, so the mutual exclusion is unchanged.
- Where the locks say nothing, the requests decide as before the locks were read: the writer's device has no holder, its holder is `NoLocksSeen`, or the report has no holder state at all (a satellite or a qsd pod of an older version, or `--arm-at-start`).
- `Unknown` and `Pending` are not "no locks". A waiting request does not take the image from a writer in either state unless its own holder is `WriteLocked`, and a wait in either state is bounded as below. A writer that gave the image up retakes it in either state when its own requests wait, which takes nothing from anybody: the other member does not ask.

Arming by the lock alone was considered and is not used: QEMU takes byte 101 in `bdrv_activate_all` just before it starts the vCPUs, and virtio-blk resubmits its in-flight requests at once; a request that arrives before the supervisor has noticed the lock and quit the drain daemon is refused, and the VM pauses. Arming by the rule keeps the device queueing well before that.

**A request that waits and asks for nothing is failed after 30 s.** On an armed target a probe now waits instead of taking the image, for as long as the pre-copy lasts, in D state. The satellite of a standby member therefore refuses (`POST /v1/daemons/{name}/refuse`: the device goes back to refusing, behind a drain daemon that fails what waits, and the rule arms it again) when requests have waited on its device for more than 30 s (`DrainAfter`), its holder is not `WriteLocked`, the writer's holder is not `NoHolder`, `NoLocksSeen` or empty, the writer's holder is not `WriteReleased`, and the writer does not report the image closed at the current epoch: never inside a switchover window, never while the requests ask for an image nobody has open, never while the guest's QEMU holds the write lock here. The satellite decides on reports that may be a few passes old, so the pod walks the holders again when the refuse runs and keeps the device armed, with a conflict, if a holder has the write lock by then. A node in `releasing` whose standby device is still open does not wait for the bound: it is never made available again before it let go, so whatever waits on its device asks for nothing, and it keeps its opener, the release and the next writer's activation waiting with it. Its satellite refuses at once, under the same check of the write lock in the pod, and reports `Deactivating`, with the waiting mark and the holder state, until the opener has closed the device and the release follows (8.3). The bound stays below udev's worker timeout, 180 s by default (`event_timeout`), after which udev kills the worker of a probe blocked on the device and logs it; R1 keeps udev's probes off these devices, so the bound is for what R1 does not cover. A process blocked in D state ignores the kill until the request fails, so the bound also limits how long a stray reader is stuck.

**The pod needs the host's PID namespace** to see the holders: the QSD DaemonSet runs with `hostPID: true` (`stand/blockstor-qsd-daemonset.yaml`), and the pod is privileged, which gives it `CAP_SYS_PTRACE` for other processes' descriptors. The pod checks that it sees the processes of other pods, which is what seeing a virt-launcher's QEMU takes: in the initial PID namespace (`/proc/self/ns/pid` is `pid:[4026531836]`) it does; past it, it does when some process in `/proc` lives in a PID namespace other than the pod's own, that is in one below it. The initial namespace alone is not the test because `hostPID` does not always mean it: Talos runs containerd and the kubelet in a PID namespace of their own, a `hostPID` pod shares that one, and it sees every pod just as well. A pod without `hostPID` sees only its own namespace and fails; a process whose namespace link cannot be read proves nothing. A node that fails the check reports no holder state at all, and its volumes fall back to the arming rule and the waiting requests as before QN8 (R1 still keeps probes away): failing closed there would leave every migrating guest waiting after the switchover until the 30 s bound fails it and KubeVirt pauses the VM, which is worse than the pre-QN8 behaviour, and no data is at risk either way. A read that fails on a node that passes the check gives `Unknown` for that device, which is retried and never taken for "no locks". A node that cannot read the locks says so: the pod logs it and counts it, `GET /v1/visibility` answers it, and every `SHARED_LVM_QCOW2` pool of the node carries the condition `QEMULocks` (False, `NotVisible` or `Unreadable`) and `FlushCounting` (False, `NoDebugfs`, for R3), with gauges in the satellite's metrics (`blockstor_qsd_qemu_locks_visible`, `blockstor_qsd_holder_unknown_volumes`, `blockstor_qsd_lock_read_errors`, `blockstor_qsd_flushes_counted`). The satellite does not read `/proc` of the host; only the qsd pod does. With `hostPID` every process's environment and command line on the node are readable from the pod, so its image and exec access belong to the node's trust level.

**A daemon killed while it gives the image up** left its requests in flight in its reconnect log, and the next daemon on the device would resubmit them, perhaps after the other node wrote. The pod puts a drain daemon behind the device first, which fails them, and answers the give-up only once nothing is in flight; if they stay for 5 s the give-up fails, so the satellite does not report the image closed and the writer does not move. What counts is how the daemon ended, not who ended it or when: one killed because its `quit` timed out, and equally one that died while or before it was asked to quit, by the stall check's kill (QN6), the OOM killer or a crash. A `quit` sent to such a daemon meets a closed connection, which it cannot tell from a daemon that closed the connection on its way out, so the pod reads the daemon's exit status instead: only a daemon that exited cleanly after its `quit` completed its requests. On the stand, a give-up whose `quit` waited on a frozen daemon was overtaken by the stall check's kill, the quit returned as answered, and the stray write in the reconnect log stayed on the armed device with no drain behind it. Requests that wait on the device after a daemon that did end by its `quit` are not drained: they were never handed to that daemon, and they ask for the image back as on any armed device.

**What X9 showed, and what it requires.** X9 drove the handover by hand on the stand (2026-12-03; Talos 1.14.2, KubeVirt v1.9.0, qemu-storage-daemon 10.0.13). The numbers in this section and in QN8 are the summary of that run: 33 pre-copy migrations in both directions with the guest writing into regions the image had never allocated, and 7 cancelled ones. Under the rule there was exactly one takeover per migration, always by the target's QEMU; T was 0.32 to 0.36 s (p50 0.33 s, n=10); the guest's longest write around the switchover 0.53 to 0.74 s; no I/O error, no data mismatch, `qemu-img check` clean. The rule armed 7 to 75 ms after the target QEMU's three open-time requests, which the drain refused and QEMU accepted, and left 0.42 to 0.62 s before the switchover (once 2.2 s), measured on a 256 MiB VM under load and not on the smallest idle VM. The fallback worked too, at five takeovers per migration and stalls of the source of up to 0.6 s. All of that held only once host probes were kept off the devices: without it the prototype ran 433 takeovers in 169 s. So these are requirements of the standby device, not options:

- **R1. Host probes never reach the devices of qcow2 volumes**: the VDUSE disks, their partitions, and the consumer's `bs-*` devices. blockstor's own satellite was the worst offender: its device discovery ran `pvs` and `wipefs` on every new disk after every uevent, and every takeover sends uevents, so each takeover brought the next. The satellite's discovery skips these devices and drops their uevents (`pkg/satellite/controllers/physicaldevice_discovery.go`), and the PV scan of a shared space reads only an accept-list of disks and multipath maps (`docs/shared-lun.md` D8): before it did, its `blkid` reads of a `bs-*` device piled up in D state on the stand and kept the first live migration's target from the image; on a node that has any, the satellite's LVM filter rejects `/dev/mapper/bs-*` and each VDUSE disk with its partitions by kernel name (`pkg/storage/lvm/lvm_common.go`, `FilterFor`). `/dev/vd*` as a whole is not rejected, because on a virtual machine the host's own disks have those names. blockstor-qsd installs `11-blockstor-qsd.rules` into udev's runtime directory, `/run/udev/rules.d`, writable on Talos too (`pkg/qsd/hostdev`): no inotify watch, no blkid from the persistent-storage rules, no device-mapper disk or other rules, `SYSTEMD_READY=0`. What else reads block devices on a host (a monitoring agent, the host's LVM without the filter of phase 1, which must reject the same devices) is the operator's; X12 checks Talos's own.
- **R2. Only a request that somebody waits for asks for the image.** After the source QEMU closed, reads still arrived on the source with no process holding the device: read-ahead of a probe completing, and the kubelet's loop device, which the kernel holds open and which reads for whoever opens the loop device. On an armed device each such read took the image from the running VM: one to five extra takeovers per migration. The kubelet's loop devices, recognised by a backing file in `/var/lib/kubelet` that resolves to the device, count neither for arming nor for the waiting mark; other loop devices are not looked at (Talos keeps some on its own squashfs images, deleted or outside the pod's view, and on the stand each of them failed the count, so every standby device counted as opened), and one on the device that is not the kubelet's is an opener like any other; a device lists waiting I/O only while something else holds it; and an armed device that nothing but loop devices has held for 200 ms refuses again, behind a drain daemon that fails what waits on it. Nobody is left to see that failure.
- **R3. Flushes count.** `/sys/block/<disk>/inflight` counts reads and writes, not flushes. With the fallback, the kubelet's `losetup` sent a flush to an armed device, which waited for ever, and the target pod stayed in `Init` for 8 minutes. The supervisor counts flushes from debugfs (`/sys/kernel/debug/block/<disk>/hctx*/busy`, mounted read-only into the QSD pod). Under the rule a device is refusing until a holder appears, so such a flush fails instead of waiting; on a host without debugfs a flush alone on an armed device does not ask for the image and waits for the next read or write.
- **R4. A device that something holds is never refused.** In the prototype a probe deflected while the target QEMU had a request in flight failed that request too, and the VM paused for an I/O error; KubeVirt 1.9 resumed it 0.13 s later by itself, so the VM's phase does not show such an event. Two things turn an armed device back to refusing: R2, which requires that nothing holds the device, checked again just before the drain daemon starts (a count of loop devices that cannot be read counts as a holder); and the 30 s bound above, which refuses a held device on purpose, only while no holder of it has QEMU's write lock, re-checked when the refuse runs. Under QN8 a probe that reads an armed device while the target QEMU holds it without the write lock waits and asks for nothing; one that reads while the QEMU there has the write lock is served with the guest's requests once the image arrives. R1 is still what keeps probes away.
- **R5. The page cache is dropped on every takeover** (step 5): blocks a node read while it last had the image are stale once the other node wrote. 2 to 4 ms measured.

A takeover, B armed, A serving:

1. A request waits on B while something holds B's device (R2). B's supervisor lists the device as waiting (reads and writes from `inflight`, flushes from debugfs, R3) and its holder state; B's satellite, woken by the supervisor's change feed (9.3), marks waiting I/O and the holder state in its report at once. It does so also when its own standby request to the pod fails or times out: the report then comes from `GET /v1/daemons`, says the image is not open only while B's LV is not active, and is written only when the report said so already at this epoch or requests wait on the device, which then exists. B asks for the image when its holder is `WriteLocked`, or when A's locks say nothing (above).
2. A's satellite, still the writer, sees B ask at the current epoch, or sees its own holder go `WriteReleased`, and gives the volume up in this order:
   1. remove the permit (5.3);
   2. tell the supervisor to stand by. The supervisor writes the kind `standby`, armed, to its state, then sends `quit`: the daemon completes the requests it has, flushes, closes the image and leaves the kernel device. After the stop timeout, SIGKILL. A growth suspend on the device, if one is held, is lifted: the requests behind it now wait in the virtqueue instead;
   3. when the supervisor has answered, which it does only when no daemon has the image open (5.3), `lvchange -an`, which waits for the I/O below the LV's device. If it is refused because the LV is still open, A stops here and does not release;
   4. report at the current epoch that it holds the image no more (`Active`, `imageOpenEpoch` empty): the release of 2.5.
   A's device is now armed: its own requests wait as B's did, and while A's VM still holds it they ask for the image back.
3. The controller makes B the `writerNode`, with the epoch one higher, when B asks for the image (step 1) and A, online, reports at the current epoch that it holds the image no more. A report from an older epoch, or an A that still holds the image, moves nothing. The CEL rule on `SharedVolumeAttach` allows this move: `writerNode` may change to the other member of two unchanged nodes, which relaxes phase 1's rule (section 14). Since `kubectl` passes CEL, an administrator can now make that swap by hand; it moves nothing unsafe, because the new writer's direct read refuses while the old one reports the image open (`NobodyElse`).
4. B's satellite acquires (2.5): its intent at the new epoch, then the direct read. It succeeds when A reports the image closed, or when A is in `attach.fenced` after a fence.
5. B: `lvchange -ay`, which maps the LV at its current size; drop the page cache of the consumer's device and of the VDUSE disk (`BLKFLSBUF`); write the permit; ask the supervisor for the image. The supervisor checks the permit and the free space (below) and starts a daemon under the same VDUSE name. It opens the image, attaches to the device, and the waiting requests are served. Its growth marks are armed from the image's allocation as at any attach. The cache is dropped before the supervisor records that the node has the image, and the drop is bounded like a device-mapper call (Q5): `BLKFLSBUF` writes dirty pages back first, which no daemon completes on an armed device. A drop that does not return within `DMTimeout` and a second `DMTimeout` is left behind; the volume shows it as `stuck` and is blocked as `DeviceStuck`, the image is not opened, and no second drop queues on the device. The node stays a standby, and the next request drops the cache again once the first has returned.

**Space before the start.** The requests that wait on B are already in the virtqueue, below the device-mapper device, where the suspend of 7.4 cannot hold them; and A may have given the image up at its second mark, with its own held requests now waiting the same way. A daemon that started on them at once could write past the end of the LV, and the guest would get an I/O error where Q14 promises a pause. So the supervisor does not start a daemon on an image whose device has requests waiting while the LV has less than `suspendBelowMiB` free above the volume's last reported `allocatedKib`, which the satellite hands over with the request. It records a growth request instead, the round trip of 7.3 runs with B as the writer, and the daemon starts when the device has grown. The requests wait meanwhile, which is the pause Q14 means. The margin is enough for them: 7.4 limits what can be in flight to three quarters of it. The same check applies whenever an image daemon is started on a device with requests waiting, in either direction of a takeover and after a crash.

Steps 1 to 3 are cooperation and go through the API: the writer moves only after A gave the image up, never before, so two nodes never both take it. Safety is in step 4, and behind it in the fence (2.5). Whatever A acknowledged is on the LUN, because A's export is write-through; a SIGKILL in step 2 can leak clusters and cannot lose a write. If A needs the image back, the same steps run the other way.

What keeps A from reopening on its own between those steps is the order in step 2: without the permit the supervisor starts no daemon on the image, whether the daemon exits, the supervisor restarts or the pod is replaced; and the recorded kind is already `standby` when `quit` is sent.

Detaching a standby device: in the refusing state the drain daemon is already there and the device is torn down in order; in the armed state a drain daemon goes behind it first, so that a waiting request fails instead of blocking the teardown.

### 9.3 A KubeVirt migration, step by step

T is the time of one takeover: up to 0.1 s to notice; two writes through the API and their watches, 0.2 to 0.5 s; the old daemon's `quit`, 0.1 to 0.5 s; deactivation on one node and activation on the other, about 0.1 s each (plain `lvchange` on the stand); the new daemon's start, open and attach, 0.3 to 1 s. That is 1 to 2.5 s by estimate. X9 measured the hand-driven prototype, which had no lock and passed the handover over HTTP between the two nodes: p50 0.33 s, of which the old daemon's `quit` 0.065 s, `lvchange -an` 0.088 s, `lvchange -ay` 0.066 s, the cache drop 0.002 s, the new daemon's start and attach 0.062 s, and the rest the round trip. The implementation adds API round trips, those of the intent and the direct reads of the acquire among them; no step waits for a period.

Every link of the implementation reacts to the one before it: the qsd pod's change feed (`GET /v1/changes`, a long poll on a counter) wakes the satellite when requests start waiting on an armed device or a holder state changes; a change of another node's report (its epoch, state, `imageOpenEpoch`, waiting mark or holder state) wakes the local replica; the controller watches every Resource; the satellites watch the SharedVolume. The expected T:

| Link | Local work | API round trips | Watch deliveries |
|---|---|---|---|
| the request waits on B; B's pod marks it | up to 20 ms (the armed device's poll) | – | – |
| B's satellite writes `waiting` | – | 5 | the feed, about 1 ms |
| A gives the image up: permit, `quit`, `lvchange -an`, report | 0.065 s + 0.088 s (X9) | 6 | 1 |
| the controller moves the writer | – | 3 | 1 |
| B takes the image: intent, direct reads of the volume and of the space's registration (D50 of docs/shared-lun.md), `lvchange -ay`, cache drop, permit, daemon | 0.066 s + 0.002 s + 0.062 s (X9) | 12 | 1 |
| total | about 0.3 s | 26 | 3 |

With 5 to 20 ms per round trip and 10 to 50 ms per watch delivery, T is about 0.45 to 0.9 s, against X9's 0.33 s by hand. Under QN8 A's part, 6 round trips and the old daemon's `quit`, starts at the source's inactivation, 0.2 to 0.3 s before the switchover, so the target guest waits only for what is left of it, the controller's move and B's takeover. `TestHandoverChainWithAPILatency` (pkg/sharedlun/attacher) drives the chain with 20 ms per call, logs each link and fails above 26 round trips; at 20 ms it takes 0.55 s of API time alone. The largest share is B's takeover, 12 round trips; cutting them is the follow-up if the stand shows T dominated by the API.

| Step | What the storage does | Who waits |
|---|---|---|
| the target pod starts; the volume is published on B | B gets a standby device, refusing. No LVM command, no lock, nothing on A | nobody; the publish is quicker than a first attach |
| kubelet's loop device, udev, KubeVirt's check | refused at once, or nothing is read | nobody |
| the migration starts: the target QEMU opens the disk and probes it | the probe is refused, which QEMU accepts; 100 to 120 ms after the open the device is armed | nobody |
| memory is copied | nothing; A serves and grows, B is armed and silent. A probe on B waits and asks for nothing; after 30 s it is failed | the probe |
| the source QEMU inactivates: flushes and drops its write lock | A gives the image up at once (QN8); B does not ask yet | nobody: the source guest is stopped |
| switchover: the target QEMU takes the write lock, the target runs | the target guest's first request waits on B, now locked, and asks; the writer moves and B takes the image | the target guest, for what is left of T, on top of the migration's own downtime |
| the source QEMU exits, the source pod ends, the volume is unpublished on A | A's armed device is removed. If the target guest has done no I/O yet, A still has the image: it detaches and B takes it (9.1) | nobody |

The stall is at most T, once, on the target, right after the switchover, or at the guest's first I/O if that comes later; the source's early give-up takes A's part out of it. A guest disk on virtio-blk waits it out; a guest disk on virtio-scsi has 30 s. The stall does not depend on when the source QEMU exits, on when the source pod ends or on the kind of migration: after the switchover the source does no I/O, so nothing asks for the image back.

### 9.4 When it goes wrong

| Case | What happens |
|---|---|
| the migration is aborted or fails before the switchover | the target is unpublished and B's device, refusing or armed, is removed. A never noticed |
| the migration fails after the switchover | by then the guest runs on the target and the image is on B or on its way there; the source is torn down as after a success |
| the target was armed early and its probe took the image | the source guest's next request takes it back; the source stalls for up to 2 T, once (9.2) |
| the switchover came before the target was armed | the guest's first request is refused; KubeVirt pauses the VM (9.2). `--arm-at-start` is the switch if the stand shows it |
| the migration fails after the source's inactivation, before the switchover | the source gave the image up at the inactivation; when the source QEMU resumes the guest it retakes its write lock, and A takes the image back as at an attach (QN8). Until then the source guest is stopped anyway |
| the source QEMU is killed after its inactivation, the target never activates | the image stays released: nothing on A holds the device and B does not lock. Whoever opens the device next takes it: a new QEMU on A by its write lock, one on B by its write lock and a waiting request |
| a probe reads B's armed device during the memory copy | it waits and asks for nothing, as B's holder has no write lock; after 30 s B refuses and the probe gets an error (9.2). Never inside the switchover window |
| a QEMU runs with `locking=off` | the holder is `NoLocksSeen`, and requests decide as before QN8: every waiting request asks, there is no early give-up and no drain |
| the qsd pod cannot see the host's processes (no `hostPID`, no `CAP_SYS_PTRACE`) | the node reports no holder state and its volumes take over on waiting requests, as before QN8: a probe on an armed target can take the image from the running source, which takes it back. Degraded, not stuck: the pool's `QEMULocks` condition is False, the gauge is 0 and the pod logs it |
| a read of one device's holders fails on a node that sees them otherwise | that device's state is `Unknown` until a read succeeds: nothing asks a writer in that state unless its own QEMU holds the write lock, and a wait there stays bounded |
| QEMU swaps its descriptor (a permission change) | the new descriptor is found by a walk within the 60 ms the state needs to leave `WriteLocked`: no release is published |
| the source's daemon is killed while it gives the image up, by the quit's timeout, the stall check, the OOM killer or a crash | the daemon's exit status says it did not end by its `quit`; a drain daemon fails what its reconnect log would resubmit before the release is answered (9.2) |
| a request that is not the guest's waits on the source's armed device when the source is unpublished (a stray reader, an LVM scan through the kubelet's loop device) | the source, in `releasing`, refuses at once: the request fails, its opener closes the device, and the source releases; the target maps once `releasing` is empty. Before this, the request waited for ever, and so did the release and the target guest. A holder with QEMU's write lock keeps the device armed; the source reports `Deactivating` with the wait until that holder closes it |
| the source's daemon does not stop on `quit` | SIGKILL after the stop timeout, 10 s today; the target's stall is longer by that; nothing acknowledged is lost |
| the source's satellite does not act: restarting, cut off from the API | the target guest waits. A stays the writer and keeps the lock, and the controller does not move the writer while A reports the image open, or reports nothing at the current epoch: A's daemon may still have the image open. It ends when A's satellite is back, or when A is fenced and its keys are preempted (phase 1, D45) |
| the source node dies before the switchover | the VM died with it; KubeVirt fails the migration and the target is unpublished |
| the source node dies after the switchover, before it released | the target guest waits until whoever may decide that the node is dead says so and phase 1 fences it (evidence, then the preempt). Then B acquires and opens the image; what the source acknowledged is on the LUN. A guest on virtio-scsi will have seen timeouts by then |
| A's satellite crashes between the steps of giving up | the permit is gone first, so nothing reopens; on restart the satellite finds B still waiting, or itself no longer the writer, with a lock and perhaps an active LV, and finishes: daemon gone, deactivate, release, report. A refused deactivation stops it before the report, so the writer does not move |
| B's satellite crashes after it acquired | on restart it is the writer and holds the lock: it continues with activation, permit and daemon. The guest waited that much longer |
| the target node dies | A serves throughout. If B had the image by then, it is a dead holder (section 12) |
| the API is down at the switchover | steps 1 to 3 of the takeover cannot run; the target guest waits until it is back |
| the node that has the image is fenced | its writes no longer reach the LUN (2.5); the other node's acquire succeeds; cleanup of 8.4 on the first, for all its volumes of the space |
| the image moves while the LV is at its second mark | the new node does not start its daemon until the LV has grown (9.2); the guest waits that much longer, and no write fails |
| the VG is full while two nodes are attached | as with one node: the volume pauses on the node that has the image (7.4). A takeover gets as far as the lock and the activation, and the daemon waits for space |
| a post-copy migration | the same as pre-copy, assuming the source QEMU does no disk I/O after the switchover. Not measured: post-copy needs userfaultfd, which Talos does not allow by default (X9) |
| a migration is cancelled while the target QEMU still holds its armed device | a request in that window takes the image from the running source, and the source takes it back: one extra round trip, a stall of the source guest of about 2 T, no error (X9). Once the target QEMU has closed, its device refuses again (R2) |
| a request of a VM is refused after all | KubeVirt pauses the VM for the I/O error and, from v1.9, resumes it by itself; the VM's phase does not show it, the launcher's events do (X9) |

### 9.5 What remains at risk

- **Two consumers that both do I/O stall each other.** Each change of hands costs both sides T. It is correct and unusable. Two nodes on a qcow2 volume are for a live migration; a workload that needs two nodes on a block device at once belongs on the raw pool. A volume whose image changes hands four times or more within a minute carries the condition `Contended` (reason `ImageMoves`), set by the controller that moves the writer and cleared once the moves fall out of the minute; `blockstor_shared_volume_image_moves_total{volume}` counts the moves. The count lives in the controller's memory, so a restart of the controller clears the condition until the image moves again, and a volume that was never contended carries no condition.
- **A stray consumer on the writer's node is not refused by blockstor.** A second pod that opens a qcow2 ReadWriteMany block volume on a node that is not the writer's gets a refusing standby: every read and write fails at once and the node never asks for the image (stand: 236 of 236 reads and 237 of 237 writes failed, the VM undisturbed, `qemu-img check` clean, no stray bytes on disk). On the writer's node a second pod opens the same consumer device the image daemon already serves: it reads the guest's live data, and its writes land in the guest disk as guest data. The image's metadata stays consistent (`qemu-img check` clean), its content changes, and blockstor sees nothing (stand: 235 of 235 reads and writes succeeded). There the only guard is the CSI driver's refusal of a second pod on a ReadWriteMany block volume of a qcow2 pool, which the blockstor build of linstor-csi has (branch `feat/rwx-shared-thin-migration-only`, commit `a1e8577`, a draft not yet merged; on the stand it refused the second pod 5 times of 5) and upstream linstor-csi does not (QN7); this is the same as with any ReadWriteMany block device. Until that change is merged, a deployment on upstream linstor-csi has no guard on the writer's node.

- **The arming rule is a rule about time**, because no event exists for when the target's QEMU has finished opening (9.2). Under QN8 it only decides whether the device queues; an early arming no longer costs a takeover, since a request on a device without the write lock asks for nothing. Arming after the switchover still pauses the VM, and the fallback has no such case.
- **The lock decision trusts QEMU's locks.** A consumer that is not QEMU and takes OFD locks on byte 101 would be taken for a writer; a QEMU that keeps the write lock while it migrates out would never give the image up early, and the takeover would run after the switchover as before. Both are outside what X9 saw.
- **Anything on the target node that reads an armed device takes the image from the running VM.** The design itself no longer causes such a read: nothing about the device changes at arming. What else on a host reads block devices unasked (a monitoring agent, an LVM scan without a filter, a second udev rule set) is X12, and an LVM scan that meets a device without a daemon hangs on it (measured on the stand), which is one more reason for the filter phase 1 requires.
- **Something on the target might need a successful read before the switchover**: a version of QEMU, libvirt or KubeVirt other than the ones read here. The migration then fails at the target's start, loudly, and the answer is the fallback.
- **An armed device has no daemon for the whole of the memory copy.** Requests wait, and with `msg_timeout` at 0 a control message waits too; a control message that waits for the length of a migration is its own unknown. X9 leaves a device armed for an hour.
- **A dead source costs as long as it takes somebody to fence it**: the evidence, the preempt, and on a multipath map the settle of phase 1's D52.
- **"The process is gone" is taken to mean "it submits nothing more"**, and `lvchange -an` to mean "nothing of this node is on its way to the LV". Both are assumed, and a plain move in stage 5.4 relies on them as well, so they are checked before that stage (X13). If either is wrong, the lock's fencing does not help in a cooperative takeover, because A released by itself.
- **Noticing waiting I/O rests on a sysfs counter** and a 100 ms poll.
- **A VM whose disk is not opened with O_DIRECT** reads through the host page cache of the consumer's device. Step 5 drops that cache; it is one more thing that must not be forgotten on any path that gives a node the image.

**Decision (QN7): two nodes on a qcow2 volume take turns, they do not share it; this is a known difference from a raw volume on shared storage, and it matches the contract linstor-csi enforces for DRBD.** What linstor-csi does with a ReadWriteMany block volume (master `4810c26f`, read 2026-12-03):

| Where | What it does |
|---|---|
| `CreateVolume`, `pkg/driver/driver.go:514-541` | without DRBD, ReadWriteMany must be a block volume, the layer stack one of `[STORAGE]` or `[LUKS, STORAGE]` (`SharedStorageSafeLayerStacks`, `pkg/volume/parameter.go:443-448`), and every storage pool shared |
| `ControllerPublishVolume`, `pkg/driver/driver.go:856-865` | for a ReadWriteMany block volume whose stack is not one of those, that is with DRBD, it checks that every pod using the claim belongs to one KubeVirt VM (`pkg/utils/rwx_validation.go`: the label `vm.kubevirt.io/name`, or the owner of a hotplug-disk pod) and refuses the attach otherwise: "RWX block volumes with allow-two-primaries are only supported for KubeVirt live migration". `--disable-rwx-block-validation` turns the check off. A volume on shared storage without DRBD is not checked: "coordinating concurrent access is left to the users" (`cmd/linstor-csi/linstor-csi.go:64`) |
| `Attach`, `pkg/client/linstor.go:1031-1035` | calls `make-available` with `auto_manage_dual_primary` for a ReadWriteMany block volume; LINSTOR keeps two primaries, or the activation on both nodes on shared storage, only while a live migration needs them |

So for DRBD the contract is "ReadWriteMany block is for a live migration of one VM", and linstor-csi enforces it; for raw volumes on shared storage it is "both nodes write, the users coordinate". A qcow2 volume has the stack `[STORAGE]` on a shared pool, so linstor-csi treats it like a raw one and does not check who attaches it; what it gets is the DRBD contract: one node at a time does I/O and the other waits (9.1), which serves a live migration and nothing else. Two pods of different workloads that attach one qcow2 volume on two nodes do not corrupt it, they stall each other and the volume shows `Contended`; two pods on the writer's node share its consumer device unnoticed (9.5). The blockstor build of linstor-csi applies the check to qcow2 pools too (branch `feat/rwx-shared-thin-migration-only`, commit `a1e8577`, a draft not yet merged): it refuses a second pod that is not a KubeVirt migration target, and on the stand it refused the second pod 5 times of 5. Until that change is merged, a deployment on upstream linstor-csi has no guard on the writer's node. The difference is recorded as a known delta (`docs/cli-parity-known-deltas.md`, row 125). Workloads that need two writers belong on the raw pool.

| Alternative | Why not |
|---|---|
| Refuse a second node unless it is a migration | blockstor does not see pods and cannot tell a migration from a second workload; linstor-csi can, and checks it for DRBD only |
| Ask linstor-csi to check qcow2 volumes as it checks DRBD | taken: the right place for the check, implemented in the blockstor build of linstor-csi (`a1e8577`, a draft not yet merged) |

### 9.6 Alternatives considered

| Rejected or changed | Why |
|---|---|
| Hold the guest's requests in a suspended device-mapper device until the handover | nothing counts the requests a suspended device queues, so nobody can tell that one is waiting; and QEMU with `cache=none`, KubeVirt's default on a block volume, reads at open, so the target QEMU would block on the suspended device and never finish starting. A VDUSE disk without a daemon holds requests and shows them in `inflight` (9.2) |
| Fail QEMU's probes with an `error` table and swap in a linear table at the handover | the later table swap makes udev's rules for device-mapper read the device, and that read would take the image from the running source. A drain daemon fails the probes instead, and nothing about the device changes at arming (9.2) |
| Extend the LV to its cap and keep it active on both nodes while they are attached | every migrated volume would end up thick. Only the node with the image needs the LV, and it maps the current size when it activates it (7.4) |
| Move the image when the source's consumer closes the device | the kubelet's loop device keeps the source's open count above zero until the pod is gone; in a post-copy migration the source QEMU does not exit until the last page, and the target guest would stand still for all of it; a source QEMU that hangs on exit would hold the target for ever. The image moves by QEMU's image lock instead: the source drops its write lock at inactivation and the target takes it at the switchover (QN8, 9.2) |
| **NBD forwarding**: the second node's daemon is a client of the first node's daemon, one open image serves both | rejected (decided). For the record: it gives both nodes coherent reads and writes, so no takeover; it costs a network hop for the guest's I/O from the switchover to the unpublish, an NBD server and a key per volume |
| Both daemons open the image, with O_DIRECT | 9.1: stale L1, L2 and refcounts; reads of zeros, clusters allocated twice |
| A shared mode of the lock for the time two nodes are attached, with conversions to and from exclusive | the second node needs no lock while it does not open the image, and after the first takeover every move is a release and an acquire anyway. It would ask the provider for a mode that a reservation on a LUN does not have per volume |
| The target's daemon opens the image inactive and is activated at the handover (`blockdev-add` with `active: false`, `blockdev-set-active`, QEMU 10) | activation re-reads what a fresh open reads, so it is no safer and hardly faster than starting the daemon after the other is gone. And a `vduse-blk` export cannot sit on an inactive node: only an export that declares support for it accepts `allow-inactive`, every other export activates its node when it is added (`block/export/export.c:143-161`). Worth another look if upstream lets `vduse-blk` export an inactive node and hold its requests |
| A reader on the target that drops its caches periodically | stale between two drops |
| Allocate all metadata when the second node attaches, so that no write changes L1, L2 or refcounts and two openers behave as on a raw LV | this would remove the takeover altogether. QEMU has no operation that preallocates the unallocated part of an open image; writing zeros over it takes as long as filling the disk, and allocating without writing shows the guest whatever was on those extents before |
| Hold the target until the source is unpublished | the stall is the time from the switchover to `ControllerUnpublish` on the source: the pod's termination, the kubelet's unmap, the deletion of the VolumeAttachment. 10 to 40 s by estimate, not measured, with nothing that bounds it |
| Arm on the first refused request | the kubelet's loop device and udev read the device seconds before QEMU exists; the device would be armed by them and QEMU's probe would take the image every time |
| Tell QEMU's probe from other reads by its size and flags | a guess about one version of QEMU |
| Watch KubeVirt's migration objects for the phase | ties the storage to one consumer's API, and the target's requests still have to wait for a takeover |
| Migrate into an external snapshot: before the migration an empty overlay O is created on the image B; the source keeps writing B, the target opens O over B and writes only to O; at the switchover the source flushes B and the target starts writing O; afterwards the target commits O into B online | two writers on B are already ruled out by the handover through the API (2.5, 9.1), so the overlay protects nothing the handover does not. It does not remove the switchover point either: the target's cached qcow2 metadata of B has to be read after the source's last flush, which is the inactive open and activation the handover already does. It costs an LV per migration, writes the data twice (into O, then into B), and adds a commit state that has to survive a crash of either node. Its one real gain is a cheap cancel: a migration that is called off discards O instead of taking the image back. Not pursued now; it may be revisited together with snapshot chains (13.1) |

**X9**, on the stand, with real KubeVirt migrations. It passes only if all of this holds:

1. A VM with a qcow2 volume runs `fio` with verification that keeps writing into regions the image has not allocated yet, so that the source allocates L2 tables, updates L1 and grows the LV while the target is attached. Migrate it back and forth 50 times, some migrations cancelled half-way, some in post-copy.
2. In the guest: no I/O error, no timeout, no pause, `fio` verifies. Guests with virtio-blk and with virtio-scsi.
3. After the run, with the VM stopped: `qemu-img check` on the LV reports no errors (leaks only if a daemon was killed), and the data read through a fresh daemon equals a checksum the guest took before it stopped.
4. Recorded per migration: the number of takeovers (one is expected), T and its parts, the longest request latency the guest saw after the switchover, every request the target's device refused and who sent it, and every request that reached it between arming and the switchover (none is expected).
5. The arming rule at its edge: the smallest idle VM that KubeVirt will migrate, the migration bandwidth unlimited, 50 times. Recorded: the time from the target QEMU's open to the guest's first request. Not one request may be refused after a switchover.
6. The source's daemon, supervisor, satellite and node killed at each step of the takeover: the target starts its daemon only after it acquired the lock, a daemon never comes back on the source, and two daemons never have the image open.
7. A device left armed for an hour, then used.
8. The LV after the run is no larger than growth made it: a migration allocates nothing. And a VM whose volume is held at its second mark, by keeping the LV service from extending, is migrated: the target's daemon starts only after the extension, and the guest sees a pause and no error.
9. A negative control on a scratch volume: two daemons opened on one image on purpose, the same workload, and the checks of point 3 must fail. A test that cannot see the corruption proves nothing.

If X9 fails with the rule, it is repeated with the fallback, `--arm-at-start`. If it fails with that too, serving the second node of a qcow2 volume has to be switched off, which takes a change: the code serves it unconditionally (`SecondConsumerQcow2` in `pkg/rest/shared_attach.go`) and has no switch for it.

**Decision (QN4): live migration of qcow2 volumes is part of phase 2.** Stage 5.5 is in the scope of the phase, not an optional last stage: a qcow2 pool whose VMs cannot migrate is not a replacement for the raw pool for KubeVirt. The mechanism is the one of 9.1 and 9.2: the arming rule decides whether a standby device queues, and QEMU's image lock decides the takeover (QN8). The standby armed from the start (9.2) stays a switch of the qsd pod.

## 10. Capacity

| Number | Value |
|---|---|
| pool `total_capacity`, `free_capacity` | the VG's size and free space: the same on every row of the space and on the raw pool of the same VG |
| volume size on the wire | the virtual size |
| volume `allocated_size_kib` | the LV's size, `status.physicalSizeKib`: what the pool has given up, so the volumes' numbers add up to the pool's |
| image fill, `kubectl get sharedvolume` | `allocatedKib` of the writer's report, as a column |

The virtual sizes of a qcow2 pool may exceed the VG. The existing oversubscription ratio applies, with the kind classified as thin (`pkg/rest/oversubscription.go:56-66`); `query-size-info` and the autoplace gate use it as for `LVM_THIN`. A placement, by autoplace or on a named pool, needs free in the space only the volume's initial size (4.2), from the capacity the coordinator recorded; the virtual size is bounded by the ratios alone. A raw pool of the same VG still needs the whole size free.

A full VG does not corrupt anything, and it does pause every growing volume at once. Two pools draw from one VG, and a large raw volume can take the space that existing qcow2 volumes were going to grow into.

**Decision (QN5, replaces Q17): as in LINSTOR, a qcow2 pool is governed by the oversubscription ratios alone, exactly like `LVM_THIN`.** `MaxOversubscriptionRatio`, `MaxFreeCapacityOversubscriptionRatio` and `MaxTotalCapacityOversubscriptionRatio` apply to `SHARED_LVM_QCOW2` through the same thin lists as to `LVM_THIN` (`pkg/rest/oversubscription.go`, `isThinProvider`; `pkg/placer/oversub.go`, `isThinForOversub`; both pinned by a test). An operator who wants growth to win over new volumes sets `growthReservePercent`, 0 (off) by default: the capacity every placement, size query and advice reads (`placer.SharedSpaceCapacity`) then leaves that share of the VG out for new volumes of either pool as long as a qcow2 volume below its cap exists in the space, and extensions use everything. The space also reports a condition `GrowthStarved` when free space is below the sum of the open growth requests, and the coordinator emits an Event for each failed extension (`ExtendFailed`, with the condition of the same name on the volume). With no reserve, a new volume may take what a paused writer waits for; a create that goes through while a volume of the space has `ExtendFailed` True records a Warning Event `SpaceTakenFromWriters` on the new volume naming those volumes, so the starvation is never silent. Metrics per volume: virtual, LV size, allocated, cap, suspended seconds.

## 11. On the wire

| Wire | Value for a `SHARED_LVM_QCOW2` pool |
|---|---|
| `provider_kind` | `LVM_THIN` |
| `shared_space`, `free_space_mgr_name` | the space id |
| `props` | `StorDriver/LvmVg` and `StorDriver/StorPoolName` = the VG; no `StorDriver/ThinPool`, there is none. A pool created without `StorDriver/StorPoolName` (the native CLI, `kubectl apply`) gets it on the wire: the python client prints a pool's driver pool from it first, and for `LVM_THIN` would otherwise print `<vg>/<thin pool>`, that is `<vg>/` |
| `supports_snapshots` | `false` until the snapshot follow-up |
| volume `device_path` | `/dev/mapper/bs-<definition>_<number>` on a node that has it attached, empty elsewhere |
| replica flags | `INACTIVE` on every node outside `attach.nodes`, never `DISKLESS` |

| CSI call | Result |
|---|---|
| CreateVolume | passes linstor-csi's shared-storage check as a raw volume does; one inactive attachment, one `SharedVolume`; topology is the space's key |
| ControllerPublish | 8.2; the second node of an RWX block volume: section 9 |
| ControllerUnpublish | 8.3 |
| ControllerExpand | 8.5 |
| DeleteVolume | 8.6 |
| CreateSnapshot | refused |
| GetCapacity | the VG's free space, once per space |

Rows for `docs/cli-parity-known-deltas.md`:

| Command | Delta | Why |
|---|---|---|
| `sp l`, `sp lp` on a qcow2 pool | reads `LVM_THIN` with no `StorDriver/ThinPool`, and `PoolName` is the bare VG where an `LVM_THIN` pool of LINSTOR's reads `<vg>/<thin pool>` (row 126) | there is no thin pool LV; the VG is the pool |
| `blockstor sp c shared-lvm-qcow2 <node> <pool> <vg> --shared-space <id>`, or `SHARED_LVM_QCOW2` on `POST .../storage-pools` | the driver pool is a bare VG name, not `vg/thinpool`; `sp c lvmthin --shared-space` stays a local `LVM_THIN` pool with a label (D56) and `ps cdp` with a shared space is refused (D55) | the same |
| `v l` allocated size | the LV's size, which moves in steps | LINSTOR shows the thin LV's used blocks |
| `vd set-size` while two nodes are attached | `FAIL_IN_USE` | 8.5 |
| `s c`, `rd clone`, snapshot restore on a qcow2 pool | refused | follow-up 13.1 |
| a `ReadWriteMany` block volume on a qcow2 pool used from two nodes at once | I/O on the node that does not have the image waits for a takeover; two active consumers stall each other | one opener of a qcow2 image (section 9); the raw pool shares for real |

What LINSTOR itself answers for these on a shared `LVM_THIN` pool has not been compared against an oracle; the rows say "not compared" where that matters, as phase 1's do.

The snapshot answers above, `supports_snapshots`, `CreateSnapshot` and the refusal of `s c`, `rd clone` and a restore, are this phase's alone. Phase 3 (`docs/shared-lun-snapshots.md`) lifts them: a `SHARED_LVM_QCOW2` pool reports `supports_snapshots: true`, CSI `CreateSnapshot` takes a snapshot of the volume, and `s c`, `rd clone` and a restore from a snapshot are served, with the answers and known deltas of its 13.1 and 13.2 in their place.

## 12. What happens when

| Event | Effect | Recovery |
|---|---|---|
| satellite restarts | none on I/O; growth requests and attach changes wait | it reads `GET /v1/daemons` and continues; permits are files and are still there |
| a storage daemon dies | that volume pauses; nothing acknowledged is lost | the supervisor restarts it at once if its permit exists; it reattaches (5.4) |
| a `dmsetup` call on a consumer's device does not return | that volume's changes wait; the volume's handling and every other volume go on | the call is cancelled after `DMTimeout` and shown in `GET /v1/daemons` (`stuck`) if it still does not return; the device takes no other change until it does (6.1) |
| the supervisor crashes, or the QSD pod is replaced | every qcow2 volume of the node pauses | the new supervisor restarts every daemon that has a permit (5.5) |
| the QSD pod is gone for good (image missing, modules missing) | the node's qcow2 volumes stay paused; the pool reports `Faulty`; nothing new is placed there, and an attach there is refused with the pool's condition `QSD` | fix the pod. The node keeps its locks, so nothing else takes the volumes over |
| the LV runs short and the coordinator is slow, gone, or unreachable | the volume pauses at the second mark | resumes when the LV has grown (7.4) |
| the VG is full | growing volumes pause one by one; creates are held back by the oversubscription ratios, or earlier with `growthReservePercent` (QN5) | free or add space |
| the Kubernetes API is unreachable | no create, attach, detach or resize, and with a central LV service no extension; attached volumes run until their margin is used, then pause | everything resumes with the API |
| a node with a volume open dies | the volume is attachable nowhere while the dead node holds the lock | somebody who may decide that the node is dead says so, and phase 1 fences it (the preempt of its keys), which frees every volume it held in that space; the next attach opens the image; leaked clusters at most |
| a node with a volume open is cut off from the API, or its node object is deleted | its workloads keep running on the LUN and it keeps the lock; elsewhere the volume is blocked | on return it carries on. Getting the volume elsewhere means fencing the node, which is not blockstor's |
| a node is fenced while its daemons run | all its writes to the space are rejected at the LUN. Every qcow2 volume of the space on that node fails writes, also the ones nobody took: their VMs pause or see errors | cleanup of 8.4 for all of them at once; the node does not register again by itself; volumes that nobody else opened are intact and attach again |
| the node reboots | nothing of any volume is open: `/run` is empty, permits included, autoactivation is off | its satellite reports `Inactive` for what nothing maps any more, and its place in `attach` is released or kept by phase 1's rules; volumes attach again on demand |
| the iSCSI session of a node is re-established | the node may be unregistered afterwards and its writes rejected, as if fenced | phase 1's satellite checks its registration after every session change and registers again through the permission check (2.5); until then the node's volumes fail writes |
| the target restarts and has no persistent reservations | every fence is gone | a production LUN must persist them (2.5); phase 1 compares the registrations with the API |
| the node that has the image open dies while two are attached | I/O on the other node waits | as for any dead holder: once its lock was taken from it, the other node acquires and opens the image (9.4) |
| both attached nodes do I/O in turns | every change of hands stalls both for the time of a takeover | none: two nodes on a qcow2 volume are for a live migration (9.5) |
| the supervisor is alive but stuck when space runs out | writes fail with an I/O error | the one case that is an error and not a pause (7.4) |

## 13. Follow-ups

### 13.1 Snapshots and clones as qcow2 chains

Not in this phase. The model, so that nothing built now is in its way:

- A volume becomes a chain of layers, one LV per layer, each a qcow2 whose backing is the layer below. A snapshot freezes the current top layer and puts a new, empty LV on top as the writable one; online, the writer's daemon does the switch atomically with `blockdev-snapshot`. A restore or a clone is another top layer over the same frozen one. This is vdsm's model and the one that article describes. It costs nothing at snapshot time, where an LVM snapshot would cost a copy-on-write table in one node's kernel that no other node can share.
- A frozen layer is immutable, so several nodes may open it read-only at once for different volumes. Rule 2 then covers writable images only. A frozen layer has to be held by several nodes at once, which the lock of 2.5 cannot express; the follow-up has to ask phase 1 for it, and a layer's removal waits until nobody holds it. That is why `SharedVolume` stays "one LV": a layer will be an object of that shape with a backing reference, not a list inside a volume.
- LINSTOR deletes snapshots and volumes independently. Deleting a layer that one other layer is built on means merging first (`block-stream` into the child, online in the writer's daemon or offline in a temporary one); a layer with several children stays, hidden, until one is left.
- A frozen layer can be cut down to what it holds, `allocatedKib`, once it is frozen and mapped nowhere.

What phase 2 does for it: the LV's identity is its tags and `status.lvUUID`, not its name; images are created without a backing file and opened with `backing: null`, so the chain will be given as an explicit graph and never read from a header; the growth watcher, the cap and the suspend act on "the top layer's LV" and nothing else; resize and snapshot are refused while two nodes are attached, the same rule for both.

### 13.2 LUKS

Refused on shared pools, as in phase 1. Two ways later: dm-crypt above `/dev/mapper/bs-*` on the consumer's node, which is LINSTOR's layering and needs one key per volume instead of per replica; or qcow2's own LUKS inside the daemon.

### 13.3 vhost-vdpa for VMs

Section 6.2. Decided on X11's numbers. The user-space round trip that vhost-vdpa would remove for VMs is the 75–80 µs per request measured in 2.6; what vhost-vdpa saves is not measured.

### 13.4 Others

- Upstream linstor-csi checks KubeVirt VM ownership of a ReadWriteMany block volume only for DRBD stacks (QN7). The change that applies the check to qcow2 pools is in the blockstor build of linstor-csi (branch `feat/rwx-shared-thin-migration-only`, commit `a1e8577`), a draft not yet merged; it refuses a second workload on a qcow2 volume at publish. Until it is merged, a deployment on upstream linstor-csi has no guard on the writer's node (9.5).

| Follow-up | Note |
|---|---|
| Reclaim: shrink an LV to what its image holds | only detached; `qemu-img check` for the image's end, then `lvreduce` by the coordinator |
| Automatic leak repair | `qemu-img check -r leaks` at the first attach after an unclean close |
| Discard of an LV's extents on delete | for LUNs that are thin themselves; `lvremove` with discards can outlast the coordinator's command timeout |
| A watchdog on the supervisor | closes the stuck-supervisor case of 7.4 |

## 14. What this phase changed in existing code

| Where | Before | Change |
|---|---|---|
| `pkg/api/v1/storage_pool.go:127-170`, `api/v1alpha1/storagepool_types.go:50-69`, `pkg/satellite/factory.go:45-98`, the oversubscription lists | `SHARED_LVM_THIN` | `SHARED_LVM_QCOW2` |
| `pkg/validate/shared_pool.go`, `pkg/validate/shared_guards.go`, `pkg/sharedlun/door/door.go`, `pkg/rest/shared_pool_doors.go`, `pkg/rest/shared_attach.go`, `internal/cli/shared_pool.go` | the qcow2 kind is refused on every door (`ErrSharedQcow2NotServed`, D37) | served: `sp c`, replica create, autoplace and make-available accept it; the per-node check that the satellite reports the kind stays (docs/cli-parity-known-deltas.md row 123) |
| `api/v1alpha1/sharedspace_types.go:71-120` | `spec.thin` with a fixed step | `spec.qcow2` as in 4.1 |
| `api/v1alpha1/resource_types.go:429-478` | no allocated size; `forwardStoppedEpoch` and `forwardEndpoint` for NBD forwarding | `allocatedKib` and a mark that I/O is waiting on the node; the two forwarding fields removed, with their copies in `pkg/api/v1/resource.go:563-566`, `pkg/sharedlun/door/door.go:227-229` and `pkg/store/k8s/resources.go:1449-1450` |
| `pkg/sharedlun/attach/attach.go:114-116, 197-205` | the second consumer of a qcow2 volume is refused behind `SecondConsumerQcow2` | the second node is admitted as a standby; `writerNode` moves to a member that reports waiting I/O and the holder state of QN8 |
| `pkg/qsd/qmp/commands.go:94` and the NBD export in `pkg/qsd/qmp/qapi.go:101`; `ReasonHandover` in `pkg/qsd/dm/suspend.go:31-37` | written for NBD forwarding | removed, nothing uses them |
| `internal/controller/shared_volume_controller.go:164-198` | physical size = virtual size for qcow2 | initial size and cap (4.2, 4.3) |
| `pkg/sharedlun/coordinator/volumes.go:111-119, 293-325` | qcow2 parked; extend ignores requests | create with a format step; extend to the writer's request, extensions first |
| `pkg/sharedlun/attacher/attacher.go:317-361` | activate is `lvchange -ay` | for qcow2: the acquire of 2.5, activation, permit, then the supervisor call (8.2), and the reverse order on the way out (8.3); standby and takeover (9.2); the cleanup of 8.4, also for a mapping whose table the registrar wiped |
| `api/v1alpha1/sharedvolume_types.go`, the CEL rules of `SharedVolumeAttach` | `writerNode` changes only when its old value is empty or the old writer leaves `nodes` in the same write (phase 1, 6.1) | it may also change to the other member of two unchanged nodes, for the move of 9.2. A swap by hand is safe through the new writer's direct read (`NobodyElse`); phase 1's text and its list of illegal transitions follow the rule |
| `pkg/sharedlun/member/registrar.go` | the kill before a fresh registration wipes the table of every mapping of the space | a qcow2 LV loses its permit and its daemon first, as in 8.4; only then is its LV deactivated |
| `pkg/qsd/daemon/spec.go:73-87, 143-193` | one graph: image | kinds `image`, `standby` (a drain daemon, then no daemon, 9.2), `drain`; `backing: null`; `discard=unmap`; device-mapper name, virtual size, policy |
| `pkg/qsd/daemon/daemon.go:177-204, 388-399` | a dead daemon is revived on the image for teardown | revived as a drain daemon when the stop is a kill |
| `pkg/qsd/supervisor/policy.go:24-95` | fixed step; initial size one step | a step range (Q13) with a fixed 2560 MiB step by default (QN2); initial size `extendBelow + minStep` |
| `pkg/qsd/supervisor/watcher.go:67-146` | one threshold; suspend decided on a poll; state in memory | two-stage threshold (Q12); state persisted; LV size from the device |
| `pkg/qsd/supervisor/supervisor.go:128-264` | restart on a 5 s tick; sequential starts; no watcher run | restart on exit; concurrent starts; a watcher and a suspender per daemon; the permit check before every start on an image; a kind change persisted before `quit`; `msg_timeout` on every device |
| `pkg/qsd/server/server.go:199-207` | four routes | the routes of 5.3 |
| `cmd/qsd/main.go:72-129` | exits on SIGTERM; comment says daemons outlive it | `quit` every daemon on SIGTERM; comment corrected |
| `pkg/satellite/controllers/physicaldevice_discovery.go`, `pkg/storage/lvm/lvm_common.go` | discovery probes every disk; LVM rejects DRBD and zvols only | the devices of qcow2 volumes skipped and rejected (R1) |
| `pkg/qsd/dm` | used by tests only | used by the supervisor; request-size limit before create; `--noudevsync`; suspends that do not wait for each other |
| new | | the `qsd` target of the repository's `Dockerfile` and its image in the release workflow, the DaemonSet manifest `stand/blockstor-qsd-daemonset.yaml` (section 19), the cap function; `pkg/qsd/owner` (the per-volume ownership lock) and `pkg/qsd/peers` (pod generations, sockets, retirement), with `POST /v1/handover/{name}` and `GET /v1/ready` on the socket and a `--probe=ready` mode for the readiness probe (5.6); `GET /v1/live` and `--probe=live` for the liveness probe (QN6); `pkg/qsd/hostdev`, the names of the devices of qcow2 volumes and the udev rules (R1) |

| `pkg/satellite/controllers/storagepool_qsd.go` | a qcow2 pool showed whether the pod sees QEMU's locks and counts flushes | it also asks `GET /v1/health`: the condition `QSD`, and the pool `Faulty` while the pod is not configured, does not answer or reports missing modules (5.3). The attach doors (`pkg/sharedlun/door`) refuse a qcow2 volume on such a node |
| `pkg/sharedlun/coordinator` | a failed `lvextend` reached the log only | `ExtendFailed` on the volume, its Event and a counter per volume (7.4); `ImageFull` (4.3) and `GrowthStarved` (10) as before |
| `internal/controller/shared_attach_controller.go` | moves the writer of a qcow2 volume (9.2) | also counts the moves per volume, sets and clears `Contended`, and exports the move counter (9.5) |

## 15. What is not verified

Each experiment is a throwaway run on the stand, with the shared LUN the stand has (an iSCSI target on one node, visible on all three), before the stage it gates. Its result is recorded here. Stages 5.2 to 5.5 were built ahead of their gates, and the stand run of the implementation closed them afterwards; the column "Rests on today" says what ran before it, and the results of that run follow the table.

| # | Question | Rests on today | If the answer is no |
|---|---|---|---|
| X1 | Delete the QSD pod of a node with 20 and 50 attached volumes under write load: how long is the pause, does every export reattach, does a virtio-scsi guest see a timeout, is a control message that arrives while no daemon runs answered afterwards; how long is one attach against the 10 s bound | one reattach of one daemon on a file | the crash and the replacement without a surge are the cases this pause covers (5.5, 5.6); raise the concurrency of the starts |
| X2 | `fio` on the LUN: write-through against write cache against a raw LV; `aio=native` against `io_uring`; with and without an iothread | nothing | the fallback of Q11; tune the spec |
| X3 | The extension round trip under the highest write rate the LUN gives; how many extensions per second the coordinator serves with 10 and 50 volumes growing; how often a volume pauses at the default marks | estimate | raise `extendBelowMiB` and the horizon |
| X4 | Suspend at the second mark under a mounted filesystem with a full page cache, and under a VM: how much reaches the LV after the event | arithmetic over queue limits | raise `suspendBelowMiB`; lower queue depth |
| X5 | Memory of one daemon idle and under load, with a 1 TiB image; kernel memory per VDUSE device | QEMU defaults, from knowledge | sizing; a cache setting in the spec |
| X6 | Does the daemon write past the old end of a `host_device` after `lvextend` and `--refresh`, with no call | vdsm's behaviour with QEMU in a VM | a QMP call after each refresh; if none works, reopen the node |
| X7 | SIGKILL under allocating writes on an LV of the shared VG, many rounds, raw and under a filesystem: is anything acknowledged lost; how much leaks per kill | three rounds on a file | the fallback of Q11; raise the headroom of Q3 |
| X8 | Does a `blkdebug` drain daemon reattach to the device of a killed daemon and fail its requests, so that the error swap and `vdpa dev del` complete; does an image daemon attach to a device that a drain daemon created, and serve it with the right size and queues; does it also answer a control message that has been waiting since before it started | that the vduse-blk reconnect does not depend on the graph, an assumption | leave a killed volume's device until reboot, and document it |
| X9 | Section 9 under real KubeVirt migrations, as laid out in 9.6: no corruption and no lost write with the source writing into unallocated regions during the migration; the time of a takeover; that one takeover per migration is the rule; that no request reaches an armed device before the switchover; a device armed for an hour | measured with a hand-driven prototype (9.2): 33 migrations, one takeover each, T p50 0.33 s, no error, no mismatch, an arming margin of 0.42 to 0.62 s, once host probes were kept away (R1 to R5). Not yet: the smallest idle VM at unlimited bandwidth, kills at each step of a takeover, a device armed for an hour, a migration of a volume held at its second mark, post-copy. And all of it again with the implementation, including QN8's early give-up of the source, a migration cancelled after the source's inactivation, a source QEMU killed after it, and a probe drained after 30 s | the standby armed from the start, a switch of the qsd pod (9.2); if that fails too, the second node stays refused until a mechanism passes. |
| X10 | Does `fstrim` in a consumer make clusters reusable | read: the `vduse-blk` export always offers discard and write-zeroes (QEMU v10.0.0, `block/export/vduse-blk.c:331-332`). What qcow2 does with a discard under `discard=unmap`: from knowledge | drop `discard=unmap`; document that trimmed space is not reused |
| X11 | `fio` in a guest on a qcow2 volume against a raw LV | nothing | decides the vhost-vdpa follow-up |
| X12 | Talos's udev and host LVM on a new `/dev/vdX` and `bs-*` device that carries a guest's partition table and PV; that Talos's udev reads `/run/udev/rules.d` and the rules of R1 keep it off the devices | X9: blockstor's own `pvs` and `wipefs` read them on every uevent; R1 in the code | another discriminator for the filter, or a documented limit |
| X13 | The questions of 2.5 to the storage target, the first of them before anything else: with a holder's path stalled and writes in flight, does a new holder ever see one of those writes. And the two assumptions of a release without a fence | measured: lvmlockd with sanlock and no watchdog fails the first question; a persistent reservation rejects a preempted node's new writes at once. Phase 1's E12 on LIO: writes stalled on the fenced initiator behind a dropped path failed with `EBADE` after the preempt and did not land; writes already queued inside the target, below LIO on Ubuntu's 6.8 kernel, completed after PREEMPT AND ABORT had answered GOOD, and so did they with plain PREEMPT, so that target does not drain its queue on a preempt. The rest: nothing | no provider that fails the first question can carry stage 5.4. If a killed daemon's writes can outlive its process or a deactivation, a release waits for the device's `inflight` to reach zero below the LV as well |
| X14 | A surge rollout of the QSD DaemonSet on a node with 20 and 50 attached volumes under `fio --verify` and in a virtio-scsi guest: the pause of each volume from its `quit` to the first request served by the new daemon, the length of the whole rollout on the node, no I/O error, no verify error; the same with the old pod killed and with the new pod killed during the rollout | unit tests with two supervisors and a fake kernel (`pkg/qsd/supervisor/handover_test.go`) | a per-volume pause near the guest timeout: hand over a volume only while its device has no request waiting, or drain VMs first |


Results with the implementation (3 Talos nodes, the LUN on LIO in a VM, 2026-12-04 to 2026-12-07):

- **X1**: the QSD pod of a node replaced under 16 volumes with a writer each: the new pod was ready after 7 s, no pause above the load, no I/O error, every ring read back equal. Not run with 20 or 50 volumes (the 12 GiB LUN did not hold them), and a control message that arrives while no daemon runs cannot happen in a surge handover.
- **X2 and X11**: `fio` on allocated clusters matches the raw LV at depth; at depth 1 a write costs about 0.9 ms more (a flush per write); allocating writes cost 40 to 60 % against overwrites.
- **X3 and X6**: growth under a sequential writer with the marks narrowed: no I/O error, every block read back equal, the daemon wrote past each old end of the LV after the refresh with no call; the step follows the write rate within its bounds.
- **X4**: the second-mark suspend under a mounted ext4 returns, `fsck` is clean and every file reads back equal (the first run wedged the node's `sync` through a lockfs suspend, fixed by `--nolockfs`, 7.4). Not run under a VM.
- **X5**: an image daemon takes 14.7 MiB idle and 22 MiB at peak under `fio`. Not measured with a 1 TiB image.
- **X7**: 10 SIGKILLs of the image daemon under allocating raw writes: every acknowledged block read back, no leaked cluster.
- **X8**: an image daemon killed under a writer is started again within 1 s, with no error; a frozen one is killed after 10 s and started again, with one write gap of 10 s, no error, and no pause of the node's other volumes; a removal whose drain daemon cannot start leaves DRBD on the node untouched; a give-up with a request in flight fails the request with EIO and completes. The first run, a frozen daemon during a teardown, held the node's `drbdsetup` calls for 12 minutes, which led to the removal rule of 8.4. Not run: requests handed to a drain daemon that answers nothing.
- **X9**: 20 of 20 migrations through linstor-csi on the first fixed build, then 72 of 72 in a 12 h soak and 24 of 24 in a 4 h soak, each soak with a migration every 10 minutes and an hourly restart of a QSD pod: no lost acknowledged write in the guest or in four writer pods, `qemu-img check` clean. The first migration hung on the satellite's own `blkid` reads of the armed device, fixed by keeping the host's probes off `bs-*` devices (9.2). Not run: kills at each step of a takeover, a device armed for an hour, a migration of a volume held at its second mark, post-copy, a cancelled migration.
- **X10**: discarded clusters are reused, and a discarded range reads zeros.
- **X12**: Talos activated nothing on a guest's partition table and PV; the LVM filter rejects the kubelet's loop devices, `bs-*` and the VDUSE disks, and the commands of the shared pools accept only their own device.
- **X13**: rests on phase 1's E12 (`docs/shared-lun.md` 13), not run again here.
- **X14**: a surge rollout of the QSD DaemonSet under a running VM paused the guest for at most about 0.4 s, with no error. Over an old supervisor whose volume worker hung, the handover waited until the operator acted; that case is covered by unit tests only.

The stand's LUN is a file behind an iSCSI target with a write cache, on one node: good for coherence and for these measurements relative to each other, not for absolute performance numbers and not for durability across a crash of that node.

Also from knowledge and not re-read: that a container's processes all end with its main process under the stand's runtime, which with `hostPID` no longer follows from the end of a PID namespace and rests on the runtime killing the container's cgroup; that qcow2 with `lazy_refcounts=off` leaks but does not corrupt on a kill; the 30 s default of the guest SCSI timeout; that `quit` drains requests in flight before it closes; the kernel's default 1280 KiB request limit; KubeVirt's publish and unpublish order during a migration; that an incoming QEMU does no disk I/O between opening its disks and the end of the migration, and that the source does none after the switchover, post-copy included; that deactivating an LV waits for the I/O below it; that `/sys/block/<disk>/inflight` counts requests waiting in a virtqueue.

## 16. Tests

**L1 unit**

- The cap function against the four measured values and at cluster boundaries; initial size for volumes smaller than, equal to and larger than the first step.
- The step policy as a table: no history, idle then burst, steady rate, rate above the maximum, at the cap, equal minimum and maximum (fixed step); requests are rounded to extents and never decrease.
- The watcher against a fake QMP server: first mark requests and arms the second; second mark suspends; a larger device releases and arms the first; recorded state survives a restart; a device suspended before a restart stays suspended.
- The spec: the command line of each graph kind; `backing: null`, `cache.direct`, `writethrough` present and not overridable; a policy whose in-flight bound exceeds its margin is refused.
- The supervisor: two supervisors on one state directory: handovers one at a time, quit before the new start, the old pod dying mid-handover, the new pod dying after a volume was handed out, a slow quit, a record changed by the old pod, volumes moving only to a newer generation; the ownership lock held by one at a time; restart on exit; no start, restart or start from the recorded set of a daemon on an image without its permit; a permit removed during a start: the request to stand by is answered only when no daemon has the image; no start on a device with waiting requests while the LV is short, a growth request instead; a daemon that exits after `quit` is not brought back, with and without a restart of the supervisor in between; a kind change is on disk before `quit` is sent; SIGTERM quits every daemon; a kill ends in a drain daemon and an error table; `msg_timeout` is 0 on every device it creates.
- The socket API: every route of 5.3, including a repeated `PUT`; `GET /v1/live` answers 503 while an observation of a watcher hangs and 204 again once it returns, and an idle watcher is not hung.
- A standby device: starts behind a drain daemon and never opens the image; arms by the rule of 9.2, without a change of the device-mapper table; a waiting request on an armed device is reported only while something other than loop devices holds it, and a waiting flush counts (R2, R3); an armed device nobody holds refuses again, a held one never does, nor one whose loop devices cannot be counted, nor one armed from the start (R2, R4); `image` to `standby` quits the daemon and keeps the device; the device's page cache is dropped when the node gets the image. The consumer's device is neither suspended nor given a new table on a give-up, on a restart of the pod with an armed device, or when the image daemon takes such a device over; a new size on an armed device waits for the image daemon; the watcher's hold is refused once its daemon is gone; a `dmsetup` call that does not return is given up after its bound and shown, holds no other volume, and keeps further changes of its device back until it returns.
- Host probes (R1): discovery skips the VDUSE disk of a volume and its partitions and drops their uevents; the LVM filter rejects them and the `bs-*` devices, and stays as it was on a node without them; the udev rules are installed once and not into a directory the host does not have.
- The attacher for qcow2 with a fake supervisor and a fake lock: the order lock, activation, permit, supervisor call on the way in, and permit removed, daemon gone, deactivated, released on the way out, with a crash injected between every two steps; a member that is not the writer stands by, holds no lock and has no active LV; a member whose standby request fails still reports what waits on its device and its holder state, never with the image closed while its LV is active; a fenced node means, for every volume of the space: permit removed, kill, no `quit`, and no registration.
- The coordinator with `storage.FakeExec`: the command lines of a qcow2 create; the extend target takes the writer's request and nobody else's, capped; extensions precede creates.
- REST: the wire mapping of section 11; resize refused with two nodes; the growth reserve in the capacity gate.

**Envtest integration**, with the mock satellite playing writer and coordinator: create through REST yields one `SharedVolume` with the right sizes; a growth request travels status to `lvextend` to refresh; the request of a node that is no longer the writer is ignored; two attached nodes as a state machine over a fake lock: `writerNode` moves only to a member that reports waiting I/O, and only after the writer reported at the current epoch that it gave the image up (`tests/integration/shared_lun_takeover_test.go`); the node that gives the image up releases only after its daemon is gone and its LV inactive; the node that takes it starts nothing before it holds the lock. That no daemon comes back by itself is not something a mock satellite can show; it is tested at the supervisor (above) and on a node (below).

**On a node** (`pkg/qsd/daemon/e2e_test.go`, run with `QSD_E2E_DIR` in a privileged pod): the existing lifecycle, quit-keeps-device, fallback and dead-daemon tests, plus the watcher against a real daemon on a loop-backed LV, the drain daemon, and the permit: `quit` or kill a daemon, restart the supervisor at each point, and the image is reopened only when the permit is there.

**e2e on the stand**

- `shared-qcow2-lifecycle.sh`: create through linstor-csi, write, checksum, move to another node, read back, grow, delete; no LV, device or daemon left anywhere.
- `shared-qcow2-growth.sh`: write a volume to its cap at full speed with no I/O error; the same with the coordinator's satellite killed mid-way, with its node powered off and later tainted, and with the API server stopped: the writer pauses and continues.
- `shared-qcow2-qsd-crash.sh`: write a pattern without any flush from the consumer, SIGKILL the daemon while it is acknowledged and unflushed, let it reattach, read the pattern back; the same under a filesystem. A verify over flushed data alone would pass without write-through.
- `shared-qcow2-qsd-upgrade.sh`: a surge rollout of the QSD DaemonSet under `fio --verify` on every volume of the node, then the same with the old and with the new pod killed mid-way, then a pod deleted without a surge; no error; the pause of each volume and of the node is recorded (X14, X1).
- `shared-qcow2-lock.sh`: cut a node with an open volume off the API and delete its node object; attach elsewhere is refused for as long as it holds the lock; fence it the way the provider allows; the attach succeeds; on the old node every qcow2 volume of the space is cleaned up, also one that nobody took, and that one passes `qemu-img check` and attaches again; the node's key is not registered again by anything.
- `shared-qcow2-migrate.sh` (stage 5.5, including a migration of a volume held at its second mark): the run of 9.6 as a script: a VM writing verified data into unallocated regions, migrated back and forth, then `qemu-img check` and a comparison of the data; the same with a cancelled migration and with the source killed at each step.
- A replay file `tests/operator-harness/replay/shared-qcow2-lifecycle.yaml` with `vd_size_kib`, `resource_absent`, `rd_absent` and `no_orphans`, and a cli-matrix cell for `blockstor sp c shared-lvm-qcow2`.

## 17. Plan

Two pull requests. Phase 1, shared thick LVM: the pool, the LV service, the volume lock, raw volumes. Phase 2, this document, stacked on it, is stage 5 of phase 1's plan (`docs/shared-lun.md`, 12), and its parts are numbered 5.1 to 5.5, so that a stage number means the same in both documents and phase 1's "no QEMU before stage 5" (D28) holds as written. No stage leaves the tree able to open an image without the lock and the permit.

| Stage | Content | What works after it | Depends on |
|---|---|---|---|
| 5.1 Names and sizes | the kind `SHARED_LVM_QCOW2`; `spec.qcow2`; `allocatedKib`; the cap function; the controller's sizes. No runtime | qcow2 volumes are created as objects with correct sizes and still parked in `Creating` | phase 1's API types |
| 5.2 The QSD pod | image, DaemonSet, machine-configuration note; the supervisor changes of section 14: data path ownership, two-stage watcher, rate policy, persistence, drain, SIGTERM, health | a daemon with growth watching and suspend on one node, driven through the socket, without blockstor's API | nothing of phase 1. X1, X2, X4, X6, X8 |
| 5.3 Create, grow, delete | the LV service's qcow2 create, extend on request, priority; the growth reserve | qcow2 LVs exist on the LUN and grow on a request written by hand | phase 1's LV service. X3 |
| 5.4 Attach | the attacher's qcow2 path on the lock, permits, the cleanup of a fenced node, resize; the wire; capacity; known-deltas rows | a qcow2 RWO volume, and an RWX volume on one node at a time, through linstor-csi: create, attach, grow, resize, move, delete; a daemon killed under load loses nothing | phase 1's lock, with the fence shown against queued writes and the two release assumptions checked (X13). X5, X7, X10, X12; a dev pre-release run |
| 5.5 Second node | standby devices, arming, takeover on waiting I/O and QEMU's write lock | KubeVirt live migration on a qcow2 volume | the same lock as stage 5.4, nothing more. X9, with the arming rule gating the queue and QEMU's image lock deciding the takeover (QN4, QN8); `--arm-at-start` as the switch |

Stages 5.1 to 5.5 are the fixed scope (QN4). Stage 5.2 can start before phase 1 is merged, because it touches nothing of it. Section 13 lists what follows.

## 18. Decisions

| # | Question | Decision |
|---|---|---|
| Q1 | Pool kind | `SHARED_LVM_QCOW2`; raw or qcow2 is chosen per pool, two pools over one VG |
| Q2 | Volume | one LV, one qcow2, no backing file; opened with an explicit driver and `backing: null` |
| Q3 | The cap | fully allocated size computed in Go, plus `max(1 %, suspendBelowMiB)`; not stored in LVM metadata |
| Q4 | Daemon granularity | one process per attached volume; a per-node daemon cannot kill one volume without flushing it |
| Q5 | Where the daemons run | DaemonSet `blockstor-qsd`, supervisor as the main process; updated by QN3 |
| Q6 | Who owns the local data path | the supervisor: daemons, vDPA, device-mapper, thresholds, suspend. The satellite: LVM and the API |
| Q7 | Supervisor and daemons die together | accepted; a planned stop quits every daemon cleanly, the next start is concurrent |
| Q8 | Upgrading the QSD image | replaced by QN3 |
| Q9 | The consumer's device | `dm-linear` over the VDUSE disk |
| Q10 | KubeVirt VMs | the same block device through CSI, opened raw; vhost-vdpa is a follow-up |
| Q11 | Cache modes | `cache.direct=on` and `writethrough=on`, fixed |
| Q12 | Growth trigger | two write thresholds, both event-driven, a poll behind them |
| Q13 | Growth step | write rate times a horizon, within a step range; equal bounds give a fixed step |
| Q14 | No space in time | suspend the device; never an error for lack of space |
| Q15 | Teardown after a kill | a drain daemon that fails every request and never opens the LV |
| Q16 | Second node | the second node holds no lock, has no active LV and does not open the image; its device refuses requests until QEMU has opened it, then holds them; a held request asks for the image while its holder has QEMU's write lock (QN8), and the image moves by a release on one node and an acquire on the other (2.5). Growth goes on throughout. NBD forwarding is rejected by the owner |
| Q17 | A filling VG | replaced by QN5 |
| Q18 | Who enforces rule 2 where images are opened | a permit file per volume, written by the satellite under the lock and checked by the supervisor before every start |
| Q19 | Removing a VDUSE device | only behind a drain daemon and with nothing in flight: `vdpa dev del` holds the node's generic netlink lock while it waits, so a removal behind a daemon that does not answer hangs every `vdpa` and `drbdsetup` call on the node; the removal is bounded and never started twice (8.4) |
| QN1 | API surface | `SharedSpace.spec.qcow2` with six fields in place of `spec.thin`, defaulted and checked by CEL; `Resource.status.shared[].allocatedKib`; the conditions `ImageFull`, `GrowthStarved` and `Contended` (4.1), and `ExtendFailed` (7.4), a Go constant with no schema change |
| QN2 | Default growth policy | oVirt's: a fixed 2560 MiB step asked for below 2048 MiB free (vdsm `volume_utilization_chunk_mb`, `volume_utilization_percent`, commit a90335c); `suspendBelowMiB` 1024; the rate is an opt-in by widening the step range (7.2) |
| QN3 | Upgrading the QSD image | a surge rollout, `maxSurge: 1`, `maxUnavailable: 0`: the new pod takes the volumes over one at a time, the old one quits each daemon and leaves the devices; volumes move only to a newer pod generation; the new pod is ready when it holds them all (5.6) |
| QN4 | Live migration of qcow2 volumes | in the scope of phase 2: stage 5.5 is part of the fixed scope; the arming rule first, the standby armed from the start as plan B (9.6) |
| QN5 | A filling VG | as in LINSTOR: the oversubscription ratios alone, as for `LVM_THIN`; `growthReservePercent` optional, 0 by default (10) |
| QN6 | A hung supervisor | stays the one case where a full LV fails a write; a daemon that leaves its watcher without an answer for 10 s (QMP calls bounded at 5 s) is killed alone, restarted while the permit exists and drained otherwise; the pod's liveness probe (`GET /v1/live`: state readable in 2 s, the stall check running, no watcher still observing 30 s after its daemon was killed) restarts the supervisor itself, and the new one revives every volume (7.4) |
| QN7 | Two nodes on a qcow2 volume | they take turns, one node does I/O and the other waits: linstor-csi's contract for DRBD (ReadWriteMany block for a KubeVirt live migration), which linstor-csi checks for DRBD and not for a `[STORAGE]` stack on shared storage; a known delta, row 125 (9.5) |
| QN8 | What decides the takeover of a qcow2 volume during a live migration (9.2) | QEMU's image lock: a waiting request asks for the image only while its holder has QEMU's write lock; the source gives the image up when its QEMU drops the write lock; a cancelled migration brings it back by the source's lock. The arming rule only decides whether a standby device queues; where the locks say nothing (`locking=off`, no host PIDs) the requests decide. `--arm-at-start` stays a switch |
| QN10 | Ownership of a volume among the supervisors of a node | a per-volume exclusive `flock` under `/run/blockstor/qsd/owner`, separate from the satellite's permit (5.6) |
| QN11 | qcow2 on a space without a held reservation | served, as raw volumes are; the pool's reservation Warning applies, and on a qcow2 pool it says that a false fence can corrupt the image beyond what `qemu-img check` repairs; fencing on false evidence is the operator's responsibility, as in phase 1 (2.5) |
| QN9 | The width of the fence | per node and per LUN, as `fence_scsi` and a Windows failover cluster fence; a fence for one volume takes every volume of the space from the node; smaller blast radius through more spaces (2.5) |
| QN12 | The thin format on a shared LUN | qcow2 on a thick LV, not a thin pool or a zpool per volume: a qcow2 snapshot is a read-only LV every node can read, so clones run and migrate on any node; a thin pool per volume is faster but keeps snapshots and clones on the writer's node and has the writer write the VG metadata (2.6) |

## 19. Deploying and upgrading

Phase 1's deployment (`docs/shared-lun.md`, 11.1) comes first: its CRDs, its satellite mounts, the controller's and the apiserver's flags and the host configuration stay as they are. Phase 2 adds the following on every node that is to serve qcow2 volumes.

**The qsd pod.** A DaemonSet `blockstor-qsd`, from the `qsd` target of the repository's `Dockerfile` (Debian trixie with `qemu-storage-daemon` and `qemu-img` 10.0, `iproute2`, `dmsetup` and the `qsd` binary; released as `ghcr.io/cozystack/blockstor-qsd`). `stand/blockstor-qsd-daemonset.yaml` is the reference manifest; a chart that deploys blockstor needs the same:

| Setting | Why | Missing: what happens and how it shows |
|---|---|---|
| privileged, hostPath `/dev` | `/dev/vduse/control`, the LVs, device-mapper | the pod cannot create devices; attaches fail at the pod. No DaemonSet at all: the pool is `Faulty` (`QSDUnreachable`) and attaches are refused |
| `hostNetwork: true` | the `vdpa` netlink family is reachable only from the host network namespace (2.3) | `vdpa dev add` fails; attaches fail at the pod |
| `hostPID: true` | QEMU's image locks are read from `/proc` of the host (QN8) | the pool's `QEMULocks` condition is False (`NotVisible`); takeovers fall back to the waiting requests (9.4) |
| hostPath `/run/blockstor/qsd`, `DirectoryOrCreate` | the socket, the recorded volumes, the permits, the ownership locks and each daemon's `TMPDIR` (5.3, 5.5, 5.6) | the satellite cannot reach the pod's socket or write its permits: the pool is `Faulty` (`QSDUnreachable`) and attaches are refused |
| hostPath `/var/lib/kubelet`, read-only, `HostToContainer` | the backing files of the kubelet's loop devices, which do not count as openers (9.2, R2) | the backing files of the loop devices cannot be read, and a count that cannot be read counts as a holder: a standby device that armed never refuses again (R4) |
| hostPath `/run/udev/rules.d` | the pod installs `11-blockstor-qsd.rules` there (R1) | the rules are not installed, and host probes read the devices and take the image from running VMs (9.2) |
| hostPath `/sys/kernel/debug`, read-only | flushes waiting on an armed device (R3) | the pool's `FlushCounting` condition is False (`NoDebugfs`); a flush alone waits for the next read or write |
| `priorityClassName` of a class with value 1000000000 and `preemptionPolicy: Never`, no memory limit | the pod is evicted last; a limit on the pod would let the kernel kill any daemon in it (5.2). `Never` because of the surge of 5.6: with `system-node-critical` the surge pod of an upgrade on a full node would have the scheduler preempt, and the kubelet's admission of critical pods evict, a tenant pod, a VM's virt-launcher included; with `Never` it waits `Pending` while the old pod keeps serving (`maxUnavailable: 0`). The requests are 10m CPU and 128Mi | with `system-node-critical`: an upgrade can kill a VM on a full node. Without a high class: under node pressure the pod is evicted before tenant pods, and every qcow2 volume of the node pauses until it is back |
| no node affinity, `tolerations: [{operator: Exists}]` | qcow2 volumes are served on every node that runs VMs, control-plane nodes included | a node without the pod has its qcow2 pool `Faulty` (`QSDUnreachable`) and refuses attaches |
| `RollingUpdate`, `maxSurge: 1`, `maxUnavailable: 0`; `terminationGracePeriodSeconds: 60`; the `POD_UID` variable | the upgrade of 5.6: the new pod takes the volumes over one at a time | with `OnDelete` or without a surge every qcow2 volume of the node pauses for the replacement (5.5) |
| readiness `qsd --probe=ready`, liveness `qsd --probe=live` | the new pod is ready only once it serves every recorded volume (5.6); a hung supervisor is restarted (QN6) | a rollout deletes the old pod before the new one serves; a hung supervisor stays hung |

The pod takes `--state-dir=/run/blockstor/qsd`, and `--arm-at-start` only as the fallback of 9.2.

**The CSI driver.** The blockstor build of linstor-csi (branch `feat/rwx-shared-thin-migration-only`, commit `a1e8577` or later; a draft not yet merged) is required for the refusal of a second pod on a ReadWriteMany block volume of a qcow2 pool; upstream linstor-csi does not refuse it, and on the writer's node nothing else does (9.5).

**The satellite.** The same hostPath `/run/blockstor/qsd` mounted at the same path, and the flag `--qsd-state-dir=/run/blockstor/qsd`. Without the flag the satellite still reports the kind `SHARED_LVM_QCOW2`, so `sp create` of such a pool succeeds on the node, but the pool is `Faulty` (condition `QSD`, reason `NoQSD`) and nothing of a qcow2 volume is served there: a coordinator on the node leaves new qcow2 volumes `Creating` with `Created=False, reason NotServed`, and the node maps no qcow2 volume.

**The node.**

- The kernel modules `vdpa`, `vduse` and `virtio_vdpa` in `machine.kernel.modules` (5.7); a container cannot load them on Talos. Without them the node's qcow2 pool is `Faulty` (condition `QSD`, reason `Unhealthy`, naming the missing modules), and an attach there is refused.
- The host LVM `global_filter` of phase 1 (7.5) also rejects `/dev/mapper/bs-*` and the VDUSE disks (6.1, R1); X12 is what checks Talos's own udev and LVM.
- `debugfs` mounted at `/sys/kernel/debug`, as Talos has it.

**Order, from phase 1 to phase 2.**

1. Phase 1 deployed and its spaces working.
2. The CRDs of phase 2 (`SharedSpace.spec.qcow2`, the new fields of `Resource.status.shared`, the CEL rule of 9.2), before any new binary.
3. The controller and the apiserver.
4. The `blockstor-qsd` DaemonSet on the nodes.
5. The satellites with the mount and the flag, node by node. A phase 1 satellite reports the kind as `SHARED_LVM_THIN`, so `sp create` of a `SHARED_LVM_QCOW2` pool is refused on its node until it is upgraded.
6. Only then the first `SHARED_LVM_QCOW2` pool. Upgrade every satellite of a space before it: a phase 1 coordinator leaves qcow2 volumes `Creating` and ignores growth requests, so qcow2 volumes would pause at their second mark until the coordinator role is on an upgraded satellite.

A satellite and a qsd pod of different versions work together: where the pod reports no holder state, the satellite decides takeovers on the waiting requests (9.2). Later upgrades of the qsd image are the surge rollout of 5.6; the satellite can be upgraded on its own, since it restarts without touching the data path (section 12).
