# Shared-LUN pools, phase 2: qcow2 volumes on a shared volume group

Status: design. The building blocks under `pkg/qsd` and `cmd/qsd` exist and are unit-tested; nothing of this document is wired into the satellite, the LV service or the REST server yet. Written against branch `feat/shared-lun-qcow2`. Phase 1 (`docs/shared-lun.md`: thick volumes on a shared LVM volume group) is its own pull request from `feat/shared-lvm`; this phase is a second pull request stacked on it. This document replaces the thin-volume parts of the phase 1 document: sections 6.3, 6.4, 6.6, 7 and 8.4 and decisions D14 to D19, D21 and D33. From phase 1 it uses the pool, the LV service and the volume lock, and nothing else; section 2.1 summarises them and section 2.5 states the lock as an interface, so that this document can be read alone.

A qcow2 volume is a thin-provisioned volume of a shared-LUN pool: a qcow2 image written straight onto a logical volume of the shared, thick volume group. The LV starts small and is extended ahead of the writes. One `qemu-storage-daemon` (QSD) per attached volume opens the image and exports it to the node as a block device over VDUSE. The image has exactly one opener at any time; while a second node is attached, which a KubeVirt live migration needs for a while, the LV is at its full size and active on both nodes, and the right to open the image moves to the node that has I/O.

Every choice where another option was reasonable is marked **Decision (Qn)** with the option taken and why. Choices that add API surface, change what LINSTOR clients see, or trade safety against availability are marked **Needs owner (QNn)**. Both lists are in section 18. The document keeps three kinds of statement apart: measured on the stand, read in a source, and assumed. Section 15 lists what is assumed and the experiment that settles each.

Decided by the owner:

- two pull requests: shared thick LVM first (phase 1), qcow2 over shared LVM through VDUSE second (this document), stacked on the first;
- the pool kind is `SHARED_LVM_QCOW2`, shown to LINSTOR clients as `LVM_THIN` with `shared_space`;
- a second node gets a qcow2 volume through a switch between an exclusive and a shared mode of the volume, not through NBD forwarding (section 9);
- blockstor does not fence nodes; that is the work of medik8s, piraeus-ha-controller and the like. What blockstor provides is an exclusive-access lock on a volume, enforced on the storage itself and not only in API state, the way DRBD's quorum is. A node that was deleted from the cluster and still has a volume open keeps blocking it. The lock belongs to phase 1. Which mechanism carries it (lvmlockd with sanlock, SCSI-3 persistent reservations) is being measured on the stand and is not decided here.

One premise is carried over from phase 1: LVM snapshots are never used. Snapshots as qcow2 chains are a follow-up, and this design must not close the door on them (section 13.1).

## 1. What the operator gets

- A second pool over the same LUN. `san` (kind `SHARED_LVM`) gives raw LVs; `san-thin` (kind `SHARED_LVM_QCOW2`) gives volumes that take space as they are written. Which one a workload gets is the StorageClass's `storagePool`; that is the raw-or-qcow2 switch, per pool.
- The consumer sees an ordinary block device of the full virtual size, `/dev/mapper/bs-<definition>_<number>`, usable by a container (filesystem or raw block) and by a KubeVirt VM (as a raw disk).
- A volume that outruns its LV is paused, not failed: the device is suspended until the LV has grown. This holds when the LV service is away, when the Kubernetes API is away and when the VG is full.
- A storage daemon that dies, and a QSD pod that is replaced for an upgrade, pause the volumes concerned and lose nothing that was acknowledged.
- Live migration of a VM on a qcow2 volume, in the last stage and only if experiment X9 passes. Until then a qcow2 volume moves between nodes when it is not in use, and VMs that must migrate live use the thick pool. A volume that was live-migrated once is fully allocated in the VG from then on (9.1).

Not in this phase: snapshots and clones, LUKS, reclaiming space from a volume that shrank, a direct vhost-vdpa path for VMs (section 13).

## 2. Where we start

### 2.1 What phase 1 provides

| Thing | What it is | Where |
|---|---|---|
| `SharedSpace` | one per LUN: VG identity, capacity, policy | `api/v1alpha1/sharedspace_types.go:208` |
| The LV service | creates, extends and removes LVs of the shared VG. Today it is the coordinator: the satellite that holds the Lease of the space and is the only writer of VG metadata. If phase 1 ends on a lock manager under which every node may change the VG, the service becomes local to a node and the round trip of 7.3 gets shorter; nothing else here changes. This document says "coordinator" for it | `pkg/sharedlun/coordinator/coordinator.go` |
| `SharedVolume` | one per LV: `format` (`raw` or `qcow2`), `virtualSizeKib`, `physicalSizeKib`, `maxPhysicalSizeKib`, and `spec.attach`: the nodes that are meant to have the volume (at most two) and `writerNode`, the one meant to have the image open | `api/v1alpha1/sharedvolume_types.go:115-161` |
| `Resource.status.shared[]` | a node's report per volume: state, device path, the LV size it has refreshed to, the size it asks for | `api/v1alpha1/resource_types.go:429-478` |
| The volume lock | the exclusive-access lock of a volume, enforced on the storage (2.5) | phase 1; mechanism being measured |

What is in the API is intent. What decides whether a node may touch a volume is the lock.

Phase 1's text and code at the time of writing still have an attach gate made of API state (`epoch`, `releasing`, `fenced[]`, per-epoch confirmations, `SharedSpace.spec.fencing`). Those go away in phase 1 with the move to the lock. This document does not use them, and the YAML in 4.1 leaves out whatever versioning the reports end up with.

Four rules hold everywhere below:

1. An LV of the shared VG is created, resized and removed only through the LV service.
2. A daemon opens an image only on a node that holds the volume's lock exclusively. The one exception is the node that already has it open when a second node joins (9.1).
3. A node that lost its lock stops at once and does not flush (8.4).
4. A node that does not answer is assumed to hold whatever the lock says it holds.

What phase 1 left for qcow2, in the code:

| Left open | Where |
|---|---|
| The coordinator does not create a qcow2 volume: it parks it in `Creating` with `Created=False, reason NotServed` | `pkg/sharedlun/coordinator/volumes.go:111-119` |
| The controller gives a qcow2 volume `physicalSizeKib` equal to its virtual size and no `maxPhysicalSizeKib` | `internal/controller/shared_volume_controller.go:164-198` |
| The coordinator's extend ignores what attachments ask for | `pkg/sharedlun/coordinator/volumes.go:293-296` |
| A qcow2 member of `nodes` that is not the writer maps nothing | `pkg/sharedlun/attach/node.go:120-124` |
| The second consumer of a qcow2 volume is refused | `pkg/sharedlun/attach/attach.go:197-205`, `pkg/rest/shared_attach.go:65` |
| The kind is still spelled `SHARED_LVM_THIN` | `pkg/api/v1/storage_pool.go:127-128` |

### 2.2 The building blocks already written

| Package | What it does | Where |
|---|---|---|
| `pkg/qsd/qmp` | QMP client: exports, block nodes, node statistics, `block_resize`, write threshold, NBD server, `quit`, events | `pkg/qsd/qmp/commands.go:31-125` |
| `pkg/qsd/vdpa` | `vdpa dev add` and `del`, `driver_override` to `virtio_vdpa`, finding the disk of a device, leftovers, `VDUSE_DESTROY_DEV` | `pkg/qsd/vdpa/vdpa.go:119-236`, `pkg/qsd/vdpa/destroy_linux.go:43` |
| `pkg/qsd/daemon` | one daemon per volume: the command line, start, reattach to a surviving kernel device, ordered teardown, `quit` that keeps the kernel device, kill | `pkg/qsd/daemon/spec.go:143-193`, `pkg/qsd/daemon/daemon.go:92-235` |
| `pkg/qsd/dm` | the consumer's `dm-linear`: create, remove, resize, error target, and suspend with a set of reasons | `pkg/qsd/dm/dm.go:75-194`, `pkg/qsd/dm/suspend.go:52-131` |
| `pkg/qsd/supervisor` | a loop converging running daemons to a desired set; the size policy; the watcher turning write offsets into growth requests and suspend decisions | `pkg/qsd/supervisor/supervisor.go:128-264`, `policy.go:50-95`, `watcher.go:67-146` |
| `pkg/qsd/server`, `client`, `cmd/qsd` | the pod's binary and its unix-socket API: list, start, stop, kill, format an image | `pkg/qsd/server/server.go:199-207`, `cmd/qsd/main.go:72-129` |

Nothing outside `pkg/qsd` and `cmd/qsd` imports these packages. There is no QSD image and no DaemonSet manifest. Section 14 says what in this code changes.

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
- **The LVM+qcow2 CSI driver article** (https://blog.deckhouse.io/lvm-qcow-csi-driver-shared-san-kubernetes-81455201590e, the one `README.md:51` links): qcow2 on LVs of a shared VG under lvmlockd, exported by `qemu-storage-daemon` over VDUSE, `vhost-vdpa` for VMs and `virtio-vdpa` for containers, snapshots as chains. It left open who extends an LV, the process model and fencing, and said itself that switching the cache mode for a second attachment is not multi-writer support.
- **QEMU.** `vduse-blk` since 7.1; `blockdev-set-active` and export `allow-inactive` since 10.0, which only the NBD export supports: any other export refuses `allow-inactive` and activates the node it is put on (`block/export/export.c:143-161`, v10.0.0). A failed write in an export is answered with `VIRTIO_BLK_S_IOERR`: there is no pause on ENOSPC as a VM has.
- **KubeVirt** attaches a PVC as `driver type="raw"` and will not open a qcow2 on a PVC (`pkg/virt-launcher/virtwrap/converter/storage/volume.go`), so the qcow2 has to be hidden below the block device.

### 2.5 The volume lock, as this document needs it

Phase 2 sits on these operations and assumes nothing about what is underneath:

| Operation | Meaning | Used for |
|---|---|---|
| acquire exclusive | no other node holds the lock in any mode | attach (8.2); taking the image in a shared window (9.2) |
| acquire shared | other nodes may hold it shared, none exclusively | the second node of a live migration (9.1) |
| convert | exclusive to shared and back, without giving the lock up in between | entering and leaving the shared window on the node that keeps the volume |
| release | | detach (8.3); handing the image over (9.2) |
| lost | the holder learns that it no longer holds the lock, or its node is reset | kill without flush (8.4) |

Required of it:

- It is enforced on the storage. It holds when the Kubernetes API is down and when the holder's node object was deleted: a node that still has the volume open keeps blocking it.
- Nothing in blockstor takes a lock away from a node. When a dead node's lock becomes free is the provider's rule (a lease that expires, a reservation that an operator's fencing agent preempts); an attach elsewhere waits for it.
- It is per volume: one LV, one lock.

What phase 2 still has to learn from the experiment that is running on the stand (lvmlockd with sanlock on Talos; SCSI-3 persistent reservations on the iSCSI LUN), each with what changes here if the answer is no:

| Question | If not |
|---|---|
| Can the lock be converted between exclusive and shared while the LV stays active and open | the second node holds no lock and has no active LV until the handover; it acquires exclusively and activates inside the stall of 9.3, which gets longer by that |
| How long do acquire, convert and release take when both nodes are healthy | T of 9.3 is that much longer; a mechanism that needs many seconds for a clean handover makes stage 5 pointless |
| Is a lost lock reported to the node, or is the node reset | either is enough for rule 3; a report needs the kill path of 8.4, a reset needs nothing |
| Is it per LV. A persistent reservation is per LUN | a per-LUN mechanism cannot be this lock; it can only back another one |

## 3. The model

![qcow2 volume on a shared volume group: data path on the writer, a second consumer, the coordinator](img/shared-lun-qcow2.png)

<!-- Diagram source: img/shared-lun-qcow2.d2; build: d2 --pad 30 shared-lun-qcow2.d2 shared-lun-qcow2.png -->

Three processes on a node take part, and each has one job:

| Process | Lives in | Job | Talks to |
|---|---|---|---|
| satellite | the satellite pod | everything that needs the Kubernetes API, LVM or the lock: acquiring and releasing the volume lock, `lvchange -ay`, `--refresh`, `-an`, relaying growth requests | the API; the supervisor's socket |
| supervisor (`blockstor-qsd`) | the QSD pod | everything on the data path that must work without the API: start and restart daemons, the vDPA bus, the consumer's device-mapper device, watching write offsets, suspending | each daemon's QMP socket |
| `qemu-storage-daemon` | the QSD pod, one per attached volume | open the image, serve the VDUSE device | the LV |

The satellite decides whether a volume may be open here. The supervisor keeps open what the satellite asked for and protects it. That split is the main change against phase 1's text, where the satellite drove each daemon over QMP itself, and section 5.2 gives the reason.

## 4. The pool and the volume

### 4.1 Objects

```yaml
apiVersion: blockstor.org/v1alpha1
kind: SharedSpace
metadata:
  name: san-a
spec:
  vgName: san_a
  qcow2:                           # replaces spec.thin; section 7
    extendBelowMiB: 2048
    suspendBelowMiB: 1024
    minExtendStepMiB: 1024
    maxExtendStepMiB: 32768
    extendHorizonSeconds: 60
    growthReservePercent: 10       # section 10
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
  physicalSizeKib: 3145728         # floor of the LV size; starts at 3 GiB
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
```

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

The initial size is `min(cap, extendBelowMiB + minExtendStepMiB)`, 3 GiB with the defaults. A volume whose cap is below that is fully allocated from the start and never grows.

### 4.3 The cap

**Decision (Q3): the cap is the fully allocated image size plus headroom for leaked clusters, computed in Go.** A fully allocated image needs its data clusters plus L1, L2 and refcount structures. With 64 KiB clusters that is the header, one L2 table per 512 MiB, an L1 table, one refcount block per 2 GiB of image and a refcount table: 107 390 828 544 bytes for 100 GiB, which is what `qemu-img measure` printed (10 GiB: 10 739 318 784; 1 TiB: 1 099 679 662 080; 10 TiB: 10 996 794 392 576). The controller that writes the spec has no `qemu-img`, so the number is computed by a pure function and pinned in a unit test to those four measured values and, on the stand, to `qemu-img measure` over a grid of sizes.

The headroom is `max(1 % of the virtual size, 256 MiB)`, rounded up to an extent. A daemon killed between the write of a refcount and the write of the L2 entry that uses it leaks that cluster: the image stays consistent and the cluster stays taken until a repair. The leak per kill is bounded by the allocations in flight, megabytes in practice. Phase 1 had one extent of headroom, which one kill under load can exceed; vdsm has 10 %, sized for internal snapshots and bitmaps that are not used here. The 1 % is an assumption until X7 measures the leak. A volume that reaches the cap and still needs space is suspended with a condition `ImageFull`, not corrupted; `qemu-img check -r leaks` on the detached volume frees the leaked clusters. Doing that repair automatically is a follow-up.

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
| One daemon per node, every volume an export in it, one QMP socket | A node that lost the lock of one volume must stop writing that volume at once, with SIGKILL and without the flush a graceful close does (rule 3). In a shared daemon the only way to stop one volume is to close its node, which flushes qcow2 metadata into an image another node may already own. Besides that: one crash or one hung image stalls every volume of the node, and memory is not accounted per volume |
| One Pod per volume | attach would wait for the scheduler and the kubelet and add an object and seconds per volume |

The price is a process per volume. Its memory is not measured (X5): QEMU's qcow2 L2 cache is at most 32 MiB per image by default, which maps 256 GiB of virtual disk without a miss, and each VDUSE device has a kernel bounce buffer of up to 64 MiB. Cache sizes stay at QEMU's defaults until X5 says otherwise (`pkg/qsd/daemon/spec.go:141-142`).

### 5.2 The QSD pod and who does what

**Decision (Q5): the daemons live in their own DaemonSet, `blockstor-qsd`, with a supervisor as the container's main process.**

- Privileged; hostPath `/dev` (for `/dev/vduse/control` and the LVs) and `/run/blockstor/qsd` (shared with the satellite: sockets, specs, each daemon's `TMPDIR`); host network, because the `vdpa` netlink family is reachable only from the host network namespace (measured).
- `updateStrategy: OnDelete`, priority class `system-node-critical`, no memory limit (a limit on the pod would let the kernel kill any daemon in it), `terminationGracePeriodSeconds: 60`.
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
| `GET /v1/health` | absent | kernel modules present, QEMU version. The satellite reports a `SHARED_LVM_QCOW2` pool as `Ok` only when this answers and the modules are there; otherwise `Faulty` with a message naming the machine configuration, and placement and `make-available` skip the node |
| `PUT /v1/daemons/{name}` | spec: name, image, driver, aio, queues | the spec also carries the graph kind (`image`, `standby` or `drain`), the device-mapper name, the virtual size, the growth policy and the cap. Answers with the consumer's device path, not the raw disk. A repeat with a larger virtual size resizes |
| `GET /v1/daemons` | name, running, restarts | adds device path, open count, LV size seen, highest offset, requested size, suspend reasons, the state of a standby device and whether I/O is waiting on it |
| `DELETE /v1/daemons/{name}[?kill=true]` | orderly stop, or SIGKILL | the kill also swaps the consumer's device to the error target and tears down through a drain daemon (8.4) |
| `POST /v1/images` | format a qcow2 on a path | unchanged; used by the coordinator's satellite |

The satellite polls `GET /v1/daemons` every second for the volumes it has attached; that poll is how a growth request and the allocated size reach the API.

One file bypasses the socket on purpose. When a node lost a volume's lock, the satellite, before it asks for the kill, creates `/run/blockstor/qsd/deny/<name>`, and the supervisor refuses to start any daemon whose name has a deny file. If the supervisor is restarting at that moment, the new one must not bring back, from its recorded set, the daemon of a volume this node has just lost. The satellite removes the file when it next holds the lock.

### 5.4 When a daemon dies

The kernel VDUSE device and the device-mapper device stay; I/O waits in the virtqueue without a timeout. The supervisor starts a daemon with the same name and `TMPDIR`; the export reattaches and resubmits what was in flight (measured, 2.3). Nothing acknowledged is lost, because the export is write-through (section 6.3). The pause is the restart time: the supervisor reacts to the exit of the process, not to its 5 s tick as it does today (`cmd/qsd/main.go:51`, `pkg/qsd/supervisor/supervisor.go:239-264`).

The watcher's state must not be lost with the daemon. `wr_highest_offset` is a statistic of the process and restarts at zero, and a device that was suspended for growth must stay suspended. The supervisor therefore keeps, per volume, the highest offset it has seen and the suspend reasons in a file in the state directory, applies the reasons to the device before it starts a daemon, and uses the larger of the recorded and the polled offset.

### 5.5 When the supervisor or the pod restarts

The daemons are children of the supervisor in one container. When the supervisor exits, the container ends and the runtime kills every process in it. So a supervisor crash, an OOM kill of the container and a pod replacement are the same event: every qcow2 volume of the node pauses, the new supervisor reads the desired set from its state directory (`pkg/qsd/server/server.go:59-99`) and restarts each daemon, and each reattaches. The comment in `cmd/qsd/main.go:116-117` and the message of commit `c666e61d3` say the daemons outlive the supervisor; inside a container they do not, and the comment is corrected.

**Decision (Q7): accept that coupling, and make the planned case clean.**

- On SIGTERM the supervisor sends `quit` to every daemon in parallel and waits. `quit` drains the requests in flight, flushes and closes the image, and leaves the device on the vDPA bus (`pkg/qsd/daemon/daemon.go:206-231`). A planned restart therefore leaks no clusters and has nothing to resubmit. Today the supervisor just exits and the daemons are killed.
- The new supervisor starts the daemons concurrently, not one after another as `Reconcile` does today (`pkg/qsd/supervisor/supervisor.go:145-152`).

| Alternative | Why not |
|---|---|
| Daemons as children of the satellite | the data path dies with every satellite upgrade |
| Move the daemons out of the pod's cgroup onto the host | works against the container runtime; Talos has no host service manager to hand them to |
| A minimal launcher as the main process and the supervisor as its restartable child | removes only "the supervisor's own code crashed" from the list; the container still ends on OOM and on every replacement, and an adopt path for running daemons would have to be written (`pkg/qsd/daemon/daemon.go:241-257` refuses a live socket today) |

### 5.6 Upgrading the QSD image

**Decision (Q8): the image is upgraded by replacing the pod, node by node, with the volumes attached.** The DaemonSet is `OnDelete`: nothing restarts until an operator, or the rollout of a dev pre-release, deletes the pod of one node. Then: SIGTERM, a clean `quit` of every daemon, the new pod, every daemon started from its recorded spec under the new QEMU, every export reattached. The devices stay, the consumers keep their file descriptors, and what they see is a pause of all qcow2 volumes on that node. The pause is the pod replacement time; with the image pulled beforehand the target is under 10 s for 50 volumes. That is a target, not a measurement (X1).

A pause has a limit that comes from the consumers: a guest disk on virtio-scsi has a 30 s command timeout by default (Linux SCSI; a virtio-blk guest disk and a host filesystem have none). The design target for every planned pause in this document is therefore well under 30 s, and X1 runs with a virtio-scsi guest.

An operator who wants no pause on a node drains its VMs with live migration first; that is a choice, not a requirement.

| Alternative | Why not now |
|---|---|
| `RollingUpdate` | a chart upgrade would pause every node's volumes on its own schedule |
| Two pods side by side (`maxSurge: 1`), the new supervisor taking the volumes over one at a time: `quit` in the old, start in the new | turns one node-wide pause into a sub-second pause per volume. It needs a handover protocol between two supervisors on one state directory. Worth building only if X1 shows the node-wide pause is too long; listed as a follow-up |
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

The VDUSE device is named `bsq-<LV name>`, shortened with a hash when it would not fit (`pkg/qsd/daemon/name.go:52-68`); four queues of 256 by default (`pkg/qsd/daemon/spec.go:58-62`).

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

**Decision (Q12): both marks are event-driven.** The supervisor arms `block-set-write-threshold` on the protocol node at `LV size - extendBelow`. When it fires, the supervisor records a growth request and arms the threshold again at `LV size - suspendBelow`. When that fires, it suspends. A 2 s poll of `wr_highest_offset` and of the LV's size (`BLKGETSIZE64` on the LV, no LVM call) stands behind the events, and runs every 250 ms while a request is open, so that the supervisor notices the grown LV quickly, releases the suspend and arms the first mark again. An LV that is at its cap has no marks armed: there is nothing left to ask for.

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

**Decision (Q13): the step follows the write rate, between a small minimum and a bounded maximum.**

```
rate    = (highest offset now - highest offset at the previous request) / time since then
step    = clamp(rate * extendHorizonSeconds, minExtendStepMiB, maxExtendStepMiB)
request = round up to an extent(highest offset + extendBelowMiB + step), at most the cap
```

For the first request after an attach the previous point is the attach. Under a steady load a volume asks about once per horizon whatever its rate, so the coordinator's load is bounded by the number of busy volumes divided by the horizon and not by how fast they write. When the load stops, the next request, whenever it comes, sees a low rate and takes the minimum. The step is a pure function of four numbers and is tested as a table.

This is the growing step with the sliding window that the doubling policy lacks: it reaches the right size in one extension instead of approaching it through several, and it decays. Setting `minExtendStepMiB` equal to `maxExtendStepMiB` gives a fixed step; 2560 with `extendBelowMiB: 2048` is vdsm's behaviour exactly.

The minimum is 1 GiB, not vdsm's 2.5 or phase 1's 4: with the rate deciding the fast case, the minimum only sets how much an idle volume holds, and a thousand idle volumes at 3 GiB instead of 6 GiB is 3 TiB of the LUN.

**Needs owner (QN2): the default policy.** Proposed: rate-following as above. The alternative is vdsm's fixed chunk as the default and the rate as an opt-in; the fields are the same either way.

What the step does not change is the time an extension has before the volume pauses: `(extendBelow - suspendBelow) / rate`, 5 s at 200 MiB/s and 1 s at 1 GiB/s. On a LUN that sustains more than a few hundred MiB/s the operator raises `extendBelowMiB`; X3 gives the number to compare against.

### 7.3 The round trip

1. The supervisor records the request; the satellite reads it in its next poll of `GET /v1/daemons` and writes `requestedPhysicalSizeKib` and `allocatedKib` into its `Resource` status.
2. The coordinator computes the target: the larger of `spec.physicalSizeKib` and the request of the node that is `attach.writerNode`, at most `maxPhysicalSizeKib`. A request from any other node is ignored. It runs `lvextend` and writes `status.physicalSizeKib`. Extensions are served before creates and deletes in a pass: a volume waiting for one is about to pause a workload.
3. The writer's satellite sees the new size, runs `lvchange --refresh` and reports `refreshedSizeKib`.
4. The supervisor sees the larger device in its poll, releases the growth suspend if it was held, and arms the first mark.

The daemon is told nothing: QEMU writes past the old end of a `host_device` once the device is larger. That is vdsm's behaviour with QEMU in a VM and is assumed for the storage daemon (X6). Growth happens only while one node is attached, because a volume with two nodes is at its cap (9.1); so there is one node to refresh.

### 7.4 When the extension does not come

**Decision (Q14): the device is suspended at the second mark and stays suspended until the LV has grown. No write is failed for lack of space.** `dmsetup suspend --nolockfs` on the consumer's device: new I/O queues in the kernel without error and without timeout, requests already below the device complete into the remaining space (`pkg/qsd/dm/dm.go:113-121`). `--nolockfs` because a filesystem freeze would first write back dirty pages, an amount nothing here bounds, into exactly the space that is running out.

| Why the extension is late | What happens |
|---|---|
| the coordinator is busy | a short pause |
| the coordinator's satellite restarts or hands over cleanly | seconds |
| the coordinator's node died | VG metadata is frozen until phase 1 lets another node take the LV service over; volumes pause as they reach the mark and resume afterwards |
| the Kubernetes API is unreachable | the same, until it is back |
| this node's satellite is down | the supervisor still suspends; the request leaves when the satellite is back |
| the VG is full | `ExtendFailed` on the `SharedVolume` and an Event; paused until space appears |
| the image reached the cap with leaked clusters | `ImageFull`; paused until repaired (4.3) |

In all of them the workload is paused, not corrupted, and not told about an error it would have to handle.

What can still reach the LV after the suspend returns is what was in flight below the device: at most hardware queues times queue depth times the largest request. `suspendBelowMiB` must exceed that. With four queues of 256 and the kernel's default 1280 KiB request limit the bound is 1280 MiB, above the 1 GiB default. So the supervisor, when it creates the device, reads the queue limits of the VDUSE disk and lowers its `max_sectors_kb` until the bound is at most three quarters of `suspendBelowMiB`, and refuses a policy for which it cannot. The remaining quarter covers what completes between the event and the suspend. X4 checks the bound under a mounted filesystem with a full page cache and under a VM.

Two things remain outside the guarantee, stated plainly. A supervisor that is alive but stuck suspends nothing, and the write then fails with an I/O error: a filesystem goes read-only, KubeVirt pauses the VM under its error policy. And after a node reboot the recorded offset is gone; the new attach seeds the watcher from `allocatedKib` and asks for an extension at once when that is within `extendBelowMiB` of the LV size, which covers a volume that was close to its marks when the node went down.

| Alternative | Why not |
|---|---|
| Fail the write and rely on the margin | turns a slow coordinator failover into I/O errors in guests |
| A throttle filter in the daemon that slows writes as space runs out | depends on runtime control of throttle groups in the storage daemon, unverified, and still ends in an error when the space is gone |
| Extend every volume to its cap at attach, so that growth never depends on the coordinator | that is a thick pool. The cap is taken only where it buys what growth cannot give: while two nodes are attached (9.1) |

## 8. Volume lifecycle

### 8.1 Create

1. REST and the controller create the `SharedVolume`: `format: qcow2`, the virtual size, the initial `physicalSizeKib` and the cap. Today the controller writes the virtual size into both (`internal/controller/shared_volume_controller.go:182-190`).
2. The coordinator: `lvcreate --activate n` of the initial size under a temporary name with the creating tag; write `status.creatingNode`; when that is acknowledged, activate the LV; ask the QSD pod of its own node to format it (`POST /v1/images`); deactivate; clear `creatingNode`; rename; tag; `Ready`. This is the raw create of phase 1 with a format step in place of `wipefs` (`pkg/sharedlun/coordinator/volumes.go:108-161`).
3. Nothing is attached and nothing holds the lock. Attachments are born inactive.

A coordinator on a node without a working QSD pod cannot format. It leaves the volume in `Creating` with a condition and retries; the volume is not handed to another node, because only the coordinator may create.

### 8.2 Attach

`make-available` on node A, the volume attached nowhere: `nodes: [A]`, `writerNode: A`.

1. A's satellite acquires the volume lock exclusively and activates the LV; with a lock manager under LVM that is one command. If another node holds the lock, the attach does not happen: the call answers that the volume is in use, linstor-csi retries, and nothing is forced.
2. `PUT /v1/daemons/<name>` with the spec. The supervisor starts the daemon, puts the device on the vDPA bus and binds it, limits the request size (7.4), resizes the image if the spec's virtual size is larger, creates the `dm-linear`, arms the first mark, and answers with the path.
3. The satellite reports `Active`, the device path and `refreshedSizeKib`.

`make-available` answers when the path is reported, within the 10 s bound it already has; linstor-csi retries past it. Whether the steps fit routinely is part of X1.

### 8.3 Detach and move

Detach, when the device's open count is zero: `DELETE /v1/daemons/<name>`: remove the device-mapper device, take the device off the vDPA bus, delete the export, `quit` (flush and close); then `lvchange -an`; then release the lock; then report `Inactive`.

A move from idle A to B is `nodes: [B]`, `writerNode: B`. A detaches as above; B's exclusive acquire succeeds once A has released, and not before. At every moment at most one daemon has the image open, and that does not rest on anything either node reports.

### 8.4 A node that lost its lock

A node that learns it no longer holds a volume's lock must stop at once and must not flush: another node may already own the image. A node that is merely cut off from the Kubernetes API has lost nothing. It keeps its lock, its volumes run on, and everybody else waits.

1. Create the deny file (5.3).
2. `DELETE /v1/daemons/<name>?kill=true`: SIGKILL to the daemon.
3. The supervisor starts a **drain daemon** under the same VDUSE name: a graph that fails every request and never opens the LV. It exists because a kernel device whose daemon is dead cannot be torn down: the requests in flight wait for a daemon, and both the error-target swap and `vdpa dev del` hang on them (measured, 2.3). Today `Detach` revives the dead daemon on the image itself for this (`pkg/qsd/daemon/daemon.go:388-399`), which reopens an image the node no longer owns.
4. The requests in flight fail; the consumer's device gets the error target; when it is closed, the supervisor removes it and tears the device down in order.
5. The satellite runs `lvchange -an` and reports `Inactive`.

**Decision (Q15): teardown after a kill goes through a drain daemon.** The graph is `blkdebug` with error injection over `null-co`; that it reattaches to the device of a killed daemon and fails its requests is X8. If it does not, the alternative is to leave the device with waiting I/O until the node reboots, which holds the consumer's process in the kernel.

With a lock provider that resets a node which lost a lock, none of this runs: the node is gone.

### 8.5 Resize

Growing the virtual size: the controller raises `spec.virtualSizeKib` and the cap with it. The writer's satellite repeats `PUT /v1/daemons/<name>` with the new size; the supervisor runs `block_resize` on the qcow2 node, the export announces the new capacity (measured), and the `dm-linear` is reloaded with the new length (`pkg/qsd/dm/dm.go:175-182`). A volume attached nowhere is resized by the next attach, which compares the image's size with the spec. The wire shows the new size as soon as the spec has it.

Refused: shrinking, as everywhere in blockstor; and a resize while two nodes are attached, because the LV was extended to the cap of the old size and a standby device (section 9) does not learn of a new one. The call answers `FAIL_IN_USE` and linstor-csi's resizer retries.

The LV is not shrunk when a guest frees space. Reclaiming is a follow-up (13.4).

### 8.6 Delete

As for a raw volume: only when the object is being deleted and no node holds its lock, which the LV service makes sure of by taking the lock exclusively itself. Then `lvremove`, `Removed=True`, and the controller drops the finalizer. A volume in use is refused with `FAIL_IN_USE`. Nothing is specific to qcow2: there is no daemon for a volume that is attached nowhere.

A qcow2 volume cannot show a new tenant old data, because unallocated clusters read as zeros. The reverse can happen: a raw LV created over extents a qcow2 volume used shows that image's bytes, which is what phase 1's zero-on-create option (N6) is for.

## 9. A second node and live migration

KubeVirt needs the volume on two nodes at once. What happens on the target node before the guest runs there, read in the sources:

| Who | What it does to the device | Source |
|---|---|---|
| kubelet | maps the block volume into the pod and attaches a loop device to it, to keep it open for the life of the pod. The device's open count is therefore never zero while the pod exists, on the source as well | Kubernetes v1.33.0, `pkg/volume/util/util.go:456-460`, `pkg/volume/util/volumepathhandler/volume_path_handler_linux.go:38-49` |
| host udev | may probe a new block device for signatures | not read; X12 |
| KubeVirt | gives a disk on a block volume `cache=none` unless the VM asks otherwise. Its own check opens the device with O_DIRECT and reads nothing | KubeVirt v1.5.0, `pkg/virt-launcher/virtwrap/converter/converter.go:371-422` and `:255-290` |
| QEMU, at open | with O_DIRECT it probes the alignment with `pread` at offset 0. Any outcome but EINVAL counts as success, an I/O error included. The format is given as raw, so nothing is probed for it | QEMU v10.0.0, `block/file-posix.c:396-470`, `raw_is_io_aligned` at `:375-394` |
| QEMU, until the switchover | no disk I/O: the disks of an incoming VM stay inactive until the migration ends | from knowledge of the migration code, not re-read |

At the switchover the source QEMU flushes its disks, inactivates them and stops; the target activates its disks and the guest runs there. In a pre-copy migration the source QEMU exits soon after; in a post-copy migration it lives on until the last page is sent. The volume is unpublished on the source only after the source pod is gone, seconds to tens of seconds later. Nothing tells the storage layer when the switchover happens.

So on the target there is one read at open whose result does not matter, then silence, then the guest's I/O, which must see every byte the source wrote.

### 9.1 The shared window

A volume is in its shared window while `attach.nodes` has two members. Entering it, when `make-available` arrives for B while A has the volume:

1. `nodes: [A, B]`, `writerNode: A`, and in the same write `spec.physicalSizeKib` is raised to `spec.maxPhysicalSizeKib`.
2. The coordinator extends the LV to the cap, ahead of everything else in its pass. A refreshes and reports `refreshedSizeKib` equal to the cap. A's growth marks are off from here on (7.1).
3. A converts its lock from exclusive to shared. Its daemon keeps the image open: this is the exception of rule 2.
4. B, once the volume's status and A's report both show the cap: acquires the lock shared and activates the LV, which is now active on both nodes. It asks its supervisor for a standby device (9.2) and reports `Active` with the device path.

When the VG cannot hold the cap, the extension fails, B's `make-available` is refused with `FAIL_NOT_ENOUGH_FREE_SPACE`, B is taken out of `nodes` again, and the volume goes on running on A.

Leaving it, when one of the two is unpublished: that node detaches (9.2) and releases; the other converts its lock back to exclusive. The marks are armed again; with the LV at its cap they have nothing to do.

What the window buys:

- While two nodes map the LV, its size and the VG metadata do not change, and neither node has to refresh.
- Moving the image between the two nodes takes no LVM command on the way and does not involve the coordinator.
- A takeover never meets a growth suspend.
- Every daemon opens the LV with `cache.direct=on`, as always (Q11), so no host page cache holds blocks of the image on either node.

What it costs, and this is the price of the decision:

- **The volume is thick from its first live migration on.** `spec.physicalSizeKib` never decreases and an attached LV is not shrunk. A 1 TiB volume with 100 GiB written takes about 920 GiB of the VG the first time its VM migrates, and keeps it. On a platform that drains nodes by migrating VMs, a qcow2 pool turns into a thick pool with qcow2 overhead over time, until the give-back of 13.4 exists. This is QN9.
- **A migration needs that space free** at the moment it starts, and it needs the coordinator: with the coordinator away no volume enters the window, so no VM on a qcow2 volume migrates.
- The growth reserve of section 10 does not protect other volumes from it: the extension to the cap uses everything, like any extension.

### 9.2 One opener, also in the window

Bypassing the host page cache is necessary and not sufficient. A daemon that has a qcow2 open keeps, in its own memory: the header and the L1 table, read once at open; a cache of L2 tables and of refcount blocks; and the position from which it searches for free clusters. None of it is re-read. The source writes into a region the image has never touched: its daemon allocates a new L2 table, writes it, and updates one L1 entry on the LUN. A daemon on the target that opened the image earlier still has the old L1 in memory. It reads that region as zeros. When it writes, it allocates from refcounts it read earlier, hands out clusters the source has used since, and overwrites them. O_DIRECT changes nothing here, on either node.

**Decision (Q16): in the window the LV is active on both nodes and the image is open on one. The second node does not open the image before the handover. It takes the image on its first request after it is armed, and it opens it only when it holds the lock exclusively.** The daemon that serves a node is started after the previous holder's daemon is gone and its lock released, so everything it knows it read from the LUN after the last flush. There is no cache to invalidate, because there is no cache yet.

The second node's device goes through three states, all behind one `/dev/mapper/bs-*` whose table is swapped under the consumer's open file:

| State | The table | A request | Leaves the state when |
|---|---|---|---|
| **refusing** | `error` | fails at once. QEMU's probe at open accepts that; a udev probe ends quickly; a failed read leaves nothing in the page cache | an opener other than the kubelet's loop device has held the device for 300 ms and no request was refused in the last 200 ms. Then the supervisor arms the device |
| **armed** | `linear` over a parked VDUSE disk: the kernel device exists, no daemon is behind it | waits in the virtqueue, without error and without timeout, and asks for the image | the node has the image |
| **serving** | `linear` over the VDUSE disk of a daemon on the image | served | the node is asked for the image, or detaches |

Arming needs no API and is the supervisor's own step. It starts a drain daemon (8.4) under the volume's VDUSE name and with the volume's size, which creates the kernel device and answers the kernel's partition scan with errors; binds the device; sets the device's `msg_timeout` to 0, so that a control message which finds no daemon waits instead of marking the device broken after 30 s (`drivers/vdpa/vdpa_user/vduse_dev.c:47`, `:233-236`, `:1767-1789`, Linux v6.18); quits the drain daemon, which keeps the kernel device (measured); and swaps the table. That a request to a device without a daemon waits and is served by the next daemon is measured (2.3).

The rule for arming is a guess at "QEMU has finished opening", and it may be wrong in both directions without harm to the data:

- Armed too early, QEMU's probe is a waiting request and takes the image from the running source. The source gets it back with its own next request. That is two takeovers and a stall of the source guest, once.
- Armed too late, after the switchover, the guest's first request is refused and KubeVirt pauses the VM on the error. For that the switchover has to come within half a second of the target QEMU opening its disk, and KubeVirt starts sending memory only after the target reported ready through the API. X9 tries it with the smallest VM.

A takeover, B armed, A serving:

1. A request waits on B. B's supervisor sees it (it polls the disk's `inflight` counter every 100 ms) and lists the device as waiting; B's satellite marks waiting I/O in its report.
2. The controller makes B the `writerNode`.
3. A's satellite sees that it is not the writer. It tells the supervisor to stand by: `quit` to the daemon, which completes the requests it has, flushes, closes the image and leaves the kernel device; after the stop timeout, SIGKILL. When the process is gone, A deactivates the LV and releases its lock. A's device is now armed: its own requests wait as B's did.
4. B converts its lock to exclusive. That succeeds only when no other node holds the lock, so it is the proof that A is out, and it does not depend on what A reports. Before the daemon starts, the supervisor drops the page cache of the consumer's device and of the VDUSE disk on B (`BLKFLSBUF`).
5. B's supervisor starts a daemon on the image under the same VDUSE name. It opens the image, attaches to the device, and the waiting requests are served.

Steps 1 to 3 are cooperation and go through the API. Safety is in step 4 alone. Whatever A acknowledged is on the LUN, because A's export is write-through; a SIGKILL in step 3 can leak clusters and cannot lose a write. If A needs the image back, the same steps run the other way, with B releasing altogether and A acquiring exclusively and activating.

Detaching a standby device: in the refusing state it is removed; in the armed state a drain daemon goes behind it first, so that a waiting request fails instead of blocking the teardown.

### 9.3 A KubeVirt migration, step by step

T is the time of one takeover: up to 0.1 s to notice; two writes through the API and their watches, 0.2 to 0.5 s; the old daemon's `quit`, 0.1 to 0.5 s; the lock's release and conversion, unknown until X13; the new daemon's start, open and attach, 0.3 to 1 s. Without the lock that is 1 to 2 s by estimate, and the target is 2 s plus the lock. Nothing of it is measured (X9, X13).

| Step | What the storage does | Who waits |
|---|---|---|
| the target pod starts; the volume is published on B | enters the window (9.1); B's device refuses | nobody; the target pod's start is longer by the extension round trip |
| kubelet's loop device, udev | refused at once | nobody |
| the target QEMU opens the disk and probes it | the probe is refused, which QEMU accepts; half a second later the device is armed | nobody |
| memory is copied | nothing; A serves, B is armed and silent | nobody |
| switchover: the source flushes and stops, the target runs | the target guest's first request waits and takes the image: one takeover | the target guest, for T, on top of the migration's own downtime |
| the source QEMU exits, the source pod ends, the volume is unpublished on A | A's armed device is removed; B converts to exclusive; the window is left | nobody |

The stall is T, once, on the target, right after the switchover: with the estimate above, 2 to 3 s plus what the lock takes. A guest disk on virtio-blk waits it out; a guest disk on virtio-scsi has 30 s. The stall does not depend on when the source QEMU exits, on when the source pod ends or on the kind of migration: after the switchover the source does no I/O, so nothing asks for the image back.

### 9.4 When it goes wrong

| Case | What happens |
|---|---|
| the migration is aborted or fails before the switchover | the target is unpublished: B's device, refusing or armed, is removed; B releases; A converts back to exclusive. A never noticed. The volume stays at its cap |
| the migration fails after the switchover | by then the guest runs on the target and the image is on B or on its way there; the source is torn down as after a success |
| the target was armed early and its probe took the image | the source guest's next request takes it back; the source stalls for up to 2 T, once (9.2) |
| the source's daemon does not stop on `quit` | SIGKILL after the stop timeout, 10 s today; the target's stall is longer by that; nothing acknowledged is lost |
| the source's satellite does not act: restarting, cut off from the API | the target guest waits. The source keeps its shared lock, so B's conversion does not succeed, which is right: the source's daemon still has the image open. It ends when the source's satellite is back, or when the source loses its lock by the provider's rule |
| the source node dies in the window, before the switchover | the VM died with it; KubeVirt fails the migration and the target is unpublished |
| the source node dies after the switchover, before it released | the target guest waits until the dead node's lock is gone: the provider's expiry time, or as long as it takes whoever fences nodes. Then B's conversion succeeds and it opens the image; what the source acknowledged is on the LUN. A guest on virtio-scsi will have seen timeouts by then |
| the target node dies in the window | A serves throughout; the target's lock goes by the provider's rule; A converts back when it is gone |
| the API is down at the switchover | steps 1 to 3 of the takeover cannot run; the target guest waits until it is back |
| the source loses its lock while it serves | rule 3: its daemon is killed without a flush (8.4); B's conversion then succeeds |
| a post-copy migration | the same as pre-copy. The source QEMU lives on after the switchover and does no disk I/O |

### 9.5 What remains at risk

- **Two consumers that both do I/O stall each other.** Each change of hands costs both sides T. It is correct and unusable. Two nodes on a qcow2 volume are for a live migration; a workload that needs two nodes on a block device at once belongs on the raw pool. A volume whose image changes hands more than a few times a minute carries a condition `Contended`, and there is a counter per volume.
- **Anything on the target node that reads an armed device takes the image from the running VM.** While the device refuses, probes cost nothing; after it is armed nobody but the target QEMU is expected to touch it. X12 has to show that the host leaves these devices alone.
- **The arming rule is a heuristic** with two timers. Its failure modes are a stall of the source or a paused VM (9.2), not damage, but the second is a failed migration that a user sees.
- **Something on the target might need a successful read before the switchover**: a version of QEMU, libvirt or KubeVirt other than the ones read here. The migration then fails at the target's start, loudly, and the answer is a standby that parks from the beginning, at the price of the takeover at open.
- **An armed device has no daemon for the whole of the memory copy.** Only requests are expected to arrive at it, and requests wait. With `msg_timeout` at 0 a control message waits too, and a control message that waits for the length of a migration is its own unknown. X9 leaves a device armed for an hour.
- **The stall grows with the lock.** A provider that needs seconds for a clean release and conversion makes T that much longer, and a dead source costs the provider's whole expiry time.
- **Noticing waiting I/O rests on a sysfs counter** and a 100 ms poll.
- **A VM whose disk is not opened with O_DIRECT** reads through the host page cache of the consumer's device. Step 4 drops that cache; it is one more thing that must not be forgotten on any path that gives a node the image.

### 9.6 Alternatives and the experiment

The mechanism that was put up for evaluation: keep the image closed on the target; give the target a device on an `error` table and suspend it; let the target QEMU open it; at the switchover the guest's first request blocks in the suspended device; the source's satellite sees its consumer close, stops its daemon and releases; the target starts a fresh daemon, loads the linear table and resumes. Section 9.2 is that mechanism with three changes:

| From the proposal | Kept or changed | Why |
|---|---|---|
| no image open on the target before the handover; a fresh daemon after the source released; the LV at its cap and active on both | kept | this is what makes the handover safe (9.2) |
| an `error` table so that probes fail fast | kept, and kept live while QEMU opens the device | QEMU with `cache=none`, which is KubeVirt's default on a block volume, reads at open. On a suspended device that read blocks, the target never becomes ready, and the migration never starts. On an `error` table it fails, which QEMU accepts |
| hold the guest's requests in a suspended device | changed: hold them in a parked VDUSE disk under a live table | a suspended device-mapper device queues requests where nothing counts them, so nobody can tell that one is waiting. A parked disk shows it in `inflight` |
| trigger: the source's consumer closed | changed: the target's first request | the kubelet's loop device keeps the source's open count above zero until the pod is gone, so "closed" would mean telling openers apart. In a post-copy migration the source QEMU does not exit until the last page, and the target guest would stand still for all of it. A source QEMU that hangs on exit would hold the target for ever. The target's first request needs none of that and is there the moment it matters. What the proposal's trigger has and this one lacks: a stray read on the target could never disturb the source |

| Rejected | Why |
|---|---|
| **NBD forwarding**: the second node's daemon is a client of the first node's daemon, one open image serves both | the owner's decision. For the record: it gives both nodes coherent reads and writes, so no takeover and no thick LV; it costs a network hop for the guest's I/O from the switchover to the unpublish, an NBD server and a key per volume |
| Both daemons open the image, with O_DIRECT | 9.2: stale L1, L2 and refcounts; reads of zeros, clusters allocated twice |
| The target's daemon opens the image inactive and is activated at the handover (`blockdev-add` with `active: false`, `blockdev-set-active`, QEMU 10) | activation re-reads what a fresh open reads, so it is no safer and hardly faster than starting the daemon after the other is gone. And a `vduse-blk` export cannot sit on an inactive node: only the NBD export accepts `allow-inactive`, every other export activates its node when it is added (`block/export/export.c:143-161`). Worth another look if upstream lets `vduse-blk` export an inactive node and hold its requests |
| A reader on the target that drops its caches periodically | stale between two drops |
| Allocate all metadata on entering the window, so that no write changes L1, L2 or refcounts and two openers behave as on a raw LV | this would remove the takeover altogether. QEMU has no operation that preallocates the unallocated part of an open image; writing zeros over it takes as long as filling the disk, and allocating without writing shows the guest whatever was on those extents before |
| Hold the target until the source is unpublished | the stall is the time from the switchover to `ControllerUnpublish` on the source: the pod's termination, the kubelet's unmap, the deletion of the VolumeAttachment. 10 to 40 s by estimate, not measured, with nothing that bounds it |
| A parked device from the start, no refusing state | simpler by one state and one heuristic; every migration then begins with the probe taking the image from the running source. It is the fallback if the refusing state breaks something (9.5) |
| Watch KubeVirt's migration objects for the phase | ties the storage to one consumer's API, and the target's requests still have to wait for a takeover |

**X9**, on the stand, with real KubeVirt migrations. It passes only if all of this holds:

1. A VM with a qcow2 volume runs `fio` with verification that keeps writing into regions the image has not allocated yet, so that the source allocates L2 tables and updates L1 while the target is attached. Migrate it back and forth 50 times, some migrations cancelled half-way, some in post-copy.
2. In the guest: no I/O error, no timeout, no pause, `fio` verifies. Guests with virtio-blk and with virtio-scsi. The smallest VM that KubeVirt will migrate, for the arming rule.
3. After the run, with the VM stopped: `qemu-img check` on the LV reports no errors (leaks only if a daemon was killed), and the data read through a fresh daemon equals a checksum the guest took before it stopped.
4. Recorded per migration: the number of takeovers (one is expected), T and its parts, the longest request latency the guest saw after the switchover, the requests the target's device refused before it was armed and who sent them.
5. The source's daemon, satellite and node killed at each step of the takeover: the target opens the image only under the exclusive lock, and two daemons never have it open.
6. A device left armed for an hour, then used.
7. A negative control on a scratch volume: two daemons opened on one image on purpose, the same workload, and the checks of point 3 must fail. A test that cannot see the corruption proves nothing.

If X9 fails, stage 5 is left out, the second node stays refused with `FAIL_INVLD_LAYER_STACK`, and a migration fails loudly with nothing at risk.

## 10. Capacity

| Number | Value |
|---|---|
| pool `total_capacity`, `free_capacity` | the VG's size and free space: the same on every row of the space and on the raw pool of the same VG |
| volume size on the wire | the virtual size |
| volume `allocated_size_kib` | the LV's size, `status.physicalSizeKib`: what the pool has given up, so the volumes' numbers add up to the pool's |
| image fill, `kubectl get sharedvolume` | `allocatedKib` of the writer's report, as a column |

The virtual sizes of a qcow2 pool may exceed the VG. The existing oversubscription ratio applies, with the kind classified as thin (`pkg/rest/oversubscription.go:56-66`); `query-size-info` and the autoplace gate use it as for `LVM_THIN`.

A full VG does not corrupt anything, and it does pause every growing volume at once. Two pools draw from one VG, and a large raw volume can take the space that existing qcow2 volumes were going to grow into.

**Decision (Q17): new volumes stop before growth does.** The placer and the create path treat `growthReservePercent` of the VG, 10 by default, as unavailable for new volumes of either pool, raw or qcow2, as long as qcow2 volumes below their cap exist. Extensions of existing volumes use everything, and so does the extension to the cap when a second node attaches (9.1). The space also reports a condition `GrowthStarved` when free space is below the sum of the open growth requests, and the coordinator emits an Event for each failed extension. Metrics per volume: virtual, LV size, allocated, cap, suspended seconds.

## 11. On the wire

| Wire | Value for a `SHARED_LVM_QCOW2` pool |
|---|---|
| `provider_kind` | `LVM_THIN` |
| `shared_space`, `free_space_mgr_name` | the space id |
| `props` | `StorDriver/LvmVg` and `StorDriver/StorPoolName` = the VG; no `StorDriver/ThinPool`, there is none |
| `supports_snapshots` | `false` until the snapshot follow-up |
| volume `device_path` | `/dev/mapper/bs-<definition>_<number>` on a node that has it attached, empty elsewhere |
| replica flags | `INACTIVE` on every node outside `attach.nodes`, never `DISKLESS` |

| CSI call | Result |
|---|---|
| CreateVolume | passes linstor-csi's shared-storage check as a raw volume does; one inactive attachment, one `SharedVolume`; topology is the space's key |
| ControllerPublish | 8.2; the second node of an RWX block volume: section 9, refused with `FAIL_INVLD_LAYER_STACK` before stage 5 |
| ControllerUnpublish | 8.3 |
| ControllerExpand | 8.5 |
| DeleteVolume | 8.6 |
| CreateSnapshot | refused |
| GetCapacity | the VG's free space, once per space |

Rows for `docs/cli-parity-known-deltas.md`:

| Command | Delta | Why |
|---|---|---|
| `sp l`, `sp lp` on a qcow2 pool | reads `LVM_THIN` with no `StorDriver/ThinPool` | there is no thin pool LV; the VG is the pool |
| `sp c lvmthin <node> <pool> <vg> --shared-space <id>` | the driver pool is a bare VG name, not `vg/thinpool` | the same |
| `v l` allocated size | the LV's size, which moves in steps | LINSTOR shows the thin LV's used blocks |
| `vd set-size` while two nodes are attached | `FAIL_IN_USE` | 8.5 |
| `s c`, `rd clone`, snapshot restore on a qcow2 pool | refused | follow-up 13.1 |
| `r make-available` for a second node, before stage 5 | `FAIL_INVLD_LAYER_STACK` | section 9 |
| `r make-available` for a second node when the VG cannot hold the volume's cap | `FAIL_NOT_ENOUGH_FREE_SPACE` | 9.1 |
| a `ReadWriteMany` block volume on a qcow2 pool used from two nodes at once | I/O on the node that does not have the image waits for a takeover; two active consumers stall each other | one opener of a qcow2 image (section 9); the raw pool shares for real |

What LINSTOR itself answers for these on a shared `LVM_THIN` pool has not been compared against an oracle; the rows say "not compared" where that matters, as phase 1's do.

## 12. What happens when

| Event | Effect | Recovery |
|---|---|---|
| satellite restarts | none on I/O; growth requests and attach changes wait | it reads `GET /v1/daemons` and continues |
| a storage daemon dies | that volume pauses; nothing acknowledged is lost | the supervisor restarts it at once; it reattaches (5.4) |
| the supervisor crashes, or the QSD pod is replaced | every qcow2 volume of the node pauses | the new supervisor restarts every daemon from its recorded set (5.5) |
| the QSD pod is gone for good (image missing, modules missing) | the node's qcow2 volumes stay paused; the pool reports `Faulty`; nothing new is placed or attached there | fix the pod. The node keeps its locks, so nothing else takes the volumes over |
| the LV runs short and the coordinator is slow, gone, or unreachable | the volume pauses at the second mark | resumes when the LV has grown (7.4) |
| the VG is full | growing volumes pause one by one; creates were refused earlier (Q17) | free or add space |
| the Kubernetes API is unreachable | no create, attach, detach, resize or extension; attached volumes run until their margin is used, then pause | everything resumes with the API |
| a node with a volume open dies | the volume is attachable nowhere while the dead node's lock stands | when the lock is free by the provider's rule, the next attach opens the image; leaked clusters at most |
| a node with a volume open is cut off from the API, or its node object is deleted | its workloads keep running on the LUN and it keeps the lock; elsewhere the volume is blocked | on return it carries on. Getting the volume elsewhere means fencing the node, which is not blockstor's |
| a node loses a volume's lock while its daemon runs | the daemon must not write another byte | deny file, kill, drain (8.4), or the provider resets the node |
| the node reboots | nothing of any volume is open: `/run` is empty, autoactivation is off | its locks go by the provider's rule; volumes attach again on demand |
| the node that has the image open dies while two are attached | I/O on the other node waits | when the dead node's lock is gone the other converts to exclusive and opens the image (9.4) |
| both attached nodes do I/O in turns | every change of hands stalls both for the time of a takeover | none: two nodes on a qcow2 volume are for a live migration (9.5) |
| no space in the VG for the cap when a second node asks | the second attach is refused; the volume keeps running where it is | free space, or migrate later |
| the supervisor is alive but stuck when space runs out | writes fail with an I/O error | the one case that is an error and not a pause (7.4) |

## 13. Follow-ups

### 13.1 Snapshots and clones as qcow2 chains

Not in this phase. The model, so that nothing built now is in its way:

- A volume becomes a chain of layers, one LV per layer, each a qcow2 whose backing is the layer below. A snapshot freezes the current top layer and puts a new, empty LV on top as the writable one; online, the writer's daemon does the switch atomically with `blockdev-snapshot`. A restore or a clone is another top layer over the same frozen one. This is vdsm's model and the one that article proposes. It costs nothing at snapshot time, where an LVM snapshot would cost a copy-on-write table in one node's kernel that no other node can share.
- A frozen layer is immutable, so several nodes may open it read-only at once for different volumes. Rule 2 then reads: a writable image is opened under the exclusive lock, a frozen one under a shared lock. A layer is an LV with a lock of its own, and its removal waits until nobody holds it. That is why `SharedVolume` stays "one LV": a layer will be an object of that shape with a backing reference, not a list inside a volume.
- LINSTOR deletes snapshots and volumes independently. Deleting a layer that one other layer is built on means merging first (`block-stream` into the child, online in the writer's daemon or offline in a temporary one); a layer with several children stays, hidden, until one is left.
- A frozen layer can be cut down to what it holds, `allocatedKib`, once it is frozen and mapped nowhere.

What phase 2 does for it: the LV's identity is its tags and `status.lvUUID`, not its name; images are created without a backing file and opened with `backing: null`, so the chain will be given as an explicit graph and never read from a header; the growth watcher, the cap and the suspend act on "the top layer's LV" and nothing else; resize and snapshot are refused while two nodes are attached, the same rule for both.

### 13.2 LUKS

Refused on shared pools, as in phase 1. Two ways later: dm-crypt above `/dev/mapper/bs-*` on the consumer's node, which is LINSTOR's layering and needs one key per volume instead of per replica; or qcow2's own LUKS inside the daemon.

### 13.3 vhost-vdpa for VMs

Section 6.2. Decided on X11's numbers.

### 13.4 Others

| Follow-up | Note |
|---|---|
| Reclaim: shrink an LV to what its image holds | only detached; `qemu-img check` for the image's end, then `lvreduce` by the coordinator |
| Automatic leak repair | `qemu-img check -r leaks` at the first attach after an unclean close |
| Per-volume upgrade handover between two QSD pods | 5.6, if X1 calls for it |
| Give the space back after a shared window | 9.1. Needs an LV shrink under which the remaining node has refreshed before the extents are reused |
| No takeover at the target's open | 9.3. Needs a way to tell the open-time probe from guest I/O, or an inactive mode for the `vduse-blk` export upstream |
| Discard of an LV's extents on delete | for LUNs that are thin themselves; `lvremove` with discards can outlast the coordinator's command timeout |
| A watchdog on the supervisor | closes the stuck-supervisor case of 7.4 |

## 14. What changes in the code already written

| Where | Today | Change |
|---|---|---|
| `pkg/api/v1/storage_pool.go:127-170`, `api/v1alpha1/storagepool_types.go:50-69`, `pkg/satellite/factory.go:45-98`, the oversubscription lists | `SHARED_LVM_THIN` | `SHARED_LVM_QCOW2` |
| `api/v1alpha1/sharedspace_types.go:71-120` | `spec.thin` with a fixed step | `spec.qcow2` as in 4.1 |
| `api/v1alpha1/resource_types.go:429-478` | no allocated size; `forwardStoppedEpoch` and `forwardEndpoint` for NBD forwarding | `allocatedKib` and a mark that I/O is waiting on the node; the two forwarding fields removed, with their copies in `pkg/api/v1/resource.go:563-566`, `pkg/sharedlun/door/door.go:227-229` and `pkg/store/k8s/resources.go:1449-1450` |
| `pkg/sharedlun/attach/attach.go:114-116, 197-205` | the second consumer of a qcow2 volume is refused behind `SecondConsumerQcow2` | the shared window: the floor of the LV size goes to the cap in the same write; `writerNode` moves to a member that reports waiting I/O. On whatever phase 1 turns this package into |
| `pkg/qsd/qmp/commands.go:94` and the NBD export in `pkg/qsd/qmp/qapi.go:101`; `ReasonHandover` in `pkg/qsd/dm/suspend.go:31-37` | written for NBD forwarding | removed, nothing uses them |
| `internal/controller/shared_volume_controller.go:164-198` | physical size = virtual size for qcow2 | initial size and cap (4.2, 4.3) |
| `pkg/sharedlun/coordinator/volumes.go:111-119, 293-325` | qcow2 parked; extend ignores requests | create with a format step; extend to the writer's request, extensions first |
| `pkg/sharedlun/attacher/attacher.go:317-361` | activate is `lvchange -ay` | for qcow2: the lock, then the supervisor call (8.2); standby and takeover (9.2); the kill path of 8.4 on a lost lock |
| `pkg/qsd/daemon/spec.go:73-87, 143-193` | one graph: image | kinds `image`, `standby` (no daemon on the image: an error table, then a parked device, 9.2), `drain`; `backing: null`; `discard=unmap`; device-mapper name, virtual size, policy |
| `pkg/qsd/daemon/daemon.go:177-204, 388-399` | a dead daemon is revived on the image for teardown | revived as a drain daemon when the stop is a kill |
| `pkg/qsd/supervisor/policy.go:24-95` | fixed step; initial size one step | rate-following step (Q13); initial size `extendBelow + minStep` |
| `pkg/qsd/supervisor/watcher.go:67-146` | one threshold; suspend decided on a poll; state in memory | two-stage threshold (Q12); state persisted; LV size from the device |
| `pkg/qsd/supervisor/supervisor.go:128-264` | restart on a 5 s tick; sequential starts; no watcher run | restart on exit; concurrent starts; a watcher and a suspender per daemon; deny files |
| `pkg/qsd/server/server.go:199-207` | four routes | the routes of 5.3 |
| `cmd/qsd/main.go:72-129` | exits on SIGTERM; comment says daemons outlive it | `quit` every daemon on SIGTERM; comment corrected |
| `pkg/qsd/dm` | used by tests only | used by the supervisor; request-size limit before create |
| new | | `Dockerfile.qsd`, the DaemonSet manifest, the cap function |

## 15. What is not verified

Each experiment is a throwaway run on the stand, with the shared LUN the stand has (an iSCSI target on one node, visible on all three), before the stage it gates. Its result is recorded here.

| # | Question | Rests on today | If the answer is no |
|---|---|---|---|
| X1 | Delete the QSD pod of a node with 20 and 50 attached volumes under write load: how long is the pause, does every export reattach, does a virtio-scsi guest see a timeout; how long is one attach against the 10 s bound | one reattach of one daemon on a file | build the per-volume handover of 5.6 before the image is ever upgraded in place |
| X2 | `fio` on the LUN: write-through against write cache against a raw LV; `aio=native` against `io_uring`; with and without an iothread | nothing | the fallback of Q11; tune the spec |
| X3 | The extension round trip under the highest write rate the LUN gives; how many extensions per second the coordinator serves with 10 and 50 volumes growing; how often a volume pauses at the default marks | estimate | raise `extendBelowMiB` and the horizon |
| X4 | Suspend at the second mark under a mounted filesystem with a full page cache, and under a VM: how much reaches the LV after the event | arithmetic over queue limits | raise `suspendBelowMiB`; lower queue depth |
| X5 | Memory of one daemon idle and under load, with a 1 TiB image; kernel memory per VDUSE device | QEMU defaults, from knowledge | sizing; a cache setting in the spec |
| X6 | Does the daemon write past the old end of a `host_device` after `lvextend` and `--refresh`, with no call | vdsm's behaviour with QEMU in a VM | a QMP call after each refresh; if none works, reopen the node |
| X7 | SIGKILL under allocating writes on an LV of the shared VG, many rounds, raw and under a filesystem: is anything acknowledged lost; how much leaks per kill | three rounds on a file | the fallback of Q11; raise the headroom of Q3 |
| X8 | Does a `blkdebug` drain daemon reattach to the device of a killed daemon and fail its requests, so that the error swap and `vdpa dev del` complete | that the vduse-blk reconnect does not depend on the graph, an assumption | leave a killed volume's device until reboot, and document it |
| X9 | Section 9 under real KubeVirt migrations, as laid out in 9.6: no corruption and no lost write with the source writing into unallocated regions during the migration; the time of a takeover; that one takeover per migration is the rule; a device parked for an hour | measured: a request to a device without a daemon waits and is served by the next one. Read in sources: what the kubelet, KubeVirt and QEMU do on the target (section 9). The rest is inference | qcow2 volumes do not migrate live; stage 5 is left out |
| X13 | The questions of 2.5 to the lock provider, answered by the experiment of phase 1 | nothing | as listed in 2.5 |
| X10 | Does the export offer discard and write-zeroes to the host disk; does `fstrim` make clusters reusable | from knowledge of QEMU, not re-read | drop `discard=unmap`; document that trimmed space is not reused |
| X11 | `fio` in a guest on a qcow2 volume against a raw LV | nothing | decides the vhost-vdpa follow-up |
| X12 | Talos's udev and host LVM on a new `/dev/vdX` and `bs-*` device that carries a guest's partition table and PV | nothing | another discriminator for the filter, or a documented limit |

The stand's LUN is a file behind an iSCSI target with a write cache, on one node: good for coherence and for these measurements relative to each other, not for absolute performance numbers and not for durability across a crash of that node.

Also from knowledge and not re-read: that a container's processes all end with its main process under the stand's runtime; that qcow2 with `lazy_refcounts=off` leaks but does not corrupt on a kill; the 30 s default of the guest SCSI timeout; that `quit` drains requests in flight before it closes; the kernel's default 1280 KiB request limit; KubeVirt's publish and unpublish order during a migration; that an incoming QEMU does no disk I/O between opening its disks and the end of the migration; that `/sys/block/<disk>/inflight` counts requests waiting in a virtqueue.

## 16. Tests

**L1 unit**

- The cap function against the four measured values and at cluster boundaries; initial size for volumes smaller than, equal to and larger than the first step.
- The step policy as a table: no history, idle then burst, steady rate, rate above the maximum, at the cap, equal minimum and maximum (fixed step); requests are rounded to extents and never decrease.
- The watcher against a fake QMP server: first mark requests and arms the second; second mark suspends; a larger device releases and arms the first; recorded state survives a restart; a device suspended before a restart stays suspended.
- The spec: the command line of each graph kind; `backing: null`, `cache.direct`, `writethrough` present and not overridable; a policy whose in-flight bound exceeds its margin is refused.
- The supervisor: restart on exit; a deny file blocks a start; SIGTERM quits every daemon; a kill ends in a drain daemon and an error table.
- The socket API: every route of 5.3, including a repeated `PUT`.
- A standby device: starts on an error table and never opens the image; arms by the rule of 9.2; a waiting request on an armed device is reported; `image` to `standby` quits the daemon and keeps the device; the device's page cache is dropped when the node gets the image.
- The attacher for qcow2 with a fake supervisor and a fake lock: no supervisor call before the lock is held exclusively; a member that is not the writer stands by and reports waiting I/O; a writer that is asked for the image quits its daemon and only then releases; a lost lock means deny file, kill, no `quit`.
- The coordinator with `storage.FakeExec`: the command lines of a qcow2 create; the extend target takes the writer's request and nobody else's, capped; extensions precede creates.
- REST: the wire mapping of section 11; resize refused with two nodes; the growth reserve in the capacity gate.

**Envtest integration**, with the mock satellite playing writer and coordinator: create through REST yields one `SharedVolume` with the right sizes; a growth request travels status to `lvextend` to refresh; the request of a node that is no longer the writer is ignored; the shared window as a state machine over a fake lock: the second node becomes `Active` only after the LV is at its cap and refreshed on the first; `writerNode` moves only to a member that reports waiting I/O; the new owner opens only under the exclusive lock; killing either side at any step never leaves two openers.

**On a node** (`pkg/qsd/daemon/e2e_test.go`, run with `QSD_E2E_DIR` in a privileged pod): the existing lifecycle, quit-keeps-device, fallback and dead-daemon tests, plus the watcher against a real daemon on a loop-backed LV and the drain daemon.

**e2e on the stand**

- `shared-qcow2-lifecycle.sh`: create through linstor-csi, write, checksum, move to another node, read back, grow, delete; no LV, device or daemon left anywhere.
- `shared-qcow2-growth.sh`: write a volume to its cap at full speed with no I/O error; the same with the coordinator's satellite killed mid-way, with its node powered off and later tainted, and with the API server stopped: the writer pauses and continues.
- `shared-qcow2-qsd-crash.sh`: write a pattern without any flush from the consumer, SIGKILL the daemon while it is acknowledged and unflushed, let it reattach, read the pattern back; the same under a filesystem. A verify over flushed data alone would pass without write-through.
- `shared-qcow2-qsd-upgrade.sh`: delete the QSD pod under `fio --verify` on every volume of the node; no error; the pause is recorded.
- `shared-qcow2-lock.sh`: cut a node with an open volume off the API and delete its node object; attach elsewhere is refused for as long as it holds the lock; take the lock from it the way the provider allows; the attach succeeds; the old node's daemon is killed without a flush.
- `shared-qcow2-migrate.sh` (stage 5): the run of 9.6 as a script: a VM writing verified data into unallocated regions, migrated back and forth, then `qemu-img check` and a comparison of the data; the same with a cancelled migration and with the source killed at each step.
- A replay file `tests/operator-harness/replay/shared-qcow2-lifecycle.yaml` with `vd_size_kib`, `resource_absent`, `rd_absent` and `no_orphans`, and a cli-matrix cell for `sp c lvmthin --shared-space`.

## 17. Plan

Two pull requests. Phase 1, shared thick LVM, from `feat/shared-lvm`: the pool, the LV service, the volume lock, raw volumes. Phase 2, this document, stacked on it; its stages are numbered on their own. No stage leaves the tree able to open an image without the lock.

| Stage | Content | What works after it | Depends on |
|---|---|---|---|
| 1 Names and sizes | the kind `SHARED_LVM_QCOW2`; `spec.qcow2`; `allocatedKib`; the cap function; the controller's sizes. No runtime | qcow2 volumes are created as objects with correct sizes and still parked in `Creating` | phase 1's API types |
| 2 The QSD pod | image, DaemonSet, machine-configuration note; the supervisor changes of section 14: data path ownership, two-stage watcher, rate policy, persistence, drain, SIGTERM, health | a daemon with growth watching and suspend on one node, driven through the socket, without blockstor's API | nothing of phase 1. X1, X2, X4, X6, X8 |
| 3 Create, grow, delete | the LV service's qcow2 create, extend on request, priority; the growth reserve | qcow2 LVs exist on the LUN and grow on a request written by hand | phase 1's LV service. X3 |
| 4 Attach | the attacher's qcow2 path on the exclusive lock, the lost-lock kill path, resize; the wire; capacity; known-deltas rows | a qcow2 RWO volume, and an RWX volume on one node at a time, through linstor-csi: create, attach, grow, resize, move, delete; a daemon killed under load loses nothing | phase 1's lock, exclusive mode. X5, X7, X10, X12; a dev pre-release run |
| 5 Second node | the shared window: the cap on entry, standby devices, takeover on waiting I/O | KubeVirt live migration on a qcow2 volume | phase 1's lock, shared mode and conversion (X13). X9; left out if it fails |

Stages 1 to 4 are the fixed scope. Stage 2 can start before phase 1 is merged, because it touches nothing of it. Section 13 lists what follows.

## 18. Decisions

| # | Question | Decision |
|---|---|---|
| Q1 | Pool kind | `SHARED_LVM_QCOW2`; raw or qcow2 is chosen per pool, two pools over one VG |
| Q2 | Volume | one LV, one qcow2, no backing file; opened with an explicit driver and `backing: null` |
| Q3 | The cap | fully allocated size computed in Go, plus `max(1 %, 256 MiB)`; not stored in LVM metadata |
| Q4 | Daemon granularity | one process per attached volume; a per-node daemon cannot kill one volume without flushing it |
| Q5 | Where the daemons run | DaemonSet `blockstor-qsd`, `OnDelete`, supervisor as the main process |
| Q6 | Who owns the local data path | the supervisor: daemons, vDPA, device-mapper, thresholds, suspend. The satellite: LVM and the API |
| Q7 | Supervisor and daemons die together | accepted; a planned stop quits every daemon cleanly, the next start is concurrent |
| Q8 | Upgrading the QSD image | replace the pod with volumes attached: a node-wide pause, no detach |
| Q9 | The consumer's device | `dm-linear` over the VDUSE disk |
| Q10 | KubeVirt VMs | the same block device through CSI, opened raw; vhost-vdpa is a follow-up |
| Q11 | Cache modes | `cache.direct=on` and `writethrough=on`, fixed |
| Q12 | Growth trigger | two write thresholds, both event-driven, a poll behind them |
| Q13 | Growth step | write rate times a 60 s horizon, between 1 GiB and 32 GiB; equal bounds give a fixed step |
| Q14 | No space in time | suspend the device; never an error for lack of space |
| Q15 | Teardown after a kill | a drain daemon that fails every request and never opens the LV |
| Q16 | Second node | a shared window: the LV at its cap and active on both nodes under shared locks, growth off; the image open on one node at a time, the other standing by without opening it and taking it, under the exclusive lock, on its first I/O. NBD forwarding is rejected by the owner |
| Q17 | A filling VG | new volumes are refused below a growth reserve; extensions use everything |

**Needs owner**

| # | Question | Proposed |
|---|---|---|
| QN1 | New and changed API surface: `SharedSpace.spec.qcow2` with six fields in place of `spec.thin`; `Resource.status.shared[].allocatedKib`; the conditions `ImageFull` and `GrowthStarved`; a mark of waiting I/O in `Resource.status.shared[]` in place of `forwardStoppedEpoch` and `forwardEndpoint`, and the condition `Contended` (stage 5) | as in sections 4.1, 7, 9 and 10 |
| QN2 | Default growth policy: rate-following, or vdsm's fixed 2560 MiB chunk with the rate as an opt-in (7.2) | rate-following |
| QN3 | Upgrading the QSD image pauses every qcow2 volume of a node for the pod replacement, target under 10 s; the per-volume handover is built only if X1 says the pause is too long (5.6) | accept the pause for the first release |
| QN4 | Live migration of qcow2 volumes is the last stage. It needs the lock's shared mode from phase 1 and is dropped if X9 fails; it stalls the target guest for one takeover after the switchover, target 2 s plus the lock's own time, not measured (9.3). Until then VMs that must migrate live use the raw pool | yes |
| QN9 | A volume that was in a shared window once stays at its cap: a thin volume is thick after its first live migration, and a migration needs the missing space free in the VG (9.1) | accept for the first release of stage 5; build the give-back of 13.4 before qcow2 pools are recommended for VMs that migrate routinely |
| QN10 | Two nodes on a qcow2 volume are not concurrent sharing: one node at a time does I/O and the other waits (9.5) | accept, as a known delta; the raw pool is the one that shares |
| QN5 | The growth reserve refuses new volumes, raw ones included, when less than 10 % of the VG is free (section 10) | yes, per space, 0 turns it off |
| QN6 | A stuck supervisor is the one case where a full LV is an I/O error and not a pause (7.4). Closing it needs a watchdog on the supervisor inside the pod | not in this phase |
