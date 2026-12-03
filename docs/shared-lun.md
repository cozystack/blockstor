# Shared-LUN storage pools: thick LVM, thin qcow2-on-LVM, VDUSE export

Status: design, nothing implemented. Written against `cozystack/blockstor` `main` at `5c103c92f` (v0.4.1), `piraeusdatastore/linstor-csi` master at `ca89b950`, golinstor v0.65.4, `oVirt/vdsm` master at `c615b104d`, QEMU, Linux and lvm2 sources as of 2026-12-03, and Talos v1.14.2 with kernel 6.18. vdsm and the LINSTOR sources are GPL and were read for behaviour only.

A shared-LUN pool is one LVM volume group on a block device that several nodes see at once (a SAN LUN, a shareable cloud volume). There is one copy of the data and many nodes that can attach it. A thick volume is a raw LV; a thin volume is a qcow2 image written straight onto an LV that grows on demand, exported to the node as a block device by `qemu-storage-daemon` over VDUSE. One satellite at a time, the holder of a Kubernetes Lease, is the only writer of VG metadata; every other node only activates, refreshes and deactivates. This closes two roadmap items of the README: "Shared-LUN provisioning" and "VDUSE backend".

Every choice where another option was reasonable is marked **Decision** and names the option taken and why. Decisions that change what LINSTOR or linstor-csi users see, add API surface, or cost money are marked **Needs owner**. Both lists are collected in section 15.

This is storage, so the document separates three kinds of statement: what was read in a source, what follows from it by inference, and what nobody has run. Section 13 lists the last kind as experiments, and each phase of the plan names the experiments that gate it.

Three things are given, not open:

- the feature lives in the blockstor core, served through the LINSTOR REST API, so linstor-csi works unchanged; it is not a separate CSI driver;
- there is no filesystem layer on the LUN and no cluster filesystem;
- nodes may run Talos, where the host has no sanlock, wdmd or lvmlockd and nothing can be installed outside containers.

## 1. What the operator gets

- A LUN visible on N nodes becomes one pool with one capacity number. A volume in it is attachable on any of those nodes without copying data and without DRBD.
- Thick volumes: a raw LV, the device a consumer gets is the LV. Live migration of a KubeVirt VM works through the same `make-available` call linstor-csi already sends for DRBD.
- Thin volumes: a qcow2 image on an LV that starts small and is extended ahead of the writes. The consumer sees an ordinary block device of the full virtual size.
- A volume survives the loss of any node, the coordinator included: the data is on the LUN, not on the node.
- No volume is attached on a second node while a node that had it attached is unreachable and not known to be dead. Availability is traded for that; section 9 says exactly how much.

What it does not give: redundancy. The LUN is a single point of failure and its durability is the SAN's business. Snapshots and clones come after live migration, in PR 5 (section 6.6).

## 2. Where we start

### 2.1 blockstor today

| Fact | Where |
|---|---|
| A pool is one CR per node, `metadata.name == <pool>.<node>`; kinds `LVM;LVM_THIN;ZFS;ZFS_THIN;FILE;FILE_THIN;DISKLESS` | `api/v1alpha1/storagepool_types.go:56-58,114` |
| `spec.sharedSpaceID` exists and round-trips to the wire `shared_space`; a shared pool reports the id as `free_space_mgr_name`, a local one `<node>;<pool>` | `api/v1alpha1/storagepool_types.go:60-68`, `pkg/store/k8s/storage_pools.go:326-336` |
| The only meaning of `sharedSpaceID` is anti-affinity: two DRBD replicas never land on one LUN | `pkg/placer/placer.go:709-726,772-780` |
| `external_locking` is decoded from the wire and dropped: the CRD has no field | `pkg/api/v1/storage_pool.go:40`, `pkg/store/k8s/storage_pools.go:531-539` |
| `place_count > 1` without DRBD is refused, with a `TODO(shared-lun)` | `pkg/rest/autoplace.go:462-490` |
| `auto_manage_dual_primary` without DRBD is refused with `FAIL_INVLD_LAYER_STACK` | `pkg/rest/live_migrate.go:206-222`, `TestMakeAvailableDualPrimaryNeedsDRBD` |
| `make-available` on a node without a replica creates a `DISKLESS` one; without DRBD that replica reports no volume and no device path | `pkg/rest/autoplace.go:2814-2830`, `pkg/satellite/reconciler.go:8305-8309` |
| The provider interface has nine methods and no notion of activation, export, or "may use but does not own" | `pkg/storage/storage.go:121-168` |
| Every LVM call carries one inline `--config` whose filter only rejects `/dev/drbd*` and `/dev/zd*` | `pkg/storage/lvm/lvm_common.go:84` |
| `ps cdp` runs `pvcreate --force --yes` and `vgcreate --force --yes` | `pkg/satellite/attach.go:486-504` |
| `Resource.status.inUse` is "DRBD reports Primary" | `api/v1alpha1/resource_types.go:412-414` |
| A node is `OFFLINE` after 50 s without a heartbeat. There is no fencing anywhere; the only guard against two writers is DRBD quorum | `internal/controller/node_heartbeat_controller.go:41-62` |
| Satellites may use `coordination.k8s.io` Leases, and no code does | `config/rbac/satellite_role.yaml:121-132` |
| The satellite image has lvm2 and no QEMU, no `vdpa`, no `sg3-utils` | `Dockerfile:82-120` |

So a pool registered with `shared_space` today is inconvenient and not dangerous: linstor-csi's CreateVolume succeeds and every attach fails (`docs/cli-parity-known-deltas.md` row 113). The moment attaching is allowed, a dozen existing code paths become data-loss hazards. Section 10.3 closes each.

### 2.2 What linstor-csi does

Read in the source at `ca89b950`; paths are relative to linstor-csi.

- **CreateVolume.** A stack that does not start with DRBD and an RWX block capability is accepted only when the stack is `storage` or `luks storage` and every pool of the StorageClass is a shared space, which the driver tells by a `free_space_mgr_name` without `;` (`pkg/driver/driver.go:513-545`, `pkg/volume/parameter.go:443-455`, `pkg/client/linstor.go:1225-1255`). RWX filesystem without DRBD is refused.
- **ControllerPublish.** Always `make-available`, with `auto_manage_dual_primary` set exactly when the volume is RWX block, never with `diskful`. Then it reads the volume's `device_path` on that node and fails the publish when it is empty (`pkg/client/linstor.go:1028-1049`, `pkg/driver/driver.go:872-881`). The path goes into the publish context and the node plugin uses it as is (`pkg/driver/driver.go:289-332`).
- **ControllerUnpublish.** `unmake-available`; `FAIL_IN_USE` is logged and answered as success (`pkg/client/linstor.go:1052-1068`).
- **Topology.** A volume is accessible on the nodes that hold a replica without the `DISKLESS` flag, widened by `allowRemoteVolumeAccess`, whose default is "anywhere" (`pkg/linstor/highlevelclient/high_level_client.go:85-125`, `pkg/linstor/util/util.go:34-57`). The `INACTIVE` flag does not take a node out of that set.
- **Capacity.** Summed once per free space manager name (`pkg/client/linstor.go:1143-1150`).
- The KubeVirt RWX ownership check is skipped for these stacks: "users coordinate access themselves" (`pkg/driver/driver.go:856-866`).

What LINSTOR itself does for a shared pool was not read in its source. golinstor documents the intent: `auto_manage_dual_primary` means "for resources in a shared storage pool the resource is activated on both nodes", and replicas carry an `INACTIVE` flag (`golinstor client/resource.go:399-403`, `apiconsts.go:914`).

### 2.3 Prior art

**oVirt vdsm** is the production precedent and the model for this design (`doc/thin-provisioning.md`, `lib/vdsm/storage/{lvm,blockSD,mailbox,sp}.py`, `lib/vdsm/virt/thinp.py`).

- It uses neither lvmlockd nor clvmd. One host, the SPM, is the only one that changes VG metadata. Every other host runs only `lvchange -ay`, `-an` and `--refresh`, each with a per-command accept-list device filter and `hints="none"`.
- Who is SPM is decided by a sanlock lease on an LV of the same VG, and sanlock's watchdog guarantees the previous SPM is dead before the lease moves.
- With lvm2 2.03 and later nothing at the LVM level enforces the single writer: the old `locking_type=4` is gone and its replacement breaks `lvchange --refresh`. The rule holds by application discipline. vdsm's own stress test models exactly this split.
- A thin volume is a qcow2 on an LV. It grows by 2560 MiB when less than 2048 MiB of the LV is free, capped at 1.1 times the virtual size. The trigger is QEMU's `BLOCK_WRITE_THRESHOLD` event with a 2 s poll behind it. If the LV fills up first, QEMU pauses the VM (`werror=enospc`) and vdsm resumes it after the extension.
- A host that is not SPM asks for an extension through an on-disk mailbox, then runs `lvchange --refresh` itself. During a live migration the destination is refreshed before the source.
- The VG is created with `--setautoactivation n`.

**The 2023 LVM+qcow2 design** (https://habr.com/ru/companies/flant/articles/757864/) proposed lvmlockd with sanlock, qcow2 on LVs, and `qemu-storage-daemon` exporting over VDUSE. It left open who extends an LV, fencing, and the process model, and it said itself that switching `cache.direct` for a second attachment is not real multi-writer support.

**Facts about the building blocks**, with the source each was read in:

| Fact | Source |
|---|---|
| The `vduse-blk` export exists since QEMU 7.1, with `name`, `serial`, `num-queues`, `queue-size`, `logical-block-size`, resize and reconnect | QEMU `qapi/block-export.json`, `block/export/vduse-blk.c` |
| After the export is created the device must be put on the vDPA bus with `vdpa dev add name <n> mgmtdev vduse`; removal is the reverse order | QEMU `docs/tools/qemu-storage-daemon.rst` |
| When the daemon dies the kernel device stays and I/O waits in the virtqueue with no timeout. A daemon started with the same `name` reattaches if `$TMPDIR/vduse-blk-<name>` survived | Linux `drivers/vdpa/vdpa_user/vduse_dev.c`, QEMU `subprojects/libvduse/libvduse.c` (read, not run) |
| A failed write in the export is answered `VIRTIO_BLK_S_IOERR`. There is no pause-on-ENOSPC as in a VM | QEMU `block/export/virtio-blk-handler.c` |
| `block-set-write-threshold` and the `BLOCK_WRITE_THRESHOLD` event are available in the storage daemon | QEMU `storage-daemon/qapi/qapi-schema.json` |
| QEMU 10.0 added `blockdev-set-active` and `allow-inactive` for migration handover between storage daemons, but only the NBD export can serve an inactive node; `vduse-blk` cannot | QEMU `qapi/block-export.json` and the export drivers |
| KubeVirt always attaches a PVC as `driver type="raw"`; it will not open a qcow2 on a PVC | KubeVirt `pkg/virt-launcher/virtwrap/converter/storage/volume.go` |
| Talos ships `vduse`, `vdpa`, `virtio_vdpa`, `vhost_vdpa` and `nbd` as modules in the base image since v1.12.0 | `siderolabs/pkgs` kernel config and `hack/modules-amd64.txt` |
| Talos activates every VG it discovers with `vgchange -aay --autoactivation event` | `siderolabs/talos` `internal/pkg/lvm/activate.go` |
| lvmlockd with sanlock needs sanlock, wdmd and a watchdog on every host; a host that loses the lease storage must deactivate its LVs within about 40 s or is reset; `lvextend` refreshes remote hosts only under dlm, not sanlock | lvmlockd(8) |
| A shareable OCI volume attaches to up to 32 instances with no write coordination; SCSI-3 persistent reservations exist on iSCSI attachments only | Oracle Block Volume documentation |
| A fresh 100 GiB qcow2 occupies 256 KiB; fully allocated it needs 16 MiB of metadata on top of the data (0.016 %) | `qemu-img measure`, QEMU 9.2.3, measured |

## 3. The model

![Shared-LUN pool: objects in the API, processes and devices on two nodes, the LUN](img/shared-lun.png)

<!-- Diagram source: img/shared-lun.d2; build: d2 --pad 30 shared-lun.d2 shared-lun.png -->

Four rules carry the whole design. Each later section applies them.

1. **One metadata writer.** Commands that change VG metadata (`lvcreate`, `lvextend`, `lvremove`, `lvrename`, `lvchange --addtag`) run only in the satellite that holds the Lease of the shared space. All other satellites run `lvchange -ay`, `-an` and `--refresh` on the LVs they attach, and read-only reports.
2. **No extent is freed while a node may still map it.** A node that activated an LV keeps a device-mapper table pointing at its extents until it deactivates. LVM without a lock manager cannot see that from another node. If the coordinator removed the LV and gave the extents to a new volume, the stale node would write into someone else's data. So an LV is removed only after every node that was allowed to activate it has confirmed deactivation or has been fenced.
3. **One qcow2 writer.** A qcow2 image is open in exactly one `qemu-storage-daemon` at any moment. The right to open it is a token in the API that moves only after the previous holder confirmed it closed the image, or was fenced.
4. **Unknown means alive.** A node that stopped reporting is assumed to still hold its mappings and still write, until something that can know says otherwise.

A volume's data belongs to the shared space, not to a node. A `Resource` in a shared pool is therefore an **attachment**: permission for one node to activate the LV. All attachments of a definition are equal; there is no owner replica and no diskless one.

| Object | Scope | Written by | Holds |
|---|---|---|---|
| `SharedSpace` (new) | one per LUN | REST and controller: spec. Coordinator: status | VG identity, capacity, thin policy, coordinator status |
| Lease `blockstor-shared-<id>` | one per LUN | satellites, through leader election | who the coordinator is |
| `StoragePool`, kinds `SHARED_LVM` and `SHARED_LVM_THIN` (new kinds) | one per node and pool name | as today | the wire rows LINSTOR clients list |
| `SharedVolume` (new) | one per LV | REST and controller: spec. Coordinator: status | format, sizes, writer token |
| `Resource` | one per node and definition | REST and controller: spec. That node's satellite: status | permission to attach, and the node's confirmation |

Every object has one writer per half, so no two components race on a field. The channel between nodes is the Kubernetes API.

**Decision (D1): the inter-node channel is the Kubernetes API, not an on-disk mailbox.** vdsm passes extension requests through two LVs on the LUN because its hosts have no other common store. blockstor's satellites already read their intent from CRs and report through status (`docs/architecture.md`). A mailbox would add a second protocol and would not remove the dependency on the API, since the Lease lives there. Cost: with the API server unreachable nothing is created, extended or attached. Running volumes keep working; a thin volume that runs out of its allocated space waits (section 6.4).

## 4. The pool

### 4.1 Objects

```yaml
apiVersion: blockstor.org/v1alpha1
kind: SharedSpace                  # new, cluster-scoped
metadata:
  name: san-a                      # the shared space id: wire shared_space and free_space_mgr_name
spec:
  vgName: san_a
  fencing: Manual                  # Manual | ScsiPR (section 9.3)
  thin:                            # defaults; section 6.3
    extendStepMiB: 4096
    extendBelowMiB: 2048
    suspendBelowMiB: 1024
status:
  vgUUID: Hk3s0V-...               # set once, immutable (CEL)
  pvUUIDs: ["Jx2bQa-..."]          # set once per PV
  extentSizeKib: 4096
  vgSeqno: 412                     # the VG metadata sequence number after the coordinator's last write
  totalCapacity: 1073741824        # KiB
  freeCapacity: 805306368
  coordinator: {node: node-a, since: "2026-12-03T10:00:00Z"}
  conditions: []                   # Initialized, CoordinatorReady, MetadataConsistent
---
apiVersion: blockstor.org/v1alpha1
kind: StoragePool
metadata:
  name: san.node-a
spec:
  nodeName: node-a
  poolName: san
  providerKind: SHARED_LVM         # new: SHARED_LVM | SHARED_LVM_THIN
  sharedSpaceID: san-a             # required and immutable for the two new kinds (CEL)
  props:
    StorDriver/LvmVg: san_a
```

**Decision (D2): two new provider kinds, not `LVM` plus a non-empty `sharedSpaceID`.** A shared pool differs from a local one in who creates, deletes and activates, and the existing paths listed in section 10.3 must tell them apart. Deriving that from an optional string that existing clusters may already carry as a pure anti-affinity label would change what those pools do on upgrade. An explicit kind changes nothing for them. The cost is two enum values in one more list each (`pkg/rest/storage_pools.go:522-535`, `internal/cli/pool.go:64-72`, `pkg/satellite/factory.go:68-90`, `pkg/placer/oversub.go:146-160`).

**Decision (D3): thick and thin are two pool kinds over one VG, not a per-volume property.** A node that wants both registers two pools, for example `san` (`SHARED_LVM`) and `san-thin` (`SHARED_LVM_THIN`), with the same VG and the same `sharedSpaceID`. Everything in blockstor and in LINSTOR that depends on thinness is keyed by pool kind: oversubscription (`pkg/placer/oversub.go:146-160`), `supportsSnapshots`, the capacity gate. linstor-csi selects by `storagePool`. A per-volume format property would need a second way to express all of that. Both pools report the same free space manager name, so the capacity of the VG is still counted once.

**Decision (D4): a cluster-scoped `SharedSpace` object.** Three things belong to the LUN and to no node: the identity of the VG (so that a second node can be checked to see the same one, and so that initialisation can be claimed atomically), the capacity, and the thin policy. Alternatives: per-pool props repeated on every node's CR, which can disagree and cannot be claimed atomically; annotations on the Lease, which has no schema and is deleted freely. Rejected for those reasons.

### 4.2 On the wire

| Wire field | `SHARED_LVM` | `SHARED_LVM_THIN` |
|---|---|---|
| `provider_kind` | `LVM` | `LVM_THIN` |
| `shared_space`, `free_space_mgr_name` | the id | the id |
| `external_locking` | `false` | `false` |
| `props` | `StorDriver/LvmVg`, `StorDriver/StorPoolName` = VG | the same |
| `free_capacity`, `total_capacity` | VG free and size, the same numbers on every row of the space | the same |
| `supports_snapshots` | `false` | `false` until PR 5 |

**Decision (D5): LINSTOR clients see `LVM` and `LVM_THIN`.** golinstor and the python client know a fixed set of kinds, the python `sp create` has one subcommand per kind, and a pool with `shared_space` is how LINSTOR itself presents shared storage. A new kind string on the wire would have to be taught to every client. `kubectl` and the `blockstor` CLI show the real kind.

**Decision (D6): `external_locking: true` is refused with 400.** The flag tells LINSTOR that something outside it (cLVM, lvmlockd) arbitrates. Here blockstor arbitrates and nothing external exists. Today the flag is dropped silently; accepting it would promise a mode that is not there. `tests/scenarios/out-of-scope.md:124-130`, which still describes a 501 for `--shared-space`, is corrected with it.

### 4.3 Creating the pool

There are three doors, and only the first one ever writes to the LUN.

**`ps cdp` initialises the LUN, once.** `linstor physical-storage create-device-pool lvm <node> <device> --pool-name <vg> --storage-pool <pool>` with `shared_space` in the body (the field golinstor already has, `client/physicalstorage.go:30-32`; the request struct in `pkg/rest/physical_storage.go:96-138` gains it). The handler creates the `SharedSpace` first, with the one node allowed to initialise it recorded in an annotation. Creation of that object is the claim: a second request for the same id gets `AlreadyExists`, initialises nothing, and only registers a pool. The named node's satellite then takes the Lease and runs, without `--force` anywhere:

```
pvcreate --metadatasize 64m --pvmetadatacopies 2 <device>
vgcreate --setautoactivation n --physicalextentsize 4m <vg> <device>
```

It refuses when `blkid -p` or `wipefs -n` finds any signature on the device. It then writes `vgUUID` and `pvUUIDs` into the status, which are immutable from then on.

**`sp create` registers a node, and writes nothing to the LUN.** `linstor storage-pool create lvm <node> <pool> <vg> --shared-space <id>`, or `lvmthin` with the bare VG name as the driver pool. The node's satellite must see a VG whose UUID equals `status.vgUUID`; otherwise the pool reports `Faulty` with a `VGMismatch` condition. When no `SharedSpace` with that id exists yet, this door adopts a VG the operator created by hand: the object is created from what the node reads, and adoption is refused unless `vgs -o vg_autoactivation` shows it disabled. The pool is then not initialised by blockstor and the two commands above are the documented way to create it.

**Natively**, `blockstor storage-pool create shared-lvm|shared-lvm-thin <node> <pool> <vg> --shared-space <id>` or `kubectl apply` of the objects in 4.1; same checks as `sp create`.

**Needs owner (N1): `provider_kind: LVM` or `LVM_THIN` with a non-empty `shared_space` on the create call maps to the new kinds.** Without the mapping the unmodified `linstor` client cannot create a shared pool at all. With it, a create call that today yields a local pool carrying an anti-affinity label yields a shared pool. Existing pool CRs are not converted. If the answer is no, shared pools are created only through the native door.

**Decision (D7): VG parameters.** `--setautoactivation n` is mandatory: without it Talos activates every LV of the VG on every node at boot (section 2.3). Extent size 4 MiB, the LVM default, so thick volumes get the size they ask for as on a local `LVM` pool; vdsm's 128 MiB is tuned for its own layout. A 64 MiB metadata area in two copies: the area cannot be grown later and the default of about 1 MiB limits the VG to a few thousand LVs. How many LVs 64 MiB holds in practice, and how slow commands get, is not measured (experiment E7).

**Decision (D8): the device filter is an accept-list resolved from PV UUIDs.** Every LVM command on a shared VG carries `devices { filter=["a|^<dev>$|", "r|.*|"] hints="none" }`, where `<dev>` is found on each node by reading PV labels and matching `status.pvUUIDs`. It replaces the reject-list of `pkg/storage/lvm/lvm_common.go:84` for these pools only. Reasons: device names differ between nodes and attachment types, so a path cannot be configured once; the exported disks and active LVs may contain a guest's own PVs, which a reject-list would scan; and `hints` must be off because other nodes change the VG. Only single-path devices are supported at first; multipath is a follow-up.

### 4.4 Capacity

Each node's satellite keeps writing the VG's size and free space into its own pool CR, as for any LVM pool (`pkg/satellite/controllers/storagepool.go:179-252`). That also proves the node sees the VG. N rows therefore carry the same number, and every consumer has to count a space once:

| Consumer | Today | Change |
|---|---|---|
| REST `query-size-info`, the autoplace capacity gate, `advise` | deduplicated (`pkg/rest/query_size_info.go:193-199,295-317`) | none |
| linstor-csi GetCapacity | deduplicated by the driver | none |
| `blockstor rg query-size-info` | counts every row (`internal/cli/definition.go:339-410`) | deduplicate by `sharedSpaceID` |
| placer | scores rows independently; a placement through one node is not seen on the others until their next probe, up to 30 s | reserve per space within a placement pass, and read `SharedSpace.status.freeCapacity` for shared kinds |

For a thin pool the free capacity is the VG's free space and the virtual sizes may exceed it; the existing oversubscription ratio applies, with `SHARED_LVM_THIN` classified as thin.

## 5. The metadata coordinator

### 5.1 Who writes VG metadata

**Decision (D9): a satellite holding a `coordination.k8s.io` Lease, one Lease per shared space.** This is vdsm's SPM with the Kubernetes API in place of sanlock for the election.

| Option | Why not |
|---|---|
| lvmlockd with sanlock | Needs sanlock, wdmd and a hardware or soft watchdog on every host. Talos has none of them, and whether wdmd can run supportably in a container is unverified. Its failure mode is wrong for this use: a node that loses the lease storage for 40 s is reset, with VMs whose disks were fine. Joining a lockspace takes up to minutes. And under sanlock `lvextend` does not refresh other hosts, so the refresh channel of section 6 is needed anyway. |
| vdsm as is: SPM by sanlock, mailbox on disk | The same host requirements as above. |
| The controller runs LVM "remotely" | The controller image is distroless and has no devices; "remotely" means asking a satellite to do it. That is a coordinator chosen by the controller instead of by a Lease: the same moving role, an extra hop, and no time bound on the previous holder. |
| Every node writes metadata under a per-command Lease | A lock around every LVM command across nodes is lvmlockd rebuilt on the API, with its latency on each attach. |

Leader election uses `client-go/tools/leaderelection` with a `LeaseLock`, already in the dependency tree through controller-runtime. Candidates are the satellites that have a pool of the space and currently see the VG. The role is sticky and is released on a clean shutdown, so a rolling update of the satellites hands it over in seconds.

### 5.2 What a Lease guarantees and what it does not

It guarantees: among processes that reach the API server and honour their clocks, at most one believes it is the coordinator at a time. The holder stops acting when it could not renew within `renewDeadline` by its own monotonic clock; a candidate acquires only `leaseDuration` after it last saw a renewal.

It does not guarantee three things, and the design answers each.

- **It says nothing about the LUN.** A holder may have lost its path to the storage. Answer: the coordinator checks before every write that it can read the VG, and steps down when it cannot.
- **It cannot stop a write that is already on its way.** A coordinator that submitted a metadata write, then hung on a stalled path and lost the Lease, may see that write land after the next coordinator has written. sanlock closes this with a watchdog reset; a Lease has nothing equivalent. Answer in three parts. A metadata command starts only when at least its timeout remains before `renewDeadline`, and is killed at the deadline. A new coordinator waits `takeoverDelay` after acquiring before its first write, unless the Lease was released voluntarily. And after every write the coordinator records the VG's sequence number in `SharedSpace.status.vgSeqno` and compares the on-disk `vg_seqno` with it before the next one: a difference means someone else wrote, or an older header came back. Then it stops, sets `MetadataConsistent=False`, and writes nothing until an operator has looked. This detects the event; it does not prevent it. The residual risk is a metadata write delayed by more than `takeoverDelay` on a path that later recovers.
- **It needs the API server.** No API, no coordinator, no metadata changes. Attached volumes keep running.

**Decision (D10): timings.** `leaseDuration` 30 s, `renewDeadline` 20 s, `retryPeriod` 4 s, command timeout 8 s, `takeoverDelay` 30 s. After a coordinator crash, metadata changes stop for about a minute; after a clean handover, for seconds. The numbers are assumptions sized against a 30 s SCSI command timeout, to be revisited after experiment E5.

**Decision (D11): non-coordinators run LVM with `global { metadata_read_only=1 }` if it permits activation.** That would make "never writes" a property LVM enforces instead of a rule the code follows. Whether `lvchange -ay`, `-an` and `--refresh` work under it on the image's lvm2 is experiment E2; if not, the rule stays by construction: the attach code path has no metadata-writing command in it.

A read that races the coordinator's write sees either the old or the new metadata, as LVM switches the header last; a command that fails on a checksum is retried.

### 5.3 The coordinator's work

It reconciles the `SharedVolume` objects of its space:

```yaml
apiVersion: blockstor.org/v1alpha1
kind: SharedVolume                 # new, cluster-scoped, owned by the ResourceDefinition
metadata:
  name: pvc-6a1f-00000             # <definition>-<volume number>
  finalizers: [blockstor.org/shared-volume]
spec:
  sharedSpaceID: san-a
  resourceDefinition: pvc-6a1f
  volumeNumber: 0
  format: qcow2                    # raw | qcow2; immutable
  virtualSizeKib: 104857600        # what the consumer sees
  physicalSizeKib: 4194304         # floor for the LV size; never decreases (CEL)
  maxPhysicalSizeKib: 104874496    # qcow2: fully allocated size, from qemu-img measure
  writerNode: node-a               # qcow2 only: who may open the image
  writerEpoch: 3                   # increments on every change of writerNode
  nextWriterNode: ""               # qcow2 only: a planned handover in progress
status:
  phase: Ready                     # Creating | Ready | Deleting | Failed
  physicalSizeKib: 8388608
  lvUUID: 0aQ9cF-...
  conditions: []
```

- **Create.** `lvcreate --activate n` under a temporary name with a creating tag; activate locally; `wipefs -a` for raw, or `qemu-img create -f qcow2` with the virtual size for qcow2, run by the QSD pod of the coordinator's node (section 7.1) so that QEMU lives in one image; deactivate; `lvrename` to `<definition>_<volume number>`, the name every LVM provider uses (`pkg/storage/lvm/lvm_thin.go:69-71`); add tags naming the definition, volume number and format; set `Ready`. The temporary name is the existing thick pattern (`pkg/storage/lvm/lvm_thick.go:78-131`). A leftover with the creating tag is removed by the next reconcile. No node activates an LV before `Ready`.
- **Extend.** The target is the larger of `spec.physicalSizeKib` and the largest `requestedPhysicalSizeKib` any attachment reports (section 6.3), capped at `maxPhysicalSizeKib`. `lvextend`, then the status.
- **Delete.** Only when the object is being deleted and rule 2 holds: every `Resource` of the definition is gone, and a `Resource` only goes when its node confirmed deactivation or was fenced. Then `lvremove`, then the finalizer.

**Decision (D12): the LV has its own object, and its lifetime is explicit.** If the LV lived and died with the replicas, the node-lost cascade (`pkg/store/cascade.go:231-260`) deleting the last attachment would delete data that is intact on the LUN. So: a `SharedVolume` is created when the first `Resource` of a definition is placed in a shared pool; it is deleted by the definition's deletion, by truncate, and by an explicit delete of the last `Resource` through REST or the CLI, which is what those calls mean in LINSTOR; it is not deleted by the node-lost cascade, by eviction, or by auto-evict. A definition left without attachments keeps its volume, and the next `resource create` or `make-available` attaches to it. Attaching never wipes.

A thick volume does not zero the extents it gets, as the local thick provider does not (`ResizeZeroFills() == false`, `pkg/storage/lvm/lvm_thick.go:61`): a consumer can read what an earlier volume left there. A thin volume cannot: unallocated qcow2 clusters read as zeros.

## 6. Volumes

### 6.1 Attachments

A `Resource` in a shared pool names the pool and never carries `DISKLESS`. Its `INACTIVE` flag is the permission bit: without it the node activates the LV and presents the device, with it the node tears both down. The flag, the REST verbs `resource activate` and `resource deactivate` (`pkg/rest/resource_adjust.go:97-141`) and the wire flag all exist already. The node confirms in its status:

```yaml
status:
  inUse: true                      # the device is open: open count of the node's device-mapper device
  shared:                          # new
    state: Active                  # Inactive | Active
    refreshedSizeKib: 8388608      # LV size this node's mapping reflects
    writerEpoch: 3                 # epoch under which this node holds the qcow2 open; 0 = not open
    requestedPhysicalSizeKib: 12582912   # qcow2 writer only: growth request
    forwardEndpoint: ""            # qcow2 writer only, while a migration target reads through it
```

A satellite activates only what a `Resource` that it can read permits, and removes its finalizer from a deleted `Resource` only after deactivating. The set of nodes that may hold a mapping is therefore always a subset of "nodes with a `Resource` that is not confirmed `Inactive`", which is what rule 2 needs.

The first attachment of a definition is created active, later ones `INACTIVE`, as LINSTOR does for a shared pool according to golinstor's description. `make-available` and `unmake-available` move the flag (section 8).

**Decision (D13): attachments are symmetric replicas with the pool set, not one owner plus diskless clients.** With an owner, deleting or losing the owner's node is a data event and something has to re-home ownership. With diskless clients, linstor-csi's topology excludes exactly the nodes that can reach the data, and three existing paths (diskless toggle, auto-diskful, the diskless delete) treat such a replica as having nothing to lose. An `unmake-available` leaves the attachment in place, `INACTIVE`: it costs one small CR per node and definition and avoids deciding which attachment is the last.

### 6.2 Thick volumes

The LV is raw and the device is `/dev/<vg>/<definition>_<number>`, the path a local LVM pool reports. Nothing runs between the consumer and the LV. Attach is `lvchange -ay`, detach is `lvchange -an` once the open count is zero.

Resize: the controller raises `spec.physicalSizeKib`, the coordinator extends, and every node with the LV active runs `lvchange --refresh` and reports `refreshedSizeKib`. The resize is complete when all active nodes report the new size.

### 6.3 Thin volumes

The LV holds a qcow2 image created with the defaults measured in section 2.3: 64 KiB clusters, `lazy_refcounts=off`, so the image is consistent after a crash apart from leaked clusters. The storage daemon opens the LV with `cache.direct=on`: nothing of the image lives in a host page cache.

**Decision (D14): size policy.** Per shared space, in `spec.thin`:

| Parameter | Default | Meaning |
|---|---|---|
| initial size | `min(maxPhysicalSizeKib, extendStepMiB)` | a volume smaller than one step is fully allocated from the start and never grows |
| `extendBelowMiB` | 2048 | the writer asks for an extension when less than this is free above the highest written offset |
| `extendStepMiB` | 4096 | the request is `highest offset + extendBelowMiB + extendStepMiB`, rounded up to an extent |
| `maxPhysicalSizeKib` | `fully-allocated` from `qemu-img measure`, plus one extent | at this size the LV can hold every cluster; it never needs to grow again |
| `suspendBelowMiB` | 1024 | below this the device is suspended until the extension arrives (6.4) |

vdsm caps at 1.1 times the virtual size to leave room for internal snapshots and bitmaps; neither is used here, and the measured overhead is 0.016 %. The step and thresholds are larger than they would need to be with a VM-level pause; they are assumptions until experiment E5 measures the extension round trip under load.

**Growth.** The writer's satellite sets `block-set-write-threshold` on the protocol node (the LV) at `LV size - extendBelowMiB` and re-arms it after every extension. A 2 s poll of the highest written offset stands behind the event, as in vdsm. On the event it writes `requestedPhysicalSizeKib` into its `Resource` status. The coordinator extends and reports. The writer's satellite sees the new `status.physicalSizeKib`, runs `lvchange --refresh`, and re-arms. QEMU needs no call to see a larger LV. Only the writer has the LV active (section 7), so there is one node to refresh and no ordering between nodes to get wrong.

**Virtual resize.** On the writer node, QMP `block_resize` on the qcow2 node; the export announces the new capacity and the device-mapper table above it is reloaded with the new length. A thin volume that is attached nowhere is resized by the next node that opens it, which compares the image's virtual size with `spec.virtualSizeKib`. Shrinking is refused, as everywhere in blockstor.

### 6.4 When the LV is full

In vdsm a late extension pauses the VM. A storage daemon has no VM to pause: the write fails and the consumer gets an I/O error (section 2.3). A filesystem on that device goes read-only; a KubeVirt VM is paused by its own error policy and stays paused until someone resumes it.

**Decision (D15): suspend the device instead of failing the write.** A thin volume is presented to the consumer through a `dm-linear` device stacked on the VDUSE disk (section 7.3). When the free space above the highest written offset falls below `suspendBelowMiB` and no extension has arrived, the satellite runs `dmsetup suspend` on it: new I/O queues in the kernel, without error and without timeout, and the requests already in flight complete into the remaining space. After the refresh it resumes. To the consumer this is a pause, which is what vdsm gives a VM. `suspendBelowMiB` must exceed what can be in flight at once (queues times queue depth times the largest request); the default assumes 4 queues of 256 requests of 1 MiB.

Alternatives: a throttle filter in the QEMU graph that slows writes as space runs out, which keeps reads flowing but depends on runtime control of a throttle group in the storage daemon, unverified; relying on the margin alone, which turns a slow coordinator failover into I/O errors. If the satellite itself is down when the space runs out, nothing suspends and the consumer does get the error: the margin is the only protection then, and it is one more reason the thresholds are generous.

When the VG itself is full the extension fails, the `SharedVolume` gets an `ExtendFailed` condition and an Event, and the device stays suspended until space appears. That is a paused workload, not a corrupted one.

### 6.5 Layers above

`LUKS` on a shared pool and `DRBD` on a shared pool are refused when the definition or the replica is created. DRBD over one copy of the data replicates nothing. LUKS needs one password per volume shared by all attachments, where blockstor has one per replica (`docs/encryption-keys.md` D4); that is a follow-up. A definition's replicas must all be in pools of one shared space; mixing with local pools is refused.

### 6.6 Snapshots and clones

**Decision (D16): none in the first PRs; qcow2 chains later; LVM snapshots never.**

- An LVM snapshot of a thick LV puts copy-on-write tables into the kernel of the node that has the origin active. They cannot be loaded consistently on several nodes, and lvmlockd itself forbids shared activation of snapshot origins. Both shared kinds report `supports_snapshots: false`, and the existing refusal for such pools answers CreateSnapshot.
- For thin volumes the target is vdsm's model: a snapshot freezes the current LV as a read-only layer, a new LV with a qcow2 whose backing file is that layer becomes the writable top, and a restore or clone is another top over the same layer. Taken online by the writer's daemon with `blockdev-snapshot`, the switch is atomic. The hard part is LINSTOR's semantics, where a snapshot and a volume are deleted independently: deleting a layer that others are built on means merging it (`block-commit` or `block-stream`), online or offline. That is PR 5 and gets its own section in this document before it is written.
- A clone of a thick volume is a full copy and needs a quiesced source; follow-up.

## 7. VDUSE export

Thin volumes only. A thick volume has no daemon in its path.

### 7.1 Process model

**Decision (D17): one `qemu-storage-daemon` process per attached thin volume.** A crash stalls one volume. Start is attach and exit is detach, with no shared graph to keep consistent. Memory is accounted per volume. A daemon per node would put every thin volume of the node behind one process; nothing in the design needs that. The per-process memory cost is not measured (E6).

**Decision (D18): the daemons run in their own DaemonSet, `blockstor-qsd`, not inside the satellite pod.** A daemon started by the satellite lives in the satellite's cgroup and dies with the pod: every satellite upgrade, crash or OOM kill would stall every thin volume on the node. DRBD volumes do not notice a satellite restart, and thin volumes should not either. The pod has its own image (QEMU's `qemu-storage-daemon` and `qemu-img`, and `vdpa` from iproute2) and update strategy `OnDelete`: it is replaced node by node on purpose, like a kernel module. Inside runs a small supervisor from this repository that starts, stops and lists daemons and runs `qemu-img` on request over a unix socket, restarts one that crashed with the launch spec it was started from, and after its own restart brings back every daemon recorded in its state directory.

| Option | Why not |
|---|---|
| child processes of the satellite | data path dies with the control agent |
| processes moved out of the pod's cgroup onto the host | works against the container runtime; Talos has no host service manager to hand them to |
| one Pod per volume | attach then depends on the scheduler and kubelet, and adds an object and seconds per volume |

The satellite talks QMP to each daemon directly over `/run/blockstor/qsd/<name>.qmp`. After every change it makes to a daemon's graph it rewrites that daemon's launch spec, so a restart by the supervisor reproduces the current graph.

What the QSD pod needs: privileged; hostPath `/dev` (for `/dev/vduse/*` and the LVs); hostPath `/run/blockstor/qsd` shared with the satellite, for the sockets, the launch specs and `TMPDIR`; host network, for the migration forwarding of section 8.3. `TMPDIR` is on `/run` because the reconnect file `vduse-blk-<name>` must survive a pod restart and must not survive a reboot, after which the kernel devices are gone.

### 7.2 Kernel and image

Modules `vduse` and `virtio_vdpa` (`vdpa` comes as a dependency), loaded through the Talos machine configuration; present in the Talos base image from v1.12.0, no extension. `vhost_vdpa` is not loaded: a vDPA device binds to whichever bus driver came first, and the satellite verifies the device is bound to `virtio_vdpa` and rebinds it otherwise. The satellite image gains nothing: `dmsetup` comes with lvm2, and `qemu-img` runs in the QSD pod. Whether the distribution's QEMU build has the `vduse-blk` export enabled, and what `vdpa dev add` needs inside a container, are experiment E1.

### 7.3 Attach and detach

Attach, on the writer node:

1. `lvchange -ay` on the LV.
2. Start the daemon: `host_device` on the LV (`cache.direct=on`), `qcow2` on top, a `vduse-blk` export named after the volume, writable.
3. `vdpa dev add name <name> mgmtdev vduse`; wait for the disk under `/sys/bus/vdpa/devices/<name>/`.
4. `dmsetup create bs-<definition>_<number>` with one linear target over that disk.
5. Arm the write threshold. Report `devicePath: /dev/mapper/bs-<definition>_<number>` and `writerEpoch`.

Detach is the reverse, and starts only at open count zero: remove the device-mapper device, `vdpa dev del`, QMP `block-export-del`, `quit` (which flushes and closes the image), `lvchange -an`, report `writerEpoch: 0` and `Inactive`.

**Decision (D19): the consumer's device is a `dm-linear` over the VDUSE disk.** The VDUSE disk appears as `/dev/vdX` with a name that changes between attachments. The device-mapper device gives a stable path without depending on udev rules (the satellite has no udev daemon and already creates nodes itself, `pkg/storage/lvm/lvm_common.go:100`), an open count for `inUse` that a plain virtio disk does not expose, and `suspend` and `resume`, which sections 6.4 and 8.3 rely on. The cost is one remapping layer per request. Reporting `/dev/vdX` or a `by-id` symlink was the alternative; it gives none of the three.

### 7.4 After a crash

When a daemon dies, the kernel device and the device-mapper device stay, and I/O waits. The supervisor starts the daemon again with the same name and `TMPDIR`; it reattaches and the requests that were in flight are submitted again from the reconnect log. This is the upstream design of the export and was read in the source, not run (E1). When the supervisor's pod restarts, the same happens for every daemon of the node.

A control message from the kernel that no daemon answers within 30 s marks the device broken. Control messages come with driver events, not with ordinary I/O, so a restart that takes longer than 30 s is not by itself fatal; what happens when one does coincide is part of E1.

### 7.5 Host LVM and guest volume groups

An exported disk or an active thick LV may contain a guest's own PV. The host's LVM, and on Talos its automatic activation, would find it and activate the guest's volume group on the host, which keeps the device open and blocks detach. `--setautoactivation n` protects the shared VG, not the guests' VGs. The host therefore needs an LVM `global_filter` that rejects `/dev/mapper/bs-*`, the VDUSE disks and the LVs of the shared VG. The stand already writes the host's `lvm.conf` (`stand/up.sh:156-175`). How to express "VDUSE disks" in a filter when the node's own disks are also `/dev/vd*`, and how Talos 1.14's activation behaves here, is experiment E3. This hazard exists today for storage-only volumes on local LVM pools.

## 8. Attaching on several nodes and live migration

### 8.1 The calls

`make-available` on a node, for a definition in a shared pool:

| Situation | Without `auto_manage_dual_primary` | With it (RWX block) |
|---|---|---|
| the node has no pool of the definition's shared space | refused, naming the space; no diskless replica is created | the same |
| no attachment on the node yet | one is created with the node's pool of that space | the same |
| no other node is active | this node becomes active | the same |
| another node is active, online and not in use | that node is deactivated, this one becomes active | the same |
| another node is active and in use | refused with `FAIL_IN_USE` | a migration from that node to this one is prepared: both are active (8.2, 8.3) |
| two nodes are already active | refused with `FAIL_EXISTS_LIVE_MIGRATE` | accepted only as a repeat of the prepared migration, as for DRBD |
| another node is active, offline and not confirmed inactive | refused until that node is fenced (section 9) | the same: a migration needs a reachable source |

"In use" is `status.inUse`, the open count of the node's device. The last row is where a shared pool differs from DRBD on purpose: `docs/live-migration.md` counts a replica on an `OFFLINE` node as in use nowhere, because DRBD quorum stops an isolated Primary. Nothing stops an isolated writer on a LUN.

The call answers when the node reports a device path, bounded by the 10 s the DRBD path already uses (`docs/live-migration.md`). When the bound runs out, linstor-csi finds no path, fails the publish and retries.

`unmake-available` on a node: `FAIL_IN_USE` while the device is open, as today. Otherwise the attachment gets `INACTIVE`, and a prepared migration is closed (for a thin volume, by the handover of 8.3). On an offline node the flag is set and the call succeeds, but the attachment stays "not confirmed inactive" and keeps blocking other nodes; linstor-csi treats both answers as success anyway (section 2.2).

**Decision (D20): one active node, two only for a prepared migration.** For a thin volume this is rule 3. For a thick volume two idle activations would do no harm to the data, and the same invariant is kept anyway: one behaviour to test for both formats, and the set that fencing has to reason about stays small. The cost is one deactivation round trip when a volume is first attached on a node other than the one it was created on.

The migration is recorded on the `SharedVolume`, not in the `Internal/Drbd/LiveMigrate/*` props, which describe DRBD connection settings that do not exist here.

### 8.2 Thick volumes

Both nodes activate the LV. There is no cache between the consumer and the LUN on either side, so the two devices are the same disk. Which side writes is decided by the consumer: in a KubeVirt migration the target QEMU opens the disk and does not write until the source has stopped. blockstor does not check that, as linstor-csi does not for these stacks (section 2.2). A resize during a migration is refreshed on both nodes.

### 8.3 Thin volumes

Two storage daemons with the same qcow2 open is the one configuration that must never exist. Each daemon caches the image's L2 and refcount tables. A daemon that only reads serves stale mappings the moment the other allocates a cluster; one that then starts writing does so from stale refcounts and overwrites clusters the other allocated. `cache.direct=on` does not help: it bypasses the page cache, not qcow2's own metadata cache. QEMU's answer between two VMs is to open the image inactive on the destination and activate it at switchover; the storage daemon got `blockdev-set-active` in 10.0, but the `vduse-blk` export refuses an inactive node, and the storage layer is not told when the switchover happens.

**Decision (D21): during a migration the target reads and writes through the source's daemon; the image changes hands after the source has let go.**

Prepared (`make-available` on target B while source A is in use):

1. A's daemon starts an NBD server on the node's address and exports the qcow2 node, writable, with TLS-PSK. A reports the endpoint in `forwardEndpoint`.
2. B's daemon is started with an `nbd` client node (long `reconnect-delay`) under a `vduse-blk` export, and B gets the same `dm-linear` device as any attached node. B does not activate the LV.
3. Every request from B travels to A's daemon. There is one qcow2 instance, so the two devices are coherent, like the two ends of a thick volume. The path through A is slower; it is used from the switchover until step 4, normally seconds.

Handover, started by `unmake-available` on A once A is no longer in use:

4. The controller sets `nextWriterNode: B`.
5. B suspends its device-mapper device, which waits for B's in-flight requests to complete through A, then stops its forwarding daemon with `quit`. The kernel VDUSE device stays, because it is still on the vDPA bus.
6. A sees B's daemon gone: stops the NBD server, `quit` (flush and close), `lvchange -an`, reports `writerEpoch: 0`.
7. The controller sets `writerNode: B`, increments `writerEpoch`, clears `nextWriterNode`.
8. B activates the LV, starts a daemon with the local qcow2 graph under the same VDUSE name, and resumes the device.

Between 5 and 8 the consumer on B is paused; the length is three writes through the API and two daemon lifecycles, not measured (E4). At every moment exactly one daemon has the image open: A's until step 6, B's from step 8, and step 7 happens only on A's confirmation.

When the migration is cancelled, `unmake-available` on B removes B's device and forwarding daemon and A stops the NBD server. When A dies after the switchover, B's requests wait in the NBD client. Once A is fenced (section 9) the controller performs step 7 directly, and B kills its forwarding daemon and starts the local one under the same name, which resubmits the requests that were in flight (7.4).

The pre-shared key is random per migration, stored by the controller under the definition's name in one Secret, `blockstor-migration-keys`, which satellites may `get` by name, and removed at the end. Without it anyone on the node network could write the volume while the server is up.

| Alternative | Why not |
|---|---|
| Both daemons open the image, `cache.direct=on` | corrupts, as explained above |
| The target's daemon opens the image inactive and activates at switchover | `vduse-blk` cannot export an inactive node, and nothing signals the switchover |
| A kernel NBD device on the target instead of a daemon | the device under the running VM would have to be replaced at handover, and kernel NBD has no TLS |
| No live migration for thin volumes | the fallback if E4 fails; thick volumes cover the case meanwhile |

Until PR 4, `auto_manage_dual_primary` on a thin volume that is in use on another node is refused with `FAIL_INVLD_LAYER_STACK` and a message that says so. The migration fails loudly and nothing is at risk.

## 9. Fencing and node loss

### 9.1 What has to be excluded

| # | Double access | Consequence | Excluded by |
|---|---|---|---|
| F1 | two coordinators write VG metadata | the VG loses or double-allocates LVs | the Lease, the command deadline, the takeover delay, the sequence check (5.2) |
| F2 | an LV's extents are reused while a node still maps them | one volume is written into another | rule 2: removal waits for every attachment (5.3) |
| F3 | two daemons have one qcow2 open | the image is corrupted | the writer token and epoch (8.3) |
| F4 | a volume is attached and written on node B while the workload on unreachable node A is still running | a filesystem or a guest disk is corrupted | the gate of 9.2 |

F4 is not hypothetical. Kubernetes detaches a volume from an unreachable node on its own after six minutes, or at once when the pod is force-deleted, and then asks for it on another node. With DRBD the isolated node has lost quorum by then. On a LUN it has lost nothing.

### 9.2 The rule

**Decision (D22): an attachment on a node that is not `ONLINE` blocks every new activation of that volume, and the removal of its LV, until the node is fenced.** A node counts as fenced when one of these holds:

| Evidence | Why it is enough |
|---|---|
| the node is `ONLINE` again and its satellite reports the attachment `Inactive` | it says so itself; after a reboot nothing is active, because autoactivation is off and no daemon runs |
| the Kubernetes Node carries the `node.kubernetes.io/out-of-service` taint | Kubernetes defines the taint as a statement that the node is shut down, and gates its own forced detach on it |
| `linstor node lost` | the operator's statement in LINSTOR's terms; the cascade removes the node's attachments |
| the node's reservation key was preempted on the LUN (9.3) | the storage refuses its writes |

The first is automatic. The second and third are statements blockstor cannot check; it acts on them because the alternative is never moving a volume off a dead node. Deleting the Kubernetes Node object is deliberately not on the list: a cloud controller does it for a terminated instance, and so does a mistaken `kubectl delete node`.

The cost, stated plainly: when a node fails without being fenced, its volumes stay unavailable elsewhere until an operator or an automation that already exists for this purpose (a node health check that applies the taint, a power fence) says the node is dead. DRBD-backed volumes on the same cluster fail over on their own. This is the price of having no quorum device, and it is a default, not an oversight.

**Needs owner (N2): this default.** The alternative, moving the volume after a timeout, is what Kubernetes' six-minute forced detach assumes and is unsafe on a LUN. It could be offered as an explicit per-space opt-in; this design does not include it.

**Decision (D23): a node told to stop gracefully closes; a node that finds it was overruled kills.** A satellite closes a qcow2 cleanly, flushing its metadata cache, only when its own `Resource` asks it to deactivate and the volume's `writerEpoch` is still the one it opened under. When the epoch has moved on, or its `Resource` is gone, another node may already be writing the image, and a flush from the stale cache would corrupt it: the daemon gets SIGKILL, the device-mapper tables are replaced with the error target (`dmsetup wipe_table`), and the LV is deactivated. An LV found active with no `Resource` permitting it is handled the same way. This limits the damage when a fencing statement was false; it cannot undo writes the node made before it found out.

**Decision (D24): no self-fencing on loss of the API server.** A satellite that tore down its attachments after losing the API for some time would turn a control-plane outage into an outage of every volume, and would still prove nothing to the other nodes: a hung process fences nothing. Without a watchdog a timeout is not evidence.

### 9.3 Storage-side fencing

`spec.fencing: ScsiPR` (PR 6): every node of the space registers a SCSI-3 persistent reservation key on the LUN, under a reservation type that lets all registrants write. The coordinator fences a node by preempting its key with abort; from then on the LUN rejects that node's writes, including delayed ones, which also closes the residual risk of 5.2. This is the only item in the table of 9.2 that is both automatic and true. It needs a LUN that supports reservations (on OCI: iSCSI attachments with reservations enabled, not paravirtualized ones), `sg3-utils` in the satellite image, and a design for multipath. It is a follow-up because the rest of the design must not depend on it: many LUNs will not have it.

### 9.4 What happens when

| Event | Effect | Recovery |
|---|---|---|
| satellite restart on any node | none on I/O; thick devices are kernel state, thin daemons live in another pod | the satellite reads the daemons' state over QMP and continues |
| QSD pod restart | thin volumes of the node pause | the supervisor restarts every daemon; they reattach (7.4) |
| coordinator's satellite stops cleanly | metadata changes pause for seconds | the Lease is released and taken by another node |
| coordinator node dies | metadata changes pause for about a minute (5.2); thin volumes that reach `suspendBelowMiB` meanwhile are suspended, not failed | another node takes the Lease, checks the sequence number, continues |
| coordinator loses the LUN but keeps the API | it steps down | another node takes over |
| API server unreachable | no create, delete, attach, detach, resize or extension; attached volumes run; thin volumes pause when their margin is used up | everything resumes with the API |
| a node with attachments dies | its volumes are attachable nowhere else until it is fenced (9.2) | it reboots and reports, or the operator fences it |
| a node with attachments is partitioned from the API only | the same; its workloads keep running on the LUN | when the partition heals the satellite applies what changed meanwhile: a graceful close if it was only asked to detach, a kill if it was overruled (D23) |
| the writer of a thin volume dies mid-migration | the target's I/O waits | fence, then the direct takeover of 8.3 |
| a node comes back after `node lost` without having rebooted | the statement was false; data written elsewhere since may be damaged | the satellite finds mappings with no `Resource` and wipes them (D23) |
| the LUN disappears from one node | that node's pool reports `Faulty` (`poolMissing`), its attachments fail I/O | the placer and `make-available` skip the node |
| the VG is full | thick creates and resizes fail; thin volumes suspend at their margin | free or add space |
| `MetadataConsistent=False` | no metadata change by anyone | an operator compares the on-disk metadata with the objects and restores with `vgcfgrestore`; keeping a copy of the metadata in the API after every change is a follow-up |

## 10. Compatibility with the LINSTOR API and linstor-csi

### 10.1 The linstor-csi flow

A StorageClass for KubeVirt disks on a shared pool:

```yaml
parameters:
  linstor.csi.linbit.com/storagePool: san         # or san-thin
  linstor.csi.linbit.com/layerList: storage
  linstor.csi.linbit.com/placementCount: "1"
```

| CSI call | LINSTOR call | Result on a shared pool |
|---|---|---|
| CreateVolume, RWX block | pool view, then spawn and autoplace | passes the driver's shared-storage check as it does today; one attachment, one `SharedVolume` |
| ControllerPublish | `make-available`, `auto_manage_dual_primary` for RWX block | section 8.1; `device_path` is the LV for thick, `/dev/mapper/bs-...` for thin |
| ControllerUnpublish | `unmake-available` | the attachment turns `INACTIVE` |
| ControllerExpand | volume definition modify | 6.2, 6.3 |
| DeleteVolume | truncate with `delete_empty_resource_definition` | attachments are removed as their nodes confirm, then the LV |
| CreateSnapshot | snapshot create | refused: the pool reports no snapshot support |
| GetCapacity | pool view | one number per space |

The wire shows each attachment as an ordinary storage-only replica with its pool, without `DISKLESS`, with `INACTIVE` when it is not attached.

### 10.2 Refusals that change

| Today | After |
|---|---|
| `refuseAutoplaceMultiPlaceWithoutReplication`: `place_count > 1` without DRBD is refused (`pkg/rest/autoplace.go:472-490`) | still refused on local pools. On pools of the two shared kinds it places that many attachments on different nodes of one space, the first active, over one LV. The `TODO(shared-lun)` goes; no `--shared-lun` flag is added, the pool kind says it |
| placer: pools with one `sharedSpaceID` are anti-affine (`pkg/placer/placer.go:772-780`) | unchanged for `LVM` and the other old kinds. For the shared kinds it is inverted: all attachments of a definition are in one space |
| `requireDRBDForDualPrimary`: no DRBD, no dual primary (`pkg/rest/live_migrate.go:206-222`) | passes when the definition's attachments are in a shared pool: thick from PR 2, thin from PR 4. `TestMakeAvailableDualPrimaryNeedsDRBD` keeps pinning the refusal for a local pool |
| `ContainsReplicationLayer` with its `TODO(shared-lun)` (`pkg/api/v1/layer_stack.go:99-108`) | stays "DRBD only": a shared pool does not replicate, and the callers (tiebreakers, quorum) are right to skip it. The TODO goes; a separate predicate answers "is this a shared pool kind" |
| `make-available` creates a `DISKLESS` replica (`pkg/rest/autoplace.go:2814-2830`) | on a shared pool it creates an attachment with the node's pool, or refuses when the node has none |
| known-deltas row 113, `MISSING_FEATURE`, permanent | rewritten: served for thick; for thin a dated row until PR 4. What upstream answers in each row of the table in 8.1 has not been compared against an oracle (E8), so the row says "served, not compared" instead of claiming parity |
| `docs/linstor-csi-compatibility.md` "Not served", `docs/live-migration.md` last paragraph | updated with the PR that changes the behaviour |

**Decision (D25): `place_count > 1` on a shared pool means more attachment points, not more copies.** It is the only reading that keeps the call from being an error, and it is what makes `allowRemoteVolumeAccess: "false"` usable (10.4).

### 10.3 Existing paths that would destroy data, and what closes each

The satellite gets a separate provider for the shared kinds that can activate, refresh and deactivate, and that has no code to create or remove an LV. The coordinator's code is the only caller of `lvcreate` and `lvremove` on a shared VG. Most rows below follow from that; the REST refusals are there so that the operator gets an answer instead of a silent no-op.

| # | Hazard today | Closed by |
|---|---|---|
| 1 | toggling a replica to diskless deletes its volume: on a shared VG, the only copy (`pkg/satellite/reconciler.go:2154-2183`) | `toggle-disk` is refused for shared pools; the shared provider's delete is a deactivation |
| 2 | deleting a replica deletes the volume when the replica names a pool (`pkg/satellite/reconciler.go:1125-1153`) | the same provider; the LV goes only with its `SharedVolume` (D12) |
| 3 | auto-diskful turns an in-use diskless replica into a second LV (`internal/controller/resource_controller.go:509-550`, `auto_diskful_controller.go:308-346`) | no diskless replicas exist on shared pools; both paths skip definitions in shared pools, and pick no shared pool as a target |
| 4 | thick create wipes and renames per node, so two satellites race on one VG (`pkg/storage/lvm/lvm_thick.go:78-131`) | one creator (rule 1) |
| 5 | nothing controls activation; the host may activate everything | `--setautoactivation n`, explicit activation per attachment, the filter of D8 |
| 6 | `ps cdp` from each node re-initialises the LUN with `--force` (`pkg/satellite/attach.go:486-504`) | the claim of 4.3, no `--force`, refusal on any signature. Device discovery already hides a device that carries a signature |
| 7 | the stand's host filter hides `/dev/dm-*`, so a multipath LUN is invisible to the host | the satellite uses its own per-command filter, not the host's; multipath itself is a follow-up (D8) |
| 8 | the CLI's `query-size-info` and the placer count a space once per node | 4.4 |
| 9 | `external_locking` is dropped silently | D6 |
| 10 | no fencing for storage-only writers | section 9 |
| 11 | the node-lost cascade removes the last replica and, with it, would remove the data | D12 |
| 12 | a snapshot of a storage-only volume uses `lvcreate --snapshot` | refused: `supports_snapshots: false` (D16) |

Each row gets a test that fails when its guard is reverted (section 14).

### 10.4 Topology

With the default `allowRemoteVolumeAccess` linstor-csi reports the volume as accessible everywhere, and an attach on a node outside the space is refused by `make-available` with a message naming the space. That is correct when every node sees the LUN. In a cluster where only some do, the scheduler has to know.

**Decision (D26): nothing in the first PR beyond the refusal; then a node property per space.** Two ways work without touching the driver. `placementCount` equal to the number of nodes of the space with `allowRemoteVolumeAccess: "false"`: static, and wrong after a node is added. Or `allowRemoteVolumeAccess` with `fromSame` on a topology key shared by the nodes of the space: the driver builds its topology from node properties under its property namespace, so blockstor can publish one per space on each node that has a pool of it. The second is the follow-up; until then the operator labels the nodes.

## 11. Migrations

**CRDs.** Two new kinds, `SharedSpace` and `SharedVolume`; two values added to the `providerKind` enum of `StoragePool` with a CEL rule that they require an immutable `sharedSpaceID`; an optional `status.shared` on `Resource`. All additive, `v1alpha1` stays. RBAC: satellites get read on both new kinds and status write; `get` on the one migration Secret from PR 4.

**Existing clusters.** A pool with kind `LVM` and a `sharedSpaceID` keeps today's meaning, an anti-affinity label, and is never converted. Nothing changes for a cluster without pools of the new kinds: no Lease is created, no new process runs, the QSD DaemonSet is not part of the default install until thin pools are used. A satellite older than PR 1 does not know the new kinds, so a shared pool is created only after every satellite is upgraded; the create call checks the kind against what the node's satellite registered support for and refuses otherwise.

**The LINSTOR converter.** `linstor-migrate` does not read LINSTOR's shared space name today. **Decision (D27):** a LINSTOR pool with one is skipped together with the replicas in it, and reported. Adopting it would need the VG to match section 4.3 (autoactivation off) and LINSTOR's activation state to be mapped, and no such cluster is known to exist. The runbook in `docs/linstor-migration.md` gets the line.

## 12. Plan

| PR | Content | Ships end to end | Gated by |
|---|---|---|---|
| 1 `feat(shared): shared thick LVM pools` | This document. `SharedSpace`, `SharedVolume`, the two kinds, `status.shared`. The coordinator: Lease, create, extend, delete, sequence check. The attach provider. Pool creation through all three doors. Single attach through `make-available`, with the gate of 9.2. Capacity (4.4). Every guard of 10.3. Refusal of LUKS, DRBD, snapshots, thin kind | a thick RWO or RWX volume created, attached, resized, moved between nodes and deleted through linstor-csi; coordinator failover | E2, E3, E7 |
| 2 `feat(shared): live migration of thick volumes` | The dual-primary rows of 8.1 for thick; rows 113 and the two docs | KubeVirt live migration on a thick volume | PR 1 |
| 3 `feat(shared): thin qcow2 volumes over VDUSE` | The QSD image, DaemonSet and supervisor. The thin kind: qcow2 create, attach and detach (7.3), growth and suspend (6.3, 6.4), virtual resize, crash recovery (7.4). Dual primary on thin refused | a thin RWO volume through linstor-csi; a daemon killed under load | E1, E5, E6 |
| 4 `feat(shared): live migration of thin volumes` | Forwarding and handover (8.3), the key Secret | KubeVirt live migration on a thin volume | E4 |
| 5 `feat(shared): snapshots and clones of thin volumes` | qcow2 chains; its own design section first | CSI snapshot, restore, clone | PR 3 |
| 6 `feat(shared): SCSI-3 persistent reservation fencing` | 9.3 | automatic failover from a dead node on a LUN with reservations | an iSCSI LUN on the stand |
| later | LUKS on shared pools; the topology property (D26); a copy of the VG metadata in the API; multipath; thick clone | | |

**Decision (D28): thick first, and the first PR has no QEMU in it.** PR 1 contains every decision about ownership, coordination and fencing, which is where a mistake loses data, and none of the new runtime. PRs 1 and 2 close the first half of the "Shared-LUN provisioning" roadmap item, PR 3 the second half and the "VDUSE backend" item. PR 1 is large; it splits naturally into commits along its rows, and PR 2 is separate so that single attach can be validated on the stand before a second node is allowed in.

## 13. What is not verified

Nothing in this document has been run. The table says what each claim rests on. An experiment is a throwaway run on the stand before the PR it gates; its result is recorded here.

| # | Question | Rests on | If the answer is no |
|---|---|---|---|
| E1 | Does the image's `qemu-storage-daemon` have `vduse-blk`; can `vdpa dev add` run in the pod; does a restarted daemon, with the same or a different graph, reattach to a device that is bound and under I/O; what happens to a control message during the gap | source reading of QEMU and the kernel | build QEMU for the image; for a failed reattach, replace the disk under the suspended device-mapper device instead, and accept errors for requests in flight at a crash |
| E2 | Do `lvchange -ay`, `-an`, `--refresh` work with `metadata_read_only=1` | lvm.conf documentation | drop the setting (D11) |
| E3 | After a Talos reboot is nothing of the shared VG active; does the host leave guest VGs on exported disks and LVs alone with the filter of 7.5 | Talos source, lvmautoactivation(7) | the filter needs another discriminator, or guest VGs are a documented limitation |
| E4 | The handover of 8.3 under a real KubeVirt migration: does the target QEMU stay silent until switchover, how long is the pause, does anything time out | QEMU migration design; inference | thin volumes do not live-migrate |
| E5 | The extension round trip under the highest write rate the LUN gives; coordinator failover time | assumption | change the defaults of D10 and D14 |
| E6 | Memory and CPU of one daemon | none | sizing only |
| E7 | LVM command time and metadata use at 1000 and 5000 LVs with a 64 MiB metadata area | assumption | change D7 before the first VG is created; it cannot be changed after |
| E8 | What LINSTOR answers to `make-available` and `unmake-available` on a shared pool, and what its replicas look like on the wire | golinstor comments only | record the differences in the known-deltas file |

Also not verified: that a blockstor satellite can run next to a `linstor-satellite` on one node without touching DRBD resources and volume groups it has no object for (section 14, the stand); whether KubeVirt resumes a VM it paused on an I/O error, which 6.4 is designed not to depend on; the exact name of the distribution package that ships `qemu-storage-daemon`; that the python client's `physical-storage create-device-pool` can send `shared_space` (golinstor's struct has it).

## 14. Tests

**L1 unit**

- Coordinator, with `storage.FakeExec`: the exact command lines of create (raw and qcow2), extend and delete; no `--force` and no `--activate y` anywhere; `--setautoactivation n` on `vgcreate`; a device with a signature is refused; a leftover with the creating tag is cleaned; a sequence number that differs stops every write; a command is not started with less than its timeout left on the Lease; nothing runs without the Lease.
- Attach provider: only `lvchange` and reports are ever issued; delete and diskless-toggle deactivate and do not remove; the filter is an accept-list built from PV UUIDs; an LV found active without permission is wiped, not closed.
- Thin: threshold arithmetic at the boundaries (volume smaller than a step, at the cap, request rounding); the QMP sequences of attach, detach, extend, virtual resize against a fake QMP server; suspend below the margin and resume after refresh; kill instead of close on a stale epoch.
- REST: every row of the table in 8.1, for thick and thin; the wire mapping of 4.2; `external_locking: true` refused; LUKS, DRBD, mixed pools, `toggle-disk`, snapshot refused on shared pools; `ps cdp` with `shared_space` claims once under two racing requests.
- Placer and capacity: inverted affinity for the shared kinds and unchanged anti-affinity for `LVM` with a `sharedSpaceID`; per-space reservation; the CLI's `query-size-info` counts a space once.
- Store suite (`pkg/store/storetest`): round trip of the new kinds and fields on both stores; immutability of `vgUUID`, `format`, `sharedSpaceID`; `physicalSizeKib` never decreases.
- Guards: one test per row of 10.3, and each is checked to fail with its guard reverted, as the repository does for refusals.

**Envtest integration** (`tests/integration`, build tag `integration`), with the mock satellite extended to play coordinator and attachments:

- two satellites race for the Lease and one coordinates; the holder is stopped and the other takes over after the delay;
- create through REST yields one `SharedVolume` and one LV command set, with three nodes registered;
- the node-lost cascade on the only attachment leaves the `SharedVolume`, and a later `make-available` attaches without a create;
- delete waits for an attachment on an offline node and proceeds on the taint and on `node lost`;
- a new replay next to `linstor_csi_v113_test.go`: linstor-csi's calls for an RWX block volume on a shared pool through golinstor, in its order: create, publish on A, publish on B with the volume in use on A, unpublish A, expand, delete; and the same with A offline, where the second publish must fail until A is fenced;
- the thin handover as a state machine over the objects: each step happens only on the confirmation before it, and killing either side at each step never leaves two writers.

**L2 golden.** `sp l`, `r l` and `v l` responses for a shared pool with one active and one inactive attachment.

**e2e** (`tests/e2e`, on the QEMU stand). The stand gains a disk shared by all VMs: `stand/up.sh` gives every VM its own disks today (`:197-205`), so the shared one is an image attached to each VM with sharing enabled, or an iSCSI target on the host with the `siderolabs/iscsi-tools` extension; which one `talosctl cluster create qemu` allows is to be found out with PR 1.

- `shared-lvm-lifecycle.sh`: `ps cdp` on one node, `sp c` on the others, create, write, checksum, move to another node, read back, resize, delete; no LV and no mapping left on any node.
- `shared-lvm-init-once.sh`: `ps cdp` from a second node does not touch the LUN; data written before is intact.
- `shared-lvm-coordinator-failover.sh`: kill the coordinator's satellite, then its node, during a create loop; every volume is created exactly once.
- `shared-lvm-node-reboot.sh`: after a reboot no LV of the VG is active before the satellite attaches one.
- `shared-lvm-fence.sh`: partition a node with a mounted volume; the attach elsewhere is refused; taint; it succeeds; heal; the old node's mapping is wiped.
- `shared-thin-growth.sh`: write a thin volume to its cap at full speed with no I/O error; the same with the coordinator killed mid-way; the same with the API server stopped, where the writer must pause and then continue.
- `shared-thin-qsd-crash.sh`: SIGKILL the daemon and restart the QSD pod under `fio --verify`.
- `shared-thin-migrate.sh` (PR 4): attach on two nodes, write through both ends, hand over, verify; kill the source at each step.
- A replay file `tests/operator-harness/replay/shared-lvm-lifecycle.yaml` with `replica_count`, `vd_size_kib`, `resource_absent`, `rd_absent` and the `no_orphans` invariant, and a cli-matrix cell for `sp c --shared-space`, `r activate`, `r deactivate`.

**The OCI stand.** Three Talos v1.14.2 nodes, kernel 6.18, with LINSTOR installed as the storage backend and in use.

- One block volume attached to all three instances as shareable read/write. Paravirtualized for PRs 1 to 5, which needs no extension on the nodes; iSCSI with reservations enabled for PR 6.
- Talos machine configuration: modules `vduse` and `virtio_vdpa`, and the host LVM filter of 7.5.
- **Decision (D29): blockstor is installed next to LINSTOR, not in place of it.** Its own namespace, its own API service, satellites on the three nodes with only the shared pool registered. The stand's volumes stay with LINSTOR. Before the satellites start, it must be confirmed that a blockstor satellite leaves alone DRBD resources and volume groups it has no object for (section 13); if it does not, that is fixed first or the test moves to a cluster without LINSTOR.
- Stage one, without CSI: the lifecycle, failover, reboot, fence and thin scenarios above, driven through the `linstor` client pointed at blockstor's API, with privileged pods using the devices.
- Stage two, with KubeVirt: live migration of a VM on a thick and on a thin volume, under I/O with verification in the guest. This needs a CSI driver that talks to blockstor, and linstor-csi's driver name is a constant (`pkg/linstor/const.go:27`), so a second instance cannot be registered next to the first.

**Needs owner (N3): the stand.** The shareable volume costs money. Stage two needs either a build of linstor-csi with another driver name deployed as a second driver for the test only, or the stand's backend switched from LINSTOR to blockstor with the migration tool. The first is the smaller intervention.

A PR's Testing section names which of these ran and on which pre-release, as `CLAUDE.md` asks.

## 15. Decisions

| # | Question | Decision |
|---|---|---|
| D1 | Channel between nodes | The Kubernetes API; no on-disk mailbox |
| D2 | How a shared pool is told apart | Two new provider kinds, not `LVM` plus `sharedSpaceID` |
| D3 | Thick or thin | A pool kind each, over one VG, one shared space id |
| D4 | Where the LUN's identity and policy live | A cluster-scoped `SharedSpace` |
| D5 | Kind on the wire | `LVM` and `LVM_THIN` with `shared_space` |
| D6 | `external_locking: true` | Refused |
| D7 | VG parameters | Autoactivation off, 4 MiB extents, 64 MiB metadata in two copies |
| D8 | Device filter | Accept-list from PV UUIDs, hints off, single path first |
| D9 | Who writes VG metadata | The satellite holding a Lease per space; not lvmlockd, not sanlock, not the controller |
| D10 | Lease timings | 30 s, 20 s, 4 s; 8 s per command; 30 s takeover delay |
| D11 | LVM-level guard on other nodes | `metadata_read_only=1` if E2 allows |
| D12 | Lifetime of the LV | Its own `SharedVolume`; removed by explicit deletes only, never by the node-lost cascade |
| D13 | Shape of replicas | Symmetric attachments with the pool set; `INACTIVE` is the permission bit |
| D14 | Thin size policy | Start at one step, extend by 4 GiB below 2 GiB free, cap at the measured full size |
| D15 | LV full before the extension | Suspend the device; no I/O error |
| D16 | Snapshots and clones | None at first; qcow2 chains in PR 5; no LVM snapshots |
| D17 | Storage daemon granularity | One process per attached thin volume |
| D18 | Where the daemons run | Their own DaemonSet with a supervisor |
| D19 | The consumer's device for thin | `dm-linear` over the VDUSE disk |
| D20 | How many nodes may be active | One; two for a prepared migration |
| D21 | Thin live migration | Forward through the source's daemon, hand over after it lets go |
| D22 | Unreachable node with an attachment | Blocks until fenced; four kinds of evidence |
| D23 | Deactivation | Close when asked, kill when overruled |
| D24 | Self-fencing on API loss | No |
| D25 | `place_count > 1` on a shared pool | More attachment points over one LV |
| D26 | Topology | Refusal first; a node property per space later |
| D27 | LINSTOR converter | Shared pools are skipped and reported |
| D28 | Order of work | Thick first; no QEMU in PR 1 |
| D29 | The OCI stand | blockstor next to LINSTOR |

**Needs owner**

| # | Question | Proposed |
|---|---|---|
| N1 | Does `LVM` or `LVM_THIN` with `shared_space` on the create call map to the new kinds (section 4.3) | Yes; otherwise the `linstor` client cannot create a shared pool |
| N2 | Is "no failover from an unreachable node until it is fenced" the default (section 9.2) | Yes, with no opt-out in this design |
| N3 | The stand: a paid shareable volume, and how a CSI driver reaches blockstor there (section 14) | Paravirtualized shareable volume; a renamed linstor-csi build as a second driver |
| N4 | New API surface: the kinds `SharedSpace` and `SharedVolume`, the values `SHARED_LVM` and `SHARED_LVM_THIN`, `Resource.status.shared` | As written in sections 4.1, 5.3 and 6.1 |
