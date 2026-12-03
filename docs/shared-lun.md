# Shared-LUN storage pools: thick LVM, thin qcow2-on-LVM, VDUSE export

Status: design, nothing implemented; revised after three review rounds (verdict: ready to implement) and after a first set of measurements on a three-node stand (Talos v1.14.2, kernel 6.18.54, Debian trixie `qemu-storage-daemon` 10.0.13), which section 13 lists. Written against `cozystack/blockstor` `main` at `5c103c92f` (v0.4.1), `piraeusdatastore/linstor-csi` master at `ca89b950`, golinstor v0.65.4, `oVirt/vdsm` master at `c615b104d`, QEMU, Linux and lvm2 sources as of 2026-12-03, and Talos v1.14.2 with kernel 6.18. vdsm and the LINSTOR sources are GPL and were read for behaviour only.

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

What it does not give: redundancy. The LUN is a single point of failure and its durability is the SAN's business. Snapshots and clones are a follow-up (section 6.6).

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
- **Topology.** A volume's accessible topology is built from the nodes that hold a replica without the `DISKLESS` flag (`pkg/linstor/highlevelclient/high_level_client.go:85-125`, `pkg/linstor/util/util.go:34-57`); `INACTIVE` does not take a node out of that set. `allowRemoteVolumeAccess` widens it, and its default depends on the stack: "anywhere" with DRBD or NVMe, "this node only" without them (`pkg/volume/parameter.go:319-324`, `pkg/volume/remoteaccess.go:117-118`). A `storage`-only volume is pinned to one node unless the StorageClass says otherwise; section 10.4 deals with it.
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
| When the daemon dies the kernel device stays and I/O waits in the virtqueue with no timeout. A daemon started with the same `name` reattaches if `$TMPDIR/vduse-blk-<name>` survived | Linux `drivers/vdpa/vdpa_user/vduse_dev.c`, QEMU `subprojects/libvduse/libvduse.c`; confirmed on the stand (7.4) |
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

Five rules carry the whole design. Each later section applies them.

1. **One metadata writer.** Commands that change VG metadata (`lvcreate`, `lvextend`, `lvremove`, `lvrename`, `lvchange --addtag`) run only in the satellite that holds the Lease of the shared space. All other satellites run `lvchange -ay`, `-an` and `--refresh` on the LVs they attach, and read-only reports.
2. **No extent is freed while a node may still map it.** A node that activated an LV keeps a device-mapper table pointing at its extents until it deactivates. LVM without a lock manager cannot see that from another node. If the coordinator removed the LV and gave the extents to a new volume, the stale node would write into someone else's data. So an LV is removed only after every node that was allowed to activate it has confirmed deactivation or has been fenced. That includes the coordinator itself, which maps a new LV briefly to initialise it.
3. **One qcow2 writer.** A qcow2 image is open in exactly one `qemu-storage-daemon` at any moment. The right to open it is a token in the API that moves only after the previous holder confirmed it closed the image, or was fenced.
4. **Unknown means alive.** A node that stopped reporting is assumed to still hold its mappings and still write, until something that can know says otherwise. This holds for a coordinator that stopped renewing its Lease as much as for a node with an attachment.
5. **A confirmation names what it confirms, and intent is recorded before the act.** Permission to map a volume lives in one object and carries an epoch. A node writes down that it is about to map before it maps, and its report that it let go names the epoch it answers. A stale report can delay a decision and cannot justify one.

A volume's data belongs to the shared space, not to a node. A `Resource` in a shared pool is therefore an **attachment**: one node's place at the volume and its report about it. All attachments of a definition are equal; there is no owner replica and no diskless one.

| Object | Scope | Written by | Holds |
|---|---|---|---|
| `SharedSpace` (new) | one per LUN | REST and controller: spec. Coordinator: status | VG identity, capacity, thin policy, coordinator status |
| Lease `blockstor-shared-<id>` | one per LUN | satellites, through leader election | who the coordinator is |
| `StoragePool`, kinds `SHARED_LVM` and `SHARED_LVM_THIN` (new kinds) | one per node and pool name | as today | the wire rows LINSTOR clients list |
| `SharedVolume` (new) | one per LV | REST and controller: spec. Coordinator: status | format, sizes, and who may map the LV (`spec.attach`) |
| `Resource` | one per node and definition | REST and controller: spec. That node's satellite: status | the wire row for the node, and the node's confirmation |

Every field has one component that sets it. Two status fields are also cleared by a second one: `SharedSpace.status.coordinator.node` and `SharedVolume.status.creatingNode` are set by the coordinator that is about to act, and cleared either by that same node or by the controller when it acts on fence evidence about that node (9.2). The controller never sets them and a coordinator never clears another node's, so the two writers cannot disagree about a value; status writes go through server-side apply with separate field managers, as the existing satellite and controller writes do (`docs/architecture.md`). Clearing a field that another manager set is not done by leaving it out of an apply, which removes nothing while the other manager owns it: the controller's fence write is a forced apply of exactly these two fields with their empty value, which takes ownership; the coordinator's next apply sets them again by force as well. The channel between nodes is the Kubernetes API.

**Decision (D1): the inter-node channel is the Kubernetes API, not an on-disk mailbox.** vdsm passes extension requests through two LVs on the LUN because its hosts have no other common store. blockstor's satellites already read their intent from CRs and report through status (`docs/architecture.md`). A mailbox would add a second protocol and would not remove the dependency on the API, since the Lease lives there. Cost: with the API server unreachable nothing is created, extended or attached. Running volumes keep working; a thin volume that runs out of its allocated space waits (section 6.4).

## 4. The pool

### 4.1 Objects

```yaml
apiVersion: blockstor.org/v1alpha1
kind: SharedSpace                  # new, cluster-scoped
metadata:
  name: san-a                      # the shared space id: wire shared_space and free_space_mgr_name;
                                   # at most 63 characters and valid as the name part of a label key (CEL), since it becomes a topology key (10.4)
spec:
  vgName: san_a
  fencing: Manual                  # Manual | ScsiPR (section 9.3)
  thick:
    zeroOnCreate: false            # N6, section 5.3
  thin:                            # defaults; section 6.3
    extendStepMiB: 4096
    extendBelowMiB: 2048
    suspendBelowMiB: 1024
status:
  vgUUID: Hk3s0V-...               # set once, immutable (CEL)
  pvUUIDs: ["Jx2bQa-..."]          # set once per PV
  extentSizeKib: 4096
  vgSeqno: 412                     # after the coordinator's last write
  vgMetadataSHA256: 9f2c...        # of the VG's metadata text after that write (5.2)
  totalCapacity: 1073741824        # KiB
  freeCapacity: 805306368
  coordinator: {node: node-a, since: "2026-12-03T10:00:00Z"}   # may have a metadata command in progress (5.2)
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
| `supports_snapshots` | `false` | `false` until the snapshot follow-up |

**Decision (D5): LINSTOR clients see `LVM` and `LVM_THIN`.** golinstor and the python client know a fixed set of kinds, the python `sp create` has one subcommand per kind, and a pool with `shared_space` is how LINSTOR itself presents shared storage. A new kind string on the wire would have to be taught to every client. `kubectl` and the `blockstor` CLI show the real kind.

**Decision (D6): `external_locking: true` is refused with 400.** The flag tells LINSTOR that something outside it (cLVM, lvmlockd) arbitrates. Here blockstor arbitrates and nothing external exists. Today the flag is dropped silently; accepting it would promise a mode that is not there. `tests/scenarios/out-of-scope.md:124-130`, which still describes a 501 for `--shared-space`, is corrected with it.

### 4.3 Creating the pool

There are three doors, and only the first one ever writes to the LUN.

**`ps cdp` initialises the LUN, once.** `linstor physical-storage create-device-pool lvm <node> <device> --pool-name <vg> --storage-pool <pool>` with `shared_space` in the body (the field golinstor already has, `client/physicalstorage.go:30-32`; the request struct in `pkg/rest/physical_storage.go:96-138` gains it). The handler creates the `SharedSpace` first, with the one node allowed to initialise it recorded in an annotation. Creation of that object is the claim: a second request for the same id gets `AlreadyExists`, initialises nothing, and only registers a pool. The handler also generates the PV's UUID and records it in the object before anything touches the disk. This door takes `lvm` or `lvmthin` with exactly one device and maps them to `SHARED_LVM` and `SHARED_LVM_THIN`, as N1 does not need to decide for it; it never stamps the device for the local attach path, whose wipe would destroy a LUN other nodes use. The space id is the object's name, so the doors refuse an id that is not a lowercase DNS-1123 subdomain. The named node's satellite then takes the Lease and runs, without `--force` anywhere:

```
pvcreate --uuid <recorded uuid> --norestorefile --metadatasize 64m --pvmetadatacopies 2 <device>
vgcreate --setautoactivation n --physicalextentsize 4m <vg> <device>
```

It refuses when `blkid -p` or `wipefs -n` finds any signature on the device, with one exception that makes the initialisation resumable: a PV label with exactly the recorded UUID and no VG on it is what a node that died between the two commands left behind, and the satellite continues with `vgcreate`. It then writes `vgUUID` and `pvUUIDs` into the status, which are immutable from then on.

**`sp create` registers a node, and writes nothing to the LUN.** `linstor storage-pool create lvm <node> <pool> <vg> --shared-space <id>`, or `lvmthin` with the bare VG name as the driver pool. The node's satellite must see a VG whose UUID equals `status.vgUUID`; otherwise the pool reports `Faulty` with a `VGMismatch` condition. When no `SharedSpace` with that id exists yet, this door adopts a VG the operator created by hand: the object is created from what the node reads, and adoption is refused unless `vgs -o vg_autoactivation` shows it disabled. The call creates the object with the node named in an annotation, after the check of the node's reported VGs (Bug 135's check, which the first door and a pool of an existing space skip, since their VG may not exist yet), and that node's satellite fills in the UUIDs; it writes nothing to the LUN. The pool is then not initialised by blockstor and the two commands above are the documented way to create it.

**Natively**, `blockstor storage-pool create shared-lvm|shared-lvm-thin <node> <pool> <vg> --shared-space <id>` or `kubectl apply` of the objects in 4.1; same checks as `sp create`.

**Needs owner (N1): `provider_kind: LVM` or `LVM_THIN` with a non-empty `shared_space` on the create call maps to the new kinds.** Without the mapping the unmodified `linstor` client cannot create a shared pool at all. With it, a create call that today yields a local pool carrying an anti-affinity label yields a shared pool. Existing pool CRs are not converted. If the answer is no, shared pools are created only through the native door.

**Decision (D7): VG parameters.** `--setautoactivation n` is mandatory: without it Talos activates every LV of the VG on every node at boot (section 2.3). Extent size 4 MiB, the LVM default, so thick volumes get the size they ask for as on a local `LVM` pool; vdsm's 128 MiB is tuned for its own layout. A 64 MiB metadata area in two copies: the area cannot be grown later and the default of about 1 MiB limits the VG to a few thousand LVs. How many LVs 64 MiB holds in practice, and how slow commands get, is not measured (experiment E7).

**Decision (D8): the device filter is an accept-list resolved from PV UUIDs.** Every LVM command on a shared VG carries `devices { filter=["a|^<dev>$|", "r|.*|"] hints="none" use_devicesfile=0 }`, where `<dev>` is found on each node by reading PV labels and matching `status.pvUUIDs`. It replaces the reject-list of `pkg/storage/lvm/lvm_common.go:84` for these pools only. Reasons: device names differ between nodes and attachment types, so a path cannot be configured once; the exported disks and active LVs may contain a guest's own PVs, which a reject-list would scan; `hints` must be off because other nodes change the VG; and a devices file, where the lvm2 build or the host enables one, takes precedence over `filter`, so it is switched off for these commands. Only single-path devices are supported at first; multipath is a follow-up. Labels are read with `blkid -p` from the node's disks only: device-mapper, DRBD, ZFS, NBD and RAM devices and VDUSE exports are not looked at, since an active LV or an exported disk may carry a guest's copy of the label, and two devices carrying one recorded UUID are refused rather than chosen between.

### 4.4 Capacity

Each node's satellite keeps writing the VG's size and free space into its own pool CR, as for any LVM pool (`pkg/satellite/controllers/storagepool.go:179-252`). That also proves the node sees the VG. N rows therefore carry the same number, and every consumer has to count a space once:

| Consumer | Today | Change |
|---|---|---|
| REST `query-size-info`, the autoplace capacity gate, `advise` | deduplicated (`pkg/rest/query_size_info.go:193-199,295-317`) | the rule the placer places by (`placer.DedupSpaces`): a shared space counts once, only when the group names its pools, and only when it has at least `place_count` member nodes |
| linstor-csi GetCapacity | deduplicated by the driver | none |
| `blockstor rg query-size-info` | counts every row (`internal/cli/definition.go:339-410`) | the same rule as REST |
| placer | scores rows independently; a placement through one node is not seen on the others until their next probe, up to 30 s | reserve per space within a placement pass, and read `SharedSpace.status.freeCapacity` for shared kinds; volumes asked for and not yet created are reserved from it, except the definition's own, so placements before the coordinator's next pass do not count the same extents twice |

A member node is one with the property of D26; a pool on a node without it counts for neither placement nor capacity, so what `query-size-info` reports is what autoplace can use.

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

Leader election uses `client-go/tools/leaderelection` with a `LeaseLock`, already in the dependency tree through controller-runtime. Candidates are the satellites that have a pool of the space and currently see the VG, and, before the space has a VG, the node named to initialise it. The role is sticky and is released on a clean shutdown, so a rolling update of the satellites hands it over in seconds. The Lease is `blockstor-shared-<naming.Key(id)>` in the controller's namespace. client-go's release on cancel is not used, because it hands the Lease back before the coordinator has cleared `coordinator.node`; the coordinator steps down first and then releases the Lease itself, which keeps the order of D30.

### 5.2 What a Lease guarantees and what it does not

It guarantees: among processes that reach the API server and honour their clocks, at most one believes it is the coordinator at a time. A candidate acquires only `leaseDuration` after it last saw a renewal.

It does not guarantee three things, and the design answers each.

- **It says nothing about the LUN.** A holder may have lost its path to the storage. Answer: the coordinator checks before every write that it can read the VG, and steps down when it cannot.
- **It cannot stop a write that is already on its way.** A coordinator that submitted a metadata write, then hung on a stalled path and lost the Lease, may see that write land after the next coordinator has written. This is not a rare tail. A process blocked on a stalled path cannot be killed: the request stays queued, SCSI error handling with retries takes several times the 30 s command timeout, and multipath with `queue_if_no_path` makes it unbounded. sanlock closes this with a watchdog reset; a Lease has nothing equivalent, and no delay chosen in advance covers it.
- **It needs the API server.** No API, no coordinator, no metadata changes. Attached volumes keep running.

**Decision (D30): holding the Lease is necessary to write, and not sufficient: a takeover needs evidence about the previous coordinator.** Rule 4 applies to the coordinator as it does to attachments. `SharedSpace.status.coordinator.node` names the node that may have a metadata command in progress. A coordinator sets it before its first command, and clears it as the last act of a clean step-down, after its last command returned and before it releases the Lease. A satellite that acquires the Lease writes only when the field is empty or names itself. Otherwise the previous coordinator went away without stepping down, and the new one waits until one of these holds:

- the named node is fenced, by the evidence of section 9.2;
- the named node is `ONLINE` and its satellite clears the field itself, having checked that no LVM command touching that VG is alive anywhere on the node. The check is host-wide, over the host PID namespace the satellite already runs in (`hostPID: true` in `stand/blockstor-satellite-daemonset.yaml:144` and in the Cozystack chart, `packages/system/linstor/templates/blockstor-satellite.yaml:213`), and not a look at the satellite's own children: an `lvm` process blocked in the kernel outlives the container that started it. After a reboot it is trivially true.

Until then metadata is frozen: nothing is created, deleted or extended in that space, and thin volumes pause at their margin (6.4). That is the same price D22 sets for attachments, and for the same reason. The alternative, writing after a fixed delay, is listed as **Needs owner (N7)**: it is an explicit exception to rule 4 whose residual risk is "any path stall longer than the delay", which loses or double-allocates LVs.

Two more guards stand behind the evidence, for the case where a fencing statement was false:

- **The command deadline.** The holder keeps its own timer from its last successful renewal, by its monotonic clock, and does not rely on client-go's `renewDeadline`, whose window restarts at each renewal attempt and can run `retryPeriod` longer. A metadata command starts only when at least its timeout remains on that timer.
- **The metadata check.** After every write the coordinator stores the VG's sequence number and a SHA-256 of the VG's metadata text (`vgcfgbackup -f`, the `<vg> { … }` section without the header lines that change per backup) in `SharedSpace.status`. Before the next write it compares the on-disk text with the hash. A sequence number alone is not enough: two writers that both read N and both write N+1 leave equal numbers and different contents. On a difference it stops, sets `MetadataConsistent=False`, and nobody writes until an operator has restored the metadata. A coordinator records the sequence number and hash only while `coordinator.node` names it, so one that was overruled while its command hung does not overwrite its successor's record. The check is still check-then-act; it detects a second writer after the fact and bounds the damage to one command.
- **The metadata copies.** The API holds the hash, not the text: a kind of its own for a copy is more API than the copy is worth, and a ConfigMap would need write access for every satellite to every ConfigMap of the namespace, since RBAC cannot limit writes to names not known in advance. The text is kept where LVM keeps it. The coordinator writes the same `vgcfgbackup` output to a file on its own node, `/var/lib/blockstor/shared/<id>/vg-<seqno>.vg`, after every write and once on taking over after the hash matched, and keeps the last 20. The files do not follow the Lease, so the newest one is on the current coordinator's node and older ones on its predecessors'. The two metadata areas on the PV (`--pvmetadatacopies 2`, 4.3) cover a damaged area; they do not help against a second writer, which writes both.
- **Recovery by hand.** With `MetadataConsistent=False`, the operator finds the file whose hash and sequence number equal `SharedSpace.status` (`sha256sum` over the same section; the condition's message names the node and path of the last one written), checks with `vgcfgrestore --test -f <file> <vg>`, and runs `vgcfgrestore -f <file> <vg>` on the coordinator node. The coordinator re-reads the metadata periodically while the condition is set and clears it itself once the on-disk text matches the recorded hash again; no command is needed for that. An LV that the lost command had created or extended is reconciled afterwards from its `SharedVolume`. With no matching file reachable, as when the coordinator's node is gone together with a corruption, the source is the newest file on any node or the earlier versions that the PV's metadata area still holds, read with `pvck --dump metadata_search` or `pvck --dump metadata_all` on the device (lvm2 2.03.07 and later) and written back with `vgcfgrestore -f`. The host's archive directory (`vgcfgrestore --list`) is not a source to count on: inside the satellite container it does not survive a restart, and a host may have backups turned off; volumes changed after it need `SharedVolume.status.physicalSizeKib` compared by hand, and the operator then records the hash of what was restored in `SharedSpace.status` with `kubectl patch --subresource=status`, which is the statement that this text is now the truth.

**Decision (D10): timings.** `leaseDuration` 30 s, `retryPeriod` 4 s, the holder's own deadline 20 s after its last successful renewal, command timeout 8 s. After a clean handover metadata changes resume in seconds. After a coordinator crash they resume when its node is back or fenced. The numbers are assumptions, to be revisited after experiment E5.

**Decision (D11): non-coordinators run LVM with `global { metadata_read_only=1 }` if it permits activation.** That would make "never writes" a property LVM enforces instead of a rule the code follows. Whether `lvchange -ay`, `-an` and `--refresh` work under it on the image's lvm2 is experiment E2; if not, the rule stays by construction: the attach code path has no metadata-writing command in it.

A read that races the coordinator's write sees either the old or the new metadata, as LVM switches the header last; a command that fails on a checksum is retried.

### 5.3 The coordinator's work

It reconciles the `SharedVolume` objects of its space:

```yaml
apiVersion: blockstor.org/v1alpha1
kind: SharedVolume                 # new, cluster-scoped, owned by the ResourceDefinition
metadata:
  name: pvc-6a1f-00000             # naming.Key(<definition>)-<volume number>
  finalizers: [blockstor.org/shared-volume]
spec:
  sharedSpaceID: san-a
  resourceDefinition: pvc-6a1f     # the name as given on the wire
  volumeNumber: 0
  format: qcow2                    # raw | qcow2; immutable
  virtualSizeKib: 104857600        # what the consumer sees
  physicalSizeKib: 4194304         # floor for the LV size; never decreases (CEL)
  maxPhysicalSizeKib: 104874496    # qcow2: fully allocated size, from qemu-img measure
  attach:                          # who may map the LV; section 6.1
    epoch: 7
    nodes: [node-a]
    writerNode: node-a             # qcow2 only
    releasing: []
    fenced: []
status:
  phase: Ready                     # Creating | Ready | Deleting | Failed
  creatingNode: ""                 # set while the coordinator has the LV mapped for create
  physicalSizeKib: 8388608
  lvUUID: 0aQ9cF-...
  conditions: []
```

The object name is derived with `naming.Key` (`pkg/naming/naming.go:61`), as every CR name is: a definition name is legal on the wire with uppercase letters and `_`.

- **Create.** `lvcreate --activate n` under a temporary name with a creating tag. Write `status.creatingNode` with the coordinator's own node, and only when that write is acknowledged activate the LV locally. Then `wipefs -a` for raw, or `qemu-img create -f qcow2` with the virtual size for qcow2, run by the QSD pod of the coordinator's node (section 7.1) so that QEMU lives in one image. Deactivate, clear `creatingNode`, `lvrename` to `<definition>_<volume number>`, the name every LVM provider uses (`pkg/storage/lvm/lvm_thin.go:69-71`), add tags naming the definition, volume number and format, set `Ready`. The temporary name is the existing thick pattern (`pkg/storage/lvm/lvm_thick.go:78-131`). No node activates an LV before `Ready`.
- **A leftover from an interrupted create** is an LV that is, or may be, mapped on the node in `creatingNode`, with a late `wipefs` or header write possibly still queued there. Rule 2 applies to it. The coordinator removes it only when `creatingNode` is empty, or names itself and it has deactivated the LV, or names another node that is fenced or has come back and cleared the field after deactivating. Until then the leftover stays and the create of that volume waits.
- **Extend.** The target is the larger of `spec.physicalSizeKib` and the largest `requestedPhysicalSizeKib` any attachment reports (section 6.3), capped at `maxPhysicalSizeKib`. `lvextend`, then the status.
- **Delete.** Only when the object is being deleted and rule 2 holds: `attach.nodes` and `attach.releasing` are empty, which they become only by confirmation or fence (6.1). Then `lvremove` and the condition `Removed=True`; the controller removes the finalizer on that condition, so satellites only ever write a `SharedVolume`'s status (section 11).

**Decision (D12): the LV has its own object, and its lifetime is explicit.** If the LV lived and died with the replicas, the node-lost cascade (`pkg/store/cascade.go:231-260`) deleting the last attachment would delete data that is intact on the LUN. So: a `SharedVolume` is created by the controller when the first `Resource` of a definition is placed in a shared pool; it is deleted by the definition's deletion, by truncate, by the deletion of its volume definition, and by an explicit delete of the last `Resource` through REST or the CLI, which is what those calls mean in LINSTOR; it is not deleted by the node-lost cascade, by eviction, or by auto-evict. A definition left without attachments keeps its volume, and the next `resource create` or `make-available` attaches to it. Attaching never wipes.

A thick volume does not zero the extents it gets, as the local thick provider does not (`ResizeZeroFills() == false`, `pkg/storage/lvm/lvm_thick.go:61`): a consumer can read what an earlier volume left there. On a local pool that exposes one node's earlier volumes; on a LUN shared by a multi-tenant cluster it exposes any tenant's. A thin volume cannot leak: unallocated qcow2 clusters read as zeros.

**Needs owner (N6): zeroing thick volumes.** Proposed: `SharedSpace.spec.thick.zeroOnCreate`, default off as on local LVM pools; when on, the coordinator runs `blkdiscard -z` on the new LV during create, while it has it mapped anyway. It makes creating a thick volume as slow as writing it once. Zeroing on delete instead would need a second coordinator-side activation with the same bookkeeping as create.

## 6. Volumes

### 6.1 Attachments and the permission to map

A `Resource` in a shared pool names the pool and never carries `DISKLESS`. It is the row LINSTOR clients see for a node, and it carries that node's confirmation. It does not carry the permission.

**Decision (D31): the permission to map an LV lives in one object, `SharedVolume.spec.attach`, and every confirmation names the epoch it confirms.** The nearer alternative is the `INACTIVE` flag of each `Resource` as the permission and a bare `Inactive` status as the confirmation. It fails in two ways. A status written before an activation is indistinguishable from one written after the matching deactivation, and the controller reads `SharedVolume` and `Resource` through two informers with no ordering between them: it can see its own grant and a stale "not open" together, and grant a second node. And the flag has doors the gate does not stand at: `POST .../resources/{node}/activate` is a plain flag toggle (`pkg/rest/resource_adjust.go:97-141`), the native CLI writes the store directly, and so does `kubectl`.

```yaml
spec:
  attach:
    epoch: 7              # +1 on every change of this struct
    nodes: [node-a]       # may map the LV; at most two
    writerNode: node-a    # qcow2 only: the member of nodes that opens the image
    releasing: []         # [{node, sinceEpoch}]: removed from nodes, not yet confirmed
    fenced: []            # [{node, epoch}]: overruled on fence evidence (9.2)
```

and on each node's `Resource`:

```yaml
status:
  inUse: true                      # open count of the node's device-mapper device
  shared:                          # new
    observedEpoch: 7               # the attach epoch this report was made under
    state: Active                  # Inactive | Activating | Active | Deactivating
    releasedEpoch: 5               # highest epoch at which this node finished letting go
    imageOpenEpoch: 7              # qcow2: the epoch under which this node's daemon has the image open; absent when it has not
    forwardStoppedEpoch: 0         # qcow2 second consumer: set to the epoch at which its forwarding daemon has exited (8.4)
    refreshedSizeKib: 8388608      # LV size this node's mapping reflects
    requestedPhysicalSizeKib: 12582912   # qcow2 writer only: growth request
    forwardEndpoint: ""            # qcow2 writer only, while a migration target reads through it
```

The rules, each enforced where the table says:

| Rule | Enforced by |
|---|---|
| any change of `attach` sets `epoch` to the old value plus one; `nodes` has at most two entries; `writerNode` is empty or a member of `nodes`; `writerNode` changes only when its old value is empty or the old writer leaves `nodes` in the same write; a node that leaves `nodes` enters `releasing` with `sinceEpoch` equal to the new epoch, or `fenced`. The lists carry `maxItems` (`nodes` 2, `releasing` 2, `fenced` 64) so that the rules have a bounded cost | CEL transition rules on `SharedVolume`, so they hold for every writer including `kubectl`; the same checks in `pkg/validate` for clearer errors on the REST and native CLI paths |
| an entry leaves `releasing` only when that node's status shows `releasedEpoch >= sinceEpoch`, or on fence evidence, in which case it moves to `fenced` | the controller; this is the one transition CEL cannot check, because the evidence is in another object. RBAC lets only the controller and the API server write `SharedVolume` specs. A cluster admin who deletes an entry by hand has made a fencing statement |
| raw: a node maps the LV only while it is in `nodes` and `releasing` is empty. qcow2: a node maps the LV and opens the image only while, in addition, `writerNode` is itself; a member of `nodes` that is not the writer only forwards (8.4) and maps nothing | the satellite, on a direct read from the API server, not from its cache, immediately before acting |
| nobody else holds it: in the same direct read the satellite lists the definition's other attachments. It refuses when one that is neither in `nodes` nor in `fenced` reports a state other than `Inactive`, and, for qcow2, when any other attachment not in `fenced`, a member of `nodes` included, reports an `imageOpenEpoch` | the satellite. A node sets `imageOpenEpoch` before it starts a daemon on the image and removes it only after that daemon has exited, so the field never shows less than the truth |
| intent before action, in this order: write `state: Activating` with the epoch (and `imageOpenEpoch` for a writer), wait for the acknowledgement, do the direct read, act. It writes `Inactive` and `releasedEpoch` only after the mapping is gone. All actions on one volume are serialised in a satellite: one transition at a time | the satellite. The API never shows less than the truth: a node that died between the write and the action looks active and is treated as active |
| a status counts only for the epoch it names. A report with an `observedEpoch` older than the question is "not confirmed" | the controller. A stale cache can therefore delay a grant and cannot produce one |

An entry in `fenced` is dropped when its node reports `releasedEpoch` at or after it, or when blockstor's `Node` object of that name (not the Kubernetes Node, whose deletion is not evidence, 9.2) and the node's `Resource` of this definition are both gone, as after the cascade of `node lost`. While the `Resource` exists the entry stays, because the direct read of the next attach would otherwise find a stale `Active` or `imageOpenEpoch` outside `fenced` and refuse. Then: a node that is registered again starts with no place in any volume and no mapping it is allowed to keep (D23).

The `INACTIVE` flag on the wire is derived: the controller sets it on every `Resource` whose node is not in `nodes`, and rewrites it when someone changes it. Satellites do not read it for shared pools. `resource activate` and `resource deactivate` on a shared pool run the logic of `make-available` and `unmake-available` (section 8.1), so there is one gate and every door leads to it.

A definition with several volumes has one `SharedVolume` per LV, and the controller moves them together; each is safe on its own if the controller stops half way.

A `Resource` is created with its node outside `nodes`: inactive. Only `make-available` or `resource activate` maps anything.

**Decision (D32): attachments are born inactive, the first one included.** golinstor's description of LINSTOR suggests its first replica in a shared pool is active. Here that would map the LV at CreateVolume on whatever node autoplace picked, with no consumer there; if that node then died, D22 would block a volume nothing ever used until the node was fenced. What LINSTOR really does is experiment E8, and a difference becomes a known-deltas row.

**Decision (D13): attachments are symmetric replicas with the pool set, not one owner plus diskless clients.** With an owner, deleting or losing the owner's node is a data event and something has to re-home ownership. With diskless clients, linstor-csi's topology excludes exactly the nodes that can reach the data, and three existing paths (diskless toggle, auto-diskful, the diskless delete) treat such a replica as having nothing to lose. An `unmake-available` leaves the `Resource` in place: it costs one small CR per node and definition and avoids deciding which attachment is the last.

**Decision (D38): a shared replica reports its volume as a local STORAGE-only one does.** The volume status carries the device and the applied size and no DRBD disk state, so `linstor r l` shows `Created`, like any STORAGE-only resource, and `Unused` or `InUse` from the LV's open count. Reporting `UpToDate` would claim a replication state there is none of, and tooling that reads it (the `linstor` client, monitoring, linstor-csi's checks) would take an attachment for a DRBD replica. The open count is the one thing kept beyond what a local volume shows, because it is the observed state the gate (6.1) and the user act on.

### 6.2 Thick volumes

The LV is raw and the device is `/dev/<vg>/<definition>_<number>`, the path a local LVM pool reports. Nothing runs between the consumer and the LV. Attach is the intent write of 6.1 followed by `lvchange -ay`; detach is `lvchange -an` once the open count is zero, followed by the release report.

Resize: the controller raises `spec.physicalSizeKib`, the coordinator extends, and every node with the LV active runs `lvchange --refresh` and reports `refreshedSizeKib`. The resize is complete when all active nodes report the new size.

The resize request (`vd set-size`, linstor-csi's ControllerExpandVolume) waits for this the same way it waits for the replicas of a local volume (`pkg/rest/vd_resize_wait.go`): every replica that is not `INACTIVE` and has reported an applied size is awaited until its applied size reaches the target, and a replica reports as applied the size it refreshed its mapping to. In the migration window two replicas are active and both are awaited. A shared replica is STORAGE-only and carries no DRBD connections, so the "cut off from a diskful peer" skip of the DRBD path, which answers early with `WARN_NOT_CONNECTED`, never applies to it. A replica whose node is in no volume's `attach.nodes` is `INACTIVE` and is not awaited; a node still letting go keeps its old mapping until it unmaps, and a node that maps the LV later maps it at its current size. A replica on a node whose satellite is not ONLINE is skipped with `WARN_NOT_CONNECTED` and refreshes when it reconnects, as for a local volume. Pinned by `TestVDGrowWaitsForBothActiveSharedReplicas`.

### 6.3 Thin volumes

The LV holds a qcow2 image created with the defaults measured in section 2.3: 64 KiB clusters, `lazy_refcounts=off`, so the image is consistent after a crash apart from leaked clusters. The storage daemon opens the LV with `cache.direct=on`: nothing of the image lives in a host page cache.

**Decision (D33): every thin export is write-through.** qcow2 keeps updated L2 and refcount entries in the daemon's memory and writes them at a flush or on eviction; `cache.direct=on` does not change that. The `vduse-blk` export advertises `VIRTIO_BLK_F_FLUSH` and its block backend runs with the write cache on unless the export says `writethrough` (`block/export/vduse-blk.c:338`, `block/export/export.c:220-223`). So by default a write the consumer was told is complete can have its cluster mapping only in the daemon's memory. Section 7.4 keeps the kernel device alive across a daemon's death and resubmits only what was in flight; the consumer is told nothing and keeps running. Without write-through that is a power loss the consumer never notices: its next flush succeeds over data that is gone, which a journaling filesystem does not survive. With `writethrough=on` on the `vduse-blk` export, and on the NBD export of 8.4, a completion means the data and the qcow2 metadata for it are on the LUN, and a daemon's death loses nothing that was acknowledged.

This was measured on the stand, with a qcow2 on a file instead of an LV. With the daemon's defaults (`cache.direct=off`, no write-through), 32 MiB were written with O_DIRECT and acknowledged, the daemon was killed with SIGKILL and restarted: the last 8 MiB read back different, and `qemu-img check` reported no error, because the image is consistent and the allocations simply never happened. With `cache.direct=on` and `writethrough=on`, three rounds of 64 MiB, kill and restart lost nothing. Three rounds are a result, not a proof; the e2e scenario of section 14 repeats it on an LV. Both options are therefore the default and are not configurable.

The cost is a flush after every write. On a SAN with a non-volatile cache that should be cheap; it has not been measured, and experiment E5 does it with `fio` against the same volume in write-back mode. The alternative keeps the write cache and treats a daemon's death as what it then is: the satellite replaces the `dm-linear` table with the error target, the consumer sees I/O errors and restarts, and the transparent reattach of 7.4 is not used. That is the fallback if write-through proves too slow; it is not offered as a per-volume choice, because the wrong choice is silent corruption.

**Decision (D14): size policy.** Per shared space, in `spec.thin`:

| Parameter | Default | Meaning |
|---|---|---|
| initial size | `min(maxPhysicalSizeKib, extendStepMiB)` | a volume smaller than one step is fully allocated from the start and never grows |
| `extendBelowMiB` | 2048 | the writer asks for an extension when less than this is free above the highest written offset |
| `extendStepMiB` | 4096 | the request is `highest offset + extendBelowMiB + extendStepMiB`, rounded up to an extent |
| `maxPhysicalSizeKib` | `fully-allocated` from `qemu-img measure`, plus one extent | at this size the LV can hold every cluster; it never needs to grow again |
| `suspendBelowMiB` | 1024 | below this the device is suspended until the extension arrives (6.4) |

vdsm caps at 1.1 times the virtual size to leave room for internal snapshots and bitmaps; neither is used here, and the measured overhead is 0.016 %. The step and thresholds are larger than they would need to be with a VM-level pause; they are assumptions until experiment E5 measures the extension round trip under load.

**Growth.** The writer's satellite sets `block-set-write-threshold` on the protocol node (the LV) at `LV size - extendBelowMiB` and re-arms it after every extension. A 2 s poll of the highest written offset stands behind the event, as in vdsm. On the event it writes `requestedPhysicalSizeKib` into its `Resource` status. The coordinator extends and reports. The writer's satellite sees the new `status.physicalSizeKib`, runs `lvchange --refresh`, and re-arms. QEMU needs no call to see a larger LV. The event itself was seen on the stand: with the threshold at 100 MiB on the protocol node, a write at 200 MiB produced `BLOCK_WRITE_THRESHOLD` with `amount-exceeded`. Only the writer has the LV mapped (section 8.4), so there is one node to refresh and no ordering between nodes to get wrong.

**Virtual resize.** On the writer node, QMP `block_resize` on the qcow2 node; the export announces the new capacity (measured: the host disk showed the new size at once) and the device-mapper table above it is reloaded with the new length. A thin volume that is attached nowhere is resized by the next node that opens it, which compares the image's virtual size with `spec.virtualSizeKib`. Shrinking is refused, as everywhere in blockstor.

### 6.4 When the LV is full

In vdsm a late extension pauses the VM. A storage daemon has no VM to pause: the write fails and the consumer gets an I/O error (section 2.3). A filesystem on that device goes read-only; a KubeVirt VM is paused by its own error policy and stays paused until someone resumes it.

**Decision (D15): suspend the device instead of failing the write.** A thin volume is presented to the consumer through a `dm-linear` device stacked on the VDUSE disk (section 7.3). When the free space above the highest written offset falls below `suspendBelowMiB` and no extension has arrived, the satellite runs `dmsetup suspend --nolockfs` on it: new I/O queues in the kernel, without error and without timeout, and the requests already in flight complete into the remaining space. After the refresh it resumes. To the consumer this is a pause, which is what vdsm gives a VM.

The device is suspended for two independent reasons, this one and the handover of 8.4, and they can overlap. The satellite keeps a set of reasons per device, suspends when the set becomes non-empty and resumes only when it is empty again. Otherwise a growth refresh during a handover, or the end of a handover while the margin is still short, would resume too early.

The flags matter. Without `--nolockfs` a suspend first freezes a filesystem mounted on the device, and the freeze writes back its dirty pages: an amount bounded by the page cache, not by anything this design controls, sent into exactly the space that is running out. With `--nolockfs` nothing is written back; whatever the consumer submits after the call queues above the suspended device. `--noflush` is not used: it only matters for targets that queue internally, and the suspend should wait for the requests already below it. What can still reach the LV after the call is therefore what was in flight below the device at that moment, at most queues times queue depth times the largest request; `suspendBelowMiB` must exceed it, and the default assumes 4 queues of 256 requests of 1 MiB. Experiment E9 checks both statements under a mounted filesystem.

Alternatives: a throttle filter in the QEMU graph that slows writes as space runs out, which keeps reads flowing but depends on runtime control of a throttle group in the storage daemon, unverified; relying on the margin alone, which turns a slow coordinator failover into I/O errors. If the satellite itself is down when the space runs out, nothing suspends and the consumer does get the error: the margin is the only protection then, and it is one more reason the thresholds are generous.

When the VG itself is full the extension fails, the `SharedVolume` gets an `ExtendFailed` condition and an Event, and the device stays suspended until space appears. That is a paused workload, not a corrupted one.

### 6.5 Layers above

`LUKS` on a shared pool and `DRBD` on a shared pool are refused when the definition or the replica is created. A definition that names no layer list, neither itself nor through its group, gets `STORAGE` written onto it when its first replica or an autoplace goes into a shared pool, instead of the `DRBD,STORAGE` default: a StorageClass without `layerList` then works, and only an explicit `DRBD` or `LUKS` is refused. DRBD over one copy of the data replicates nothing. LUKS needs one password per volume shared by all attachments, where blockstor has one per replica (`docs/encryption-keys.md` D4); that is a follow-up. A definition's replicas must all be in pools of one shared space; mixing with local pools is refused.

### 6.6 Snapshots and clones

**Decision (D16): none in this pull request; qcow2 chains as a follow-up; LVM snapshots never.**

- An LVM snapshot of a thick LV puts copy-on-write tables into the kernel of the node that has the origin active. They cannot be loaded consistently on several nodes, and lvmlockd itself forbids shared activation of snapshot origins. Both shared kinds report `supports_snapshots: false`, and the existing refusal for such pools answers CreateSnapshot.
- For thin volumes the target is vdsm's model: a snapshot freezes the current LV as a read-only layer, a new LV with a qcow2 whose backing file is that layer becomes the writable top, and a restore or clone is another top over the same layer. Taken online by the writer's daemon with `blockdev-snapshot`, the switch is atomic. The hard part is LINSTOR's semantics, where a snapshot and a volume are deleted independently: deleting a layer that others are built on means merging it (`block-commit` or `block-stream`), online or offline. That is a follow-up and gets its own section in this document before it is written.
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

What the QSD pod needs: privileged; hostPath `/dev` (for `/dev/vduse/*` and the LVs); hostPath `/run/blockstor/qsd` shared with the satellite, for the sockets, the launch specs and `TMPDIR`; host network, for two reasons: the `vdpa` netlink family is reachable only from the host network namespace (measured: from a pod namespace `vdpa mgmtdev show` fails with "Failed to connect to vdpa Netlink"), and the forwarding of section 8.4 listens on the node's address. `vdpa` is run by the supervisor, in this pod. `TMPDIR` is on `/run` because the reconnect file `vduse-blk-<name>` must survive a pod restart and must not survive a reboot, after which the kernel devices are gone.

### 7.2 Kernel and image

Modules `vdpa`, `vduse` and `virtio_vdpa`, present in the Talos base image from v1.12.0, no extension. They have to come from the machine configuration:

```yaml
machine:
  kernel:
    modules: [{name: vdpa}, {name: vduse}, {name: virtio_vdpa}]
```

A container cannot load them: on Talos `modprobe` from a privileged pod fails with "Operation not permitted" (measured). The patch applies without a reboot (measured with `--mode no-reboot`), and `/dev/vduse/control` appears with the module. The QSD pod checks for the three modules at start and reports a condition naming the machine configuration when one is missing, instead of trying to load it.

A vDPA device binds to whichever bus driver takes it. With `vhost_vdpa` loaded as well, the device bound to `vhost_vdpa` and no disk appeared (measured). So `vhost_vdpa` is not asked for, and the attach does not rely on that: after `vdpa dev add` it writes `virtio_vdpa` into `/sys/bus/vdpa/devices/<name>/driver_override` and, when the device is bound elsewhere, unbinds and binds it. That sequence produced `/dev/vdX` with the image's size on the stand.

Debian trixie's `qemu-system-common` 10.0.13 carries a `qemu-storage-daemon` with the `vduse-blk` export (measured); the QSD image is built from it. The satellite image gains nothing: `dmsetup` comes with lvm2, and `qemu-img` runs in the QSD pod.

### 7.3 Attach and detach

Attach, on the writer node, after the intent write and the direct read of 6.1:

1. `lvchange -ay` on the LV.
2. Start the daemon: `host_device` on the LV (`cache.direct=on`), `qcow2` on top, a `vduse-blk` export named after the volume, writable, `writethrough=on`.
3. `vdpa dev add name <name> mgmtdev vduse`; set `driver_override` to `virtio_vdpa` and rebind if needed (7.2); wait for the disk under `/sys/bus/vdpa/devices/<name>/`.
4. `dmsetup create bs-<definition>_<number>` with one linear target over that disk.
5. Arm the write threshold. Report `devicePath: /dev/mapper/bs-<definition>_<number>` and `state: Active` under the epoch.

Detach is the reverse, and starts only at open count zero: remove the device-mapper device, `vdpa dev del`, QMP `block-export-del`, `quit` (which flushes and closes the image), `lvchange -an`, report `Inactive` and `releasedEpoch`.

**Decision (D19): the consumer's device is a `dm-linear` over the VDUSE disk.** The VDUSE disk appears as `/dev/vdX` with a name that changes between attachments. The device-mapper device gives a stable path without depending on udev rules (the satellite has no udev daemon and already creates nodes itself, `pkg/storage/lvm/lvm_common.go:100`), an open count for `inUse` that a plain virtio disk does not expose, and `suspend` and `resume`, which sections 6.4 and 8.4 rely on. The cost is one remapping layer per request. Reporting `/dev/vdX` or a `by-id` symlink was the alternative; it gives none of the three.

### 7.4 After a crash

When a daemon dies, the kernel device and the device-mapper device stay, and I/O waits. The supervisor starts the daemon again with the same name and `TMPDIR`; it reattaches and the requests that were in flight are submitted again from the reconnect log. This is the upstream design of the export, and it held on the stand on kernel 6.18: after SIGKILL and a restart with the same name and `TMPDIR`, a read issued while no daemon ran completed with success. Not yet run: the same under sustained write load, with a different graph behind the same name (8.4), and across a restart of the whole pod. When the supervisor's pod restarts, the same happens for every daemon of the node.

This is safe only because the export is write-through (D33): everything the consumer was told is complete is on the LUN, and everything else is either resubmitted or was never acknowledged. qcow2 with `lazy_refcounts=off` is consistent after the kill apart from leaked clusters. The test for it has to write without a flush from the consumer's side before the kill and verify afterwards (E10); a verify that only covers data the consumer flushed proves nothing.

A control message from the kernel that no daemon answers within 30 s marks the device broken. Control messages come with driver events, not with ordinary I/O, so a restart that takes longer than 30 s is not by itself fatal; what happens when one does coincide is part of E1.

### 7.5 Host LVM and guest volume groups

An exported disk or an active thick LV may contain a guest's own PV. The host's LVM, and on Talos its automatic activation, would find it and activate the guest's volume group on the host, which keeps the device open and blocks detach. `--setautoactivation n` protects the shared VG, not the guests' VGs. The host therefore needs an LVM `global_filter` that rejects `/dev/mapper/bs-*`, the VDUSE disks and the LVs of the shared VG. The stand already writes the host's `lvm.conf` (`stand/up.sh:156-175`). How to express "VDUSE disks" in a filter when the node's own disks are also `/dev/vd*`, and how Talos 1.14's activation behaves here, is experiment E3. This hazard exists today for storage-only volumes on local LVM pools.

## 8. Attaching on several nodes and live migration

### 8.1 The calls

`make-available` on a node, and `resource activate`, for a definition in a shared pool. "Active elsewhere" means another node is in `attach.nodes`; "in use" is that node's `status.inUse`, the open count of its device, read under the current epoch.

| Situation | Without `auto_manage_dual_primary` | With it (RWX block) |
|---|---|---|
| the node has no pool of the definition's shared space | refused, naming the space; no diskless replica is created | the same |
| no `Resource` on the node yet | one is created with the node's pool of that space | the same |
| nothing active elsewhere, `releasing` empty | this node becomes active | the same |
| active elsewhere, that node online and not in use | a move (8.2) | the same |
| active elsewhere and in use | refused with `FAIL_IN_USE` | a second consumer: both nodes active (8.3, 8.4) |
| two nodes already active | refused with `FAIL_EXISTS_LIVE_MIGRATE` | accepted only as a repeat for one of the two, as for DRBD |
| a node in `nodes` or `releasing` is offline | refused until that node is fenced (section 9) | the same |

The last row is where a shared pool differs from DRBD on purpose: `docs/live-migration.md` counts a replica on an `OFFLINE` node as in use nowhere, because DRBD quorum stops an isolated Primary. Nothing stops an isolated writer on a LUN.

The flag itself is accepted on shared pools from the first stage that attaches anything: linstor-csi sends it on every publish of an RWX block volume (section 2.2), so refusing the flag would refuse every such attach. What is staged is only the "in use elsewhere" row.

The call answers when the node reports a device path under the new epoch, bounded by the 10 s the DRBD path already uses (`docs/live-migration.md`). When the bound runs out, linstor-csi finds no path, fails the publish and retries. A thin attach is four steps (7.3); whether it fits the bound routinely is part of experiment E1.

`unmake-available` and `resource deactivate` on a node: `FAIL_IN_USE` while the device is open, as today. Otherwise the node moves from `nodes` to `releasing`. On an offline node the same write is made and the call succeeds, but the entry stays in `releasing` and keeps blocking; linstor-csi treats both answers as success anyway (section 2.2).

**Decision (D35): what the gate does with a call that cannot be answered at once.** Two situations clear by themselves within seconds: the volume's LV is not created yet (the `SharedVolume` is not `Ready`), and the target is still in `releasing` after its own detach. `make-available` waits both out inside its 10 s bound and only then refuses with `FAIL_IN_USE`, which linstor-csi retries. A report of another node that does not name the current epoch, or that says `Activating` or `Deactivating`, counts as in use: an unknown state is a live one (rule 4), so a stale cache can turn a move into a refusal but never into a grant. A refusal writes nothing. The refusal codes are `FAIL_IN_USE` for "in use", "not fenced yet" and "still letting go", `FAIL_EXISTS_LIVE_MIGRATE` for a third node, `FAIL_INVLD_LAYER_STACK` for a second consumer not served for the format, and `FAIL_INVLD_STOR_POOL_NAME` for a node outside the space (docs/cli-parity-known-deltas.md row 122).

**Decision (D36): the satellite and the controller around a deleted replica.** A replica being deleted is released by the controller like an `unmake-available` (its node leaves `nodes` for `releasing`), and its satellite keeps the replica's finalizer until the node is in no volume's `nodes` and nothing of it is mapped. A replica that is gone counts as released for draining `releasing`, so the finalizer does not have to wait for its own last report to be read. The satellite looks at each shared replica every 5 s, because the open count and the LV size change without any object changing, and sweeps for orphan mappings every 30 s. `fenced` keeps at most 64 entries; the oldest is dropped first when a new one would exceed it.

**Decision (D20): one active node, two only for a second RWX consumer.** For a thin volume a single image writer is rule 3. For a thick volume two idle mappings would do no harm to the data, and the same invariant is kept anyway: one behaviour to test for both formats, and the set that fencing has to reason about stays small.

### 8.2 The transitions

Every change is one write to `spec.attach` that the CEL rules accept, followed by waits on epoch-qualified confirmations. The same table serves raw and qcow2; `writerNode` is empty for raw.

| Transition | The write (epoch always +1) | Who waits for what |
|---|---|---|
| first attach on A | `nodes: [A]`, `writerNode: A` | A maps and reports `Active` |
| detach from A, no successor | `nodes: []`, `writerNode: ""`, `releasing: [A]` | A closes gracefully, unmaps, reports `releasedEpoch`; the controller then empties `releasing` |
| move from idle A to B | `nodes: [B]`, `writerNode: B`, `releasing: [A]`, in one write | A lets go as above. B does nothing until `releasing` is empty, then maps. For raw as well: B waits |
| second consumer on B while A is in use | `nodes: [A, B]`, `writerNode` stays A | raw: B maps at once. qcow2: A starts serving, B starts forwarding (8.4) |
| the second consumer is cancelled | `nodes: [A]`, `releasing: [B]` | B removes its device and reports; A stops serving |
| the first of two lets go (a migration completes) | `nodes: [B]`, `writerNode: B`, `releasing: [A]` | raw: A unmaps and reports. qcow2: the handover of 8.4 |
| attach on B after A was fenced | fence evidence first moves A to `fenced` (9.2); then `nodes: [B]`, `writerNode: B` | B maps; `releasing` is already empty |
| delete | requires `nodes` and `releasing` empty | the coordinator removes the LV |

Nothing here is specific to migration except the row with two nodes. A move and a migration's completion are the same write.

### 8.3 Two consumers of a thick volume

Both nodes map the LV. There is no cache between the consumer and the LUN on either side, so the two devices are the same disk. A resize while two nodes are active is refreshed on both.

**Decision (D34): what two consumers do with the disk is their contract, and the limit of two nodes is the only guard.** blockstor cannot tell a live migration from any other second RWX block consumer: the call is the same. linstor-csi can for DRBD, by looking at KubeVirt's migration objects, and deliberately skips that check for `storage`-only stacks (`pkg/driver/driver.go:856-866`). So the "in use elsewhere" row is also reached by a VM restarted on B while its old virt-launcher on A is still terminating, and then two guests write one disk. In a real migration the target QEMU opens the disk and does not write until the source has stopped. This is what ReadWriteMany block means, and it is stated here so that nobody reads section 8 as a promise that blockstor recognises migrations.

**Needs owner (N5): should blockstor check for a KubeVirt migration itself before admitting the second consumer.** It would need the PVC behind a definition and read access to `kubevirt.io` objects from the API server, and it would make blockstor's answer differ from LINSTOR's for the same call. Proposed: no.

### 8.4 Two consumers of a thin volume

Two storage daemons with the same qcow2 open is the one configuration that must never exist. Each daemon caches the image's L2 and refcount tables. A daemon that only reads serves stale mappings the moment the other allocates a cluster; one that then starts writing does so from stale refcounts and overwrites clusters the other allocated. `cache.direct=on` does not help: it bypasses the page cache, not qcow2's own metadata cache. QEMU's answer between two VMs is to open the image inactive on the destination and activate it at switchover; the storage daemon got `blockdev-set-active` in 10.0, but the `vduse-blk` export refuses an inactive node (`block/export/export.c`, `supports_inactive`), and the storage layer is not told when the switchover happens.

**Decision (D21): the second node reads and writes through the first node's daemon; the image changes hands after the first has let go.**

While `nodes: [A, B]`, `writerNode: A`:

1. A's daemon starts an NBD server on the node's address and exports the qcow2 node, writable and write-through (D33), with TLS-PSK. A reports the endpoint in `forwardEndpoint`.
2. B's daemon is started with an `nbd` client node (long `reconnect-delay`) under a `vduse-blk` export, and B gets the same `dm-linear` device as any attached node. B does not map the LV.
3. Every request from B travels to A's daemon. There is one qcow2 instance, so the two devices are coherent, like the two ends of a thick volume, and the contract of D34 applies to them unchanged.

This phase is not short. It begins when the target is published, which KubeVirt does when the target pod starts, before any memory is transferred. It ends when the source is unpublished, which the attacher does after the source pod is gone. For all of that time after the switchover the guest's I/O takes the detour through A, and A's death means waiting I/O on B. Tens of seconds are normal; experiment E4 measures the window, not only the pause at the end.

Handover, when A leaves (`nodes: [B]`, `writerNode: B`, `releasing: [A]`, epoch e):

4. B, seeing itself the writer with `releasing` not empty: suspends its device-mapper device (6.4 says how), which waits for B's in-flight requests to complete through A, stops its forwarding daemon with `quit`, and, only after that process has exited, reports `forwardStoppedEpoch: e`. Its other status writes at epoch e, such as a size or `inUse` update, say nothing about the daemon and are not the signal. The kernel VDUSE device stays, because it is still on the vDPA bus.
5. A, seeing `forwardStoppedEpoch: e` on B on a direct read: stops the NBD server, `quit` (flush and close), `lvchange -an`, removes `imageOpenEpoch`, reports `releasedEpoch: e`.
6. The controller empties `releasing` (epoch e+1).
7. B, after writing `imageOpenEpoch` and on a direct read showing `releasing` empty and no other attachment with the image open: maps the LV, starts a daemon with the local qcow2 graph under the same VDUSE name, removes the handover from the device's suspend reasons (6.4), reports `Active` at e+1.

Between 4 and 7 the consumer on B is paused; the length is three writes through the API and two daemon lifecycles, not measured (E4). At every moment exactly one daemon has the image open: A's until step 5, B's from step 7. Step 6 happens only on A's report for epoch e, which A cannot have written before it saw epoch e. Step 5 happens only on a field B writes for no other purpose: had A acted on any report of B at epoch e, it could close while B's daemon still had requests in flight, and those would fail after `reconnect-delay`, in the guest, at the moment a migration completes.

When the second consumer is cancelled, B removes its device and forwarding daemon and A stops the NBD server. When A dies while B forwards, B's requests wait in the NBD client. Once A is fenced the controller moves A to `fenced` and makes B the only node; B kills its forwarding daemon and starts the local one under the same name, which resubmits the requests that were in flight (7.4). Writes that A's daemon had completed are on the LUN, because the export is write-through.

The pre-shared key is random per volume and use, stored by the controller under the definition's name in one Secret, `blockstor-migration-keys`, which satellites may `get` by name, and removed at the end. Without it anyone on the node network could write the volume while the server is up.

| Alternative | Why not |
|---|---|
| Both daemons open the image, `cache.direct=on` | corrupts, as explained above |
| The target's daemon opens the image inactive and activates at switchover | `vduse-blk` cannot export an inactive node, and nothing signals the switchover |
| A kernel NBD device on the target instead of a daemon | the device under the running VM would have to be replaced at handover, and kernel NBD has no TLS |
| No second consumer for thin volumes | the fallback if E4 fails; thick volumes cover live migration meanwhile |

If E4 fails, the stage that implements this section is left out, and the "in use elsewhere" row on a thin volume stays refused with `FAIL_INVLD_LAYER_STACK` and a message that says so. A migration then fails loudly and nothing is at risk.

## 9. Fencing and node loss

### 9.1 What has to be excluded

| # | Double access | Consequence | Excluded by |
|---|---|---|---|
| F1 | two coordinators write VG metadata | the VG loses or double-allocates LVs | the Lease, takeover on evidence only, the command deadline, the metadata check (5.2) |
| F2 | an LV's extents are reused while a node still maps them | one volume is written into another | rule 2: removal waits for `nodes` and `releasing` to empty, and for `creatingNode` (5.3) |
| F3 | two daemons have one qcow2 open | the image is corrupted | `writerNode`, `releasing`, epoch-qualified confirmations (6.1, 8.4) |
| F4 | a volume is attached and written on node B while the workload on unreachable node A is still running | a filesystem or a guest disk is corrupted | the gate of 9.2 |

F4 is not hypothetical. Kubernetes detaches a volume from an unreachable node on its own after six minutes, or at once when the pod is force-deleted, and then asks for it on another node. With DRBD the isolated node has lost quorum by then. On a LUN it has lost nothing.

### 9.2 The rule

**Decision (D22): a node that is not `ONLINE` and is in `nodes` or `releasing` of a volume blocks every new activation of that volume, and the removal of its LV, until the node is fenced.** The same holds for a node named in `creatingNode` and for the previous coordinator (D30). A node counts as fenced when one of these holds:

| Evidence | Why it is enough |
|---|---|
| the node is `ONLINE` again and its satellite reports `releasedEpoch` for the epoch in question | it says so itself; after a reboot nothing is mapped, because autoactivation is off and no daemon runs |
| the Kubernetes Node carries the `node.kubernetes.io/out-of-service` taint | Kubernetes defines the taint as a statement that the node is shut down, and gates its own forced detach on it |
| `linstor node lost`, and `node delete --force` | the operator's statement in LINSTOR's terms. Both run the same cascade (`pkg/rest/node_lifecycle.go:436`, `pkg/rest/nodes.go:1129-1131`, `internal/cli/write_more.go:245-246`), so both are on the list |
| the node's reservation key was preempted on the LUN (9.3) | the storage refuses its writes |

The first is automatic. The second and third are statements blockstor cannot check; it acts on them because the alternative is never moving a volume off a dead node. Deleting the Kubernetes Node object is deliberately not on the list: a cloud controller does it for a terminated instance, and so does a mistaken `kubectl delete node`.

**Acting on evidence is a write, not a reading.** The taint goes away when the node returns, so the decision must not depend on the taint still being there. When the controller acts on any of the statements, it removes the node from `nodes` and `releasing` of every volume of the space, adds it to `fenced` with the new epoch, and clears `creatingNode` and `coordinator.node` where they name it. From that write on, the node is overruled whatever happens to the taint: when it returns, it finds itself in `fenced` and follows D23. The entry is dropped when the node reports `releasedEpoch` at or after it. The cascade of `node lost` does the same before it deletes the node's `Resource`s.

The cost, stated plainly: when a node fails without being fenced, its volumes stay unavailable elsewhere until an operator or an automation that already exists for this purpose (a node health check that applies the taint, a power fence) says the node is dead. DRBD-backed volumes on the same cluster fail over on their own. This is the price of having no quorum device, and it is a default, not an oversight.

**Needs owner (N2): this default.** The alternative, moving the volume after a timeout, is what Kubernetes' six-minute forced detach assumes and is unsafe on a LUN. It could be offered as an explicit per-space opt-in; this design does not include it.

**Decision (D23): a node told to stop closes gracefully; a node that finds it was overruled kills.** A satellite closes a qcow2 cleanly, flushing its metadata cache, only when it finds itself in `releasing`. When it finds itself in `fenced`, or in none of the lists while it holds a mapping, another node may already be writing: the daemon gets SIGKILL, the device-mapper tables are replaced with the error target (`dmsetup wipe_table`), and the LV is deactivated. An LV of the shared VG found mapped with no object permitting it is handled the same way, with two conditions that keep a starting satellite from wiping healthy volumes: its informers have synced, and a direct read from the API server confirms that the `SharedVolume` or the node's place in it is really absent. An LV carrying the creating tag whose `creatingNode` is this node is the coordinator's own work and is exempt. This limits the damage when a fencing statement was false; it cannot undo writes the node made before it found out.

**Decision (D24): no self-fencing on loss of the API server.** A satellite that tore down its attachments after losing the API for some time would turn a control-plane outage into an outage of every volume, and would still prove nothing to the other nodes: a hung process fences nothing. Without a watchdog a timeout is not evidence.

### 9.3 Storage-side fencing

`spec.fencing: ScsiPR`, a follow-up: every node of the space registers a SCSI-3 persistent reservation key on the LUN, under a reservation type that lets all registrants write. The coordinator fences a node by preempting its key with abort; from then on the LUN rejects that node's writes, including delayed ones, which also makes the coordinator takeover of D30 automatic. This is the only item in the table of 9.2 that is both automatic and true. It needs a LUN that supports reservations (on OCI: iSCSI attachments with reservations enabled, not paravirtualized ones), `sg3-utils` in the satellite image, and a design for multipath. It is a follow-up because the rest of the design must not depend on it: many LUNs will not have it.

### 9.4 What happens when

| Event | Effect | Recovery |
|---|---|---|
| satellite restart on any node | none on I/O; thick devices are kernel state, thin daemons live in another pod | the satellite reads the daemons' state over QMP and continues |
| a storage daemon dies, or the QSD pod restarts | the thin volumes concerned pause; nothing acknowledged is lost (D33) | the supervisor restarts the daemons; they reattach (7.4) |
| coordinator's satellite stops cleanly | metadata changes pause for seconds | it clears `coordinator.node`, releases the Lease, another node continues |
| coordinator node dies | metadata is frozen; thin volumes that reach `suspendBelowMiB` meanwhile are suspended, not failed | the node reboots and its satellite clears the field, or the node is fenced (D30) |
| coordinator loses the LUN but keeps the API | it stops taking work; when no metadata command of its own is stuck on the dead path it clears `coordinator.node` and releases the Lease. With a command stuck it cannot clear the field, and metadata stays frozen | another node takes over at once in the first case; in the second after the node is fenced or the command has returned (D30) |
| API server unreachable | no create, delete, attach, detach, resize or extension; attached volumes run; thin volumes pause when their margin is used up | everything resumes with the API |
| a node with attachments dies | its volumes are attachable nowhere else until it is fenced (9.2) | it reboots and reports, or the operator fences it |
| a node with attachments is partitioned from the API only | the same; its workloads keep running on the LUN | when the partition heals the satellite applies what changed meanwhile: a graceful close if it is in `releasing`, a kill if it is in `fenced` (D23) |
| the writer of a thin volume dies while a second node forwards | the second node's I/O waits | fence, then the second node takes over (8.4) |
| a node comes back after a fencing statement without having rebooted | the statement was false; data written elsewhere since may be damaged | the satellite finds itself in `fenced`, or its objects gone, and wipes its mappings (D23) |
| the LUN disappears from one node | that node's pool reports `Faulty` (`poolMissing`), its attachments fail I/O | the placer and `make-available` skip the node |
| the VG is full | thick creates and resizes fail; thin volumes suspend at their margin | free or add space |
| `MetadataConsistent=False` | no metadata change by anyone | an operator restores with `vgcfgrestore` from the coordinator's file that matches the recorded hash (5.2) |

## 10. Compatibility with the LINSTOR API and linstor-csi

### 10.1 The linstor-csi flow

A StorageClass for KubeVirt disks on a shared pool:

```yaml
parameters:
  linstor.csi.linbit.com/storagePool: san         # or san-thin
  linstor.csi.linbit.com/layerList: storage
  linstor.csi.linbit.com/placementCount: "1"
  linstor.csi.linbit.com/allowRemoteVolumeAccess: |
    - fromSame:
      - shared-space.blockstor.org/san-a          # the node property of 10.4
```

Without the last parameter the volume is pinned to one node for life (10.4).

| CSI call | LINSTOR call | Result on a shared pool |
|---|---|---|
| CreateVolume, RWX block | pool view, then spawn and autoplace | passes the driver's shared-storage check as it does today; one inactive attachment, one `SharedVolume`; the accessible topology returned is the space's key, so the PV is schedulable on every node of the space |
| ControllerPublish | `make-available`, `auto_manage_dual_primary` for RWX block | section 8.1; `device_path` is the LV for thick, `/dev/mapper/bs-...` for thin |
| ControllerUnpublish | `unmake-available` | the node leaves `attach.nodes`; its row shows `INACTIVE` |
| ControllerExpand | volume definition modify | 6.2, 6.3 |
| DeleteVolume | truncate with `delete_empty_resource_definition` | refused with `FAIL_IN_USE` while a node is in use; otherwise the nodes let go, then the LV is removed |
| CreateSnapshot | snapshot create | refused: the pool reports no snapshot support |
| GetCapacity | pool view | one number per space |

The wire shows each attachment as an ordinary storage-only replica with its pool, without `DISKLESS`, with `INACTIVE` when its node is not in `attach.nodes`.

### 10.2 Refusals that change

| Today | After |
|---|---|
| `refuseAutoplaceMultiPlaceWithoutReplication`: `place_count > 1` without DRBD is refused (`pkg/rest/autoplace.go:472-490`) | still refused on local pools. On pools of the two shared kinds it places that many attachments on different nodes of one space, all inactive, over one LV. The `TODO(shared-lun)` goes; no `--shared-lun` flag is added, the pool kind says it |
| placer: pools with one `sharedSpaceID` are anti-affine (`pkg/placer/placer.go:772-780`) | unchanged for `LVM` and the other old kinds. For the shared kinds it is inverted: all attachments of a definition are in one space, chosen among the spaces with enough member nodes as the one with the most free capacity; when none has enough the autoplace is refused with 409 before anything is written. A shared pool is a candidate only when the filter names it (storage pool, pool list or provider list): a group that names no pool keeps placing on local pools as before |
| `requireDRBDForDualPrimary`: no DRBD, no dual primary (`pkg/rest/live_migrate.go:206-222`) | on a shared pool the flag is accepted from stage 3, because linstor-csi sends it on every RWX block publish; the "in use elsewhere" row of 8.1 is served for thick from stage 4 and for thin from stage 6. `TestMakeAvailableDualPrimaryNeedsDRBD` keeps pinning the refusal for a local pool |
| `ContainsReplicationLayer` with its `TODO(shared-lun)` (`pkg/api/v1/layer_stack.go:99-108`) | stays "DRBD only": a shared pool does not replicate, and the callers (tiebreakers, quorum) are right to skip it. The TODO goes; a separate predicate answers "is this a shared pool kind" |
| `make-available` creates a `DISKLESS` replica (`pkg/rest/autoplace.go:2814-2830`) | on a shared pool it creates an attachment with the node's pool, or refuses when the node has none |
| `resource activate` and `deactivate` toggle a flag (`pkg/rest/resource_adjust.go:97-141`) | on a shared pool they run the `make-available` and `unmake-available` logic (6.1) |
| `node lost` and `node delete --force` cascade (`pkg/store/cascade.go:231-292`) | on a node with shared attachments they are fencing statements and first record the node as fenced (9.2) |
| known-deltas row 113, `MISSING_FEATURE`, permanent | rewritten: served for thick; for thin a dated row if stage 6 is left out. What upstream answers in each row of the table in 8.1 has not been compared against an oracle (E8), so the row says "served, not compared" instead of claiming parity |
| `docs/linstor-csi-compatibility.md` "Not served", `docs/live-migration.md` last paragraph | updated in stage 7 |

**Decision (D25): `place_count > 1` on a shared pool means more attachment rows, not more copies.** It is the only reading that keeps a StorageClass with a placement count above one from failing. It adds nothing a volume needs: rows are created on demand by `make-available`, and where a volume may be scheduled is decided by the topology key of 10.4, not by where rows exist.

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
| 13 | `resource activate`, the native CLI and `kubectl` can grant a mapping past any check in `make-available` | the permission is one object with CEL transition rules, and the satellite re-reads it before acting (6.1) |
| 14 | a `storage`-only volume is pinned to its first node by the driver's default topology | 10.4 |
| 11 | the node-lost cascade removes the last replica and, with it, would remove the data | D12 |
| 12 | a snapshot of a storage-only volume uses `lvcreate --snapshot` | refused: `supports_snapshots: false` (D16) |

Each row gets a test that fails when its guard is reverted (section 14).

### 10.4 Topology

linstor-csi's default remote-access policy depends on the stack (`pkg/volume/parameter.go:319-324`): with DRBD or NVMe in it the volume is accessible anywhere, and without them the policy is `RemoteAccessPolicyLocalOnly`, `fromSame: [linbit.com/hostname]` (`pkg/volume/remoteaccess.go:117-118`). For a `layerList: storage` class with no explicit setting, CreateVolume therefore returns a topology of exactly the node autoplace picked, the PV gets a node affinity for that one node, and a PV's node affinity cannot be changed afterwards. Attachments added later do not widen it. Such a volume could never be attached on another node, and a live migration's target pod would be unschedulable.

**Decision (D26): blockstor publishes a node property per shared space, and the StorageClass uses it.** Every node with a pool of space `<id>` gets the property `Aux/shared-space.blockstor.org/<id> = true`, written in the same request that registers the node's pool, before the pool can be placed on, and removed with it. The pool is written first and removed again when the property cannot be written; until the property is there the pool is not placed on. It goes with the node's last pool of the space. `make-available` and autoplace skip a pool of a shared kind whose node lacks the property, and an explicit `resource create <node> --storage-pool <pool>` on such a node is refused, so no volume gets its first row on a node that cannot yet contribute the key. linstor-csi turns node properties under its property namespace into topology segments, both for the node (`GetNodeTopologies`, `pkg/client/linstor.go:3265-3306`) and for a volume's accessible topology (`pkg/linstor/highlevelclient/high_level_client.go:103-109`). With `allowRemoteVolumeAccess` set to `fromSame` that key, the PV's affinity is "any node of the space": it covers nodes that join the space later, and it excludes nodes that cannot reach the LUN. This is in the same stage as attach, because without it no class works correctly.

Two alternatives do not hold up. `allowRemoteVolumeAccess: "true"` makes the volume schedulable on nodes outside the space, where `make-available` refuses it and the pod hangs; it is acceptable only when every node sees the LUN. `placementCount` equal to the number of nodes with `"false"` is static: a volume created before a node joined never gains it. The storage-pool labels the driver sets on nodes (`linbit.com/sp-<pool>`) cannot be used either: they are node segments only and are not part of a volume's accessible topology, and a `fromSame` key missing there yields an empty segment, which the driver reads as "anywhere".

Two ways remain for the key to be missing, and a missing `fromSame` key does not fail: it degrades to "anywhere". The data stays safe, since `make-available` still refuses outside the space, but pods hang at publish. First, the key exists for the driver only under its property namespace, which is `Aux` by default (`cmd/linstor-csi/linstor-csi.go:56`); a deployment that starts the driver with another `--property-namespace` does not see it. blockstor cannot read the driver's flags, so this is a stated requirement, and the e2e run asserts the node affinity of a provisioned PV. Second, a volume created through another door than the one above; the same assertion in the replay test covers it.

The node plugin reports its segments when it registers, so a node that gains the property while the plugin runs may need the plugin restarted before the scheduler sees it (experiment E11).

## 11. Migrations

**CRDs.** Two new kinds, `SharedSpace` and `SharedVolume`; two values added to the `providerKind` enum of `StoragePool` with a CEL rule that they require an immutable `sharedSpaceID`; an optional `status.shared` on `Resource`; the field comment of `status.inUse`, which says "DRBD reports the resource as primary" (`api/v1alpha1/resource_types.go:412-414`), is widened to the open count it now also carries. All additive, `v1alpha1` stays. RBAC: only the controller and the API server write `SharedVolume` and `SharedSpace` specs; satellites read both kinds and write their status, and from stage 6 `get` the one key Secret.

**Existing clusters.** A pool with kind `LVM` and a `sharedSpaceID` keeps today's meaning, an anti-affinity label, and is never converted. Nothing changes for a cluster without pools of the new kinds: no Lease is created, no new process runs, the QSD DaemonSet is not part of the default install until thin pools are used. A satellite older than this change does not know the new kinds, so a shared pool is created only after every satellite is upgraded; the create call checks the kind against what the node's satellite registered support for and refuses otherwise. The satellite's heartbeat writes the kinds it serves to `Node.status.storageProviders`.

**The LINSTOR converter.** `linstor-migrate` does not read LINSTOR's shared space name today. **Decision (D27):** a LINSTOR pool with one is skipped together with the replicas in it, and reported. Adopting it would need the VG to match section 4.3 (autoactivation off) and LINSTOR's activation state to be mapped, and no such cluster is known to exist. The runbook in `docs/linstor-migration.md` gets the line.

## 12. Plan

The whole implementation is one draft pull request. Its commits are grouped in stages, in this order; each stage is reviewable and testable on its own, and none leaves the tree in a state where a volume can be attached without the guards that protect it.

| Stage | Content | What works after it | Gated by |
|---|---|---|---|
| 1 API and refusals | This document. `SharedSpace`, `SharedVolume` with the CEL rules of 6.1, the two kinds, `status.shared`. Wire mapping (4.2), `external_locking`. Every guard and refusal of 10.3, and of 6.5. No pool can be initialised and nothing can attach | today's behaviour, minus the hazards; all of it testable in L1 and envtest | none |
| 2 Coordinator | The Lease, takeover on evidence, the deadline, the metadata check and copy (5.2). Pool creation through the three doors (4.3). `SharedVolume` create, extend, delete (5.3). Capacity (4.4) | a shared pool exists and volumes are created and deleted on the LUN; nothing attaches | E2, E7 |
| 3 Attach, thick | The attach provider. The permission model and the transitions of 8.2 for one active node. `make-available`, `unmake-available`, `activate`, `deactivate`; `auto_manage_dual_primary` accepted, the "in use elsewhere" row refused. The fencing gate (9.2) and D23. The node property and topology (10.4). Thick resize | a thick RWO or RWX volume created, attached, resized, moved between nodes and deleted through linstor-csi; coordinator failover | E3 |
| 4 Second consumer, thick | The two-node rows of 8.1 and 8.2 for raw | KubeVirt live migration on a thick volume | stage 3 on the stand |
| 5 QSD and thin | The QSD image, DaemonSet and supervisor (7.1); the machine configuration for the modules (7.2). The thin kind: qcow2 create, attach and detach (7.3), write-through (D33), growth and suspend (6.3, 6.4), virtual resize, crash recovery (7.4). The "in use elsewhere" row refused on thin | a thin RWO or RWX volume through linstor-csi; a daemon killed under load loses nothing | E1, E5, E6, E9, E10 |
| 6 Second consumer, thin | Forwarding and handover (8.4), the key Secret | KubeVirt live migration on a thin volume | E4; left out if E4 fails |
| 7 Documentation and stand | known-deltas row 113, `docs/linstor-csi-compatibility.md`, `docs/live-migration.md`, `docs/usage.md`, the README roadmap; the e2e scripts; the run on the OCI stand | the two roadmap items are closed | N3 |

Stages 1 to 5 and 7 are the pull request's fixed scope: thick and thin volumes and the VDUSE export. Stage 6 is in the pull request when E4 passes.

Follow-ups, each its own pull request:

| Follow-up | Why not now |
|---|---|
| Snapshots and clones of thin volumes as qcow2 chains (6.6) | needs its own design section; independent delete of a layer means online merges |
| SCSI-3 persistent reservation fencing (9.3) | needs an iSCSI LUN with reservations on the stand, and a multipath design |
| LUKS on shared pools | one password per volume instead of per replica |
| Multipath devices (D8) | filter and path handling |
| Clone of a thick volume | a full copy from a quiesced source |

**Decision (D37): phase 1 is thick only, and the qcow2 kind is refused.** The work ships in two phases. Phase 1 is stages 1 to 4 and the documentation of stage 7: shared thick LVM. Stages 5 and 6 are phase 2. Until phase 2, `SHARED_LVM_THIN` is refused at every door with one error ("provider kind SHARED_LVM_THIN (qcow2 volumes on a shared LUN) is not served yet; use SHARED_LVM for thick volumes"): `sp c` with the kind (400), `ps cdp lvmthin --shared-space` (400, before the space is claimed), resource create into such a pool and autoplace that names it (400), and `make-available` or `resource activate` of a definition that already has a qcow2 volume (400, before anything is written). The satellite never maps the LV of a qcow2 volume: mapped raw it would hand the consumer the image's metadata as data, so the attacher reports the replica inactive instead. Satellites still advertise the kind, so the refusal does not depend on a satellite being up to date.

**Decision (D28): thick before thin, and no QEMU before stage 5.** Stages 1 to 3 contain every decision about ownership, coordination and fencing, which is where a mistake loses data, and none of the new runtime. Stage 1 is separate because it only removes hazards and can be reviewed without a LUN. Stage 4 is separate from 3 so that single attach is validated on the stand before a second node is allowed in.

## 13. What is not verified

A first set of runs was made on a three-node stand: Talos v1.14.2, kernel 6.18.54, a privileged Debian trixie pod with `qemu-storage-daemon` 10.0.13, a qcow2 on a file. No LVM on a shared LUN, no KubeVirt and no performance run has been done yet.

| Measured | Result | Used in |
|---|---|---|
| `modprobe` from a privileged container on Talos | refused; modules loaded through the machine configuration without a reboot | 7.2 |
| `vdpa` netlink from a pod network namespace | fails; works with host network | 7.1 |
| `vduse-blk` export in the distribution's QEMU, `vdpa dev add`, O_DIRECT write and read-back of 64 MiB | works | 7.2, 7.3 |
| bus driver with `vhost_vdpa` loaded | binds to `vhost_vdpa`; `driver_override` and rebind give `/dev/vdX` | 7.2 |
| `block_resize` on the qcow2 node | host disk size changes at once | 6.3 |
| `block-set-write-threshold` on the protocol node | `BLOCK_WRITE_THRESHOLD` fires | 6.3 |
| SIGKILL and restart with the same name and `TMPDIR` | reattaches; I/O issued meanwhile completes | 7.4 |
| the same, write-back defaults | acknowledged writes lost (8 of 32 MiB), image reported clean | D33 |
| the same, `cache.direct=on` and `writethrough=on` | no loss in three rounds of 64 MiB | D33 |

Everything else rests on what the table below says. An experiment is a throwaway run on the stand before the stage it gates; its result is recorded here.

| # | Question | Rests on | If the answer is no |
|---|---|---|---|
| E1 | Partly done (table above). Open: does a restarted daemon with a different graph behind the same name reattach, and one under sustained write load; what happens to a control message during the gap; a restart of the whole QSD pod; how long is a thin attach against the 10 s bound of 8.1 | one successful reattach on the stand; source reading for the rest | for a failed reattach, D33's fallback applies: the device gets the error target on a daemon death |
| E2 | Do `lvchange -ay`, `-an`, `--refresh` work with `metadata_read_only=1` | lvm.conf documentation | drop the setting (D11) |
| E3 | After a Talos reboot is nothing of the shared VG active; does the host leave guest VGs on exported disks and LVs alone with the filter of 7.5 | Talos source, lvmautoactivation(7) | the filter needs another discriminator, or guest VGs are a documented limitation |
| E4 | Section 8.4 under a real KubeVirt migration: does the target QEMU stay silent until switchover; how long is the forwarding window and what does the guest's I/O cost during it; how long is the pause of the handover; does anything time out | QEMU migration design; inference | thin volumes do not live-migrate; stage 6 is left out |
| E5 | The extension round trip under the highest write rate the LUN gives; the cost of write-through with `cache.direct=on` against write-back, with `fio`, on that LUN | assumption | change the defaults of D10 and D14; reconsider D33's choice |
| E6 | Memory and CPU of one daemon | none | sizing only |
| E7 | LVM command time and metadata use at 1000 and 5000 LVs with a 64 MiB metadata area; size of one `vgcfgbackup` file | assumption | change D7 before the first VG is created; it cannot be changed after |
| E8 | What LINSTOR answers to `make-available`, `unmake-available` and `resource create` on a shared pool, whether its first replica is active, and what its replicas look like on the wire | golinstor comments only | record the differences in the known-deltas file |
| E9 | `dmsetup suspend --nolockfs` at the margin under a mounted filesystem with a full page cache, and under a VM: how much reaches the device after the call returns | device-mapper documentation | raise `suspendBelowMiB`, or limit thin volumes to block mode |
| E10 | Done on a file-backed image, three rounds (table above). Open: the same on an LV of the shared VG, with a filesystem on the device, and many rounds | the stand result | D33's fallback |
| E11 | Does a node that gains the space property after the CSI node plugin registered become schedulable without restarting the plugin | linstor-csi source | restart the plugin as part of adding a node to a space; document it |

Also not verified: that a blockstor satellite can run next to a `linstor-satellite` on one node without touching DRBD resources and volume groups it has no object for (section 14, the stand); whether KubeVirt resumes a VM it paused on an I/O error, which 6.4 is designed not to depend on; that the python client's `physical-storage create-device-pool` can send `shared_space` (golinstor's struct has it); the compiled default of `use_devicesfile` in the image's lvm2, which D8 sets explicitly for that reason; that qcow2 writes its metadata cache only at flush or eviction, which is from knowledge of QEMU and was not re-read.

## 14. Tests

**L1 unit**

- Coordinator, with `storage.FakeExec`: the exact command lines of create (raw and qcow2), extend and delete; no `--force` and no `--activate y` anywhere; `--setautoactivation n` on `vgcreate`; a device with a signature is refused; a leftover with the creating tag is cleaned; a metadata hash that differs stops every write, also when the sequence numbers are equal; a Lease holder does not write while `coordinator.node` names another node that is neither fenced nor reporting; the create path writes `creatingNode` before it activates; a create leftover is not removed while its creating node is unreachable; initialisation resumes on a PV with the recorded UUID and no VG, and refuses any other signature; a command is not started with less than its timeout left on the Lease; nothing runs without the Lease.
- Attach provider: only `lvchange` and reports are ever issued; delete and diskless-toggle deactivate and do not remove; the filter is an accept-list built from PV UUIDs; the intent write precedes every `lvchange -ay`; the direct read refuses with `releasing` not empty or with another attachment reporting a state other than `Inactive`; an orphan is wiped only after informer sync and a direct read, and never when it is the coordinator's own create; an LV found active without permission is wiped, not closed.
- Thin: threshold arithmetic at the boundaries (volume smaller than a step, at the cap, request rounding); the QMP sequences of attach, detach, extend, virtual resize against a fake QMP server; suspend below the margin and resume after refresh; kill instead of close on a stale epoch.
- Permission model: the CEL rules of 6.1 against every transition of 8.2 and against the illegal ones (epoch not incremented, three nodes, a writer outside `nodes`, a node dropped without `releasing`, `writerNode` swapped between two members of `nodes`); a qcow2 member of `nodes` that is not the writer never maps or opens, and a writer does not open while another attachment reports `imageOpenEpoch`; the same through `pkg/validate`; `resource activate` and `deactivate`, the native CLI and a direct update of the `INACTIVE` flag all end at the same gate or change nothing.
- REST: every row of the table in 8.1, for thick and thin; the wire mapping of 4.2; `external_locking: true` refused; LUKS, DRBD, mixed pools, `toggle-disk`, snapshot refused on shared pools; `ps cdp` with `shared_space` claims once under two racing requests.
- Placer and capacity: inverted affinity for the shared kinds and unchanged anti-affinity for `LVM` with a `sharedSpaceID`; per-space reservation; the CLI's `query-size-info` counts a space once.
- Store suite (`pkg/store/storetest`): round trip of the new kinds and fields on both stores; immutability of `vgUUID`, `format`, `sharedSpaceID`; `physicalSizeKib` never decreases.
- Guards: one test per row of 10.3, and each is checked to fail with its guard reverted, as the repository does for refusals.

**Envtest integration** (`tests/integration`, build tag `integration`), with the mock satellite extended to play coordinator and attachments:

- two satellites race for the Lease and one coordinates; the holder steps down cleanly and the other continues; the holder is killed and the other holds the Lease without writing until the first is fenced or returns;
- create through REST yields one `SharedVolume` and one LV command set, with three nodes registered;
- the node-lost cascade on the only attachment leaves the `SharedVolume`, and a later `make-available` attaches without a create;
- delete waits for an attachment on an offline node and proceeds on the taint, on `node lost` and on `node delete --force`;
- a stale status: the status a node wrote before an activation is replayed to the controller after it, with the `Resource` informer held back behind the `SharedVolume` one, and no second node is granted;
- a node fenced by the taint returns after the taint is removed: it is in `fenced`, does not reactivate, and takes the kill path;
- a new replay next to `linstor_csi_v113_test.go`: linstor-csi's calls for an RWX block volume on a shared pool through golinstor, in its order: create, with the accessible topology asserted to be the space's key for the StorageClass of 10.1 and one hostname without `allowRemoteVolumeAccess`; with the property missing on the node, no row is placed there, so the topology never degrades to "anywhere"; publish on A, publish on B with the volume in use on A, unpublish A, expand, delete; and the same with A offline, where the second publish must fail until A is fenced;
- the thin handover as a state machine over the objects: each step happens only on the confirmation before it, and killing either side at each step never leaves two writers; the source does not close on an unrelated status write of the target at the handover epoch, only on `forwardStoppedEpoch`; a growth refresh during the handover does not resume the device.

**L2 golden.** `sp l`, `r l` and `v l` responses for a shared pool with one active and one inactive attachment.

**e2e** (`tests/e2e`, on the QEMU stand). The stand gains a disk shared by all VMs: `stand/up.sh` gives every VM its own disks today (`:197-205`), so the shared one is an image attached to each VM with sharing enabled, or an iSCSI target on the host with the `siderolabs/iscsi-tools` extension; which one `talosctl cluster create qemu` allows is to be found out with PR 1.

- `shared-lvm-lifecycle.sh`: `ps cdp` on one node, `sp c` on the others, create through linstor-csi and assert the PV's node affinity is the space's key, write, checksum, move to another node, read back, resize, delete; no LV and no mapping left on any node.
- `shared-lvm-init-once.sh`: `ps cdp` from a second node does not touch the LUN; data written before is intact.
- `shared-lvm-coordinator-failover.sh`: kill the coordinator's satellite, then its node, during a create loop; every volume is created exactly once.
- `shared-lvm-node-reboot.sh`: after a reboot no LV of the VG is active before the satellite attaches one.
- `shared-lvm-fence.sh`: partition a node with a mounted volume; the attach elsewhere is refused; taint; it succeeds; heal; the old node's mapping is wiped.
- `shared-thin-growth.sh`: write a thin volume to its cap at full speed with no I/O error; the same with the coordinator killed mid-way; the same with the API server stopped, where the writer must pause and then continue.
- `shared-thin-qsd-crash.sh`: write a known pattern without any flush from the consumer, SIGKILL the daemon while the data is acknowledged and unflushed, let it reattach, then read the pattern back; the same with a filesystem on the device and a restart of the QSD pod. `fio --verify` over flushed data alone would pass without write-through.
- `shared-thin-suspend.sh`: fill a thin volume under a mounted filesystem with the coordinator stopped; the device suspends before the LV is full and no error reaches the filesystem.
- `shared-thin-migrate.sh` (stage 6): attach on two nodes, write through both ends, hand over, verify; kill the source at each step.
- A replay file `tests/operator-harness/replay/shared-lvm-lifecycle.yaml` with `replica_count`, `vd_size_kib`, `resource_absent`, `rd_absent` and the `no_orphans` invariant, and a cli-matrix cell for `sp c --shared-space`, `r activate`, `r deactivate`.

**The OCI stand.** Three Talos v1.14.2 nodes, kernel 6.18, with LINSTOR installed as the storage backend and in use.

- One block volume attached to all three instances as shareable read/write. Paravirtualized for this pull request, which needs no extension on the nodes; iSCSI with reservations enabled for the fencing follow-up.
- Talos machine configuration: modules `vdpa`, `vduse` and `virtio_vdpa` (already applied on the stand, together with `vhost_vdpa`, which the attach handles through `driver_override`), and the host LVM filter of 7.5.
- **Decision (D29): blockstor is installed next to LINSTOR, not in place of it.** Its own namespace, its own API service, satellites on the three nodes with only the shared pool registered. The stand's volumes stay with LINSTOR. Before the satellites start, it must be confirmed that a blockstor satellite leaves alone DRBD resources and volume groups it has no object for (section 13); if it does not, that is fixed first or the test moves to a cluster without LINSTOR.
- First, without CSI: the lifecycle, failover, reboot, fence and thin scenarios above, driven through the `linstor` client pointed at blockstor's API, with privileged pods using the devices.
- Then, with KubeVirt: live migration of a VM on a thick and on a thin volume, under I/O with verification in the guest. This needs a CSI driver that talks to blockstor, and linstor-csi's driver name is a constant (`pkg/linstor/const.go:27`), so a second instance cannot be registered next to the first.

**Needs owner (N3): the stand.** The shareable volume costs money. The KubeVirt run needs either a build of linstor-csi with another driver name deployed as a second driver for the test only, or the stand's backend switched from LINSTOR to blockstor with the migration tool. The first is the smaller intervention.

The pull request's Testing section names which of these ran and on which pre-release, as `CLAUDE.md` asks.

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
| D8 | Device filter | Accept-list from PV UUIDs, hints and devices file off, single path first |
| D9 | Who writes VG metadata | The satellite holding a Lease per space; not lvmlockd, not sanlock, not the controller |
| D10 | Lease timings | 30 s lease, own 20 s deadline from the last successful renewal, 8 s per command |
| D11 | LVM-level guard on other nodes | `metadata_read_only=1` if E2 allows |
| D12 | Lifetime of the LV | Its own `SharedVolume`; removed by explicit deletes only, never by the node-lost cascade |
| D13 | Shape of replicas | Symmetric attachments with the pool set |
| D14 | Thin size policy | Start at one step, extend by 4 GiB below 2 GiB free, cap at the measured full size |
| D15 | LV full before the extension | `dmsetup suspend --nolockfs`; no I/O error |
| D16 | Snapshots and clones | None in this pull request; qcow2 chains as a follow-up; no LVM snapshots |
| D17 | Storage daemon granularity | One process per attached thin volume |
| D18 | Where the daemons run | Their own DaemonSet with a supervisor |
| D19 | The consumer's device for thin | `dm-linear` over the VDUSE disk |
| D20 | How many nodes may be active | One; two for a second RWX consumer |
| D21 | Two consumers of a thin volume | Forward through the first node's daemon, hand over after it lets go |
| D22 | Unreachable node with a mapping | Blocks until fenced; the evidence is written into the volume when acted on |
| D23 | Deactivation | Close when in `releasing`, kill when overruled; orphans only after a direct read |
| D24 | Self-fencing on API loss | No |
| D25 | `place_count > 1` on a shared pool | More attachment rows over one LV |
| D26 | Topology | A node property per space, used through `allowRemoteVolumeAccess: fromSame` |
| D27 | LINSTOR converter | Shared pools are skipped and reported |
| D28 | Order of work | One pull request in seven stages; thick before thin, no QEMU before stage 5 |
| D29 | The OCI stand | blockstor next to LINSTOR |
| D30 | Coordinator takeover | Only on evidence about the previous coordinator; metadata hash check behind it, `vgcfgbackup` files on the coordinator's node |
| D31 | Where the permission to map lives | `SharedVolume.spec.attach` with an epoch; CEL transition rules; only `writerNode` opens a qcow2; satellites re-read before acting; confirmations name their epoch and their act |
| D32 | State of a new attachment | Inactive, the first one included |
| D33 | Write cache of thin exports | Write-through; error target on daemon death as the fallback |
| D34 | What two consumers may do | Their contract, as ReadWriteMany block means; two nodes at most |
| D35 | A call the gate cannot answer at once | Wait out "not created yet" and "still letting go" inside the 10 s bound; an unconfirmed report of another node counts as in use; refusals write nothing |
| D36 | A deleted replica | Released by the controller like an unmake; the satellite keeps the finalizer until unmapped and out of `nodes`; 5 s poll, 30 s orphan sweep, `fenced` trimmed oldest first at 64 |
| D37 | Phase 1 | Thick only; `SHARED_LVM_THIN` refused at pool create, resource create, autoplace and attach; the satellite never maps a qcow2 LV |
| D38 | Status of a shared replica | As a local STORAGE-only volume: device and size, no DRBD disk state; `linstor r l` shows Created, InUse while the LV is open |

**Needs owner**

| # | Question | Proposed |
|---|---|---|
| N1 | Does `LVM` or `LVM_THIN` with `shared_space` on the create call map to the new kinds (section 4.3) | Yes; otherwise the `linstor` client cannot create a shared pool |
| N2 | Is "no failover from an unreachable node until it is fenced" the default (section 9.2) | Yes, with no opt-out in this design |
| N3 | The stand: a paid shareable volume, and how a CSI driver reaches blockstor there (section 14) | Paravirtualized shareable volume; a renamed linstor-csi build as a second driver |
| N4 | New API surface: the kinds `SharedSpace` and `SharedVolume`, the values `SHARED_LVM` and `SHARED_LVM_THIN`, `Resource.status.shared`, the node property `Aux/shared-space.blockstor.org/<id>` | As written in sections 4.1, 5.3, 6.1 and 10.4 |
| N5 | Should blockstor check for a KubeVirt migration before admitting a second RWX consumer (section 8.3) | No; same contract as linstor-csi for these stacks |
| N6 | Zeroing new thick volumes on a LUN shared by tenants (section 5.3) | An option per space, default off |
| N7 | A timed coordinator takeover as an opt-in exception to rule 4 (section 5.2) | Not offered; metadata stays frozen until the old coordinator is fenced or back |
