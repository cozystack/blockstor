# Shared-LUN storage pools: thick LVM

Status: phase 1, shared thick LVM, implemented (stages 1 to 4 and the documentation of stage 7, D37); validated in L1 and envtest, the stand run is pending. Thin volumes (a qcow2 image on an LV, exported over VDUSE) are phase 2 and are designed in a follow-up document; the sections and decisions that belong to them are kept here as stubs marked "moved to the qcow2 design", so that numbers stay stable. The design was revised after three review rounds, and on 2026-12-03 its attach lock was rebuilt on persistent reservations (section 9, D39 to D50) after lvmlockd with sanlock was measured and rejected. Written against `cozystack/blockstor` `main` at `5c103c92f` (v0.4.1), `piraeusdatastore/linstor-csi` master at `ca89b950`, golinstor v0.65.4, `oVirt/vdsm` master at `c615b104d`, QEMU, Linux and lvm2 sources as of 2026-12-03, and Talos v1.14.2 with kernel 6.18. vdsm and the LINSTOR sources are GPL and were read for behaviour only.

A shared-LUN pool is one LVM volume group on a block device that several nodes see at once (a SAN LUN, a shareable cloud volume). There is one copy of the data and many nodes that can attach it. A volume is a raw (thick) LV. One satellite at a time, the holder of a Kubernetes Lease, is the only writer of VG metadata; every other node only activates, refreshes and deactivates. This closes the README roadmap item "Shared-LUN provisioning"; "VDUSE backend" stays open for the qcow2 design.

Every choice where another option was reasonable is marked **Decision** and names the option taken and why. Decisions that change what LINSTOR or linstor-csi users see, add API surface, or cost money are marked **Needs owner**. Both lists are collected in section 15.

This is storage, so the document separates three kinds of statement: what was read in a source, what follows from it by inference, and what nobody has run. Section 13 lists the last kind as experiments, and each phase of the plan names the experiments that gate it.

Three things are given, not open:

- the feature lives in the blockstor core, served through the LINSTOR REST API, so linstor-csi works unchanged; it is not a separate CSI driver;
- there is no filesystem layer on the LUN and no cluster filesystem;
- nodes may run Talos, where the host has no sanlock, wdmd or lvmlockd and nothing can be installed outside containers.

## 1. What the operator gets

- A LUN visible on N nodes becomes one pool with one capacity number. A volume in it is attachable on any of those nodes without copying data and without DRBD.
- Thick volumes: a raw LV, the device a consumer gets is the LV. Live migration of a KubeVirt VM works through the same `make-available` call linstor-csi already sends for DRBD.
- A volume survives the loss of any node, the coordinator included: the data is on the LUN, not on the node.
- No volume is attached on a second node while a node that had it attached is unreachable and not known to be dead. On a LUN with persistent reservations, a node declared dead is fenced in the storage before its volumes move, so it cannot write even if the declaration was wrong; on a LUN without them, its volumes wait for it. Section 9 says exactly how much availability that costs.

What it does not give: redundancy. The LUN is a single point of failure and its durability is the SAN's business. Thin provisioning is phase 2 (D37). Snapshots and clones are a follow-up (section 6.6).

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
| The satellite image has lvm2 and no `sg3-utils`; persistent reservations need none, since the kernel exposes them as ioctls on the block device (D41) | `Dockerfile:82-120`, `include/uapi/linux/pr.h` |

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
- A host that is not SPM asks for an extension through an on-disk mailbox, then runs `lvchange --refresh` itself. vdsm's thin volumes (qcow2 on LVs) are the model of the qcow2 design.
- The VG is created with `--setautoactivation n`.

**The 2023 LVM+qcow2 design** (https://blog.deckhouse.io/lvm-qcow-csi-driver-shared-san-kubernetes-81455201590e) proposed lvmlockd with sanlock, qcow2 on LVs, and `qemu-storage-daemon` exporting over VDUSE. It left open who extends an LV, fencing, and the process model. Its thin-volume half is the subject of the qcow2 design; this one takes its idea of a shared VG on a LUN without a cluster filesystem.

**Facts about the building blocks**, with the source each was read in:

| Fact | Source |
|---|---|
| Talos activates every VG it discovers with `vgchange -aay --autoactivation event` | `siderolabs/talos` `internal/pkg/lvm/activate.go` |
| lvmlockd with sanlock needs sanlock, wdmd and a watchdog on every host; a host that loses the lease storage must deactivate its LVs within about 40 s or is reset; `lvextend` refreshes remote hosts only under dlm, not sanlock | lvmlockd(8) |
| A shareable OCI volume attaches to up to 32 instances with no write coordination; SCSI-3 persistent reservations exist on iSCSI attachments only | Oracle Block Volume documentation |
| The kernel's generic reservation ioctls register, reserve, release, preempt (with or without abort) and clear on any block device whose driver implements them (SCSI disk, NVMe, device-mapper passing through to every path); reading keys and the reservation through the same interface (`IOC_PR_READ_KEYS`, `IOC_PR_READ_RESERVATION`) is newer than kernel 6.18. The kernel's type numbers differ from SCSI's: `PR_WRITE_EXCLUSIVE_ALL_REGS` (5) is SCSI type 7 | `include/uapi/linux/pr.h`, `block/ioctl.c`, `drivers/scsi/sd.c`, `drivers/md/dm.c` |

## 3. The model

![Shared-LUN pool: objects in the API, processes and devices on two nodes, the LUN](img/shared-lun.png)

<!-- Diagram source: img/shared-lun.d2; build: d2 --pad 30 shared-lun.d2 shared-lun.png -->

Five rules carry the whole design. Each later section applies them.

1. **One metadata writer.** Commands that change VG metadata (`lvcreate`, `lvextend`, `lvremove`, `lvrename`, `lvchange --addtag`) run only in the satellite that holds the Lease of the shared space. All other satellites run `lvchange -ay`, `-an` and `--refresh` on the LVs they attach, and read-only reports.
2. **No extent is freed while a node may still map it.** A node that activated an LV keeps a device-mapper table pointing at its extents until it deactivates. LVM without a lock manager cannot see that from another node. If the coordinator removed the LV and gave the extents to a new volume, the stale node would write into someone else's data. So an LV is removed only after every node that was allowed to activate it has confirmed deactivation or has been fenced. That includes the coordinator itself, which maps a new LV briefly to initialise it.
3. **One qcow2 writer.** Moved to the qcow2 design. Raw volumes need no image writer; rule 2 and the permission of 6.1 cover them.
4. **Unknown means alive.** A node that stopped reporting is assumed to still hold its mappings and still write, until something that can know says otherwise. This holds for a coordinator that stopped renewing its Lease as much as for a node with an attachment.
5. **A confirmation names what it confirms, and intent is recorded before the act.** Permission to map a volume lives in one object and carries an epoch. A node writes down that it is about to map before it maps, and its report that it let go names the epoch it answers. A stale report can delay a decision and cannot justify one.

A volume's data belongs to the shared space, not to a node. A `Resource` in a shared pool is therefore an **attachment**: one node's place at the volume and its report about it. All attachments of a definition are equal; there is no owner replica and no diskless one.

| Object | Scope | Written by | Holds |
|---|---|---|---|
| `SharedSpace` (new) | one per LUN | REST and controller: spec. Coordinator: status | VG identity, capacity, coordinator status |
| Lease `blockstor-shared-<id>` | one per LUN | satellites, through leader election | who the coordinator is |
| `StoragePool`, kind `SHARED_LVM` (new; `SHARED_LVM_THIN` is reserved and refused, D37) | one per node and pool name | as today | the wire rows LINSTOR clients list |
| `SharedVolume` (new) | one per LV | REST and controller: spec. Coordinator: status | size, and who may map the LV (`spec.attach`) |
| `Resource` | one per node and definition | REST and controller: spec. That node's satellite: status | the wire row for the node, and the node's confirmation |

Every field has one component that sets it. Two status fields are also cleared by a second one: `SharedSpace.status.coordinator.node` and `SharedVolume.status.creatingNode` are set by the coordinator that is about to act, and cleared either by that same node or by whoever acts on fence evidence about that node (9.2): the coordinator of a space with reservations after its preempt, or the cascade of `node lost` on a space without. Nobody else sets them and a coordinator never clears another node's except as that fence, so the two writers cannot disagree about a value; status writes go through server-side apply with separate field managers, as the existing satellite and controller writes do (`docs/architecture.md`). Clearing a field that another manager set is not done by leaving it out of an apply, which removes nothing while the other manager owns it: the controller's fence write is a forced apply of exactly these two fields with their empty value, which takes ownership; the coordinator's next apply sets them again by force as well. The channel between nodes is the Kubernetes API.

**Decision (D1): the inter-node channel is the Kubernetes API, not an on-disk mailbox.** vdsm passes extension requests through two LVs on the LUN because its hosts have no other common store. blockstor's satellites already read their intent from CRs and report through status (`docs/architecture.md`). A mailbox would add a second protocol and would not remove the dependency on the API, since the Lease lives there. Cost: with the API server unreachable nothing is created, extended or attached. Running volumes keep working.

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
  reservations: Auto               # Auto | Disabled (section 9.6)
  thick:
    zeroOnCreate: false            # N6, section 5.3
  # thin: the qcow2 design's growth policy; present in the CRD, unused in phase 1
status:
  vgUUID: Hk3s0V-...               # set once, immutable (CEL)
  pvUUIDs: ["Jx2bQa-..."]          # set once per PV
  extentSizeKib: 4096
  vgSeqno: 412                     # after the coordinator's last write
  vgMetadataSHA256: 9f2c...        # of the VG's metadata text after that write (5.2)
  totalCapacity: 1073741824        # KiB
  freeCapacity: 805306368
  coordinator: {node: node-a, since: "2026-12-03T10:00:00Z"}   # may have a metadata command in progress (5.2)
  reservations:                    # section 9
    state: Enabled                 # Enabled | Unsupported | Disabled
    persistThroughPowerLoss: true
    reason: ""
    nodes:
    - {node: node-a, state: Registered, keyEpoch: 1}
    - {node: node-b, state: Fenced, keyEpoch: 3}
  conditions: []                   # Initialized, CoordinatorReady, MetadataConsistent, Reservations
---
apiVersion: blockstor.org/v1alpha1
kind: StoragePool
metadata:
  name: san.node-a
spec:
  nodeName: node-a
  poolName: san
  providerKind: SHARED_LVM         # new; SHARED_LVM_THIN is reserved and refused (D37)
  sharedSpaceID: san-a             # required and immutable for the two new kinds (CEL)
  props:
    StorDriver/LvmVg: san_a
```

**Decision (D2): two new provider kinds, not `LVM` plus a non-empty `sharedSpaceID`.** A shared pool differs from a local one in who creates, deletes and activates, and the existing paths listed in section 10.3 must tell them apart. Deriving that from an optional string that existing clusters may already carry as a pure anti-affinity label would change what those pools do on upgrade. An explicit kind changes nothing for them. The cost is two enum values in one more list each (`pkg/rest/storage_pools.go:522-535`, `internal/cli/pool.go:64-72`, `pkg/satellite/factory.go:68-90`, `pkg/placer/oversub.go:146-160`).

**Decision (D3): thick and thin are two pool kinds over one VG, not a per-volume property.** Phase 1 serves only the thick kind; the thin kind is in the enum and refused (D37). A node that wants both registers two pools, for example `san` (`SHARED_LVM`) and `san-thin` (`SHARED_LVM_THIN`), with the same VG and the same `sharedSpaceID`. Everything in blockstor and in LINSTOR that depends on thinness is keyed by pool kind: oversubscription (`pkg/placer/oversub.go:146-160`), `supportsSnapshots`, the capacity gate. linstor-csi selects by `storagePool`. A per-volume format property would need a second way to express all of that. Both pools report the same free space manager name, so the capacity of the VG is still counted once.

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

The `SHARED_LVM_THIN` column describes the kind the qcow2 design serves; in phase 1 no such pool can be created (D37).

**Decision (D5): LINSTOR clients see `LVM` and `LVM_THIN`.** golinstor and the python client know a fixed set of kinds, the python `sp create` has one subcommand per kind, and a pool with `shared_space` is how LINSTOR itself presents shared storage. A new kind string on the wire would have to be taught to every client. `kubectl` and the `blockstor` CLI show the real kind.

**Decision (D6): `external_locking: true` is refused with 400.** The flag tells LINSTOR that something outside it (cLVM, lvmlockd) arbitrates. Here blockstor arbitrates and nothing external exists. Today the flag is dropped silently; accepting it would promise a mode that is not there. `tests/scenarios/out-of-scope.md:124-130`, which still describes a 501 for `--shared-space`, is corrected with it.

### 4.3 Creating the pool

There are three doors, and only the first one ever writes to the LUN.

**`ps cdp` initialises the LUN, once.** `linstor physical-storage create-device-pool lvm <node> <device> --pool-name <vg> --storage-pool <pool>` with `shared_space` in the body (the field golinstor already has, `client/physicalstorage.go:30-32`; the request struct in `pkg/rest/physical_storage.go:96-138` gains it). The handler creates the `SharedSpace` first, with the one node allowed to initialise it recorded in an annotation. Creation of that object is the claim: a second request for the same id gets `AlreadyExists`, initialises nothing, and only registers a pool. The handler also generates the PV's UUID and records it in the object before anything touches the disk. This door takes `lvm` or `lvmthin` with exactly one device and maps them to `SHARED_LVM` and `SHARED_LVM_THIN`, as N1 does not need to decide for it; in phase 1 `lvmthin` is refused before the space is claimed (D37, known-deltas row 123); it never stamps the device for the local attach path, whose wipe would destroy a LUN other nodes use. The space id is the object's name, so the doors refuse an id that is not a lowercase DNS-1123 subdomain. The named node's satellite then takes the Lease and runs, without `--force` anywhere:

```
pvcreate --uuid <recorded uuid> --norestorefile --metadatasize 64m --pvmetadatacopies 2 <device>
vgcreate --setautoactivation n --physicalextentsize 4m <vg> <device>
```

It refuses when `blkid -p` or `wipefs -n` finds any signature on the device, with one exception that makes the initialisation resumable: a PV label with exactly the recorded UUID and no VG on it is what a node that died between the two commands left behind, and the satellite continues with `vgcreate`. It then writes `vgUUID` and `pvUUIDs` into the status, which are immutable from then on.

**`sp create` registers a node, and writes nothing to the LUN.** `linstor storage-pool create lvm <node> <pool> <vg> --shared-space <id>`, or `lvmthin` with the bare VG name as the driver pool. The node's satellite must see a VG whose UUID equals `status.vgUUID`; otherwise the pool reports `Faulty` with a `VGMismatch` condition. When no `SharedSpace` with that id exists yet, this door adopts a VG the operator created by hand: the object is created from what the node reads, and adoption is refused unless `vgs -o vg_autoactivation` shows it disabled. The call creates the object with the node named in an annotation, after the check of the node's reported VGs (Bug 135's check, which the first door and a pool of an existing space skip, since their VG may not exist yet), and that node's satellite fills in the UUIDs; it writes nothing to the LUN. The pool is then not initialised by blockstor and the two commands above are the documented way to create it.

**Natively**, `blockstor storage-pool create shared-lvm <node> <pool> <vg> --shared-space <id>` (`shared-lvm-thin` is refused in phase 1) or `kubectl apply` of the objects in 4.1; same checks as `sp create`.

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

For the thin kind of the qcow2 design the existing oversubscription ratio applies, with `SHARED_LVM_THIN` already classified as thin.

## 5. The metadata coordinator

### 5.1 Who writes VG metadata

**Decision (D9): a satellite holding a `coordination.k8s.io` Lease, one Lease per shared space.** This is vdsm's SPM with the Kubernetes API in place of sanlock for the election.

| Option | Why not |
|---|---|
| lvmlockd with sanlock | Measured on the stand and rejected as the lock as well (D40). Needs sanlock, wdmd and a hardware or soft watchdog on every host; without the watchdog it hands a dead holder's locks to others with the holder's mappings still writable. Its failure mode is wrong for this use: a node that loses the lease storage for 40 s is reset, with VMs whose disks were fine. Joining a lockspace takes up to minutes. And under sanlock `lvextend` does not refresh other hosts, so the refresh channel of section 6 is needed anyway. |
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

- the named node is fenced, by the evidence of section 9.2; on a space with reservations the new holder preempts its key itself first (9.5);
- the named node is `ONLINE` and its satellite clears the field itself, having checked that no LVM command touching that VG is alive anywhere on the node. The check is host-wide, over the host PID namespace the satellite already runs in (`hostPID: true` in `stand/blockstor-satellite-daemonset.yaml:144` and in the Cozystack chart, `packages/system/linstor/templates/blockstor-satellite.yaml:213`), and not a look at the satellite's own children: an `lvm` process blocked in the kernel outlives the container that started it. After a reboot it is trivially true.

Until then metadata is frozen: nothing is created, deleted or extended in that space. That is the same price D39 sets for attachments, and for the same reason. The alternative, writing after a fixed delay, is listed as **Needs owner (N7)**: it is an explicit exception to rule 4 whose residual risk is "any path stall longer than the delay", which loses or double-allocates LVs.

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
  format: raw                      # raw | qcow2 (the qcow2 design; refused in phase 1, D37); immutable
  virtualSizeKib: 104857600        # what the consumer sees; for raw, the LV size
  physicalSizeKib: 104857600       # floor for the LV size; never decreases (CEL)
  attach:                          # who may map the LV; section 6.1
    epoch: 7
    nodes: [node-a]
    writerNode: ""                 # qcow2 only; empty for raw
    releasing: []
    fenced: []
status:
  phase: Ready                     # Creating | Ready | Deleting | Failed
  creatingNode: ""                 # set while the coordinator has the LV mapped for create
  physicalSizeKib: 104857600
  lvUUID: 0aQ9cF-...
  conditions: []
```

The object name is derived with `naming.Key` (`pkg/naming/naming.go:61`), as every CR name is: a definition name is legal on the wire with uppercase letters and `_`.

- **Create.** `lvcreate --activate n` under a temporary name with a creating tag. Write `status.creatingNode` with the coordinator's own node, and only when that write is acknowledged activate the LV locally. Then `wipefs -a`. Deactivate, clear `creatingNode`, `lvrename` to `<definition>_<volume number>`, the name every LVM provider uses (`pkg/storage/lvm/lvm_thin.go:69-71`), add tags naming the definition, volume number and format, set `Ready`. A qcow2 volume is not created in phase 1: it is left `Creating` with `Created=False`, reason `NotServed` (D37). The temporary name is the existing thick pattern (`pkg/storage/lvm/lvm_thick.go:78-131`). No node activates an LV before `Ready`.
- **A leftover from an interrupted create** is an LV that is, or may be, mapped on the node in `creatingNode`, with a late `wipefs` or header write possibly still queued there. Rule 2 applies to it. The coordinator removes it only when `creatingNode` is empty, or names itself and it has deactivated the LV, or names another node that is fenced or has come back and cleared the field after deactivating. Until then the leftover stays and the create of that volume waits.
- **Extend.** The target is `spec.physicalSizeKib`, raised by the controller when the volume definition grows. `lvextend`, then the status. (The qcow2 design adds growth requests from the writer.)
- **Delete.** Only when the object is being deleted and rule 2 holds: `attach.nodes` and `attach.releasing` are empty, which they become only by confirmation or fence (6.1). Then `lvremove` and the condition `Removed=True`; the controller removes the finalizer on that condition, so satellites only ever write a `SharedVolume`'s status (section 11).

**Decision (D12): the LV has its own object, and its lifetime is explicit.** If the LV lived and died with the replicas, the node-lost cascade (`pkg/store/cascade.go:231-260`) deleting the last attachment would delete data that is intact on the LUN. So: a `SharedVolume` is created by the controller when the first `Resource` of a definition is placed in a shared pool; it is deleted by the definition's deletion, by truncate, by the deletion of its volume definition, and by an explicit delete of the last `Resource` through REST or the CLI, which is what those calls mean in LINSTOR; it is not deleted by the node-lost cascade, by eviction, or by auto-evict. A definition left without attachments keeps its volume, and the next `resource create` or `make-available` attaches to it. Attaching never wipes.

A thick volume does not zero the extents it gets, as the local thick provider does not (`ResizeZeroFills() == false`, `pkg/storage/lvm/lvm_thick.go:61`): a consumer can read what an earlier volume left there. On a local pool that exposes one node's earlier volumes; on a LUN shared by a multi-tenant cluster it exposes any tenant's.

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
    writerNode: ""        # qcow2 only (the qcow2 design); empty for raw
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
    refreshedSizeKib: 104857600    # LV size this node's mapping reflects
    # imageOpenEpoch, forwardStoppedEpoch, requestedPhysicalSizeKib, forwardEndpoint:
    # qcow2 only, the qcow2 design; present in the CRD, unused in phase 1
```

The rules, each enforced where the table says:

| Rule | Enforced by |
|---|---|
| any change of `attach` sets `epoch` to the old value plus one; `nodes` has at most two entries; `writerNode` is empty or a member of `nodes`; `writerNode` changes only when its old value is empty or the old writer leaves `nodes` in the same write; a node that leaves `nodes` enters `releasing` with `sinceEpoch` equal to the new epoch, or `fenced`. The lists carry `maxItems` (`nodes` 2, `releasing` 2, `fenced` 64) so that the rules have a bounded cost | CEL transition rules on `SharedVolume`, so they hold for every writer including `kubectl`; the same checks in `pkg/validate` for clearer errors on the REST and native CLI paths |
| an entry leaves `releasing` only when that node's status shows `releasedEpoch >= sinceEpoch`, or on fence evidence, in which case it moves to `fenced` | the controller; this is the one transition CEL cannot check, because the evidence is in another object. RBAC lets only the controller and the API server write `SharedVolume` specs. A cluster admin who deletes an entry by hand has made a fencing statement |
| a node maps the LV only while it is in `nodes` and `releasing` is empty (qcow2 adds the writer rule, in the qcow2 design) | the satellite, on a direct read from the API server, not from its cache, immediately before acting |
| nobody else holds it: in the same direct read the satellite lists the definition's other attachments. It refuses when one that is neither in `nodes` nor in `fenced` reports a state other than `Inactive` | the satellite |
| intent before action, in this order: write `state: Activating` with the epoch, wait for the acknowledgement, do the direct read, act. It writes `Inactive` and `releasedEpoch` only after the mapping is gone. All actions on one volume are serialised in a satellite: one transition at a time | the satellite. The API never shows less than the truth: a node that died between the write and the action looks active and is treated as active |
| a status counts only for the epoch it names. A report with an `observedEpoch` older than the question is "not confirmed" | the controller. A stale cache can therefore delay a grant and cannot produce one |

An entry in `fenced` is dropped when its node reports `releasedEpoch` at or after it, or when blockstor's `Node` object of that name (not the Kubernetes Node, whose deletion is not evidence, 9.2) and the node's `Resource` of this definition are both gone, as after the cascade of `node lost`. While the `Resource` exists the entry stays, because the direct read of the next attach would otherwise find a stale `Active` outside `fenced` and refuse. Then: a node that is registered again starts with no place in any volume and no mapping it is allowed to keep (D23).

The `INACTIVE` flag on the wire is derived: the controller sets it on every `Resource` whose node is not in `nodes`, and rewrites it when someone changes it. Satellites do not read it for shared pools. `resource activate` and `resource deactivate` on a shared pool run the logic of `make-available` and `unmake-available` (section 8.1), so there is one gate and every door leads to it.

A definition with several volumes has one `SharedVolume` per LV, and the controller moves them together; each is safe on its own if the controller stops half way.

A `Resource` is created with its node outside `nodes`: inactive. Only `make-available` or `resource activate` maps anything.

**Decision (D32): attachments are born inactive, the first one included.** golinstor's description of LINSTOR suggests its first replica in a shared pool is active. Here that would map the LV at CreateVolume on whatever node autoplace picked, with no consumer there; if that node then died, D39 would block a volume nothing ever used until the node was fenced. What LINSTOR really does is experiment E8, and a difference becomes a known-deltas row.

**Decision (D13): attachments are symmetric replicas with the pool set, not one owner plus diskless clients.** With an owner, deleting or losing the owner's node is a data event and something has to re-home ownership. With diskless clients, linstor-csi's topology excludes exactly the nodes that can reach the data, and three existing paths (diskless toggle, auto-diskful, the diskless delete) treat such a replica as having nothing to lose. An `unmake-available` leaves the `Resource` in place: it costs one small CR per node and definition and avoids deciding which attachment is the last.

**Decision (D38): a shared replica reports its volume as a local STORAGE-only one does.** The volume status carries the device and the applied size and no DRBD disk state, so `linstor r l` shows `Created`, like any STORAGE-only resource, and `Unused` or `InUse` from the LV's open count. Reporting `UpToDate` would claim a replication state there is none of, and tooling that reads it (the `linstor` client, monitoring, linstor-csi's checks) would take an attachment for a DRBD replica. The open count is the one thing kept beyond what a local volume shows, because it is the observed state the gate (6.1) and the user act on.

### 6.2 Thick volumes

The LV is raw and the device is `/dev/<vg>/<definition>_<number>`, the path a local LVM pool reports. Nothing runs between the consumer and the LV. Attach is the intent write of 6.1 followed by `lvchange -ay`; detach is `lvchange -an` once the open count is zero, followed by the release report.

Resize: the controller raises `spec.physicalSizeKib`, the coordinator extends, and every node with the LV active runs `lvchange --refresh` and reports `refreshedSizeKib`. The resize is complete when all active nodes report the new size.

The resize request (`vd set-size`, linstor-csi's ControllerExpandVolume) waits for this the same way it waits for the replicas of a local volume (`pkg/rest/vd_resize_wait.go`): every replica that is not `INACTIVE` and has reported an applied size is awaited until its applied size reaches the target, and a replica reports as applied the size it refreshed its mapping to. In the migration window two replicas are active and both are awaited. A shared replica is STORAGE-only and carries no DRBD connections, so the "cut off from a diskful peer" skip of the DRBD path, which answers early with `WARN_NOT_CONNECTED`, never applies to it. A replica whose node is in no volume's `attach.nodes` is `INACTIVE` and is not awaited; a node still letting go keeps its old mapping until it unmaps, and a node that maps the LV later maps it at its current size. A replica on a node whose satellite is not ONLINE is skipped with `WARN_NOT_CONNECTED` and refreshes when it reconnects, as for a local volume. Pinned by `TestVDGrowWaitsForBothActiveSharedReplicas`.

### 6.3 Thin volumes

Moved to the qcow2 design, a follow-up (D37), with decisions D14 and D33.

### 6.4 When the LV is full

Moved to the qcow2 design, a follow-up, with decision D15. A thick volume is fully allocated at create and cannot run out of space.

### 6.5 Layers above

`LUKS` on a shared pool and `DRBD` on a shared pool are refused when the definition or the replica is created. A definition that names no layer list, neither itself nor through its group, gets `STORAGE` written onto it when its first replica or an autoplace goes into a shared pool, instead of the `DRBD,STORAGE` default: a StorageClass without `layerList` then works, and only an explicit `DRBD` or `LUKS` is refused. DRBD over one copy of the data replicates nothing. LUKS needs one password per volume shared by all attachments, where blockstor has one per replica (`docs/encryption-keys.md` D4); that is a follow-up. A definition's replicas must all be in pools of one shared space; mixing with local pools is refused.

### 6.6 Snapshots and clones

**Decision (D16): none in this pull request; qcow2 chains as a follow-up; LVM snapshots never.**

- An LVM snapshot of a thick LV puts copy-on-write tables into the kernel of the node that has the origin active. They cannot be loaded consistently on several nodes, and lvmlockd itself forbids shared activation of snapshot origins. Both shared kinds report `supports_snapshots: false`, and the existing refusal for such pools answers CreateSnapshot.
- Snapshots of qcow2 volumes as chains of layers belong to the qcow2 design.
- A clone of a thick volume is a full copy and needs a quiesced source; follow-up.

## 7. VDUSE export

Sections 7.1 to 7.4 moved to the qcow2 design, a follow-up, with decisions D17, D18 and D19. A thick volume has no daemon in its path. Section 7.5 concerns thick volumes as well and stays.

### 7.5 Host LVM and guest volume groups

An active thick LV may contain a guest's own PV. The host's LVM, and on Talos its automatic activation, would find it and activate the guest's volume group on the host, which keeps the device open and blocks detach. `--setautoactivation n` protects the shared VG, not the guests' VGs. The host therefore needs an LVM `global_filter` that rejects the LVs of the shared VG (`/dev/<vg>/*` and their `/dev/mapper` names). The stand already writes the host's `lvm.conf` (`stand/up.sh:156-175`). How Talos 1.14's activation behaves here is experiment E3. This hazard exists today for storage-only volumes on local LVM pools.

## 8. Attaching on several nodes and live migration

### 8.1 The calls

`make-available` on a node, and `resource activate`, for a definition in a shared pool. "Active elsewhere" means another node is in `attach.nodes`; "in use" is that node's `status.inUse`, the open count of its device, read under the current epoch.

| Situation | Without `auto_manage_dual_primary` | With it (RWX block) |
|---|---|---|
| the node has no pool of the definition's shared space | refused, naming the space; no diskless replica is created | the same |
| no `Resource` on the node yet | one is created with the node's pool of that space | the same |
| nothing active elsewhere, `releasing` empty | this node becomes active | the same |
| active elsewhere, that node online and not in use | a move (8.2) | the same |
| active elsewhere and in use | refused with `FAIL_IN_USE` | a second consumer: both nodes active (8.3) |
| two nodes already active | refused with `FAIL_EXISTS_LIVE_MIGRATE` | accepted only as a repeat for one of the two, as for DRBD |
| a node in `nodes` or `releasing` is offline | refused until that node is fenced or back (section 9) | the same |
| the space has reservations and this node's entry is not `Registered` | refused with `FAIL_IN_USE`, naming the node's state (D50) | the same |
| the definition holds a qcow2 volume | refused with 400 before anything is written (D37) | the same |

The last row is where a shared pool differs from DRBD on purpose: `docs/live-migration.md` counts a replica on an `OFFLINE` node as in use nowhere, because DRBD quorum stops an isolated Primary. Nothing stops an isolated writer on a LUN.

The flag itself is accepted on shared pools from the first stage that attaches anything: linstor-csi sends it on every publish of an RWX block volume (section 2.2), so refusing the flag would refuse every such attach.

The call answers when the node reports a device path under the new epoch, bounded by the 10 s the DRBD path already uses (`docs/live-migration.md`). When the bound runs out, linstor-csi finds no path, fails the publish and retries.

`unmake-available` and `resource deactivate` on a node: `FAIL_IN_USE` while the device is open, as today. Otherwise the node moves from `nodes` to `releasing`. On an offline node the same write is made and the call succeeds, but the entry stays in `releasing` and keeps blocking; linstor-csi treats both answers as success anyway (section 2.2).

**Decision (D35): what the gate does with a call that cannot be answered at once.** Two situations clear by themselves within seconds: the volume's LV is not created yet (the `SharedVolume` is not `Ready`), and the target is still in `releasing` after its own detach. `make-available` waits both out inside its 10 s bound and only then refuses with `FAIL_IN_USE`, which linstor-csi retries. A report of another node that does not name the current epoch, or that says `Activating` or `Deactivating`, counts as in use: an unknown state is a live one (rule 4), so a stale cache can turn a move into a refusal but never into a grant. A refusal writes nothing. The refusal codes are `FAIL_IN_USE` for "in use", "not fenced yet" and "still letting go", `FAIL_EXISTS_LIVE_MIGRATE` for a third node, and `FAIL_INVLD_STOR_POOL_NAME` for a node outside the space or a definition holding a qcow2 volume (docs/cli-parity-known-deltas.md row 122).

**Decision (D36): the satellite and the controller around a deleted replica.** A replica being deleted is released by the controller like an `unmake-available` (its node leaves `nodes` for `releasing`), and its satellite keeps the replica's finalizer until the node is in no volume's `nodes` and nothing of it is mapped. A replica that is gone counts as released for draining `releasing`, so the finalizer does not have to wait for its own last report to be read. The satellite looks at each shared replica every 5 s, because the open count and the LV size change without any object changing, and sweeps for orphan mappings every 30 s. `fenced` keeps at most 64 entries; the oldest is dropped first when a new one would exceed it.

**Decision (D20): one active node, two only for a second RWX consumer.** Two idle mappings of a thick volume would do no harm to the data, and the invariant is kept anyway: the set that fencing has to reason about stays small, and the qcow2 design, where a single image writer is required, uses the same gate.

### 8.2 The transitions

Every change is one write to `spec.attach` that the CEL rules accept, followed by waits on epoch-qualified confirmations. `writerNode` is used by the qcow2 design and stays empty for raw.

| Transition | The write (epoch always +1) | Who waits for what |
|---|---|---|
| first attach on A | `nodes: [A]` | A maps and reports `Active` |
| detach from A, no successor | `nodes: []`, `releasing: [A]` | A closes gracefully, unmaps, reports `releasedEpoch`; the controller then empties `releasing` |
| move from idle A to B | `nodes: [B]`, `releasing: [A]`, in one write | A lets go as above. B does nothing until `releasing` is empty, then maps |
| second consumer on B while A is in use | `nodes: [A, B]` | B maps at once |
| the second consumer is cancelled | `nodes: [A]`, `releasing: [B]` | B unmaps and reports |
| the first of two lets go (a migration completes) | `nodes: [B]`, `releasing: [A]` | A unmaps and reports |
| attach on B after A was fenced | fence evidence first moves A to `fenced` (9.2); then `nodes: [B]` | B maps; `releasing` is already empty |
| delete | requires `nodes` and `releasing` empty | the coordinator removes the LV |

Nothing here is specific to migration except the row with two nodes. A move and a migration's completion are the same write.

### 8.3 Two consumers of a thick volume

Both nodes map the LV. There is no cache between the consumer and the LUN on either side, so the two devices are the same disk. A resize while two nodes are active is refreshed on both.

**Decision (D34): what two consumers do with the disk is their contract, and the limit of two nodes is the only guard.** blockstor cannot tell a live migration from any other second RWX block consumer: the call is the same. linstor-csi can for DRBD, by looking at KubeVirt's migration objects, and deliberately skips that check for `storage`-only stacks (`pkg/driver/driver.go:856-866`). So the "in use elsewhere" row is also reached by a VM restarted on B while its old virt-launcher on A is still terminating, and then two guests write one disk. In a real migration the target QEMU opens the disk and does not write until the source has stopped. This is what ReadWriteMany block means, and it is stated here so that nobody reads section 8 as a promise that blockstor recognises migrations.

**Needs owner (N5): should blockstor check for a KubeVirt migration itself before admitting the second consumer.** It would need the PVC behind a definition and read access to `kubevirt.io` objects from the API server, and it would make blockstor's answer differ from LINSTOR's for the same call. Proposed: no.

### 8.4 Two consumers of a thin volume

Moved to the qcow2 design, a follow-up, with decision D21. In phase 1 a definition holding a qcow2 volume is refused before the gate (D37).

## 9. A second node and live migration

KubeVirt needs the volume on two nodes at once. It publishes the volume on the target when the target pod starts, before any memory is copied. The target QEMU opens the disk and then stays silent until the switchover, except for one thing: a disk opened with O_DIRECT is probed for its alignment with a read of the first sector (QEMU's `block/file-posix.c`, from knowledge). At the switchover the source QEMU flushes its disks and stops for good, and the target starts doing I/O. The source is unpublished only after the source pod is gone, seconds to tens of seconds later. Nothing tells the storage layer when the switchover happens.

The owner's decision: no NBD forwarding. A volume with two nodes is in a **shared mode** that it enters and leaves, and outside of it the volume is exclusive, as in every section above.

### 9.1 Shared mode

A volume is in shared mode while `attach.nodes` has two members. Entering it, when `make-available` arrives for B while A has the volume:

1. The gate writes `nodes: [A, B]`, `writerNode: A`, epoch e, and in the same write raises `spec.physicalSizeKib` to `spec.maxPhysicalSizeKib`.
2. The coordinator extends the LV to the cap, ahead of everything else in its pass. A refreshes and reports `refreshedSizeKib` equal to the cap. A's growth marks are off from here on (7.1).
3. B waits until the volume's status and A's report both show the cap. Then it runs `lvchange -ay`: the LV is active on both nodes. It asks its supervisor for a parked device (9.2) and reports `Active` with the device path.

When the VG cannot hold the cap, the extension fails, B's `make-available` is refused with `FAIL_NOT_ENOUGH_FREE_SPACE`, the gate takes B out again, and the volume goes on running on A.

Leaving it, when one of the two is unpublished: the gate drops that node into `releasing`, makes the other the writer if it is not, and the leaving node detaches (9.2). The volume is exclusive again and its marks are armed again; with the LV at its cap they have nothing to do.

What shared mode buys:

- While two nodes map the LV, its size and the VG metadata do not change, and neither node has to refresh.
- Moving the image between the two nodes takes no LVM command and does not involve the coordinator.
- A takeover never meets a growth suspend. The only thing I/O can wait for is the other node.
- Every daemon opens the LV with `cache.direct=on`, as always (Q11), so no host page cache holds blocks of the image on either node.

What it costs, and this is the price of the decision:

- **The volume is thick from its first live migration on.** `spec.physicalSizeKib` never decreases and an attached LV is not shrunk. A 1 TiB volume with 100 GiB written takes about 920 GiB of the VG the first time its VM migrates, and keeps it. On a platform that drains nodes by migrating VMs, a qcow2 pool turns into a thick pool with qcow2 overhead over time, until the give-back of 13.4 exists. This is QN9.
- **A migration needs that space free** at the moment it starts, and it needs the coordinator: with the coordinator away no volume can enter shared mode, so no VM on a qcow2 volume migrates.
- The growth reserve of section 10 does not protect other volumes from it: the extension to the cap uses everything, like any extension.

### 9.2 One opener, also in shared mode

Bypassing the host page cache is necessary and not sufficient. A daemon that has a qcow2 open keeps, in its own memory: the header and the L1 table, read once at open; a cache of L2 tables and of refcount blocks; and the position from which it searches for free clusters. None of it is re-read. The source writes into a region the image has never touched: its daemon allocates a new L2 table, writes it, and updates one L1 entry on the LUN. A daemon on the target that opened the image earlier still has the old L1 in memory. It reads that region as zeros. When it writes, it allocates from refcounts it read earlier, hands out clusters the source has used since, and overwrites them. O_DIRECT changes nothing here, on either node.

**Decision (Q16): in shared mode the LV is active on both nodes, and the image is open on one of them at a time. The right to open it goes to the node that has I/O; the other node's device holds its requests until the image arrives.** Rule 3 stands as it is. The daemon that serves a node is started after the previous holder's daemon is gone, so everything it knows it read from the LUN after the last flush: there is no cache to invalidate, because there is no cache yet.

The node without the image has a **parked device**: the VDUSE device and the consumer's `dm-linear` exist, the LV is active, and no daemon is behind the device. A request sent to it waits in the virtqueue, without an error and without a timeout, and is served by the daemon that comes next. This is the state a volume is in for a moment whenever its daemon is restarted, and it is measured (2.3): a read issued while no daemon ran completed after the restart.

A takeover, B without the image, A with it, epoch e:

1. A request arrives on B's parked device. B's supervisor sees it (it polls the disk's `inflight` counter every 100 ms) and lists the device as waiting; B's satellite writes `ioWaitingEpoch: e` into its report.
2. The controller, for a member of `nodes` that is not the writer, is not in `releasing` and reports `ioWaitingEpoch` equal to the current epoch: `writerNode: B`, epoch e+1.
3. A's satellite sees that it is not the writer. It tells the supervisor to park the device: `quit` to the daemon, which completes the requests it has, flushes, closes the image and leaves the kernel device; after the stop timeout, SIGKILL. Only when the process is gone does A remove `imageOpenEpoch` and report under e+1. From here A's own requests wait as B's did.
4. B's satellite follows the attach of 8.2 from step 1: intent with `imageOpenEpoch: e+1`, a direct read that shows no other `imageOpenEpoch`, then the supervisor starts a daemon on the image under the same VDUSE name. Before the daemon starts, the supervisor drops the page cache of the consumer's device and of the VDUSE disk on B (`BLKFLSBUF`), so that a buffered reader does not see what the node cached when it had the image before.
5. The daemon opens the image, attaches to the device, and the waiting requests are served.

Why this is safe: step 4 is the check every attach makes, and it passes only on A's own statement, under the new epoch, that its process is gone. Whatever A acknowledged is on the LUN, because A's export is write-through; a SIGKILL in step 3 can leak clusters and cannot lose a write. If A does not answer, B waits; if A is dead, B waits for the fence evidence, as any attach does. Nothing in the path guesses that the other side has stopped.

How a parked device comes to exist on a node that has never had the image: the supervisor starts a drain daemon (8.4) under the volume's VDUSE name, which creates the device and answers the kernel's partition scan with errors; it binds the device, creates the `dm-linear`, and quits the drain daemon. The image is not opened.

Detaching a parked device: a drain daemon again, so that a request that is waiting fails instead of blocking the teardown, then the order of 8.3 and `lvchange -an`.

### 9.3 A KubeVirt migration, step by step

T is the time of one takeover: up to 0.1 s to notice, three writes through the API, one daemon stopped and one started. The target is 2 s. It is not measured (X9).

| Step | What the storage does | Who waits |
|---|---|---|
| the target pod starts; the volume is published on B | enters shared mode (9.1) | nobody; the target pod's start is longer by the extension round trip |
| the target QEMU opens the disk and probes it with one read | a takeover A to B: the probe is I/O like any other | the target's open, for T. The source guest's I/O, from the moment A parks until the image is back: up to 2 T, once |
| the source guest's next request | a takeover B to A | counted above |
| memory is copied | nothing; A has the image, B is parked and silent | nobody |
| switchover: the source flushes and stops, the target runs | the target's first request: a takeover A to B | the target guest, for T, on top of the migration's own downtime |
| the source pod ends; the volume is unpublished on A | leaves shared mode; A's parked device is removed | nobody |
| the migration fails or is cancelled before the switchover | B is unpublished; leaves shared mode | nobody. The volume stays at its cap |

So there is no hook at the switchover and none is needed: the trigger is the first request of the node that does not have the image. The target guest's stall of T is well inside the 30 s of a virtio-scsi guest; the source's stall of up to 2 T at the start is the visible cost of every migration, also of one that fails later.

The other trigger that was considered is the source's release: hold the target's device, suspended or parked, until the source node is unpublished. Its stall is the time from the switchover to `ControllerUnpublish` on the source: the source pod's termination, the kubelet's unmap, the deletion of the VolumeAttachment. That is 10 to 40 s by estimate, not measured, with nothing that bounds it, against T. And it deadlocks before that: the target's open-time read would wait for a release that comes only after the migration, so the migration never starts.

### 9.4 What remains at risk

- **Two consumers that both do I/O stall each other.** Each change of hands costs both sides T. It is correct and unusable. Two nodes on a qcow2 volume are for a live migration; a workload that needs two nodes on a block device at once belongs on the raw pool. The space reports a condition `Contended` on a volume whose image changes hands more than a few times a minute, and a counter per volume.
- **Anything on the target node that reads the device takes the image from the running VM.** The one expected read is QEMU's probe. Host udev or an agent that scans block devices would add more, each a stall of the source; X12 has to show that the host leaves these devices alone.
- **The takeover at open hits a running VM** on every migration. Avoiding it needs a way to tell that read from a guest's, which the storage layer does not have (13.4).
- **A parked device has no daemon for the whole of the memory copy.** The kernel gives a VDUSE daemon 30 s to answer a control message and marks the device broken after that (`drivers/vdpa/vdpa_user`, from knowledge). Control messages come with changes of the device's state, not with I/O, and none is expected while a device is parked; that has to be shown for an hour, not for the seconds measured so far.
- **A takeover needs the API and the controller.** With the API away at the switchover the target guest's I/O waits: a pause, with the virtio-scsi limit of 30 s.
- **Noticing waiting I/O rests on a sysfs counter**, and on a 100 ms poll.
- **A VM whose disk is not opened with O_DIRECT** reads through the host page cache of the consumer's device. Step 4 drops that cache; a page read between the drop and the first write of the other side is the same data and harmless, but the drop is one more thing that must not be forgotten on any path that gives a node the image.
- Unchanged from phase 1: a node declared dead that was not, and wrote.

### 9.5 Alternatives and the experiment

| Rejected | Why |
|---|---|
| **NBD forwarding**: the second node's daemon is a client of the first node's daemon, one open image serves both | the owner's decision. For the record: it gives both nodes coherent reads and writes, so no takeover at open and no thick LV; it costs a network hop for the guest's I/O from the switchover to the unpublish, an NBD server and a key per volume |
| Both daemons open the image, with O_DIRECT | 9.2: stale L1, L2 and refcounts; reads of zeros, clusters allocated twice |
| The target's daemon opens the image inactive and is activated at the handover (`blockdev-add` with `active: false`, `blockdev-set-active`, QEMU 10) | activation re-reads what a fresh open reads, so it is no safer and hardly faster than starting the daemon after the other is gone. And the `vduse-blk` export refuses an inactive node, so the target would still have no device behind which to wait; only the NBD export accepts one. Worth another look if upstream lets `vduse-blk` export an inactive node and hold its requests |
| A reader on the target that drops its caches periodically | stale between two drops |
| Allocate all metadata on entering shared mode, so that no write changes L1, L2 or refcounts and two openers behave as on a raw LV | this would remove the takeover altogether. QEMU has no operation that preallocates the unallocated part of an open image; writing zeros over it takes as long as filling the disk, and allocating without writing shows the guest whatever was on those extents before |
| Hold the target until the source is unpublished | 9.3: a stall of tens of seconds, and the migration cannot start |
| Serve reads on the target from somewhere, hold only writes | after the switchover the guest's reads need the real data, and the probe at open cannot be told from them |
| Watch KubeVirt's migration objects for the phase | ties the storage to one consumer's API, and the target's requests still have to wait for a takeover |

**X9**, on the stand, with real KubeVirt migrations. It passes only if all of this holds:

1. A VM with a qcow2 volume runs `fio` with verification that keeps writing into regions the image has not allocated yet, so that the source allocates L2 tables and updates L1 while the target is attached. Migrate it back and forth 50 times, some migrations cancelled half-way.
2. In the guest: no I/O error, no timeout, `fio` verifies. Guests with virtio-blk and with virtio-scsi.
3. After the run, with the VM stopped: `qemu-img check` on the LV reports no errors (leaks only if a daemon was killed), and the data read through a fresh daemon equals a checksum the guest took before it stopped.
4. Recorded per migration: the number of takeovers (three are expected), T for each, the longest request latency the guest saw on the source at the start and on the target after the switchover.
5. The source's daemon, satellite and node killed at each step of 9.2: two reports with `imageOpenEpoch` never exist at once, and the target gets the image only after the fence evidence.
6. A device left parked for an hour, then used.
7. A negative control on a scratch volume: two daemons opened on one image on purpose, the same workload, and the checks of point 3 must fail. A test that cannot see the corruption proves nothing.

If X9 fails, stage 5 is left out, the second node stays refused with `FAIL_INVLD_LAYER_STACK`, and a migration fails loudly with nothing at risk.

## 10. Compatibility with the LINSTOR API and linstor-csi

### 10.1 The linstor-csi flow

A StorageClass for KubeVirt disks on a shared pool:

```yaml
parameters:
  linstor.csi.linbit.com/storagePool: san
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
| ControllerPublish | `make-available`, `auto_manage_dual_primary` for RWX block | section 8.1; `device_path` is the LV, `/dev/<vg>/<definition>_<number>` |
| ControllerUnpublish | `unmake-available` | the node leaves `attach.nodes`; its row shows `INACTIVE` |
| ControllerExpand | volume definition modify | 6.2 |
| DeleteVolume | truncate with `delete_empty_resource_definition` | refused with `FAIL_IN_USE` while a node is in use; otherwise the nodes let go, then the LV is removed |
| CreateSnapshot | snapshot create | refused: the pool reports no snapshot support |
| GetCapacity | pool view | one number per space |

The wire shows each attachment as an ordinary storage-only replica with its pool, without `DISKLESS`, with `INACTIVE` when its node is not in `attach.nodes`.

### 10.2 Refusals that change

| Today | After |
|---|---|
| `refuseAutoplaceMultiPlaceWithoutReplication`: `place_count > 1` without DRBD is refused (`pkg/rest/autoplace.go:472-490`) | still refused on local pools. On pools of the two shared kinds it places that many attachments on different nodes of one space, all inactive, over one LV. The `TODO(shared-lun)` goes; no `--shared-lun` flag is added, the pool kind says it |
| placer: pools with one `sharedSpaceID` are anti-affine (`pkg/placer/placer.go:772-780`) | unchanged for `LVM` and the other old kinds. For the shared kinds it is inverted: all attachments of a definition are in one space, chosen among the spaces with enough member nodes as the one with the most free capacity; when none has enough the autoplace is refused with 409 before anything is written. A shared pool is a candidate only when the filter names it (storage pool, pool list or provider list): a group that names no pool keeps placing on local pools as before |
| `requireDRBDForDualPrimary`: no DRBD, no dual primary (`pkg/rest/live_migrate.go:206-222`) | on a shared pool the flag is accepted from stage 3, because linstor-csi sends it on every RWX block publish; the "in use elsewhere" row of 8.1 is served from stage 4. `TestMakeAvailableDualPrimaryNeedsDRBD` keeps pinning the refusal for a local pool |
| `ContainsReplicationLayer` with its `TODO(shared-lun)` (`pkg/api/v1/layer_stack.go:99-108`) | stays "DRBD only": a shared pool does not replicate, and the callers (tiebreakers, quorum) are right to skip it. The TODO goes; a separate predicate answers "is this a shared pool kind" |
| `make-available` creates a `DISKLESS` replica (`pkg/rest/autoplace.go:2814-2830`) | on a shared pool it creates an attachment with the node's pool, or refuses when the node has none |
| `resource activate` and `deactivate` toggle a flag (`pkg/rest/resource_adjust.go:97-141`) | on a shared pool they run the `make-available` and `unmake-available` logic (6.1) |
| `node lost` and `node delete --force` cascade (`pkg/store/cascade.go:231-292`) | on a space without reservations they are the administrator's override and first record the node as fenced (9.2); on a space with reservations they only remove the node, and the coordinator preempts its key before anything of it is given away (D45) |
| known-deltas row 113, `MISSING_FEATURE`, permanent | rewritten: served for `SHARED_LVM`; the refusal of the qcow2 kind is row 123. What upstream answers in each row of the table in 8.1 has not been compared against an oracle (E8), so the row says "served, not compared" instead of claiming parity |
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

**CRDs.** Two new kinds, `SharedSpace` and `SharedVolume`; two values added to the `providerKind` enum of `StoragePool` (`SHARED_LVM_THIN` refused until the qcow2 design, D37) with a CEL rule that they require an immutable `sharedSpaceID`; an optional `status.shared` on `Resource`; the field comment of `status.inUse`, which says "DRBD reports the resource as primary" (`api/v1alpha1/resource_types.go:412-414`), is widened to the open count it now also carries. `SharedSpace.spec.reservations` and `status.reservations` (D47, D48) replace `spec.fencing`, whose only value was `Manual`; the field was never in a release, so it is removed rather than deprecated, and an object that still carries it loses it on the next write. All additive otherwise, `v1alpha1` stays. RBAC: only the controller and the API server write `SharedVolume` and `SharedSpace` specs; satellites read both kinds and write their status, read Kubernetes Nodes (the coordinator reads the out-of-service taint, D45), and create Events.

**Existing clusters.** A pool with kind `LVM` and a `sharedSpaceID` keeps today's meaning, an anti-affinity label, and is never converted. Nothing changes for a cluster without pools of the new kinds: no Lease is created and no new process runs. A satellite older than this change does not know the new kinds, so a shared pool is created only after every satellite is upgraded; the create call checks the kind against what the node's satellite registered support for and refuses otherwise. The satellite's heartbeat writes the kinds it serves to `Node.status.storageProviders`.

**The LINSTOR converter.** `linstor-migrate` does not read LINSTOR's shared space name today. **Decision (D27):** a LINSTOR pool with one is skipped together with the replicas in it, and reported. Adopting it would need the VG to match section 4.3 (autoactivation off) and LINSTOR's activation state to be mapped, and no such cluster is known to exist. The runbook in `docs/linstor-migration.md` gets the line.

## 12. Plan

The work ships in two phases (D37). Phase 1, this document, is one pull request with stages 1 to 4, 4b and 7; stages 5 and 6 are phase 2 and belong to the qcow2 design. Commits are grouped in stages, in this order; each stage is reviewable and testable on its own, and none leaves the tree in a state where a volume can be attached without the guards that protect it.

| Stage | Content | What works after it | Gated by |
|---|---|---|---|
| 1 API and refusals | This document. `SharedSpace`, `SharedVolume` with the CEL rules of 6.1, the two kinds, `status.shared`. Wire mapping (4.2), `external_locking`. Every guard and refusal of 10.3, and of 6.5. No pool can be initialised and nothing can attach | today's behaviour, minus the hazards; all of it testable in L1 and envtest | none |
| 2 Coordinator | The Lease, takeover on evidence, the deadline, the metadata check and copy (5.2). Pool creation through the three doors (4.3). `SharedVolume` create, extend, delete (5.3). Capacity (4.4) | a shared pool exists and volumes are created and deleted on the LUN; nothing attaches | E2, E7 |
| 3 Attach, thick | The attach provider. The permission model and the transitions of 8.2 for one active node. `make-available`, `unmake-available`, `activate`, `deactivate`; `auto_manage_dual_primary` accepted, the "in use elsewhere" row refused. The API lock of 9.2 and D23. The node property and topology (10.4). Thick resize | a thick RWO or RWX volume created, attached, resized, moved between nodes and deleted through linstor-csi; coordinator failover | E3 |
| 4 Second consumer, thick | The two-node rows of 8.1 and 8.2 for raw | KubeVirt live migration on a thick volume | stage 3 on the stand |
| 5 QSD and thin (phase 2) | The QSD image, DaemonSet and supervisor (7.1); the machine configuration for the modules (7.2). The thin kind: qcow2 create, attach and detach (7.3), write-through (D33), growth and suspend (6.3, 6.4), virtual resize, crash recovery (7.4). The "in use elsewhere" row refused on thin | a thin RWO or RWX volume through linstor-csi; a daemon killed under load loses nothing | E1, E5, E6, E9, E10 |
| 6 Second consumer, thin (phase 2) | Forwarding and handover (8.4), the key Secret | KubeVirt live migration on a thin volume | E4; left out if E4 fails |
| 4b Reservations | `pkg/sharedlun/reservation` (D41); `spec.reservations` and `status.reservations` (D47, D48); the probe; satellite registration and its check (D44); the coordinator's preempt on evidence, its key reconcile and re-admission (D45, D46, D49); the takeover of 9.5; the gate of D50; wire warnings, condition, Events, metrics, printer columns. `spec.fencing` goes | a node declared dead is fenced in the storage before its volumes move; a LUN without reservations is reported as such | E12, E13 on a conforming target |
| 7 Documentation and stand | known-deltas rows 113 and 123, `docs/linstor-csi-compatibility.md`, `docs/live-migration.md`, `docs/usage.md`, the README roadmap; the cli-matrix script and replay file; the run on the OCI stand | the "Shared-LUN provisioning" roadmap item is closed | N3 |

Stages 1 to 4, 4b and 7 are phase 1: shared thick LVM. Stages 5 and 6 are listed so that the order of D28 stays readable; their content is the qcow2 design.

Follow-ups, each its own pull request:

| Follow-up | Why not now |
|---|---|
| Thin volumes: qcow2 on an LV, the VDUSE export, the second consumer by forwarding (stages 5 and 6) | phase 2, the qcow2 design (D37) |
| Snapshots and clones of thin volumes as qcow2 chains (6.6) | needs its own design section; independent delete of a layer means online merges |
| LUKS on shared pools | one password per volume instead of per replica |
| Multipath devices (D8) | filter and path handling; the reservation ioctls already register every path of a dm-multipath device |
| Setting APTPL at registration through `SG_IO` | Linux's generic register cannot ask for persistence through power loss; whether to add a SCSI-only write path for it is open (N8) |
| Clone of a thick volume | a full copy from a quiesced source |

**Decision (D37): phase 1 is thick only, and the qcow2 kind is refused.** The work ships in two phases. Phase 1 is stages 1 to 4 and the documentation of stage 7: shared thick LVM. Stages 5 and 6 are phase 2. Until phase 2, `SHARED_LVM_THIN` is refused at every door with one error ("provider kind SHARED_LVM_THIN (qcow2 volumes on a shared LUN) is not served yet; use SHARED_LVM for thick volumes"): `sp c` with the kind (400), `ps cdp lvmthin --shared-space` (400, before the space is claimed), resource create into such a pool and autoplace that names it (400), and `make-available` or `resource activate` of a definition that already has a qcow2 volume (400, before anything is written). The satellite never maps the LV of a qcow2 volume: mapped raw it would hand the consumer the image's metadata as data, so the attacher reports the replica inactive instead. Satellites still advertise the kind, so the refusal does not depend on a satellite being up to date.

**Decision (D28): thick before thin, and no QEMU before stage 5.** Stages 1 to 3 contain every decision about ownership, coordination and fencing, which is where a mistake loses data, and none of the new runtime. Stage 1 is separate because it only removes hazards and can be reviewed without a LUN. Stage 4 is separate from 3 so that single attach is validated on the stand before a second node is allowed in.

## 13. What is not verified

The measurements made so far on the three-node stand (Talos v1.14.2, kernel 6.18.54) concern the qcow2 export and moved with it to the qcow2 design. No run on a shared LUN has been made yet for phase 1. An experiment is a throwaway run on the stand before the stage it gates; its result is recorded here.

| # | Question | Rests on | If the answer is no |
|---|---|---|---|
| E1 | Moved to the qcow2 design | | |
| E2 | Do `lvchange -ay`, `-an`, `--refresh` work with `metadata_read_only=1` | lvm.conf documentation | drop the setting (D11) |
| E3 | After a Talos reboot is nothing of the shared VG active; does the host leave guest VGs on active LVs alone with the filter of 7.5 | Talos source, lvmautoactivation(7) | the filter needs another discriminator, or guest VGs are a documented limitation |
| E4 | Moved to the qcow2 design | | |
| E5 | Moved to the qcow2 design | | |
| E6 | Moved to the qcow2 design | | |
| E7 | LVM command time and metadata use at 1000 and 5000 LVs with a 64 MiB metadata area; size of one `vgcfgbackup` file | assumption | change D7 before the first VG is created; it cannot be changed after |
| E8 | What LINSTOR answers to `make-available`, `unmake-available` and `resource create` on a shared pool, whether its first replica is active, and what its replicas look like on the wire | golinstor comments only | record the differences in the known-deltas file |
| E9 | Moved to the qcow2 design | | |
| E10 | Moved to the qcow2 design | | |
| E11 | Does a node that gains the space property after the CSI node plugin registered become schedulable without restarting the plugin | linstor-csi source | restart the plugin as part of adding a node to a space; document it |
| E12 | On a target that implements reservations correctly (LIO, a SAN): does preempt-and-abort reject writes queued behind a stalled path once the path returns; is the key list right after a preempt; is the reservation kept through a target restart with persistence on | SPC-4; the stand's userspace target mislabelled keys after a preempt and has no persistence | the coordinator cannot trust the key list on such a target and reconciles less (D46); document conforming targets only |
| E13 | Do the kernel's generic ioctls on the image's kernel behave as `sg_persist` did on the stand: register, register of a key over itself as the registration check, reserve type 7, preempt-and-abort, clear; the positive status on a reservation conflict; the `SG_IO` reads; the same through a dm-multipath device | `include/uapi/linux/pr.h`, `drivers/scsi/sd.c` | fix the reservation package before stage 4b ships |
| E14 | What an OCI iSCSI attachment with reservations reports: type mask, PTPL_C, PTPL_A | Oracle documentation | the space is `Unsupported` or persistence `false`, which the warnings say |

Measured and recorded outside this document's experiments: lvmlockd with sanlock as the lock, and SCSI-3 persistent reservations on an iSCSI LUN from a userspace target (section 9.3 states what was found).

Also not verified: that a blockstor satellite can run next to a `linstor-satellite` on one node without touching DRBD resources and volume groups it has no object for (section 14, the stand); that the python client's `physical-storage create-device-pool` can send `shared_space` (golinstor's struct has it); the compiled default of `use_devicesfile` in the image's lvm2, which D8 sets explicitly for that reason.

## 14. Tests

**L1 unit**

- Coordinator, with `storage.FakeExec`: the exact command lines of create, extend and delete; no `--force` and no `--activate y` anywhere; `--setautoactivation n` on `vgcreate`; a device with a signature is refused; a leftover with the creating tag is cleaned; a metadata hash that differs stops every write, also when the sequence numbers are equal; a Lease holder does not write while `coordinator.node` names another node that is neither fenced nor reporting; the create path writes `creatingNode` before it activates; a create leftover is not removed while its creating node is unreachable; initialisation resumes on a PV with the recorded UUID and no VG, and refuses any other signature; a command is not started with less than its timeout left on the Lease; nothing runs without the Lease.
- Attach provider: only `lvchange` and reports are ever issued; delete and diskless-toggle deactivate and do not remove; the filter is an accept-list built from PV UUIDs; the intent write precedes every `lvchange -ay`; the direct read refuses with `releasing` not empty or with another attachment reporting a state other than `Inactive`; an orphan is wiped only after informer sync and a direct read, and never when it is the coordinator's own create; an LV found active without permission is wiped, not closed.
- Permission model: the CEL rules of 6.1 against every transition of 8.2 and against the illegal ones (epoch not incremented, three nodes, a writer outside `nodes`, a node dropped without `releasing`, `writerNode` swapped between two members of `nodes`); the same through `pkg/validate`; `resource activate` and `deactivate`, the native CLI and a direct update of the `INACTIVE` flag all end at the same gate or change nothing.
- REST: every row of the table in 8.1; the qcow2 kind refused at every door and a qcow2 volume never mapped (D37); a shared replica's wire and `r l` state equal a local STORAGE-only one's (D38); the resize wait over two active replicas (6.2); the wire mapping of 4.2; `external_locking: true` refused; LUKS, DRBD, mixed pools, `toggle-disk`, snapshot refused on shared pools; `ps cdp` with `shared_space` claims once under two racing requests.
- Placer and capacity: inverted affinity for the shared kinds and unchanged anti-affinity for `LVM` with a `sharedSpaceID`; per-space reservation; the CLI's `query-size-info` counts a space once.
- Store suite (`pkg/store/storetest`): round trip of the new kinds and fields on both stores; immutability of `vgUUID`, `format`, `sharedSpaceID`; `physicalSizeKib` never decreases.
- Guards: one test per row of 10.3, and each is checked to fail with its guard reverted, as the repository does for refusals.
- Reservations, with the fake device of `pkg/sharedlun/reservation`: the key layout and its epoch; the probe's three outcomes (supported, a type mask without type 7, a refused register) and that `Enabled` never falls back to `Unsupported` by itself; a satellite does not register without a direct read that permits it, nor while its entry is `Fenced`, nor before its sweep; after its key vanished it writes `Unregistered` and does not register until the epoch is raised; the coordinator writes `Fenced` before the preempt, writes the volumes only after the preempt verified, and repeats a half-done fence; it preempts stale and fenced keys and leaves foreign ones; re-admission only when back and clean; the takeover of 9.5 preempts the previous coordinator before the claim; `make-available` refuses an unregistered node (D50); the wire warnings of D48; the `SG_IO` decoding of READ KEYS, READ RESERVATION and REPORT CAPABILITIES against the stand's raw bytes.

**Envtest integration** (`tests/integration`, build tag `integration`), with the mock satellite extended to play coordinator and attachments:

- two satellites race for the Lease and one coordinates; the holder steps down cleanly and the other continues; the holder is killed and the other holds the Lease without writing until the first is fenced or returns;
- create through REST yields one `SharedVolume` and one LV command set, with three nodes registered;
- the node-lost cascade on the only attachment leaves the `SharedVolume`, and a later `make-available` attaches without a create;
- delete waits for an attachment on an offline node and proceeds on the taint, on `node lost` and on `node delete --force`;
- a stale status: the status a node wrote before an activation is replayed to the controller after it, with the `Resource` informer held back behind the `SharedVolume` one, and no second node is granted;
- on a space with reservations, a node with the taint is preempted and only then fenced in its volumes; after the taint is removed it is in `fenced`, does not reactivate, takes the kill path, and is admitted again under a new epoch; on a space without reservations the taint changes nothing and `node lost` fences;
- a new replay next to `linstor_csi_v113_test.go`: linstor-csi's calls for an RWX block volume on a shared pool through golinstor, in its order: create, with the accessible topology asserted to be the space's key for the StorageClass of 10.1 and one hostname without `allowRemoteVolumeAccess`; with the property missing on the node, no row is placed there, so the topology never degrades to "anywhere"; publish on A, publish on B with the volume in use on A, unpublish A, expand, delete; and the same with A offline, where the second publish must fail until A is fenced;

**L2 golden.** `sp l`, `r l` and `v l` responses for a shared pool with one active and one inactive attachment.

**e2e** (`tests/e2e`, on the QEMU stand; written, run by the stand validation). The stand gains a disk shared by all VMs: `stand/up.sh` gives every VM its own disks today (`:197-205`), so the shared one is an image attached to each VM with sharing enabled, or an iSCSI target on the host with the `siderolabs/iscsi-tools` extension; which one `talosctl cluster create qemu` allows is to be found out with PR 1.

- `shared-lvm-lifecycle.sh`: `ps cdp` on one node, `sp c` on the others, create through linstor-csi and assert the PV's node affinity is the space's key, write, checksum, move to another node, read back, resize, delete; no LV and no mapping left on any node.
- `shared-lvm-init-once.sh`: `ps cdp` from a second node does not touch the LUN; data written before is intact.
- `shared-lvm-coordinator-failover.sh`: kill the coordinator's satellite, then its node, during a create loop; every volume is created exactly once.
- `shared-lvm-node-reboot.sh`: after a reboot no LV of the VG is active before the satellite attaches one.
- `shared-lvm-fence.sh`: partition a node with a mounted volume; the attach elsewhere is refused; taint; it succeeds; heal; the old node's mapping is wiped.
- `tests/e2e/cli-matrix/shared-lvm-lifecycle.sh`: through the `linstor` client, pools on three nodes, `rd c`, `vd c`, `r c`, `make-available` and `unmake-available` handover, a second consumer, resize, the refusals (DRBD and LUKS stacks, `lvmthin` device pool, a third active node), delete; no LV or mapping left.
- A replay file `tests/operator-harness/replay/shared-lvm-lifecycle.yaml` with `replica_count`, `vd_size_kib`, `resource_absent`, `rd_absent` and the `no_orphans` invariant.

**The OCI stand.** Three Talos v1.14.2 nodes, kernel 6.18, with LINSTOR installed as the storage backend and in use.

- One block volume attached to all three instances as shareable read/write. Paravirtualized for this pull request, which needs no extension on the nodes; iSCSI with reservations enabled for the checks of stage 4b, which also need a target that implements reservations correctly (E12).
- Talos machine configuration: the host LVM filter of 7.5.
- **Decision (D29): blockstor is installed next to LINSTOR, not in place of it.** Its own namespace, its own API service, satellites on the three nodes with only the shared pool registered. The stand's volumes stay with LINSTOR. Before the satellites start, it must be confirmed that a blockstor satellite leaves alone DRBD resources and volume groups it has no object for (section 13); if it does not, that is fixed first or the test moves to a cluster without LINSTOR.
- First, without CSI: the lifecycle, failover, reboot and fence scenarios above, driven through the `linstor` client pointed at blockstor's API, with privileged pods using the devices.
- Then, with KubeVirt: live migration of a VM on a thick volume, under I/O with verification in the guest. This needs a CSI driver that talks to blockstor, and linstor-csi's driver name is a constant (`pkg/linstor/const.go:27`), so a second instance cannot be registered next to the first.

**Needs owner (N3): the stand.** The shareable volume costs money. The KubeVirt run needs either a build of linstor-csi with another driver name deployed as a second driver for the test only, or the stand's backend switched from LINSTOR to blockstor with the migration tool. The first is the smaller intervention.

The pull request's Testing section names which of these ran and on which pre-release, as `CLAUDE.md` asks.

## 15. Decisions

| # | Question | Decision |
|---|---|---|
| D1 | Channel between nodes | The Kubernetes API; no on-disk mailbox |
| D2 | How a shared pool is told apart | Two new provider kinds, not `LVM` plus `sharedSpaceID` |
| D3 | Thick or thin | A pool kind each, over one VG, one shared space id; phase 1 serves thick only (D37) |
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
| D14 | Thin size policy | Moved to the qcow2 design |
| D15 | LV full before the extension | Moved to the qcow2 design |
| D16 | Snapshots and clones | None in this pull request; qcow2 chains as a follow-up; no LVM snapshots |
| D17 | Storage daemon granularity | Moved to the qcow2 design |
| D18 | Where the daemons run | Moved to the qcow2 design |
| D19 | The consumer's device for thin | Moved to the qcow2 design |
| D20 | How many nodes may be active | One; two for a second RWX consumer |
| D21 | Two consumers of a thin volume | Moved to the qcow2 design |
| D22 | Unreachable node with a mapping | Replaced by D39 |
| D23 | Deactivation | Close when in `releasing`, kill when overruled; orphans only after a direct read |
| D24 | Self-fencing on API loss | No |
| D25 | `place_count > 1` on a shared pool | More attachment rows over one LV |
| D26 | Topology | A node property per space, used through `allowRemoteVolumeAccess: fromSame` |
| D27 | LINSTOR converter | Shared pools are skipped and reported |
| D28 | Order of work | Seven stages in two phases; thick before thin, no QEMU before stage 5 |
| D29 | The OCI stand | blockstor next to LINSTOR |
| D30 | Coordinator takeover | Only on evidence about the previous coordinator; metadata hash check behind it, `vgcfgbackup` files on the coordinator's node |
| D31 | Where the permission to map lives | `SharedVolume.spec.attach` with an epoch; CEL transition rules; satellites re-read before acting; confirmations name their epoch and their act |
| D32 | State of a new attachment | Inactive, the first one included |
| D33 | Write cache of thin exports | Moved to the qcow2 design |
| D34 | What two consumers may do | Their contract, as ReadWriteMany block means; two nodes at most |
| D35 | A call the gate cannot answer at once | Wait out "not created yet" and "still letting go" inside the 10 s bound; an unconfirmed report of another node counts as in use; refusals write nothing |
| D36 | A deleted replica | Released by the controller like an unmake; the satellite keeps the finalizer until unmapped and out of `nodes`; 5 s poll, 30 s orphan sweep, `fenced` trimmed oldest first at 64 |
| D37 | Phase 1 | Thick only; `SHARED_LVM_THIN` refused at pool create, resource create, autoplace and attach; the satellite never maps a qcow2 LV |
| D38 | Status of a shared replica | As a local STORAGE-only volume: device and size, no DRBD disk state; `linstor r l` shows Created, InUse while the LV is open |
| D39 | The attach lock | API state per volume, plus a persistent-reservation fence per node when the LUN has one; without one, no automatic takeover and `node lost` as the administrator's override |
| D40 | Why reservations | They stop writes in the target with no daemon on the fenced node; lvmlockd with sanlock was measured to free locks of a dead holder while its mapping stayed writable |
| D41 | How reservations are driven | The kernel's generic ioctls on the block device; reads through the new read ioctls or `SG_IO` PERSISTENT RESERVE IN on SCSI; no tools, no sysfs |
| D42 | Reservation type | Write Exclusive – All Registrants |
| D43 | Keys | One per node and fence epoch, the same on all paths; per-node state in `SharedSpace.status.reservations.nodes` |
| D44 | Registration | Only after a direct read permits it and the sweep ran; checked every 30 s by registering the key over itself; never again by the node itself after it vanished |
| D45 | Preempt | By the coordinator, on the taint or the node object gone; `Fenced` recorded first, volumes released only after the preempt is verified; an Event each time |
| D46 | Key reconcile | Stale, fenced and ex-member keys preempted; lost registrations get a new epoch; lost target state detected and rebuilt |
| D47 | Detection | Probed at `ps cdp` and on every coordinator and satellite start; `spec.reservations` Auto or Disabled; no silent fallback |
| D48 | What the operator sees | Status, condition, Events, metrics, printer columns, Warnings in the pool's wire reports and in `ps cdp` |
| D49 | A fenced node coming back | Admitted again under a new epoch once it is online, untainted and holds nothing of the space |
| D50 | Attaching on a space with reservations | Only on a node whose entry is `Registered` |

**Needs owner**

| # | Question | Proposed |
|---|---|---|
| N1 | Does `LVM` or `LVM_THIN` with `shared_space` on the create call map to the new kinds (section 4.3) | Yes; otherwise the `linstor` client cannot create a shared pool |
| N2 | Is "no failover from an unreachable node until it is fenced" the default (section 9.2) | Decided by the owner on 2026-12-03: yes; with reservations the fence is a preempt on an external statement, without them only the node's return or `node lost` (D39) |
| N3 | The stand: a paid shareable volume, and how a CSI driver reaches blockstor there (section 14) | Paravirtualized shareable volume; a renamed linstor-csi build as a second driver |
| N4 | New API surface: the kinds `SharedSpace` and `SharedVolume`, the values `SHARED_LVM` and `SHARED_LVM_THIN` (the second refused in phase 1), `Resource.status.shared`, the node property `Aux/shared-space.blockstor.org/<id>` | As written in sections 4.1, 5.3, 6.1 and 10.4 |
| N5 | Should blockstor check for a KubeVirt migration before admitting a second RWX consumer (section 8.3) | No; same contract as linstor-csi for these stacks |
| N6 | Zeroing new thick volumes on a LUN shared by tenants (section 5.3) | An option per space, default off |
| N7 | A timed coordinator takeover as an opt-in exception to rule 4 (section 5.2) | Not offered; metadata stays frozen until the old coordinator is fenced or back |
| N8 | Ask the target for persistence through power loss by registering with APTPL through `SG_IO` on SCSI devices, which the generic ioctl cannot (9.6) | Not now: report PTPL_A as it is and warn; a target that matters is configured to persist |
