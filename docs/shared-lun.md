# Shared-LUN storage pools: thick LVM

Status: phase 1, shared thick LVM, implemented (stages 1 to 4, 4b and 7, D37); validated in L1 and envtest, and on the stand on an iSCSI LUN without persistent reservations (section 13). The design was revised after three review rounds, and on 2026-12-03 its attach lock was rebuilt on persistent reservations (section 9, D39 to D52) after lvmlockd with sanlock was measured and rejected. Of the reservation experiments on a conforming target, E13 passed on single SCSI paths, the read ioctls of kernel 6.18 answered through the fix of the reservation package; E12 (a) failed on LIO, which drains its queue only after a preempt answered, and its rerun through blockstor with the target drain of D57 kept every write of the fenced node out of the new owner's grant while the delay stayed inside the wait; (b), (c) and (d) passed, (e) and E15 are pending (section 13). Thin volumes (a qcow2 image on an LV, exported over VDUSE) are phase 2, `docs/shared-lun-qcow2.md`, stacked on this one; the sections and decisions it replaces are kept here as stubs marked "moved to the qcow2 design", so that numbers stay stable. Written against `cozystack/blockstor` `main` at `5c103c92f` (v0.4.1), `piraeusdatastore/linstor-csi` master at `ca89b950`, golinstor v0.65.4, `oVirt/vdsm` master at `c615b104d`, QEMU, Linux and lvm2 sources as of 2026-12-03, and Talos v1.14.2 with kernel 6.18. vdsm and the LINSTOR sources are GPL and were read for behaviour only.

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
| `StoragePool`, kind `SHARED_LVM` (new; `SHARED_LVM_QCOW2` belongs to the qcow2 design, D37) | one per node and pool name | as today | the wire rows LINSTOR clients list |
| `SharedVolume` (new) | one per LV | REST and controller: spec. Coordinator: status | size, and who may map the LV (`spec.attach`) |
| `Resource` | one per node and definition | REST and controller: spec. That node's satellite: status | the wire row for the node, and the node's confirmation |

Every field has one component that sets it. Two status fields are also cleared by a second one: `SharedSpace.status.coordinator.node` and `SharedVolume.status.creatingNode` are set by the coordinator that is about to act, and cleared either by that same node or by the write that acts on fence evidence about that node (9.2): the controller's, after the coordinator verified the preempt on a space whose reservation is held, or at once on a space without one (the out-of-service taint, or the cascade of `node lost`). Nobody else sets them and a coordinator never clears another node's except as that fence, so the two writers cannot disagree about a value; status writes go through server-side apply with separate field managers, as the existing satellite and controller writes do (`docs/architecture.md`). Clearing a field that another manager set is not done by leaving it out of an apply, which removes nothing while the other manager owns it: the controller's fence write is a forced apply of exactly these two fields with their empty value, which takes ownership; the coordinator's next apply sets them again by force as well. The channel between nodes is the Kubernetes API.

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
  members:                         # written by the controller only (D51); never removed, epochs only grow (CEL)
  - {node: node-a, keyEpoch: 1}
  - {node: node-b, keyEpoch: 3, fenced: true, evidence: "its Kubernetes Node carries the node.kubernetes.io/out-of-service taint"}
  thick:
    zeroOnCreate: false            # N6, section 5.3; not acted on yet
  # qcow2: the growth policy of the qcow2 design (docs/shared-lun-qcow2.md 4.1)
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
    state: Enabled                 # Enabling | Enabled | Unsupported | Disabled
    persistThroughPowerLoss: true
    reason: ""
    nodes:                         # observed: each satellite its own entry, the coordinator Fenced and RegistrationLost
    - {node: node-a, state: Registered, keyEpoch: 1}
    - {node: node-b, state: Fenced, keyEpoch: 3, preempted: true}
  conditions: []                   # Initialized, CoordinatorReady, MetadataConsistent, Reservations
---
apiVersion: blockstor.org/v1alpha1
kind: StoragePool
metadata:
  name: san.node-a
spec:
  nodeName: node-a
  poolName: san
  providerKind: SHARED_LVM         # new; SHARED_LVM_QCOW2 is the qcow2 design's (D37)
  sharedSpaceID: san-a             # required and immutable for the two new kinds (CEL)
  props:
    StorDriver/LvmVg: san_a
```

**Decision (D2): two new provider kinds, not `LVM` plus a non-empty `sharedSpaceID`.** A shared pool differs from a local one in who creates, deletes and activates, and the existing paths listed in section 10.3 must tell them apart. Deriving that from an optional string that existing clusters may already carry as a pure anti-affinity label would change what those pools do on upgrade. An explicit kind changes nothing for them. The cost is two enum values in one more list each (`pkg/rest/storage_pools.go:522-535`, `internal/cli/pool.go:64-72`, `pkg/satellite/factory.go:68-90`, `pkg/placer/oversub.go:146-160`).

**Decision (D3): thick and thin are two pool kinds over one VG, not a per-volume property.** Phase 1 serves the thick kind; the qcow2 kind is served by the qcow2 design (D37). A node that wants both registers two pools, for example `san` (`SHARED_LVM`) and `san-thin` (`SHARED_LVM_QCOW2`), with the same VG and the same `sharedSpaceID`. Everything in blockstor and in LINSTOR that depends on thinness is keyed by pool kind: oversubscription (`pkg/placer/oversub.go:146-160`), `supportsSnapshots`, the capacity gate. linstor-csi selects by `storagePool`. A per-volume format property would need a second way to express all of that. Both pools report the same free space manager name, so the capacity of the VG is still counted once.

**Decision (D4): a cluster-scoped `SharedSpace` object.** Three things belong to the LUN and to no node: the identity of the VG (so that a second node can be checked to see the same one, and so that adoption can be claimed atomically), the capacity, and the thin policy. Alternatives: per-pool props repeated on every node's CR, which can disagree and cannot be claimed atomically; annotations on the Lease, which has no schema and is deleted freely. Rejected for those reasons.

### 4.2 On the wire

| Wire field | `SHARED_LVM` | `SHARED_LVM_QCOW2` |
|---|---|---|
| `provider_kind` | `LVM` | `LVM_THIN` |
| `provider_kind` of a volume in the pool (resource view, replica, volume answers) | `LVM` | `LVM_THIN` |
| `shared_space`, `free_space_mgr_name` | the id | the id |
| `external_locking` | `false` | `false` |
| `props` | `StorDriver/LvmVg`, `StorDriver/StorPoolName` = VG | the same |
| `free_capacity`, `total_capacity` | VG free and size, the same numbers on every row of the space | the same |
| `supports_snapshots` | `false` | `false` until the snapshot follow-up |

The `SHARED_LVM_QCOW2` column describes the kind the qcow2 design serves, and that design's section 11 replaces it (D37).

**Decision (D5): LINSTOR clients see `LVM` and `LVM_THIN`.** golinstor and the python client know a fixed set of kinds, the python `sp create` has one subcommand per kind, and a pool with `shared_space` is how LINSTOR itself presents shared storage. A new kind string on the wire would have to be taught to every client. `kubectl` and the `blockstor` CLI show the real kind.

**Decision (D6): `external_locking: true` is refused with 400.** The flag tells LINSTOR that something outside it (cLVM, lvmlockd) arbitrates. Here blockstor arbitrates and nothing external exists. Today the flag is dropped silently; accepting it would promise a mode that is not there. `tests/scenarios/out-of-scope.md:124-130`, which still describes a 501 for `--shared-space`, is corrected with it.

### 4.3 Creating the pool

**Decision (D55): blockstor never creates the volume group, and `sp create` is the only door.** A shared pool creates nothing on its node: it registers the node to a volume group that already exists on the LUN. The operator creates that volume group once, from any one node that sees the LUN (on Talos, from a privileged pod with `lvm2`, such as the satellite's), with the parameters of D7:

```
pvcreate --metadatasize 64m --pvmetadatacopies 2 <device>
vgcreate --setautoactivation n --physicalextentsize 4m <vg> <device>
```

Then each node is registered with `sp create`: over REST `POST /v1/nodes/<node>/storage-pools` with `provider_kind: SHARED_LVM`, `shared_space: <id>` and `StorDriver/LvmVg: <vg>`. The first call for an id finds no `SharedSpace` and adopts the volume group: the object is created with the node named in an annotation, after the check of the node's reported VGs (Bug 135's check, which a pool of an existing space skips), and that node's satellite fills in `vgUUID` and `pvUUIDs` from what it reads, refusing a volume group whose `vgs -o vg_autoactivation` shows autoactivation on. Creation of the object is atomic, so two first calls for one id cannot both adopt. Every later call registers its node: its satellite must see a VG whose UUID equals `status.vgUUID`, otherwise the pool reports `Faulty` with a `VGMismatch` condition. No door writes to the LUN. The space id is the object's name, so the door refuses an id that is not a lowercase DNS-1123 subdomain.

`ps cdp` with `shared_space` in the body, or with a shared kind, is refused with 400 and the two commands above followed by the `sp create` to run per node (known-deltas row 123). The first version made `ps cdp lvm --shared-space` the door that initialised the LUN: the API created the `SharedSpace` with the initialising node and device and a generated PV UUID, and that node's satellite ran `pvcreate` and `vgcreate` under the space's Lease, refusing any signature but the leftover of its own interrupted run. That machinery existed for one write the operator makes once with two commands, and it gave `ps cdp`, a node-local operation in LINSTOR, a cluster-wide effect. A plain `ps cdp` on the device after the volume group exists is still refused before the device is stamped: discovery marks a device with an LVM signature not free, so the local attach, which wipes and runs `pvcreate --force`, never reaches the LUN.

**Natively**, `blockstor storage-pool create shared-lvm <node> <pool> <vg> --shared-space <id>` (`shared-lvm-qcow2` for the qcow2 kind of the qcow2 design) or `kubectl apply` of the objects in 4.1; same checks as `sp create`.

**Decision (D56): `LVM` and `LVM_THIN` with `shared_space` keep their LINSTOR meaning.** `linstor storage-pool create lvm|lvmthin ... --shared-space <id>` creates a local pool whose `shared_space` is a free space manager name, as upstream does; it is not mapped to the shared kinds. Shared pools are created only through the native `blockstor storage-pool create shared-lvm`, REST with `provider_kind: SHARED_LVM`, or `kubectl apply`. The mapping would have let the unmodified `linstor` client create a shared pool, but it changes what an existing call means: a cluster migrated from LINSTOR, or a script written for it, that labels local pools with a shared space would get pools that register on a LUN instead. Nobody using the `linstor` client today has a reason to expect that, so the meaning stays and the shared kinds have their own door.

**Decision (D7): VG parameters.** The operator passes them (D55); adoption checks autoactivation and nothing else. `--setautoactivation n` is mandatory: without it Talos activates every LV of the VG on every node at boot (section 2.3). Extent size 4 MiB, the LVM default, so thick volumes get the size they ask for as on a local `LVM` pool; vdsm's 128 MiB is tuned for its own layout. A 64 MiB metadata area in two copies: the area cannot be grown later and the default of about 1 MiB limits the VG to a few thousand LVs. How many LVs 64 MiB holds in practice, and how slow commands get, is not measured (experiment E7).

**Decision (D8): the device filter is an accept-list resolved from PV UUIDs.** Every LVM command on a shared VG carries `devices { filter=["a|^<dev>$|", "r|.*|"] hints="none" use_devicesfile=0 }`, where `<dev>` is found on each node by reading PV labels and matching `status.pvUUIDs`. It replaces the reject-list of `pkg/storage/lvm/lvm_common.go:84` for these pools only. Reasons: device names differ between nodes and attachment types, so a path cannot be configured once; the exported disks and active LVs may contain a guest's own PVs, which a reject-list would scan; `hints` must be off because other nodes change the VG; and a devices file, where the lvm2 build or the host enables one, takes precedence over `filter`, so it is switched off for these commands. Labels are read with `blkid -p`. Of the devices that carry one recorded UUID, the resolver takes the topmost: the one that no other carrier is stacked on, read from `holders` in sysfs. The paths of a multipath map and the map itself all carry the label, and the map holds the paths, so the map is taken; a single-path LUN is its own topmost device. Two topmost carriers of one UUID are refused rather than chosen between. Only devices that may be a LUN's PV are read: `sd`, `vd`, `xvd` and NVMe disks and their partitions that are not virtual or vDPA devices, and multipath maps (device-mapper UUID `mpath-` or `partN-mpath-`). Everything else is never read, LVs, the `bs-*` devices of qcow2 volumes (whose device-mapper UUID is empty), VDUSE exports, loop devices, DRBD, ZFS, NBD and RAM devices included: an active LV or an exported disk may carry a guest's copy of the label, and a read of a consumer's device waits behind its I/O and, on an armed standby device, takes the image from the VM (the qcow2 design, 9.2, R1). The check is an accept-list in the one place that runs `blkid`, so a remembered device is held to it too.

A read of a multipath map waits behind a path in recovery for that path's `recovery_tmo`, and the `blkid` process sits in D state meanwhile and cannot be killed; on the stand (E15(d)) three of them held the passes of every space of the node for the 48 s of a blocked portal. So the resolver reads a device as rarely as it can and never waits long for one. A device it found is remembered with its sysfs identity: its `diskseq`, which the kernel changes whenever a device number goes to another disk, its device-mapper UUID (`mpath-<wwid>` for a map) and its SCSI WWID. While that identity holds, the device is returned without a read, and the label is read again only every 5 minutes; a device with none of these is read every time, as before. Every read runs on its own: the caller waits 10 s at most (`ProbeWait`) and goes on without it, a device whose read is still in flight is never read a second time, and a later caller joins the read instead. A read of a remembered device that hangs keeps the device, since it says nothing against it. One resolver serves every space of the node, and each space keeps its own remembered devices: resolving one space never drops another's, so a space whose devices hold does not scan because another one did (a later stand run showed every space scanning on every pass, each waiting on a new map whose read hung). A scan reads its devices side by side, so it waits `ProbeWait` once however many reads hang, and it skips a device whose identity holds and whose last read, within 5 minutes, showed the label of a PV it is not looking for, such as another space's: a device that cannot be its PV is not read, and its hanging read holds nobody else. A device never read, or with no identity, is read; only a PV label is remembered this way, so a disk that gets `pvcreate` is seen by the next scan. Adoption, which needs every PV of the node, reads every candidate. In a scan, a device stacked under one whose read hangs is not taken for the PV, because it may be a path of the map: with the map hanging, the resolution fails with "a read of the device does not return" rather than return a path. The satellite's passes run per space as well: each space's registration and candidacy runs on its own, a round waits for them up to the round's interval, and a space whose pass has not returned gets no second one, so one space's hanging device never holds another space's pass.

### 4.4 Capacity

Each node's satellite keeps writing the VG's size and free space into its own pool CR, as for any LVM pool (`pkg/satellite/controllers/storagepool.go:179-252`). That also proves the node sees the VG. N rows therefore carry the same number, and every consumer has to count a space once:

| Consumer | Today | Change |
|---|---|---|
| REST `query-size-info`, the autoplace capacity gate, `advise` | deduplicated (`pkg/rest/query_size_info.go:193-199,295-317`) | the rule the placer places by (`placer.DedupSpaces`): a shared space counts once, only when the group names its pools, and only when it has at least `place_count` member nodes |
| linstor-csi GetCapacity | deduplicated by the driver | none |
| `blockstor rg query-size-info` | counts every row (`internal/cli/definition.go:339-410`) | the same rule as REST |
| placer | scores rows independently; a placement through one node is not seen on the others until their next probe, up to 30 s | reserve per space within a placement pass, and read `SharedSpace.status.freeCapacity` for shared kinds; volumes asked for and not yet created are reserved from it, except the definition's own, so placements before the coordinator's next pass do not count the same extents twice |
| REST storage-pool lists and gets (`linstor sp l`, schedulers that read the free space per node) | each node's row as its satellite last wrote it: a satellite that stopped updating left a stale number, which a scheduler took for the space's and refused volumes on | every row of a shared pool shows `SharedSpace.status.totalCapacity` and `freeCapacity` as the coordinator last recorded them; a node that does not see the VG keeps its own row (`store.DecorateSharedPools`) |

A member node is one with the property of D26; a pool on a node without it counts for neither placement nor capacity, so what `query-size-info` reports is what autoplace can use.

For the thin kind of the qcow2 design the existing oversubscription ratio applies, with `SHARED_LVM_QCOW2` already classified as thin.

### 4.5 Host requirements

Every node of a space needs, besides the satellite:

- **The host LVM filter of 7.5**, which keeps the host from activating the guests' volume groups inside the shared VG's LVs.
- **For a multipathed LUN, dm-multipath on the host.** blockstor does not manage paths: it finds the PV label on the multipath map and works on it (D8), and sends reservation commands through the map's SCSI paths (D52). On Talos this is required:
  - the `siderolabs/multipath-tools` system extension in the node's image;
  - `/etc/multipath.conf` written with an `EtcFileConfig` document (Talos 1.14 and later), with no `reservation_key`, so that multipathd never registers keys of its own (D52);
  - in that file, `find_multipaths no` with a blacklist that admits only the shared LUN's WWID. `find_multipaths strict` builds no map on Talos: it admits only WWIDs listed in multipathd's `wwids` file, which lives in the extension's read-only root filesystem and cannot be seeded;
  - the modules `dm_multipath` and `dm_round_robin` in `machine.kernel.modules`.

  ```text
  defaults {
      find_multipaths no
  }
  blacklist {
      wwid ".*"
  }
  blacklist_exceptions {
      wwid "<WWID of the shared LUN>"
  }
  ```

  multipathd 0.14.3 from the extension logs `Symbol not found: removexattrat` when it starts and carries on; the message is harmless.

  The satellite reads the host's `/etc` read-only to check the multipath configuration (D52), so a `reservation_key` set there keeps the node out of the space's reservation.

## 5. The metadata coordinator

### 5.1 Who writes VG metadata

**Decision (D9): a satellite holding a `coordination.k8s.io` Lease, one Lease per shared space.** This is vdsm's SPM with the Kubernetes API in place of sanlock for the election.

| Option | Why not |
|---|---|
| lvmlockd with sanlock | Measured on the stand and rejected as the lock as well (D40). Needs sanlock, wdmd and a hardware or soft watchdog on every host; without the watchdog it hands a dead holder's locks to others with the holder's mappings still writable. Its failure mode is wrong for this use: a node that loses the lease storage for 40 s is reset, with VMs whose disks were fine. Joining a lockspace takes up to minutes. And under sanlock `lvextend` does not refresh other hosts, so the refresh channel of section 6 is needed anyway. |
| vdsm as is: SPM by sanlock, mailbox on disk | The same host requirements as above. |
| The controller runs LVM "remotely" | The controller image is distroless and has no devices; "remotely" means asking a satellite to do it. That is a coordinator chosen by the controller instead of by a Lease: the same moving role, an extra hop, and no time bound on the previous holder. |
| Every node writes metadata under a per-command Lease | A lock around every LVM command across nodes is lvmlockd rebuilt on the API, with its latency on each attach. |

Leader election uses `client-go/tools/leaderelection` with a `LeaseLock`, already in the dependency tree through controller-runtime. Candidates are the satellites that have a pool of the space and currently see the VG; before a node adopted the VG there is none (D55). The role is sticky and is released on a clean shutdown, so a rolling update of the satellites hands it over in seconds. The Lease is `blockstor-shared-<naming.Key(id)>` in the controller's namespace. client-go's release on cancel is not used, because it hands the Lease back before the coordinator has cleared `coordinator.node`; the coordinator steps down first and then releases the Lease itself, which keeps the order of D30.

### 5.2 What a Lease guarantees and what it does not

It guarantees: among processes that reach the API server and honour their clocks, at most one believes it is the coordinator at a time. A candidate acquires only `leaseDuration` after it last saw a renewal.

It does not guarantee three things, and the design answers each.

- **It says nothing about the LUN.** A holder may have lost its path to the storage. Answer: the coordinator checks before every write that it can read the VG, and steps down when it cannot.
- **It cannot stop a write that is already on its way.** A coordinator that submitted a metadata write, then hung on a stalled path and lost the Lease, may see that write land after the next coordinator has written. This is not a rare tail. A process blocked on a stalled path cannot be killed: the request stays queued, SCSI error handling with retries takes several times the 30 s command timeout, and multipath with `queue_if_no_path` makes it unbounded. sanlock closes this with a watchdog reset; a Lease has nothing equivalent, and no delay chosen in advance covers it.
- **It needs the API server.** No API, no coordinator, no metadata changes. Attached volumes keep running.

**Decision (D30): holding the Lease is necessary to write, and not sufficient: a takeover needs evidence about the previous coordinator.** Rule 4 applies to the coordinator as it does to attachments. `SharedSpace.status.coordinator.node` names the node that may have a metadata command in progress. A coordinator sets it before its first command, and clears it as the last act of a clean step-down, after its last command returned and before it releases the Lease. A satellite that acquires the Lease writes only when the field is empty or names itself. Otherwise the previous coordinator went away without stepping down, and the new one waits until one of these holds:

- the named node is fenced, by the evidence of section 9.2; on a space with reservations the new holder completes the preempt the controller decided, and the controller then clears the field (9.5);
- the named node is `ONLINE` and its satellite clears the field itself, having checked that no LVM command touching that VG is alive anywhere on the node. The check is host-wide, over the host PID namespace the satellite already runs in (`hostPID: true` in `stand/blockstor-satellite-daemonset.yaml:146` and in the Cozystack chart, `packages/system/linstor/templates/blockstor-satellite.yaml:213`), and not a look at the satellite's own children: an `lvm` process blocked in the kernel outlives the container that started it. After a reboot it is trivially true.

Until then metadata is frozen: nothing is created, deleted or extended in that space. That is the same price D39 sets for attachments, and for the same reason. The alternative, writing after a fixed delay, is listed as **Needs owner (N7)**: it is an explicit exception to rule 4 whose residual risk is "any path stall longer than the delay", which loses or double-allocates LVs.

Two more guards stand behind the evidence, for the case where a fencing statement was false:

- **The command deadline.** The holder keeps its own timer from its last successful renewal, by its monotonic clock, and does not rely on client-go's `renewDeadline`, whose window restarts at each renewal attempt and can run `retryPeriod` longer. A metadata command starts only when at least its timeout remains on that timer.
- **The metadata check.** After every write the coordinator stores the VG's sequence number and a SHA-256 of the VG's metadata text (`vgcfgbackup -f`, the `<vg> { … }` section without the header lines that change per backup) in `SharedSpace.status`. Before the next write it compares the on-disk text with the hash. A sequence number alone is not enough: two writers that both read N and both write N+1 leave equal numbers and different contents. On a difference it stops, sets `MetadataConsistent=False`, and nobody writes until an operator has restored the metadata. A coordinator records the sequence number and hash only while `coordinator.node` names it, so one that was overruled while its command hung does not overwrite its successor's record. A record refused that way is an error of the write, never a silent success: the coordinator's own idea of the record stays the old one, and its write is left as pending (D58). The check is still check-then-act; it detects a second writer after the fact and bounds the damage to one command. A space on which no command has been recorded yet has nothing to compare with and shows `MetadataConsistent=Unknown` with reason `NoRecordYet`; the first recorded command turns it `True`.
- **The metadata copies.** The API holds the hash, not the text: a kind of its own for a copy is more API than the copy is worth, and a ConfigMap would need write access for every satellite to every ConfigMap of the namespace, since RBAC cannot limit writes to names not known in advance. The text is kept where LVM keeps it. The coordinator writes the same `vgcfgbackup` output to a file on its own node, `/var/lib/blockstor/shared/<id>/vg-<seqno>.vg`, after every write and once on taking over after the hash matched, and keeps the last 20. The files do not follow the Lease, so the newest one is on the current coordinator's node and older ones on its predecessors'. The two metadata areas on the PV (`--pvmetadatacopies 2`, 4.3) cover a damaged area; they do not help against a second writer, which writes both.
- **Recovery by hand.** With `MetadataConsistent=False`, the operator finds the file whose hash and sequence number equal `SharedSpace.status` (`sha256sum` over the same section; the condition's message names the recorded copy and the node that holds it), checks with `vgcfgrestore --test -f <file> <vg>`, and runs `vgcfgrestore -f <file> <vg>` on the coordinator node. The coordinator re-reads the metadata periodically while the condition is set and clears it itself once the on-disk text matches the recorded hash again; no command is needed for that. An LV that the lost command had created or extended is reconciled afterwards from its `SharedVolume`. With no matching file reachable, as when the coordinator's node is gone together with a corruption, the source is the newest file on any node or the earlier versions that the PV's metadata area still holds, read with `pvck --dump metadata_search` or `pvck --dump metadata_all` on the device (lvm2 2.03.07 and later) and written back with `vgcfgrestore -f`. The host's archive directory (`vgcfgrestore --list`) is not a source to count on: inside the satellite container it does not survive a restart, and a host may have backups turned off; volumes changed after it need `SharedVolume.status.physicalSizeKib` compared by hand, and the operator then records the hash of what was restored in `SharedSpace.status` with `kubectl patch --subresource=status`, which is the statement that this text is now the truth.

**Decision (D58): a coordinator keeps `coordinator.node` for its whole term, and a write of its own that it could not record does not stop the space.** On the stand (B7) a status write under an older CRD schema pruned `coordinator.node` in the middle of a term. The coordinator's next record was refused, as the rule above wants, but reported success and moved the coordinator's own copy of the record on; its next pass read the space again, found its own write behind the old record, and stopped the space with `MetadataConsistent=False`. Three rules close that:

- **Re-assert.** On every pass, before any LVM command, a Lease holder whose `coordinator.node` is empty writes itself into it again, as its claim did at the start of the term. It does not when its member is fenced or there is evidence against it (9.2), since the controller empties the field on purpose as part of that fence: such a coordinator stops as a fenced one does, without clearing anything, on a space without reservations too. A field that names another node stops the pass with `CoordinatorReady=False`, reason `CoordinatorField`, and nothing is written.
- **A refused record is an error.** After a command the coordinator first writes its copy of the metadata and a pending note, `<backup dir>/<space>/pending` on its node (`/var/lib/blockstor/shared` by default): the record it checked the on-disk text against before the command, and the sequence number and hash it read after it. Then it writes the record into the space and removes the note. When the space refuses the record, the write fails with that error and the note stays.
- **Proof of an own write.** When the on-disk metadata differs from the record, the coordinator accepts the difference as its own only when the note on its node matches both ends: the space still holds exactly the note's base, and the on-disk sequence number and hash are exactly the note's result. It then records them, removes the note, logs "recorded this node's own write whose record had failed", and clears the condition if a pass set it meanwhile. While the space keeps refusing that record (an admission policy, an API error), the space waits with `MetadataConsistent=Unknown` and `CoordinatorReady=False`, both with reason `RecordPending`, and a message that says the write is the coordinator's own and must not be restored; nothing else is written meanwhile, and no `MetadataChanged` stop is set for it. A different text on top of the note's result is a stop like any other. This is sound because the base was compared with the on-disk text right before the command: any other writer after that changes the text again, so the result no longer matches; a record that moved on means somebody recorded since, and the note is stale. The record is still written only while `coordinator.node` names this node.

A stop with no matching note stays manual: a foreign write, a note on a node that is gone, or a stop written by a build before this rule, as san-a's on the stand. Without the note nothing proves that the record checked before the command was the one in the space, so the coordinator cannot tell its write from a second writer's. A stop shows as `MetadataConsistent=False` and `CoordinatorReady=False`, both with reason `MetadataChanged`, so it is not read as a takeover in progress. Its message gives the on-disk and the recorded sequence number and hash, the recorded copy (`vg-<recorded seqno>.vg` and the node that holds it), and both ways out. Every metadata command leaves an Info line `metadata command` in the coordinator's log with the command and its LV (`lvcreate pvc-…_00000_new`, `lvrename … …`, `lvextend … to … KiB`, `lvremove …`, the tag changes), the sequence number before it and after it, and its error. The steps, in the coordinator's satellite container on the coordinator's node:

1. Read the on-disk section and its digest the way the coordinator does: `vgcfgbackup -f /tmp/m <vg>`, then `sed -n '/^<vg> {$/,$p' /tmp/m > /tmp/m.section`, `grep -m1 'seqno = ' /tmp/m.section` and `sha256sum /tmp/m.section`. A copy `vg-<n>.vg` under `/var/lib/blockstor/shared/<space>/` holds exactly such a section, so `sha256sum` of a copy compares with the space's `vgMetadataSHA256` directly.
2. `diff /var/lib/blockstor/shared/<space>/vg-<recorded seqno>.vg /tmp/m.section` shows the change behind the stop.
3. When that change is exactly what the coordinator's `metadata command` lines between the two sequence numbers name (on the stand the removal of one LV whose `SharedVolume` was gone), the write is the coordinator's own: record the on-disk digest, `kubectl patch sharedspace <space> --subresource=status --type merge -p '{"status":{"vgSeqno":<n>,"vgMetadataSHA256":"<sha256>"}}'`. The coordinator clears the condition on its next pass. `vgcfgrestore` is the wrong tool here: it would undo the coordinator's own write and leave an LV whose `SharedVolume` is gone.
4. Otherwise the change is foreign, and the recovery is the restore of the recorded copy described under "Recovery by hand" above.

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
  format: raw                      # raw | qcow2 (the qcow2 design, D37); immutable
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

- **Create.** `lvcreate --activate n` under a temporary name with a creating tag. Write `status.creatingNode` with the coordinator's own node, and only when that write is acknowledged activate the LV locally. Then `wipefs -a`. Deactivate, clear `creatingNode`, `lvrename` to `<definition>_<volume number>`, the name every LVM provider uses (`pkg/storage/lvm/lvm_thin.go:69-71`), add tags naming the definition, volume number and format, set `Ready`. A qcow2 volume is created as the qcow2 design says (its 8.1); a coordinator whose node has no qsd pod leaves it `Creating` with `Created=False`, reason `NotServed`. The temporary name is the existing thick pattern (`pkg/storage/lvm/lvm_thick.go:78-131`). No node activates an LV before `Ready`.
- **A leftover from an interrupted create** is an LV that is, or may be, mapped on the node in `creatingNode`, with a late `wipefs` or header write possibly still queued there. Rule 2 applies to it. The coordinator removes it only when `creatingNode` is empty, or names itself and it has deactivated the LV, or names another node that is fenced or has come back and cleared the field after deactivating. Until then the leftover stays and the create of that volume waits.
- **Extend.** The target is `spec.physicalSizeKib`, raised by the controller when the volume definition grows. `lvextend`, then the status. (The qcow2 design adds growth requests from the writer.)
- **Delete.** Only when the object is being deleted and rule 2 holds: `attach.nodes` and `attach.releasing` are empty, which they become only by confirmation or fence (6.1). Then `lvremove` and the condition `Removed=True`; the controller removes the finalizer on that condition, so satellites only ever write a `SharedVolume`'s status (section 11).

**Decision (D12): the LV has its own object, and its lifetime is explicit.** If the LV lived and died with the replicas, the node-lost cascade (`pkg/store/cascade.go:231-260`) deleting the last attachment would delete data that is intact on the LUN. So: a `SharedVolume` is created by the controller when the first `Resource` of a definition is placed in a shared pool; it is deleted by the definition's deletion, by truncate, by the deletion of its volume definition, and by an explicit delete of the last `Resource` through REST or the CLI, which is what those calls mean in LINSTOR; it is not deleted by the node-lost cascade, by eviction, or by auto-evict. A definition left without attachments keeps its volume, and the next `resource create` or `make-available` attaches to it. Attaching never wipes.

A thick volume does not zero the extents it gets, as the local thick provider does not (`ResizeZeroFills() == false`, `pkg/storage/lvm/lvm_thick.go:61`): a consumer can read what an earlier volume left there. On a local pool that exposes one node's earlier volumes; on a LUN shared by a multi-tenant cluster it exposes any tenant's.

**Needs owner (N6): zeroing thick volumes.** Proposed: `SharedSpace.spec.thick.zeroOnCreate`, default off as on local LVM pools; when on, the coordinator runs `blkdiscard -z` on the new LV during create, while it has it mapped anyway. It makes creating a thick volume as slow as writing it once. Zeroing on delete instead would need a second coordinator-side activation with the same bookkeeping as create. The field is in the CRD and nothing acts on it yet: `true` zeroes nothing until N6 is decided.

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
  shared:                          # new; one entry per volume of the definition
  - volumeNumber: 0
    observedEpoch: 7               # the attach epoch this report was made under
    state: Active                  # Inactive | Activating | Active | Deactivating
    releasedEpoch: 5               # highest epoch at which this node finished letting go
    refreshedSizeKib: 104857600    # LV size this node's mapping reflects
    # imageOpenEpoch, requestedPhysicalSizeKib, allocatedKib, waiting, holder:
    # qcow2 only (docs/shared-lun-qcow2.md 4.1, 9.2)
```

The rules, each enforced where the table says:

| Rule | Enforced by |
|---|---|
| any change of `attach` sets `epoch` to the old value plus one; `nodes` has at most two entries; `writerNode` is empty or a member of `nodes`; `writerNode` changes only when its old value is empty, when the old writer leaves `nodes` in the same write, or, for the move of a qcow2 image (docs/shared-lun-qcow2.md 9.2), to the other member of two unchanged nodes; a node that leaves `nodes` enters `releasing` with `sinceEpoch` equal to the new epoch, or `fenced`. The lists carry `maxItems` (`nodes` 2, `releasing` 2, `fenced` 64) so that the rules have a bounded cost | CEL transition rules on `SharedVolume`, so they hold for every writer including `kubectl`; the same checks in `pkg/validate` for clearer errors on the REST and native CLI paths |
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

A volume that carries `FileSystem/Type` (linstor-csi writes it for a `Filesystem` PVC) is formatted as a local STORAGE-only volume is, once, by the node of its first activation and before that node reports the device: linstor-csi mounts what it is handed and does not format. Only the sole node in `nodes`, with `releasing` empty and the device not open, formats, so a second consumer never does; it skips when any replica of the definition carries the `FilesystemFormatted` condition, which the formatting node writes, and formats only when `blkid -p` reads the device as empty, adopting a filesystem it finds and refusing a device it cannot read.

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

The row of an offline node is where a shared pool differs from DRBD on purpose: `docs/live-migration.md` counts a replica on an `OFFLINE` node as in use nowhere, because DRBD quorum stops an isolated Primary. Nothing stops an isolated writer on a LUN.

The flag itself is accepted on shared pools from the first stage that attaches anything: linstor-csi sends it on every publish of an RWX block volume (section 2.2), so refusing the flag would refuse every such attach.

The call answers when the node reports a device path under the new epoch, bounded by the 10 s the DRBD path already uses (`docs/live-migration.md`). When the bound runs out, linstor-csi finds no path, fails the publish and retries.

`unmake-available` and `resource deactivate` on a node: the node moves from `nodes` to `releasing`, also while its device is reported open (D54); the node unmaps once the device is closed. On an offline node the same write is made and the call succeeds, but the entry stays in `releasing` and keeps blocking.

**Decision (D54): an unmake is never refused for an open device; the node completes it once the device is closed.** The first version refused it with `FAIL_IN_USE` on the replica's `status.inUse`. That report is refreshed by the satellite's 5 s poll, so linstor-csi's ControllerUnpublish of a live migration's source, which arrives within seconds of QEMU closing the disk, was refused on a stale `true`; linstor-csi answers success to `FAIL_IN_USE` and never asks again (section 2.2), the source stayed in `nodes` for good, and the next migration to a third node was refused with `FAIL_EXISTS_LIVE_MIGRATE` (seen on the stand, 1 of 7 migrations). The alternative, a fresh reading of the open count by the API server, does not exist there: only the node can read it, and waiting for its next report inside the call still ends in a refusal that is lost whenever the device really is open. Recording the release instead cannot be lost, and costs nothing in safety: a node in `releasing` keeps its mapping while the device is open (rule 3, `Decide` answers wait) and unmaps once it reads its own open count as zero, while no other node maps until `releasing` is empty. What an operator loses is the refusal as a warning: `r unmake-available` on a node whose consumer still runs succeeds, the row turns `INACTIVE`, and a later attach elsewhere waits until that consumer stops.

**Decision (D35): what the gate does with a call that cannot be answered at once.** Two situations clear by themselves within seconds: the volume's LV is not created yet (the `SharedVolume` is not `Ready`), and the target is still in `releasing` after its own detach. `make-available` waits both out inside its 10 s bound and only then refuses with `FAIL_IN_USE`, which linstor-csi retries. A report of another node that does not name the current epoch, or that says `Activating` or `Deactivating`, counts as in use: an unknown state is a live one (rule 4), so a stale cache can turn a move into a refusal but never into a grant. A refusal writes nothing. The refusal codes are `FAIL_IN_USE` for "in use", "not fenced yet" and "still letting go", `FAIL_EXISTS_LIVE_MIGRATE` for a third node, and `FAIL_INVLD_STOR_POOL_NAME` for a node outside the space (docs/cli-parity-known-deltas.md row 122).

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

**Decision (N5): blockstor does not check for a KubeVirt migration itself before admitting the second consumer; the check belongs in the CSI driver.** Doing it in blockstor would need the PVC behind a definition and read access to `kubevirt.io` objects from the API server, and it would make blockstor's answer differ from LINSTOR's for the same call. linstor-csi already sees the pods and checks this for DRBD; a change to linstor-csi that applies its migration-only check to shared pools whose volumes cannot be active on two nodes at once is prepared as a follow-up.

### 8.4 Two consumers of a thin volume

Moved to the qcow2 design, with decision D21; its section 9 serves the second node of a qcow2 volume.

## 9. The attach lock and node loss

### 9.1 What has to be excluded

| # | Double access | Consequence | Excluded by |
|---|---|---|---|
| F1 | two coordinators write VG metadata | the VG loses or double-allocates LVs | the Lease, takeover on evidence only, the command deadline, the metadata check (5.2); on a space with reservations, the previous coordinator's keys are preempted before the new one claims the space (9.5) |
| F2 | an LV's extents are reused while a node still maps them | one volume is written into another | rule 2: removal waits for `nodes` and `releasing` to empty, and for `creatingNode` (5.3) |
| F3 | two daemons have one qcow2 open | the image is corrupted | the qcow2 design: one opener of an image, moved by its section 9 |
| F4 | a volume is attached and written on node B while the workload on unreachable node A is still running | a filesystem or a guest disk is corrupted | the API lock (9.2) between healthy nodes; on a space with reservations the preempt of A's keys before anything is taken from A (9.5) |
| F5 | a fenced node writes again | the same as F4, after the fence | a node registers only on the controller's member entry (D44, D51), a fresh registration first kills every mapping of the space on the node (D44), and the coordinator preempts every key that is not a member's current one (D46) |

F4 is not hypothetical. Kubernetes detaches a volume from an unreachable node on its own after six minutes, or at once when the pod is force-deleted, and then asks for it on another node. With DRBD the isolated node has lost quorum by then. On a LUN it has lost nothing.

### 9.2 Evidence and the lock

**Decision (D39, replaces D22): the attach lock has two parts, and how far it goes depends on what the LUN offers.** blockstor does not decide that a node is dead; a fencing agent (medik8s, piraeus-ha-controller) or an administrator does. What blockstor provides is the lock.

- **The exclusion, per volume**, is API state: `SharedVolume.spec.attach` with its epoch (6.1), a cooperative handover between healthy nodes as before. A node that is not `ONLINE` and is in `nodes` or `releasing` of a volume blocks every new activation of that volume and the removal of its LV; so does a node named in `creatingNode`, and the previous coordinator (D30).
- **The fence, per node and per LUN**, is a SCSI-3 persistent reservation, when the LUN supports one (9.4). Every member node registers its own key; the reservation is Write Exclusive – All Registrants. A node is taken out by the coordinator preempting its keys with PREEMPT AND ABORT; from the moment the target answers GOOD it rejects that node's writes, the ones it had queued included, and nothing on that node has to cooperate.

Which of the two levels a space runs at is chosen per space, automatically, from a probe of the LUN (9.6), and shown in `SharedSpace.status.reservations.state`:

| Level | When | A node that is not `ONLINE` and holds a volume | What releases its volumes |
|---|---|---|---|
| **Enabled**: API lock and reservation fence | the probe found persistent reservations, the nodes registered, and `spec.reservations` is `Auto` | blocks until it is fenced | the node comes back and reports `releasedEpoch` itself; or evidence (below), the controller's decision, and a preempt of every key of the node that the target answered GOOD |
| **Enabling**, **Unsupported** or **Disabled**: API lock only | the reservation is not held yet, the LUN has none, or the administrator switched it off | blocks until it comes back and releases, or until there is evidence | the node comes back and reports `releasedEpoch`; or evidence, trusted as given |

**Evidence.** Two statements count, on every space:

| Statement | Why it is accepted |
|---|---|
| the Kubernetes Node carries the `node.kubernetes.io/out-of-service` taint | Kubernetes defines the taint as the statement that the node is shut down (non-graceful node shutdown); medik8s sets it after it powered the node off or let its watchdog reset it (the `OutOfServiceTaint` remediation strategy of Self Node Remediation and Fence Agents Remediation) |
| the blockstor `Node` object is gone: `linstor node lost`, `node delete --force` (`pkg/rest/node_lifecycle.go:436`, `pkg/rest/nodes.go:1129-1131`) | the operator's statement in LINSTOR's terms |

Deleting the Kubernetes Node object is not evidence: a cloud controller does it for a terminated instance and also for one that is only stopped, and so does a mistaken `kubectl delete node`. The blockstor `Node` object is meant wherever this section says "Node object".

**Decision (D51): the fence decision lives in the space's spec, and only the controller writes it.** `SharedSpace.spec.members` has one entry per node that has a pool of the space: `{node, keyEpoch, fenced, evidence, preempted}`. The controller adds a member at epoch 1 when a node gets a pool; a CEL rule refuses to remove a member, to lower its epoch, or to clear `fenced` or `preempted` without raising the epoch, and allows `preempted` only on a fenced member, so the decision survives anything that rewrites status. Members are never removed: a node taken out of the cluster keeps its entry, and the list is capped at 256 entries, so a space can have had at most 256 nodes. `preempted` is the verdict of D45, copied by the controller from the coordinator's report after it checked that the report is of the member's current epoch and fence. `spec.reservationsEnforced` records, the same way, that the space reached `Enabled`; the controller clears it only when `spec.reservations` is `Disabled`. Both are read from spec, so a lost status fails closed: the space stays enforced, a verified fence stays verified, no volume is attached until the nodes report again, and a member with no observation counts as one that may still write. On a space whose reservation is enabled or being enabled, the controller sets `fenced` with the evidence as soon as evidence exists; it raises the epoch when the node's satellite reported its key lost (D44) and when it admits a fenced node again (D49). Satellites and the coordinator only report what they observe, in `status.reservations.nodes` (9.4). A node without a member entry never registers.

A decision that releases a node's volumes, in `node lost` and in the controller, reads the space past the cache, and a space the coordinator reported `Enabled` counts as enforced before the controller recorded it, so a lagging copy cannot release a node on a space that has just become enforced. The read narrows the window and does not close it: between the read and the write that releases, the coordinator can report `Enabled`. The controller then releases on the rules of a space without reservations, which are the rules the space ran by an instant earlier, and its next pass reads the space `Enabled` and keeps every following decision to the enforced rules; nothing the release did is worse than a space without reservations, and the only cost is that one release was decided on the evidence alone.

**What the evidence does.** On a space whose reservation is held (`Enabled`), evidence moves no volume by itself: the controller records the decision, the coordinator preempts the node's keys (D45), and only a verified preempt releases the node's volumes. A false statement therefore costs the node its writes, not the data. On a space without a held reservation, evidence is trusted as given: the controller releases the node's volumes at once. Nothing in the data plane stops the node, so the taint must be set only after the node is powered off, which is what Kubernetes asks for and what medik8s does; `node lost` and `node delete --force` say the same in LINSTOR's words. `docs/usage.md` states that setting either while the node may still be alive is at the administrator's risk.

**Acting on evidence is a write, not a reading.** Once the volumes are released, the node is removed from `nodes` and `releasing` of every volume of the space and added to `attach.fenced` with the new epoch, and `creatingNode` and `coordinator.node` are cleared where they name it. From that write on, the node is overruled whatever happens to the taint: when it returns, it finds itself in `fenced` and follows D23. `attach.fenced` keeps its shape: a node and the epoch at which it was overruled, which is all a returning node needs to know that it must kill what it maps. The list is trimmed at 64 entries (D36); a trimmed node that returns finds itself in none of the lists while it holds a mapping, which D23 handles the same way.

The cost, stated plainly: on a LUN without reservations a node that fails keeps its volumes until it comes back or an administrator or agent states that it is off. On a LUN with them, the volumes move as soon as such a statement exists, and the storage, not the statement, guarantees that the node no longer writes. DRBD-backed volumes on the same cluster fail over on their own.

**Decision (D23): a node told to stop closes gracefully; a node that finds it was overruled kills.** A satellite deactivates the LV once its open count is zero, only when it finds itself in `releasing`. When it finds itself in `fenced`, or in none of the lists while it holds a mapping, another node may already be writing: the device-mapper table is replaced with the error target (`dmsetup wipe_table`), and the LV is deactivated. An LV of the shared VG found mapped with no object permitting it is handled the same way, with two conditions that keep a starting satellite from wiping healthy volumes: its informers have synced, and a direct read from the API server confirms that the `SharedVolume` or the node's place in it is really absent. An LV carrying the creating tag whose `creatingNode` is this node is the coordinator's own work and is exempt. On a space with reservations the node's writes were already refused by the target; on one without, this limits the damage when the statement was wrong and cannot undo writes made before the node found out.

**Decision (D24): no self-fencing on loss of the API server.** A satellite that tore down its attachments after losing the API for some time would turn a control-plane outage into an outage of every volume, and would still prove nothing to the other nodes: a hung process fences nothing. Without a watchdog a timeout is not evidence.

### 9.3 Measurements

**Decision (D40): the fence is a persistent reservation on the LUN, not lvmlockd with sanlock and not a timeout.** Both were run on the stand (three Talos nodes, kernel 6.18, an iSCSI LUN from the userspace target istgt).

- lvmlockd with sanlock runs from a privileged container without host changes and refuses a second activation while the lock daemons of both nodes are healthy. Without a watchdog it is not a fence: when the holder's lock daemons were killed, another node got the LV lock about 140 s later, and after a restart of their container within 16 s, and in both cases the old holder's device-mapper mapping stayed and its writes landed in data the new holder read. Its timeout turns "stopped renewing" into "free", the reverse of rule 4. With a watchdog (wdmd) the host is reset instead, which in a DaemonSet means every rollout, eviction or OOM kill of the lock container with LVs active resets the node with its VMs; lock adoption, the documented way around that, hung in both attempts with the image's lvm2. It also brings a host id registry, a lockstart of about 20 s per node and VG, and `vgremove` and `--locktype none` failures that needed killed daemons and a `wipefs`. The VG lock does serialise metadata writers across nodes, but it expires the same way, so it does not remove D30's hazard either.
- A persistent reservation stops writes in the target. After a preempt-and-abort of a node's key, that node's writes were rejected at once with RESERVATION CONFLICT, which the block layer returns as `EBADE`: raw writes, writes through a device-mapper device that was already active, and a bare SCSI WRITE alike. Reads still worked, which a fenced node needs to shut down cleanly. Every operation took 2 to 8 ms. Nothing on the fenced node takes part, and nothing times out: the guarantee does not depend on a daemon's health, which is what the two lvmlockd variants lack.

What the same runs showed about its limits, and where the design answers each:

- a preempted node could register a new key on its own and write again: the storage does not forbid it, so the rule that nothing registers without permission carries the guarantee (D44, D51);
- registrations belong to the initiator port (the I_T nexus), not to the host: an iSCSI re-login with a new session identifier (ISID) leaves the node unregistered (writes rejected, fail-safe) and a stale registration behind, which the node may own again after a reboot that reuses the identifier; so a fence preempts every key of the node, of every epoch (D45), the coordinator removes stale keys every pass (D46), and the check of D44 sends a command through the node's own nexus, which a key listed under the old port does not pass;
- istgt reported PTPL_C 0 (no persistence through power loss): a restart of the target releases every fence (D46, D47);
- istgt mislabels keys after a preempt: the preempting initiator's registration took the preempted key's value, while writes were enforced correctly. Its key list cannot be trusted; the coordinator then never counts the fence as done (D45 reads the keys back) and stops acting, which fails closed. Fencing tests need a conforming target (E12 runs on LIO);
- LIO answers PREEMPT AND ABORT GOOD while writes of the preempted node it already accepted are still in its backstore, and completes them afterwards (E12a, measured on Ubuntu's 6.8; the code is the same in mainline). A preempt's GOOD is therefore not the moment the node's last write landed, which is why every fence waits for the target drain of D57 before the node's volumes move;
- a reservation is per LUN: fencing a node for one volume takes every volume of that space from it, which is the unit 9.2 already fences by (a node).

The kernel facts the design rests on, read in the 6.18 sources:

- the generic register always asks for persistence through power loss: `sd_pr_register` sends APTPL set (`drivers/scsi/sd.c`), and NVMe sets CPTPL (`drivers/nvme/host/pr.c`). A conforming target without PTPL_C refuses such a register with INVALID FIELD IN PARAMETER LIST, which the kernel returns as `EINVAL`;
- `IOC_PR_READ_KEYS` and `IOC_PR_READ_RESERVATION` exist from 6.19 on; 6.18 has only the commands 200 to 205;
- device-mapper registers on every path of a multipath map and, when the register fails on any path for any reason, unregisters the key on all of them; it iterates failed paths too, and a register on a dead path fails or blocks until the transport gives up (`__dm_pr_register` and `dm_pr_register` in `drivers/md/dm.c`, `multipath_iterate_devices` in `drivers/md/dm-mpath.c`). One dead path would make the check of D44 unregister a healthy node, and a fresh registration could not succeed until the path is back. A preempt goes down the first path that succeeds. This is why no reservation command is sent through the map itself: on a multipath map blockstor sends them through each path (D52), and through no other kind of device-mapper device;
- a device-mapper device answers the reservation ioctls with `ENOTTY` while it has no table or more than one target and with `EAGAIN` while it is suspended (`dm_call_pr`). Neither says that the LUN lacks reservations.

### 9.4 Keys and registration

**Decision (D41): the reservation is driven through the block device, with the kernel's generic ioctls.** `IOC_PR_REGISTER`, `IOC_PR_RESERVE`, `IOC_PR_PREEMPT_ABORT` and `IOC_PR_CLEAR` (`include/uapi/linux/pr.h`) on the device node the satellite already resolved by PV UUID (D8). Reading keys and the reservation uses `IOC_PR_READ_KEYS` and `IOC_PR_READ_RESERVATION` where the kernel has them, and otherwise `SG_IO` with PERSISTENT RESERVE IN (READ KEYS, READ RESERVATION, REPORT CAPABILITIES) on SCSI devices, behind the same interface. The first read of a device decides which: a kernel before 6.19 answers the read ioctls `ENOTTY`, or `EINVAL` on a SCSI disk, whose `scsi_ioctl` answers an unknown command so (found on the stand, 6.18 against LIO), and a driver without the read operations answers `EOPNOTSUPP`; the device then reads through `SG_IO` from that read on. Once an ioctl read worked, the same errno is the target's refusal and is reported. One command is sent through `SG_IO` instead of an ioctl: the register that adds the key to a path of a multipath map (D52), as PERSISTENT RESERVE OUT, so that the SCSI midlayer does not retry it. Nothing runs outside the satellite: no `sg3-utils`, no `sg_persist`, no access to the iSCSI daemon, no sysfs. The package is `pkg/sharedlun/reservation`, an interface with a fake for tests. Two limits follow from the measurements:

- **NVMe** needs the read ioctls: on a kernel before 6.19 the keys of an NVMe namespace cannot be read (`SG_IO` refuses), the probe fails, and the space is `Unsupported` with that reason. NVMe registrations belong to the host (its Host Identifier), not to a path; two nodes that present the same host ID, as cloned VM images can, would be one registrant to the target, and a preempt of one would fence both. Nothing checks this yet; it is a follow-up.
- **Multipath: commands go through each path (D52).** For a multipathed LUN the PV resolver finds the multipath map as the topmost carrier of the label (D8), and the pool works on it. A registration belongs to a path (an I_T nexus), not to the map, so `reservation.Route` sends the reservation commands of a map whose dm uuid starts with `mpath-` through its paths (its `slaves` in sysfs) and never through the map; any other device-mapper device (crypt, linear) takes none. `reservation.DeviceUnsupported` is the one test of the device kind outside `Route`, so the two change together. Every member's satellite reports its device kind in every state but `Disabled`: a node whose device takes no reservation commands writes its entry `Unregistered` with a reason that starts with "device-mapper device:" (another kind of map; multipathd managing keys itself; the host's multipath configuration unreadable, D52), also on a space not probed yet or `Unsupported`, and withdraws that entry once it no longer holds. The space is `Unsupported` only when every member that is not fenced reports such a device, the coordinator's own included. A coordinator on such a device decides nothing for the others: while a member without such a report is `ONLINE`, the coordinator is unfit and steps down after `StepDownAfter` (9.5), so a node that can send the commands probes; with no such member online it stays, so the metadata is kept, and the space stays unprobed; the Warning on its pools in `linstor sp l` then says reservations are not enabled yet because the coordinator cannot probe through its device and no other member that can is `ONLINE`. A member on such a device is left out, whatever the state of the space: it cannot register, gets no volume of the space while its reservation is held, its topology property is `false`, and on an enforced space it does not stand for the Lease; the space goes on to `Enabled` for the others. A volume such a node still has mapped keeps the space `Enabling` until it is detached, since the reservation would refuse its writes. A space without reservations works with the API lock, and the taint and `node lost` are trusted as given (9.2).

A device that cannot take a command at the moment (`ENOTTY` and `EAGAIN` from device-mapper, `EBUSY`), or a command that failed on the path or with an I/O error, is transient, never `Unsupported`: the probe is repeated with the condition reason `ProbeRetrying`, and a registration or a check that meets it fails the pass and is retried without reporting anything. A space not probed yet shows a Warning on its pools saying so. Only `EOPNOTSUPP` from the ioctls, or a refusal of the `SG_IO` reads, means the device does not do reservations. A read the target answers with CHECK CONDITION is transient when the sense key is one a retry clears (NOT READY, UNIT ATTENTION, ABORTED COMMAND); any other sense key but ILLEGAL REQUEST (DATA PROTECT, MEDIUM ERROR, HARDWARE ERROR) is retried too, but after `SenseProbes` (5) probes in a row that meet one the space is `Unsupported` with the sense key in the reason, and probed again after `ReprobeAfter` like any `Unsupported` space.

No command sets `PR_FL_IGNORE_KEY`, and only a status of zero counts as GOOD: RESERVATION CONFLICT is its own answer, and every other positive `pr_status` is a failure. Both are pinned by unit tests.

**Decision (D42): the reservation type is Write Exclusive – All Registrants** (SCSI type 7; `PR_WRITE_EXCLUSIVE_ALL_REGS`, which is 5 in the kernel's enum). All registered nodes write; an unregistered one only reads. The reservation belongs to no single node, so it does not have to move when a node is fenced, and preempting one node's key leaves it in place; with Registrants Only (type 5) preempting the holder's key also moves the reservation. Both types were enforced the same on the stand. A type 7 reservation lasts while at least one registration exists, which is why the coordinator keeps it (D46).

**Decision (D43): one key per node and per epoch.** The key is `0xB5` in the top byte, a 32-bit FNV-1a hash of the lowercased node name in the next four bytes (the node's prefix), and the member's `keyEpoch` in the low three bytes. The marker keeps blockstor's keys apart from those of other users of the LUN and from key 0, which in a type 7 reservation would preempt every registrant; keys without the marker are never touched. The epoch changes every time the node is admitted again or reported its key lost, so a registration left behind by an earlier epoch is never taken for the current one. A satellite whose prefix equals another member's (a collision of the hash) does not register and says so (`KeyCollision`); the coordinator leaves the keys of colliding members alone and does not complete a fence of one of them, which then needs an operator.

`SharedSpace.status.reservations.nodes` holds what was observed, one entry per node: `{node, state, keyEpoch, reason, preempted}`. A satellite writes only its own entry, `Registered` or `Unregistered` with a reason, at its member's epoch; the coordinator writes `Fenced` with `preempted` once it verified a fence, and `Unregistered` with `RegistrationLost` for a key it found gone. An entry the coordinator wrote `Fenced` is not overwritten by the satellite at that epoch.

**Decision (D44): a satellite registers only with permission, and never registers again by itself.** On every pass of its shared-pool runner (every 10 s):

- It reads the space directly from the API server (not its cache). It does nothing when the space's reservation is neither `Enabled` nor `Enabling`, when it has no member entry, or when its member is fenced.
- When its entry says `Registered` at the member's epoch, it checks the registration: it reads the keys and looks for its own, then sends REGISTER with its own key as both the old and the new key, through the device as given. From the nexus that holds the key the target answers GOOD and changes nothing; from any other nexus it answers RESERVATION CONFLICT. This is not a registration by the node itself: SPC-4 creates a registration only from key 0 or with REGISTER AND IGNORE EXISTING KEY, which nothing sends, so a node whose key was preempted, or whose port is new, gets a conflict and stays unregistered. Unlike a read, the command sees which port holds the key: after an iSCSI logout and login with a new session identifier (ISID) the old registration is still listed, and the command fails. On a multipath map the command goes to every live path (D52): the key held on all of them passes, on none is a conflict, and on some only is a path that came back or is new, which gets the key under D52's guards; a path whose SCSI device is not running is left out, so a dead path never fails the check. A node whose entry says `Unregistered` with a device reason (left out for its device or its multipath configuration) checks its key first when the refusal passes: held on every live path, it is `Registered` again without a kill (D52). Only two answers mean the key is lost: a list of keys read without it, and RESERVATION CONFLICT on the command. Then the satellite writes `Unregistered` with `RegistrationLost` at the same epoch and waits; the controller raises the epoch (D51) and the node registers the new key the normal way below, killing its mappings first. Every other failure reached no decision of the target and is retried on the next pass, with the registration kept: a list that cannot be read, a transient device, an I/O error (`EIO`, `ETIMEDOUT`, `ENOLINK`, `PR_STS_IOERR`), a path failure (`PR_STS_PATH_FAILED`, `PR_STS_RETRY_PATH_FAILURE`, `PR_STS_PATH_FAST_FAILED`, which `sd` maps from a disrupted or lost transport), BUSY, TASK SET FULL, any other status. After `CheckFailingAfter` (3) such checks in a row the entry's `checkFailing` says why, until a check answers; the pool of the node then shows a Warning and `blockstor_shared_space_node_check_failing` reads 1. The streak is bounded: after `CheckStuckAfter` (30, five minutes at the satellite's 10-second pass) the entry is also `checkStuck`, the metric reads 2, and the node is no longer offered for new volumes of the space (its topology property reads `false`); its registration and the volumes it has are kept, and nothing is reported lost, since a node whose key is really gone gets `EBADE` on its writes and the next check that answers reports it. A path blip therefore never kills a mapping: a VM paused on its I/O errors resumes once the path is back.
- The check runs every pass, and at once when the kernel reports a reservation conflict: the satellite follows `/dev/kmsg` for `reservation conflict`, in any case, naming the device (the NVMe driver's own record starts with the device name and says `Reservation Conflict`), a device below it (`slaves` in sysfs) or one of their SCSI addresses. A satellite that cannot read the kernel log (`kernel.dmesg_restrict` without `CAP_SYSLOG`) says why in `conflictsUnwatched` of its entry, and `blockstor_shared_space_node_conflicts_unwatched{space,node}` is 1; its check then runs only on the pass interval. Until it runs, the node's writes fail with `EBADE`, which is the fail-safe side.
- Otherwise it registers the key of its member's epoch, only after its orphan sweep of the space (D23) has run since the satellite started. On a space whose reservation is held, it first kills every mapping of the space on the node with D23's kill: an unregistered node's writes were already failing, so this costs nothing that was working, and a registration that lands later than expected cannot give an old mapping its writes back. A mapping counts as killed once its table is the error target (`dmsetup wipe_table`): an LV kept open, as by a VM paused on its I/O errors, cannot be deactivated, stays active with the error table, and does not hold up the registration; D23 retries its deactivation. A qcow2 LV first loses its permit and its daemon, as in the qcow2 design's 8.4, so its LV is deactivated at once and its consumer's device fails until it is attached again. Such a VM does not resume by itself and has to be restarted. The attacher does not report a killed mapping as an attachment: while it is open the replica is `Deactivating` without a device, and once it is closed it is deactivated, so a node that is still permitted maps the volume again through the activation of 6.1; neither a resize refresh nor an `lvextend` on the coordinator's node loads the table of a killed mapping: both are refused and retried once the mapping is deactivated. An LV whose device went away between `lvs` and `dmsetup table` is taken as inactive. The kill skips an LV tagged as being created while the coordinator runs on this node: it has no consumer, and its activation belongs to the create. After the target lost its state, a node other than the coordinator's does not register while the coordinator's entry says `RegistrationLost`, so the reservation is held again before other keys let their nodes write; it stops waiting once that coordinator is gone (its member fenced, evidence against it, its `Node` not `ONLINE`, or its Lease record unchanged for the Lease duration by this node's own clock, as client-go times it, so clock skew between nodes plays no part), and the next registered node stands for the Lease. A register that conflicts with an older key of the node on the same nexus fails; the coordinator preempts that key as stale (D46) and the next pass registers. After the register it reads its member again; if it is now fenced or its epoch moved, it unregisters the key (register over zero) and kills its mappings again. Otherwise it runs the check below, the same as every pass, and writes `Registered` only when the check passes: a key the device listed already, so that no register was sent, may be held by an older nexus of the node, and is then reported `RegistrationLost`.
- A register the target refuses as not supported (on a conforming target without PTPL_C: the APTPL the kernel sets) leaves the entry `Unregistered` with a `NoPersistence` reason. On the coordinator's own node that makes the space `Unsupported`.
- A satellite never unregisters by itself otherwise: not on shutdown, not when it leaves the space. A key a non-member left behind is stale and is preempted (D46).
- multipathd's `reservation_key` stays unset, so that nothing outside the satellite registers; mpathpersist is not used. A node whose host sets it, or has a `prkeys` file with keys, takes no part (D52).

What remains: a register that lands after the coordinator's last reconcile pass, on a node whose mappings were all killed before it. It can write only through a new activation, which D50 refuses to a fenced or unregistered node.

**Decision (D52): on a multipath map, the reservation is kept per path, and a path that comes back gets the key under two guards.** Approved by the owner on 2026-12-03 (variant a). A SCSI registration belongs to an I_T nexus, and a multipath map has one per path. dm-multipath's own register cannot be used (9.3), and multipathd's `reservation_key` would register keys behind the satellite's back. So:

- **Route.** A map whose dm uuid starts with `mpath-` is opened as its live paths: the SCSI devices below it (`/sys/block/dm-N/slaves`) whose `device/state` is `running`, each opened read-only. Reads and the commands that act on the LUN as a whole (reserve, preempt, clear) go through the first live path that answers; a path without this node's key answers a conflict, and the command goes on to the next. A register goes to every live path; the check (REGISTER of the key over itself) tells the key held on every live path, on none (lost), or on some only. A map with no live path is transient. A map whose paths are not SCSI disks (no `device/scsi_disk` in sysfs, as for NVMe namespaces under dm-multipath) is refused with its own reason, "the paths of this multipath map are not SCSI disks", rather than retried: an NVMe registration belongs to the host, not to a path (9.4). NVMe native multipath is out of scope for the same reason.
- **What multipathd may not do.** The satellite mounts the host's `/etc` read-only at `/host/etc` and reads only the multipath configuration from it: `multipath.conf`, the `*.conf` files of its `config_dir` (`/etc/multipath/conf.d` by default), and its `prkeys_file` (`/etc/multipath/prkeys` by default). A `reservation_key` setting in any of the files, or a key in the prkeys file, makes the node's entry `Unregistered` with the reason "device-mapper device: multipathd on this node manages reservation keys". A configuration the host does not have has no keys. The node is refused too, each time with its own reason, when the answer is unknown: a file that is there but cannot be read; a `config_dir` or `prkeys_file` outside `/etc/multipath`, where the satellite does not look; and `/host/etc` not mounted, which is a deployment error. Symbolic links are followed as the host follows them: an absolute target is a path on the host, resolved below `/host/etc`, not in the container; a link that leads out of `/etc` (to `/usr/lib` or `/nix/store`, say), which the satellite does not see, or a loop refuses the node too, so a configuration kept elsewhere never reads as absent. A multipathd that runs in its own container or rootfs, with a configuration outside the host's `/etc`, is not seen at all: keeping it free of `reservation_key` is the operator's responsibility. A refusal that passes (a file unreadable for a moment, a `reservation_key` added and removed) costs the node nothing when its key stayed: the next pass finds the key on the live paths and writes `Registered` again without the kill of a fresh registration. A path that came back while the node was left out has no key, since no path was added meanwhile; the key held on the others is enough, and the pass after adds the path under the guards below. Only a key gone from every path leads to a fresh registration (D44). The whole of `/etc` is mounted rather than the files themselves because it always exists: containerd creates a missing bind-mount source, which fails on a read-only `/etc` such as Talos's and keeps the satellite from starting. Such a node is left out like any node whose device takes no commands (9.4).
- **The device kind and the command bound in the entry.** Each pass that opened the device writes in the node's entry how it reaches the LUN, `device: SinglePath` or `Multipath`, before it sends any command, and again at the end of the pass for an entry the pass created; on a multipath map also `pathCommandBoundSeconds`, how long a command sent to one of its paths can still reach the target (below). Both come from sysfs, read when the map is opened, over every path of the map, live or not, so no command that hangs can hold the report back. A pass that changed either adds no path; the next one may. The satellite compares on a direct read and writes only these fields; its other writes of the entry and the coordinator's keep them as stored, never from a cache.
- **A path whose command does not return.** A command queued on a path whose session is in recovery is not dispatched, so its own timeout does not run, and it returns only when the session logs in again or `recovery_tmo` expires (E15 on the stand: a check held the satellite's pass for 120 s, and in one run the pass hung before it reported a longer bound, so a fence settled for the shorter one). Every command on a path of a map therefore runs in its own goroutine, under a guard: the caller waits `PathCommandWait` (10 s, twice the register's own timeout), then leaves the path out with `ErrPathStuck`, as a path that is not live is, and the command runs on in the background. The path gets no other command while that one is in flight, on this pass or a later one, so nothing is sent to it twice, and its device stays open until the command returned. In the check a stuck path neither holds the key nor lacks it: the paths that answered decide, and with every path stuck the check reaches no decision and is repeated, the registration kept. Reads and a preempt go on to the next path; a reserve and a clear do not, since the stuck one may still run. A stuck path is also never the holder that lets a path be added, nor a path that is added. What a stuck register may still do once it lands is covered by the bound, which the entry carries for every path of the map, stuck ones included. The paths of a map are tried one after another, so a pass waits `PathCommandWait` once for every path that got stuck since the pass before: up to N × 10 s on a map of N paths, which is acceptable on the maps of two to four paths this is meant for; a later pass skips a path whose command is still in flight at once. A device on a single path has no guard: there is no other path to go on with, and its command holds the pass until it returns, as before.
- **A path that came back.** multipathd puts a path back into use as soon as its checker passes; if the path's nexus is new (a re-login with a new ISID, a new portal), it holds no key, and every write through it gets RESERVATION CONFLICT, which dm-multipath does not fail over, so the VM sees I/O errors until the path has the key. The satellite adds the key to such a path on its next pass, and at once on the conflict in the kernel log (9.4), only while another live path holds the key, and with two guards against a fence that lands meanwhile:
  - *before*: it reads its member directly from the API server, and registers nothing when the member is fenced or at another epoch, or when that read does not show its entry `device: Multipath` with a `pathCommandBoundSeconds` that covers the map as it is now (at least the bound of every current path, or none reported when none is known): a re-login makes a new SCSI device, and one whose session recovers more slowly than the other paths' must not be added while the coordinator would settle for the shorter bound. The report is written at the end of the pass, so a path is added a pass after it at the earliest; another live path must hold the key right now (REGISTER of the key over itself, GOOD); and the register is sent within `PathAddDeadline` (5 s) of the read, or not at all;
  - *after*: it checks the holding path again at once. A conflict there means the key was preempted around the register: the new path's registration, made after the preempt, is taken back (register over zero), the entry says `RegistrationLost`, and the node's mappings of the space are killed. Any other failure takes the path back too, and the next pass tries again. A register that failed other than with a conflict (a timeout, a transport error) may still have run on the target with its answer lost, so it is followed by the same check and the same taking back; a register over zero on a path that holds no key answers a conflict, which is then ignored.
- **How long a path register can take to land.** A SCSI command is timed only while it is dispatched. While the transport recovers, a queued command is held and a dispatched one has its timer reset (`iscsi_eh_cmd_timed_out` returns `SCSI_EH_RESET_TIMER` while the session is not logged in), so a REGISTER can land after the session logs in again, long after it was sent. The path add therefore does not use the kernel's register ioctl, which every other command of the lock uses: `sd_pr_out_command` runs it with the disk's `max_retries` (5 by default) and the fixed `SD_TIMEOUT` (30 s), and a command that fails with `DID_TRANSPORT_DISRUPTED`, as one in flight when a session drops does, is requeued (`scsi_decide_disposition` → `maybe_retry`; `scsi_noretry_cmd` does not exempt it), each retry able to wait out a new recovery of the session, so a flapping path could hold it for six recoveries. The path add sends the same command, PERSISTENT RESERVE OUT with service action REGISTER and APTPL set as the ioctl sets it, through `SG_IO` on the path's block device: still a block-device ioctl, but the midlayer runs an `SG_IO` command once (`sg_io` sets `scmd->allowed = 0`) with the timeout the caller gives, `PathRegisterTimeout`, 5 s. So the register lives at most one recovery of the transport, plus those 5 s, plus the time its error handler may wait for the target. The satellite reads that bound for each path of the map, live or not, from sysfs when it opens the map: the transport's recovery time (an iSCSI session's `recovery_tmo`, that is `node.session.timeo.replacement_timeout`, 120 s by default unless multipathd lowers it; an FC or SRP remote port's `fast_io_fail_tmo`, or its `dev_loss_tmo` when that is `off`), plus 5 s, plus the error handler's time: on iSCSI, libiscsi's handler escalates a timed-out command through an abort, an LU reset and a target reset, each waiting for the target's answer, so the session's `abort_tmo`, `lu_reset_tmo` and `tgt_reset_tmo` (the kernel's 10, 15 and 30 s when the session does not show them; iscsid commonly sets 15, 30 and 30 s); on FC and SRP, the device's `eh_timeout`. The map's bound is the largest of its paths'; a path on any other transport makes it unknown, and nothing is reported. That includes SAS, whose hold times are seconds to tens of seconds by default and are covered by `SettleUnknown`, and paravirtual disks (virtio-scsi, pvscsi, storvsc), where the hold is the hypervisor's and the guest cannot read a bound; a guest paused on an I/O error pauses its satellite with it, so its check after the add still runs on resume. `SG_IO` PERSISTENT RESERVE OUT on a path opened read-only needs `CAP_SYS_RAWIO`, which the privileged satellite has.
- **The coordinator settles before it records a fence.** A register the node sent after its read of the member and before the preempt can still land after it. Once a preempt is verified (D45, step 2), the coordinator waits; it reads the keys on every pass meanwhile and again at the end, a key of the node's prefix found back is preempted again, and the wait starts over. Only then are `Fenced` and `preempted` written. How long, decided on a direct read of the node's entry:
  - `device: SinglePath`: the target drain of D57 (30 s by default), and nothing for late registers;
  - `device: Multipath` with a bound: the bound plus `SettleMargin` (15 s: `PathAddDeadline` and one 10-second satellite pass), and at least `SettleAfter` (45 s);
  - `device: Multipath` without a bound, or no report at all: `SettleUnknown`, 200 s (iSCSI's default `recovery_tmo` of 120 s, the 5 s register timeout, the kernel's default task management timeouts of 55 s in all, and the margin, rounded up), which fails safe;
  - in every case, at least the target drain of D57.

  Since a path is added only after the entry said `Multipath`, a node that turned from one path into a map is settled by any fence decided after it could add a path. The wait lives in the coordinator's memory; a new coordinator starts it over.
- **Why a single path needs no wait for registers.** A late register matters only when it gives writes back to mappings the node still has. On a single path, and on a map that registers afresh, the only command that creates a registration is the fresh registration of D44, and it runs after every mapping of the space on the node was killed; a REGISTER of the key over itself, the check, cannot create one. A fresh registration that lands after the fence therefore registers a node with no mapping, which can write only through a new activation, and D50 refuses that to a fenced node (the "What remains" of D44). Only the path add of a multipath map registers a path while the node keeps its mappings, so only it is waited for.
- **What stays open.** The bound is read when the map is opened, from the values in sysfs then; an administrator or multipathd that raises `recovery_tmo` or `dev_loss_tmo` later is seen on the next pass, not before. A register that still lands after the wait is undone by the node's own check after it (D52, *after*) as soon as its ioctl returns, and preempted by the coordinator's next pass otherwise (a verified fence is kept, D45); in between, a write through that path could land after the node's volumes were released. A target that holds a register for longer than the initiator's bound is outside it. E15 measures the path flap on the stand, with `replacement_timeout` at its default and at the value multipathd sets.

### 9.5 Preempt and takeover

**Decision (D45): the coordinator carries out the controller's decision, and a fence counts only when the target answered GOOD.** For each member the controller fenced, on a space whose reservation is held:

1. it reads the keys and, for every key with the node's prefix and blockstor's marker, of any epoch and any port, issues `IOC_PR_PREEMPT_ABORT` with its own key, type 7. Plain PREEMPT is never used: commands of the preempted node queued at the target would complete after it. A preempt counts when the target answered GOOD: SAM lets PREEMPT AND ABORT complete only after the aborted commands of the preempted nexuses are terminated, but LIO does not keep that (D57), so the GOOD starts the wait of step 3 and does not end it. A RESERVATION CONFLICT can mean the key was gone already, and the read in 2 decides. A timeout or any other error fails the fence; the next pass repeats it from 1;
2. it reads the keys again: no key with the node's prefix left, its own present; and the reservation: held, type 7. Anything else fails the fence;
3. it writes the node's entry `Fenced` with `settling` and waits (D52, D57): the target drain (30 s, or the space's `targetDrainSeconds`) for a node on a single path; on a multipath map its reported command bound plus 15 s and at least 45 s, 200 s when no bound or no device was reported, and never less than the drain; it reads the keys on every pass and once more at the end, and preempts again, starting the wait over, a key of the node's prefix that came back; then it writes the node's entry `Fenced` with `preempted` at the member's epoch and emits a Warning Event `NodeFenced` on the `SharedSpace`. The controller, which alone writes `SharedVolume` specs, sees the member fenced and the entry preempted at the same epoch, records the verdict in the member (`preempted`, D51), and then makes the write of 9.2 for every volume of the space.

The node's new writes stop at the preempt; the target may still complete the ones it accepted before (D57). A node reported on a single path has its volumes moved no sooner than the target drain after the preempt, 30 s by default; one on a multipath map no sooner than the wait of step 3 after it: 45 s on a map whose paths recover fast, the iSCSI session's `recovery_tmo` plus 75 s with the kernel's task management timeouts on one with a long recovery (195 s at the default 120 s), and 200 s for a node that reported no bound or no device.

**Decision (D57): every fence waits for the target to drain the node's accepted writes before it is recorded.** Approved by the owner on 2026-12-04, with `spec.targetDrainSeconds` on the space as its setting. On LIO, PREEMPT AND ABORT returned GOOD in 3 ms while 16 writes of the fenced node sat in the target's backstore behind a 3 s `dm-delay`; all 16 completed GOOD at the fenced initiator 2.9 s after the preempt's GOOD and are on disk. Plain PREEMPT, the negative control, behaved the same; every later write of the node failed with `EBADE` and none landed (E12a, Ubuntu 24.04, kernel 6.8.0). The cause is in LIO, not in 6.8: PREEMPT AND ABORT runs a LUN reset limited to the preempted registrations (`core_tmr_lun_reset` from `core_scsi3_pro_preempt`, `drivers/target/target_core_pr.c:2976` in v6.8; from `core_scsi3_emulate_pro_preempt`, `:3044` in mainline), and its `core_tmr_drain_state_list` aborts, and waits for with `target_put_cmd_and_wait` (`target_core_tmr.c:350`), only the commands whose `pr_res_key` equals a preempted key (`target_check_cdb_and_preempt`, `target_core_tmr.c:56-68`, called at `:310`). A command's `pr_res_key` is set when it is checked against the reservation, to the key of the reservation's holder, not of the nexus that sent it (`target_scsi3_pr_reservation_check`, `target_core_pr.c:576` in v6.8, `:615` in mainline). Under type 7 the holder is the coordinator, so no write of a preempted registrant matches: none is aborted or waited for, and the GOOD comes at once. `target_core_tmr.c` is the same in v6.8 and in mainline as of 2026-12-04 but for an allocation helper, and mainline changed `target_core_pr.c` around ISIDs and the preempt's type checks, not in these two places, so a newer kernel behaves the same; it falls short of SPC-4's PREEMPT AND ABORT (5.12.11.2.6) and is a LIO defect, not a design of the protocol. Other targets may queue the same way. So:

- after the preempt is verified (D45, step 2), the coordinator writes the node's entry `Fenced` with `settling: true` and a reason that says until when, and records `preempted` only after the wait; `blockstor_shared_space_node_fence_settling{space,node}` reads 1 meanwhile;
- the wait is at least the target drain, on every device kind: `TargetDrain` in the coordinator's timings, 30 s by default, which the space's `spec.targetDrainSeconds` (1 to 3600) replaces. On a multipath map the wait of D52 is taken when it is longer, so on a map the drain changes nothing at its defaults;
- 30 s is the Linux initiator's default SCSI command timeout (`/sys/block/sdX/device/timeout`), the longest an initiator itself waits for a write before it takes the target for broken; the measured drain was 2.9 s.

What stays open: the drain is a bound on the target's own latency, which no protocol gives. A target whose backstore holds an accepted write longer than the drain (an overloaded or failing array, a long `dm-delay`, a backstore on a stalled network) can still land a write of the fenced node after its volumes were given to another node. Raise `targetDrainSeconds` on a space whose target can stall for longer. E12a with a backstore delay longer than the drain shows the limit; a target that aborts or drains on PREEMPT AND ABORT, as SPC-4 asks, would need no wait, but nothing in the protocol tells the coordinator which kind it has.

`node lost` and `node delete --force` on a space whose reservation is held do not touch `spec.attach`: they remove the node, the controller records the decision (its blockstor `Node` object is gone), and the coordinator fences it as above. Until the preempt is verified, a replica of the node that is gone from the API does not count as released either: the node may still write, so the volume keeps it in its lists and stays blocked, also when the coordinator is stopped.

**The coordinator on a space with reservations.** D30 keeps its rule: a new Lease holder writes only when `coordinator.node` is empty or names itself.

- Only a node registered at its member's epoch stands for the Lease (D50's test): the preempt needs the issuer's key registered, so a node whose path cannot register could not fence anyone.
- On every pass the coordinator checks its own registration the way a satellite does. Without it, it does nothing on the LUN and the pass fails, so it writes no metadata either.
- A term is kept only while the node could have stood for it. A coordinator that is alive but whose entry is not `Registered` at its member's epoch on an enforced space (its own path lost the key, its device turned into one that takes no reservation commands, 9.4) steps down after `StepDownAfter`, two Lease durations by default, which is the few passes a fresh registration needs: it clears `coordinator.node`, then releases the Lease, in D30's order, and does not stand again for `HoldOff`, three Lease durations, nor while it is not registered. The nodes waiting for it (9.4) then see the Lease free and register, and a registered node takes the Lease; a node cut off from the LUN no longer freezes the space for everyone.
- A coordinator whose own member is fenced, or whose Kubernetes Node carries the out-of-service taint or whose blockstor `Node` object is gone, stops without clearing `coordinator.node`: its successor completes its fence, and the controller clears the field after the verified preempt.
- A previous coordinator that went away without stepping down is fenced like any node once there is evidence about it: the new holder of the Lease completes the fence the controller decided, the controller then clears `coordinator.node`, and the claim succeeds. The preempt aborts what the previous coordinator still had queued at the target and refuses what it sends later, so a metadata write stuck behind a stalled path cannot land after the new coordinator's. The command deadline and the metadata check (5.2) stay behind it.
- The coupling, stated plainly: while the coordinator is dead and there is no evidence about it, nobody preempts, so no other node can be fenced either; the space's metadata and its fences are frozen together until the evidence or the node's return. On a space without reservations nothing changes: the new holder waits until the previous coordinator is back and idle, or there is evidence.

### 9.6 Detection and what the operator sees

**Decision (D47): the level is probed, shown, and never changed silently.** `SharedSpace.spec.reservations` is `Auto` (default) or `Disabled`.

- **Probe.** With `Auto`, the coordinator probes once, read-only, on the device of the existing volume group, in its first pass over a space without reservation state: READ KEYS, READ RESERVATION, and REPORT CAPABILITIES. Nothing is registered. The space is `Unsupported`, with the reason, when the keys or the reservation cannot be read (NVMe before 6.19, a path that refuses), the target's type mask lacks Write Exclusive – All Registrants, the target reports PTPL_C 0 (`NoPersistence`), or the volume group spans more than one device. Otherwise the space is `Enabling`. A device that answers with a transient error is probed again (9.4).
- **Enabling.** The member satellites register their keys (D44). The coordinator takes the reservation once its own key and the key of every node that has a volume mapped are registered at their members' epochs, since the reservation refuses the writes of every node that is not; until then the condition names the nodes it waits for. Before it takes the reservation it preempts the stale keys (D46) and the keys of members fenced while the space was enabling, so none of them becomes a writer with it. Then the space is `Enabled`, the controller records that in `spec.reservationsEnforced` (D51), and `persistThroughPowerLoss` is read from REPORT CAPABILITIES' PTPL_A, which a target sets once a register with APTPL took. While `Enabling`, a space behaves as one without reservations (9.2), so a space that stays there is worth an alert (D48).
- **No silent fallback.** `Enabled` never becomes `Unsupported` by itself: a failure on a space already `Enabled` is a node's problem, or a lost reservation (D46), and is reported as such. `Unsupported` is not final: a coordinator other than the one that set it (`status.reservations.probedBy`) probes again in its first pass, and the same coordinator probes again ten minutes after `probedAt`, which every probe that ends `Unsupported` sets, the same outcome included, so a path fixed by the administrator, or a coordinator that moved off a multipath node, brings the space back to `Enabling`. Switching `Disabled` and back to `Auto` probes at once.
- **A false `Enabled` fails closed.** `spec.reservationsEnforced` is copied from `status.reservations.state` once and is never taken back by the controller (D51), so a state that read `Enabled` by mistake (a target that accepted the reservation and later lost or never kept it, a status edited by hand) leaves the space enforced: no node may write without a registered key, and when the target does not hold the keys every node is refused, which is an outage of every volume of the space. Nothing recovers this automatically. The only exit is `spec.reservations: Disabled`, which clears the reservation and the enforcement, and then `Auto`, which probes again.
- **Giving up while `Enabling`.** A space leaves `Enabling` for `Unsupported` only when no reservation is held on the LUN. If one is (an earlier coordinator took it and the write of `Enabled` was lost), `Unsupported` would admit unregistered nodes whose writes it refuses, so the space stays `Enabling` with the condition saying why, and a coordinator whose key is registered completes the switch on. The device-mapper case cannot meet a held reservation: it needs every member to report a device-mapper device, while the nodes that took the reservation registered through other devices.
- **Switching off.** `Disabled` makes the coordinator clear the reservation and every registration (`IOC_PR_CLEAR`) under its own key, and the space runs with the API lock only. It is meant for a target whose implementation is broken. The members and `attach.fenced` are kept; fenced nodes stay overruled in the API.

**Decision (D48): what the operator sees.** Approved by the owner on 2026-12-03.

- `SharedSpace.spec.members` (the decisions) and `status.reservations`: `state` (`Enabling`, `Enabled`, `Unsupported`, `Disabled`), `persistThroughPowerLoss`, `reason`, and the observed entries of D43. A condition `Reservations` on the space. `kubectl get sharedspaces` shows `RESERVATIONS` and `PERSISTENT` columns.
- Warning Events on the `SharedSpace`: `NodeFenced` on every verified fence, `ReservationLost` when the reservation was found gone and taken again (D46). The space is cluster-scoped, so the Events are recorded in namespace `default`: `kubectl get events -n default --field-selector involvedObject.name=<space>`.
- On the LINSTOR wire, each pool of the space carries a Warning in its `reports`, so that `linstor sp l` shows `Warning` in State and the python client prints the text, when: the space is `Unsupported`, `Disabled`, `Enabling` or not probed yet ("…; the volumes of an unreachable node move to another node only on the out-of-service taint or node lost, which are trusted as given without the storage stopping the node"); on a `SHARED_LVM_QCOW2` pool it adds that such a statement made while the node still runs can corrupt a qcow2 image beyond what `qemu-img check` repairs (docs/shared-lun-qcow2.md, QN11). A space not enabled yet says why: the message of a probe that is retried (`ProbeRetrying`), `spec.reservations` set back to `Auto` and not probed since, or a coordinator on a device-mapper device with no other member `ONLINE` that could probe; the last is named whatever state the coordinator found and left, `Enabling` and `Disabled` included; `persistThroughPowerLoss` is false ("…: the target does not persist reservations through a power loss; fences are lost if the target restarts"); the pool's node is being fenced ("node N is being fenced on shared space X; its volumes stay where they are until its reservation keys are preempted") or fenced ("node N is fenced on shared space X (reservation key preempted); its volumes are stopped"), with the evidence as the cause; or the node cannot register ("node N cannot register its reservation key on shared space X; no volume of the space is attached on it", with the entry's `reason` as the cause); or its registration checks have reached no decision for several passes ("node N cannot check its reservation key on shared space X; the registration is kept and the check repeated", followed by ", but no new volume of the space is placed on it" once `checkStuck`, with `checkFailing` as the cause). The reports are computed when the pool is read, not stored.
- Metrics: `blockstor_shared_space_reservations{space,state}` (1 for the current state, 0 for the others; the states are `Enabling`, `Enabled`, `Unsupported` and `Disabled`) and `blockstor_shared_space_node_fenced{space,node}` (an entry the coordinator recorded `Fenced`) and `blockstor_shared_space_node_conflicts_unwatched{space,node}` (the node's satellite cannot read the kernel log, 9.4) and `blockstor_shared_space_node_check_failing{space,node}` (1 while the node's registration checks reach no decision, 2 once `checkStuck`, 9.4) and `blockstor_shared_space_node_fence_settling{space,node}` (1 while the node's keys are preempted and the fence waits before it is recorded, D52, D57). An alert on `blockstor_shared_space_reservations{state="Enabling"} == 1` for longer than a few minutes catches a space that does not finish enabling, in which taints are trusted as given. An alert on `blockstor_shared_space_node_check_failing > 0` for longer than a few minutes catches a node whose path to the LUN keeps failing: its registration cannot be confirmed, and at 2 it gets no new volume.
- Logs, at Info, each with the space, the node, its key prefix and epoch: the coordinator logs every PREEMPT AND ABORT it sends with the key and the device, its answer (GOOD, RESERVATION CONFLICT or the error), the verified preempt with the wait and the time after which the fence is recorded (D52, D57), and the record; the controller logs a member fenced with its evidence, a verified preempt recorded in the member, a new epoch after a lost registration, and a fenced node admitted again. Keys are not secrets; nothing else of the target is logged.
- The node property that linstor-csi turns into the node's topology (D26) reads `false` only while the node cannot be given a volume of a space whose reservation is held for a while: no member, fenced, or a registrar that reports a lasting refusal (`KeyCollision`, `NoPersistence`, `NotSupported`) or registration checks stuck without a decision (`checkStuck`). A lost registration and a new epoch not registered yet pass within seconds and leave it `true`; D50 refuses an attach in that window, and a topology that flapped with it would make linstor-csi reschedule for nothing. linstor-csi reads the property when its node plugin starts, so a node that becomes eligible later is offered again after a restart of the node plugin on it (E11).

### 9.7 Reconcile and re-admission

**Decision (D46): the coordinator keeps the reservation and reconciles the keys with the members.** On every pass of a space whose reservation is held (every 10 s):

- **The invariant: a type 7 reservation exists and the coordinator is registered.** The coordinator checks its own key first (9.5) and then reads the reservation. Found gone, which on a space that passed the probe means the target lost its reservation state despite APTPL (a target bug, a target replaced or restored from an older state) or a CLEAR by hand, it records `StateLost` in the condition, emits `ReservationLost`, and takes the reservation again at once, whether or not the other nodes are registered again yet: a node without its key cannot write until it registers, which is the side to fail on. The window that remains is from the loss to the coordinator's next pass, while its own key is still registered; when the coordinator's key went too, the window lasts until its satellite registered again (below), and every node, a fenced one included, can write in it. The other nodes do not register again before the coordinator's node did (D44). A target without PTPL_C is `Unsupported` at the probe, so this is not the path of an ordinary target restart; `persistThroughPowerLoss: false` (PTPL_A off although the kernel registered with APTPL) announces a target that may take it.
- **Fences** the controller decided are carried out (D45).
- **A key lost without a fence**: an entry `Registered` at its member's epoch whose key is not in the list, read twice, is written `Unregistered` with `RegistrationLost`; the controller raises the epoch, and the node registers the new key (D44).
- **Stale keys**: every key with blockstor's marker that is not the current key of a member that is not fenced is preempted: an older epoch, a node that is no member. Keys of the coordinator's own prefix, of fenced members (their fence takes them) and of colliding members are left alone, and so are keys without the marker.

A healthy node whose key is removed from the LUN (a CLEAR or a preempt by hand, a target that lost its reservation state) sees `EBADE` on every write of its volumes until its check reports it (at once, when the kernel logs the conflict), the controller raises its epoch, and it registers again, which kills its mappings first (D44): its volumes stop and are attached again by their consumers; a VM paused on the errors has to be restarted. With the API down, it does not recover until the API is back. After a target restart without persistence every node goes through this at once.

**Decision (D49): a fenced node is admitted again when it is back and clean.** The controller clears `fenced` and raises the member's epoch by one when there is no evidence any more (the taint is removed, the blockstor `Node` object exists), the node is `ONLINE` in blockstor, no volume of the space names it in `nodes`, `releasing`, `fenced` or `creatingNode`, `coordinator.node` does not name it, and, on a space whose reservation is held, its fence was verified (`preempted` in its member). Its satellite registers only after its orphan sweep of the space has run and after it killed every mapping of the space (D44), so a node that kept a mapping through the fence wipes it before its writes are let through again. After `node lost` the node returns as a new node and is admitted the same way once its satellite reports.

**Decision (D50): on a space whose reservation is held, a volume is attached only on a registered node.** `make-available` and `resource activate` refuse a node that has no member, is fenced, or whose entry is not `Registered` at its member's epoch, with `FAIL_IN_USE` and a message naming the state. Mapped on an unregistered node, every write would fail with `EBADE`.

### 9.8 What happens when

| Event | Effect | Recovery |
|---|---|---|
| satellite restart on any node | none on I/O; the mappings are kernel state and the registration is the target's | the satellite reads the mappings, checks its registration and continues; it never unregisters on shutdown |
| coordinator's satellite stops cleanly | metadata changes pause for seconds | it clears `coordinator.node`, releases the Lease, another registered node continues |
| coordinator node dies | metadata is frozen: no create, delete or resize in the space; attached volumes run; on a space with reservations no other node can be fenced either | on evidence the controller fences it and the next holder of the Lease preempts it and continues (9.5). Without reservations the evidence releases it at once. Without evidence: the node reboots and its satellite clears the field (D30) |
| the coordinator finds the taint or a fence on its own node | it stops without clearing `coordinator.node` | its successor completes the fence, the controller clears the field |
| coordinator loses the LUN but keeps the API | it stops taking work; when no metadata command of its own is stuck it clears `coordinator.node` and releases the Lease. With a command stuck it cannot | another node takes over at once in the first case; in the second after the evidence and, with reservations, the preempt (D30, 9.5) |
| API server unreachable | no create, delete, attach, detach or resize; attached volumes run; nobody is fenced | everything resumes with the API |
| a node with attachments dies | its volumes are attachable nowhere else | with reservations: the taint, `node lost` or `node delete --force`, then the preempt, then the attach elsewhere. Without: the node reboots and reports, or the same statements, trusted as given |
| `node lost` on a space with reservations while the coordinator is stopped | the node's replicas are gone, its volumes still name it and stay blocked | the next coordinator preempts its keys; then the volumes move |
| a node with attachments is partitioned from the API only | the same; its workloads keep running on the LUN | when the partition heals the satellite applies what changed meanwhile: a graceful close if it is in `releasing`, a kill if it is in `fenced` (D23) |
| a node comes back after a statement without having rebooted | with reservations: its writes have been refused since the preempt, and it cannot register while fenced. Without: the statement was false and data written elsewhere since may be damaged | the satellite finds itself in `fenced`, or its objects gone, and wipes its mappings (D23); it is admitted again afterwards (D49) |
| an iSCSI re-login gives a healthy node a new initiator port | its writes fail with `EBADE` (it is unregistered); its key stays listed under the old port | its check's REGISTER of its own key conflicts (at once on the kernel's conflict message, else within a pass); the satellite reports `RegistrationLost`, the controller raises the epoch, the node kills its mappings and registers through the new port; the old key is preempted as stale. VMs paused on the errors need a restart |
| a node's path cannot register (NoPersistence, a collision) | it cannot attach volumes of the space; its pool warns and its topology property is `false` | fix the path; on the coordinator's node `NoPersistence` makes the space `Unsupported` |
| the target loses its reservation state despite APTPL (a target bug, a replaced or restored target, a CLEAR by hand) | every registration and the reservation are gone; every node can write, fenced ones included | the coordinator's node registers again first (killing its mappings), the coordinator takes the reservation at once and reports `StateLost`; the other nodes then register again under new epochs, each killing its mappings first (D44, D46) |
| the LUN is multipathed on a node | the PV resolves to the multipath map; reservation commands go through its live SCSI paths (D52), and a map over NVMe paths is refused | the node registers on every live path; a dead path is left out of the check; a path that comes back without the key gets it on the next pass while another path holds it, under D52's guards; a host where multipathd manages keys, whose multipath configuration is unreadable or outside `/etc/multipath`, or whose `/etc` is not mounted in the satellite, or another kind of map leaves that node out with the reason, and the space is `Unsupported` only when every member reports one |
| the device answers `ENOTTY`, `EAGAIN` or `EBUSY`, or a command fails on the path or with an I/O error | the probe, a register or a check cannot run now | retried on the next pass; the probe shows `ProbeRetrying`, a check shows `checkFailing` in the node's entry after three in a row, and `checkStuck` after thirty, which takes the node out of placement; nothing is reported lost and nothing becomes `Unsupported`, except a probe that meets a sense key a retry does not clear five times in a row |
| a space's status is lost (a restore, a rewrite of status) | the observed entries are gone | the level and the verified fences are in spec (D51) and stay; no volume is attached until the nodes report again, and a member without an entry counts as one that may still write |
| the LUN disappears from one node | that node's pool reports `Faulty` (`poolMissing`), its attachments fail I/O | the placer and `make-available` skip the node |
| the VG is full | creates and resizes fail | free or add space |
| `MetadataConsistent=False` | no metadata change by anyone | an operator restores with `vgcfgrestore` from the coordinator's file that matches the recorded hash (5.2); a stop caused by the coordinator's own unrecorded write clears itself from its pending note, and one without a note is recorded by hand (D58) |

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
| `node lost` and `node delete --force` cascade (`pkg/store/cascade.go:231-292`) | on a space without a held reservation they are the administrator's statement, trusted as given, and first record the node as fenced (9.2); on a space whose reservation is held they only remove the node, the controller decides the fence, and the coordinator preempts its keys before anything of it is given away (D45, D51) |
| known-deltas row 113, `MISSING_FEATURE`, permanent | rewritten: served for `SHARED_LVM`; the pool doors of both kinds are row 123, and the second node of a qcow2 volume row 125. What upstream answers in each row of the table in 8.1 has not been compared against an oracle (E8), so the row says "served, not compared" instead of claiming parity |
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
| 6 | `ps cdp` from each node re-initialises the LUN with `--force` (`pkg/satellite/attach.go:486-504`) | D55: `ps cdp` with a shared space or kind is refused, and blockstor never writes a PV label or a VG. A plain `ps cdp` on the LUN is refused before the device is stamped, since discovery marks a device that carries a signature not free |
| 7 | the stand's host filter hides `/dev/dm-*`, so a multipath LUN is invisible to the host | the satellite uses its own per-command filter, not the host's, and the resolver takes the multipath map as the topmost carrier of the label (D8) |
| 8 | the CLI's `query-size-info` and the placer count a space once per node | 4.4 |
| 9 | `external_locking` is dropped silently | D6 |
| 10 | no fencing for storage-only writers | section 9 |
| 11 | the node-lost cascade removes the last replica and, with it, would remove the data | D12 |
| 12 | a snapshot of a storage-only volume uses `lvcreate --snapshot` | refused: `supports_snapshots: false` (D16) |
| 13 | `resource activate`, the native CLI and `kubectl` can grant a mapping past any check in `make-available` | the permission is one object with CEL transition rules, and the satellite re-reads it before acting (6.1) |
| 14 | a `storage`-only volume is pinned to its first node by the driver's default topology | 10.4 |

Each row gets a test that fails when its guard is reverted (section 14).

### 10.4 Topology

linstor-csi's default remote-access policy depends on the stack (`pkg/volume/parameter.go:319-324`): with DRBD or NVMe in it the volume is accessible anywhere, and without them the policy is `RemoteAccessPolicyLocalOnly`, `fromSame: [linbit.com/hostname]` (`pkg/volume/remoteaccess.go:117-118`). For a `layerList: storage` class with no explicit setting, CreateVolume therefore returns a topology of exactly the node autoplace picked, the PV gets a node affinity for that one node, and a PV's node affinity cannot be changed afterwards. Attachments added later do not widen it. Such a volume could never be attached on another node, and a live migration's target pod would be unschedulable.

**Decision (D26): blockstor publishes a node property per shared space, and the StorageClass uses it.** Every node with a pool of space `<id>` gets the property `<namespace>/shared-space.blockstor.org/<id> = true` (`Aux/topology/...` by default, D53), written in the same request that registers the node's pool, before the pool can be placed on, and removed with it. The pool is written first and removed again when the property cannot be written; until the property is there the pool is not placed on. It goes with the node's last pool of the space. `make-available` and autoplace skip a pool of a shared kind whose node lacks the property, and an explicit `resource create <node> --storage-pool <pool>` on such a node is refused, so no volume gets its first row on a node that cannot yet contribute the key. linstor-csi turns node properties under its property namespace into topology segments, both for the node (`GetNodeTopologies`, `pkg/client/linstor.go:3265-3306`) and for a volume's accessible topology (`pkg/linstor/highlevelclient/high_level_client.go:103-109`). With `allowRemoteVolumeAccess` set to `fromSame` that key, the PV's affinity is "any node of the space": it covers nodes that join the space later, and it excludes nodes that cannot reach the LUN. This is in the same stage as attach, because without it no class works correctly.

Two alternatives do not hold up. `allowRemoteVolumeAccess: "true"` makes the volume schedulable on nodes outside the space, where `make-available` refuses it and the pod hangs; it is acceptable only when every node sees the LUN. `placementCount` equal to the number of nodes with `"false"` is static: a volume created before a node joined never gains it. The storage-pool labels the driver sets on nodes (`linbit.com/sp-<pool>`) cannot be used either: they are node segments only and are not part of a volume's accessible topology, and a `fromSame` key missing there yields an empty segment, which the driver reads as "anywhere".

Two ways remain for the key to be missing, and a missing `fromSame` key does not fail: it degrades to "anywhere". The data stays safe, since `make-available` still refuses outside the space, but pods hang at publish. First, the key exists for the driver only under its property namespace (`cmd/linstor-csi/linstor-csi.go:56`): `GetNodeTopologies` strips `<namespace>/` from every node property below it and uses the rest as the segment key, with no further filtering. blockstor writes the property under the namespace given by the flag `--csi-topology-namespace` of the apiserver and of the controller (or the variable `BLOCKSTOR_CSI_TOPOLOGY_NAMESPACE`, which the native CLI reads as well), and it must equal the driver's `--property-namespace`; then the segment key is `shared-space.blockstor.org/<id>`. The default is `Aux/topology`, which is how piraeus-operator, and so Cozystack, starts the driver. A driver on its own default, `Aux`, needs `--csi-topology-namespace=Aux`: under a mismatch the segment key carries a second `/`, is not a valid label key, and can break the node plugin's registration. The flag is checked to be a plain property path; blockstor cannot read the driver's flags, so whether the two match is a stated requirement, and the e2e run asserts the node affinity of a provisioned PV. The property was first written as `Aux/shared-space.blockstor.org/<id>`, outside piraeus's namespace, which left PVs without any node affinity under piraeus (D53). A property of the space under any other namespace than the one in use still counts the node in the space; registering a pool and the start of the REST server rewrite it under the namespace in use and remove the others, and the node's last pool removes them all. Second, a volume created through another door than the one above; the same assertion in the replay test covers it.

The node plugin reports its segments when it registers, so a node that gains the property while the plugin runs may need the plugin restarted before the scheduler sees it (experiment E11).

## 11. Migrations

**CRDs.** Two new kinds, `SharedSpace` and `SharedVolume`; two values added to the `providerKind` enum of `StoragePool` (`SHARED_LVM_QCOW2` served by the qcow2 design, D37) with a CEL rule that they require an immutable `sharedSpaceID`; an optional `status.shared` on `Resource`; the field comment of `status.inUse`, which says "DRBD reports the resource as primary" (`api/v1alpha1/resource_types.go:412-414`), is widened to the open count it now also carries. `SharedSpace.spec.reservations` and `status.reservations` (D47, D48) replace `spec.fencing`, whose only value was `Manual`; the field was never in a release, so it is removed rather than deprecated, and an object that still carries it loses it on the next write. All additive otherwise, `v1alpha1` stays. RBAC: only the controller and the API server write `SharedVolume` and `SharedSpace` specs; satellites read both kinds and write their status, read Kubernetes Nodes (the coordinator checks the out-of-service taint on its own node, 9.5), and create Events. `spec.members` is written by the controller alone (D51).

**Existing clusters.** A pool with kind `LVM` and a `sharedSpaceID` keeps today's meaning, an anti-affinity label, and is never converted. Nothing changes for a cluster without pools of the new kinds: no Lease is created and no new process runs. A satellite older than this change does not know the new kinds, so a shared pool is created only after every satellite is upgraded; the create call checks the kind against what the node's satellite registered support for and refuses otherwise. The satellite's heartbeat writes the kinds it serves to `Node.status.storageProviders`.

**The LINSTOR converter.** `linstor-migrate` does not read LINSTOR's shared space name today. **Decision (D27):** a LINSTOR pool with one is skipped together with the replicas in it, and reported. Adopting it would need the VG to match section 4.3 (autoactivation off) and LINSTOR's activation state to be mapped, and no such cluster is known to exist. The runbook in `docs/linstor-migration.md` gets the line.

### 11.1 Deploying and upgrading

What an existing blockstor deployment changes for shared pools, in this order, and what a missed step looks like. `stand/blockstor-satellite-daemonset.yaml` is the reference manifest of the satellite; a chart that deploys blockstor needs the same. The qcow2 design adds its own steps (docs/shared-lun-qcow2.md, 19).

1. **The CRDs** (`config/crd/bases`): `SharedSpace`, `SharedVolume`, the new `providerKind` values, `Resource.status.shared`, `Node.status.storageProviders`. Before any new binary. A satellite whose node CRD lacks `status.storageProviders` writes its heartbeat without it, and `sp create` of a shared kind on that node is then refused with "the node's satellite does not serve this pool kind". A deployment tool that applies older copies of the CRDs later, as a chart upgrade may, has the same effect until the CRDs are applied again.
2. **RBAC** (`config/rbac`): satellites read `SharedSpace` and `SharedVolume` and write their status, use Leases in the controller's namespace (5.1), read Kubernetes Nodes (9.5) and create Events; only the controller and the apiserver write the specs (section 11).
3. **The controller and the apiserver**, both with `--csi-topology-namespace` equal to linstor-csi's `--property-namespace`; the default, `Aux/topology`, is how piraeus-operator runs the driver (10.4, D53). Under a mismatch a volume's topology degrades to "anywhere" or breaks the node plugin's registration, and pods hang at publish on nodes outside the space.
4. **The satellites, node by node**, with:
   - `hostPID: true`, which the satellite already has for DRBD; D30's check for LVM commands is host-wide;
   - the host's `/etc` mounted read-only at `/host/etc` (D52). Without it a node whose LUN is a multipath map is left out of the space's reservation, its entry `Unregistered` with the reason that `/etc` is not mounted; on a single path nothing is read there;
   - a hostPath `/var/lib/blockstor/shared` at the same path, for the copies of the VG metadata (5.2). Without it the copies are written into the container and lost with it.

   A satellite older than this change does not report the shared kinds, so `sp create` of one is refused on its node until it is upgraded (section 11).
5. **The hosts**: the LVM `global_filter` of 7.5 on every node of a space; dm-multipath as in 4.5 where the LUN has several paths, on Talos through the machine configuration.
6. **The volume group**, once, from one node (4.3, D55), and then `sp create` per node.

## 12. Plan

The work ships in two phases (D37). Phase 1, this document, is one pull request with stages 1 to 4, 4b and 7; stage 5 is phase 2, the qcow2 design, whose parts are numbered 5.1 to 5.5 there. Commits are grouped in stages, in this order; each stage is reviewable and testable on its own, and none leaves the tree in a state where a volume can be attached without the guards that protect it.

| Stage | Content | What works after it | Gated by |
|---|---|---|---|
| 1 API and refusals | This document. `SharedSpace`, `SharedVolume` with the CEL rules of 6.1, the two kinds, `status.shared`. Wire mapping (4.2), `external_locking`. Every guard and refusal of 10.3, and of 6.5. No pool can be initialised and nothing can attach | today's behaviour, minus the hazards; all of it testable in L1 and envtest | none |
| 2 Coordinator | The Lease, takeover on evidence, the deadline, the metadata check and copy (5.2). Pool registration and adoption through `sp create` (4.3, D55). `SharedVolume` create, extend, delete (5.3). Capacity (4.4) | a shared pool exists and volumes are created and deleted on the LUN; nothing attaches | E2, E7 |
| 3 Attach, thick | The attach provider. The permission model and the transitions of 8.2 for one active node. `make-available`, `unmake-available`, `activate`, `deactivate`; `auto_manage_dual_primary` accepted, the "in use elsewhere" row refused. The API lock of 9.2 and D23. The node property and topology (10.4). Thick resize | a thick RWO or RWX volume created, attached, resized, moved between nodes and deleted through linstor-csi; coordinator failover | E3 |
| 4 Second consumer, thick | The two-node rows of 8.1 and 8.2 for raw | KubeVirt live migration on a thick volume | stage 3 on the stand |
| 4b Reservations | `pkg/sharedlun/reservation` (D41); `spec.reservations`, `spec.members` and `status.reservations` (D47, D48, D51); the read-only probe and the `Enabling` state; satellite registration and its check (D44); the controller's fence decision and re-admission (D51, D49); the coordinator's preempt and key reconcile (D45, D46); the takeover of 9.5; the gate of D50; wire warnings, condition, Events, metrics, printer columns. `spec.fencing` goes | a node declared dead is fenced in the storage before its volumes move; a LUN without reservations is reported as such | E12, E13 on a conforming target |
| 5 Phase 2 | The qcow2 design, its stages 5.1 to 5.5 (docs/shared-lun-qcow2.md, 17) | qcow2 volumes through linstor-csi, and KubeVirt live migration on them | that document's section 15 |
| 7 Documentation and stand | known-deltas rows 113 and 123, `docs/linstor-csi-compatibility.md`, `docs/live-migration.md`, `docs/usage.md`, the README roadmap; the cli-matrix script and replay file; the run on the OCI stand | the "Shared-LUN provisioning" roadmap item is closed | N3 |

Stages 1 to 4, 4b and 7 are phase 1: shared thick LVM. Stage 5 is listed so that the order of D28 stays readable; its content is the qcow2 design. There is no stage 6 any more: the second node of a qcow2 volume is part of stage 5.

Follow-ups, each its own pull request:

| Follow-up | Why not now |
|---|---|
| Thin volumes: qcow2 on an LV, the VDUSE export, the second node (stage 5) | phase 2, the qcow2 design (D37) |
| Snapshots and clones of thin volumes as qcow2 chains (6.6) | needs its own design section; independent delete of a layer means online merges |
| LUKS on shared pools | one password per volume instead of per replica |
| Reservations on NVMe native multipath | an NVMe registration belongs to the host, not to a path; D52 covers dm-multipath on SCSI only |
| NVMe host-ID uniqueness | two nodes with one Host Identifier are one registrant; the check is not written (D41) |
| A key epoch above the highest on the LUN after the API state was lost | a restore that drops `spec.members` re-creates them at epoch 1; the kill before every fresh registration (D44) and D23 bound the risk |
| A metric for a lost reservation | the condition and the `ReservationLost` Event report it today |
| Clone of a thick volume | a full copy from a quiesced source |

**Decision (D37): phase 1 is thick only, and the qcow2 kind is refused until phase 2 is merged.** The work ships in two phases. Phase 1 is stages 1 to 4, 4b and 7: shared thick LVM. Stage 5 is phase 2. Until phase 2 is merged, `SHARED_LVM_QCOW2` is refused at every door with one error ("provider kind SHARED_LVM_QCOW2 (qcow2 volumes on a shared LUN) is not served yet; use SHARED_LVM for thick volumes"): `sp c` with the kind (400), resource create into such a pool and autoplace that names it (400), and `make-available` or `resource activate` of a definition that already has a qcow2 volume (400, before anything is written). The satellite never maps the LV of a qcow2 volume: mapped raw it would hand the consumer the image's metadata as data, so the attacher reports the replica inactive instead. Satellites still advertise the kind, so the refusal does not depend on a satellite being up to date. Phase 2 serves the kind: the refusals above are gone, and a qcow2 volume is mapped through the blockstor-qsd pod, never raw (docs/shared-lun-qcow2.md).

**Decision (D28): thick before thin, and no QEMU before stage 5.** Stages 1 to 3 contain every decision about ownership, coordination and fencing, which is where a mistake loses data, and none of the new runtime. Stage 1 is separate because it only removes hazards and can be reviewed without a LUN. Stage 4 is separate from 3 so that single attach is validated on the stand before a second node is allowed in.

## 13. What is not verified

An experiment is a throwaway run on the stand before the stage it gates; its result is recorded here.

What ran on the stand (three Talos v1.14.2 nodes, kernel 6.18.54, a shared LUN exported by istgt, which has no persistence through power loss, so the space was `Unsupported`): pool registration through `sp create` and the refusal of `ps cdp` with a shared space; the cli-matrix cell and the replay of section 14; linstor-csi with a filesystem volume, a move to another node and an online resize; KubeVirt live migrations of a thick volume under verified I/O, which found the stale-report problem D54 answers; the coordinator killed and frozen during creates, with D30's freeze holding until the old coordinator cleared the field; an unreachable node blocking an attach elsewhere until it came back. Not run: a fence through the out-of-service taint or `node lost`, and a real node loss. The results of the experiments that ran follow the table.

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
| E11 | Does a node that gains the space property after the CSI node plugin registered become schedulable without restarting the plugin; the property goes `false` only for lasting states (D48), so a lost registration does not drop the node | linstor-csi source | restart the plugin as part of adding a node to a space and after re-admission; document it |
| E12 | On LIO, run as a KubeVirt VM on the stand with its backstore on `dm-delay` so that the target itself queues writes: (a) ordering: the fenced node writes a numbered pattern without pause while the backstore delays writes, so some sit queued in the target when the preempt is sent; the time of the preempt's GOOD is recorded, and after the delay ends every write found in the backstore (blktrace on the backstore, read back) was submitted to the backstore before that GOOD, none after. A negative control runs the same with plain PREEMPT, where queued writes are expected to land after GOOD; if they do not, the setup does not queue and (a) proves nothing; (b) the initiator side: writes stalled on the fenced node (the path dropped with iptables, then restored after the preempt) fail with `EBADE` and do not land; (c) the key list after a preempt is right, so the verification of D45 completes, which the istgt mislabel prevented (an L1 test pins that a relabel is never counted as a fence); (d) with persistence on, keys and the reservation survive a target restart and `persistThroughPowerLoss` is true; (e) a node re-logging with a new ISID gets a RESERVATION CONFLICT on its check's REGISTER of its own key, through the kernel log at once, reports `RegistrationLost`, and registers again under a new epoch, and the check never creates a registration on a node whose key was preempted | SPC-4; the istgt measurements of 9.3 | a target that fails (a) or (b) cannot be fenced by preempt and is documented as unsupported; (c) failing leaves fences undone, which fails closed. Measured on LIO, kernel 6.8: (a) fails, both PREEMPT AND ABORT and plain PREEMPT let the 16 accepted writes land 2.9 s after GOOD, so LIO is kept supported only with the target drain of D57; (b) and (d) pass; (c) passes (every fence verified and recorded, the key lists afterwards hold only the current epochs, each multipath node on both nexuses). The rerun of (a) through blockstor with D57 (16 writers, the victim tainted, the new owner reading the victim's blocks at the grant and again after the delay) is in the table below the E rows |
| E13 | Do the kernel's generic ioctls on the image's kernel behave as `sg_persist` did on the stand: register (with the APTPL the kernel sets, and its refusal on a target without PTPL_C), the read of the keys and the REGISTER of the node's own key as the registration check, reserve type 7, preempt-and-abort, clear; the positive status on a reservation conflict; the `SG_IO` reads on 6.18 and the read ioctls on 6.19; the `SG_IO` PERSISTENT RESERVE OUT register of a path add on an `sd` path of a multipath map, from the privileged satellite: accepted (not refused by `scsi_cmd_allowed` or the queue limits), the key listed by `sg_persist --in --read-full-status` on that nexus only, persistent through power loss like the ioctl's | `include/uapi/linux/pr.h`, `drivers/scsi/sd.c`, `drivers/scsi/scsi_ioctl.c` | fix the reservation package before stage 4b ships |
| E14 | What an OCI iSCSI attachment with reservations reports: type mask, PTPL_C, PTPL_A | Oracle documentation | the space is `Unsupported` or persistence `false`, which the warnings say |
| E15 | A path flap under I/O (D52), on LIO with two portals and dm-multipath on the nodes: a VM writes a numbered pattern on a volume of the space; on its node, `iscsiadm -m node -T <iqn> -p <portal2> --logout`, then `--login` (a new session); and the same with the path's iface record changed so the ISID differs. Expected: while the path is out, the check passes and the volume keeps writing through the other path; after the login, the new nexus gets the key within one pass (at once from the kernel log), `sg_persist --in --read-full-status` lists the node's key on both nexuses, and no write is lost or returns an error to the VM beyond what the kernel log shows between the login and the register; the entry stays `Registered` and nothing is killed. Then, with the second path logged out, the node is fenced (out-of-service taint) and the path logged in during the settle: the coordinator preempts the key again, the fence is recorded only after the node's settle, and the VM's writes stop at the first preempt; a fence of a node on one path is recorded after the target drain of D57. Then the late register itself: with `replacement_timeout` at its default (120 s) and at the value multipathd sets, block the second portal with iptables while the node's satellite sends the path register, fence the node, and unblock after the coordinator's wait: `pathCommandBoundSeconds` in the entry matches the session's `recovery_tmo` plus 5 s plus its `abort_tmo`, `lu_reset_tmo` and `tgt_reset_tmo`, and the register lands, if at all, before the fence is recorded; and the same with a flap during the add: drop the session again while the register is queued, and log it in again after the fence is recorded, to see that the register is not retried on the new session (`sg_persist --in --read-full-status` shows no key of the node on that nexus) | SPC-4, `drivers/md/dm-mpath.c` | raise `SettleMargin` or `SettleUnknown`, read more of the transport's timers, or leave multipath maps out (`Route` refusing them again) |

Results so far:

- **E11**: a node plugin that was running did not see a new property; piraeus-operator recreating the node plugin pods made the key appear without a manual restart.
- **E12**, on LIO in a VM with Ubuntu's kernel 6.8, single path, driven by hand: (a) fails. Writes queued inside the target below LIO completed after PREEMPT AND ABORT had answered GOOD, and so did they with plain PREEMPT, the negative control: that target does not drain its queue on a preempt, so a fence on it is not safe at GOOD. To be repeated on a newer LIO before it is generalised. (b) passes: writes stalled on the fenced initiator failed with `EBADE` and none landed. (d) passes: keys and the reservation survived a restore of the target's configuration. (c) passes, as recorded in the E12 row. (e) is not run yet. The rerun of (a) through blockstor with the target drain of D57 follows the list.
- **E13**, on the same LIO through `sd` paths of kernel 6.18: register with APTPL, the check by REGISTER of the node's own key, reserve type 7, preempt-and-abort, clear, the positive status on a conflict, and the path register through `SG_IO` (once, on its nexus only) all pass. The read ioctls `IOC_PR_READ_KEYS` and `IOC_PR_READ_RESERVATION` answer `EINVAL` on a 6.18 `sd` device, not `ENOTTY`, so the reservation package takes that answer as "no read ioctl" and reads through `SG_IO`, as it does for `ENOTTY`; before that fix every space on such a kernel read as `Unsupported`. The fix is covered in L1 and not yet run on the stand.
- **E15** is not run: dm-multipath on Talos needs the machine configuration of 4.5, which the stand did not have at the time.

E12a with the target drain of D57, LIO on kernel 6.8, blockstor at `0c6220b2e`. Every write the victim submitted before the preempt completed GOOD after it, and every later one failed with `EBADE`:

| Run | Space | Backstore delay | Wait | Victim writes accepted before GOOD, completed | `preempted` recorded | New owner granted / reads | Victim write under the new owner |
|---|---|---|---|---|---|---|---|
| multipath, 3 s | multipath map | 3 s | 100 s (D52: bound 85 + 15) | 16, at GOOD + 2.5 s | GOOD + 111 s | GOOD + 116 s / + 120 s | none |
| single path, 3 s, drain 30 s | single path | 3 s | 30 s (the drain) | 16, at GOOD + 1.2 s | GOOD + 41 s | GOOD + 46 s / + 47 s and + 56 s | none |
| single path, 20 s, drain 5 s | single path, `targetDrainSeconds: 5` | 20 s | 5 s | 16, at GOOD + 14 s | GOOD + 11 s | GOOD + 14 s / + 18 s | landed 2.6 s after the fence was recorded, at the grant |
| single path, 40 s, drain 5 s | single path, `targetDrainSeconds: 5` | 40 s | 5 s | 16, at GOOD + 42 s | GOOD + 12 s | GOOD + 15 s / + 18 s and + 66 s | 16 blocks, empty at the first read, held the victim's data at the second |

With the delay inside the wait no write of the fenced node lands after the grant; with the delay past it, the writes the target holds land under the new owner, the limit D57 states. On a multipath map D52's wait is the longer one at these settings, so there the limit is the path bound, not the drain. The preempt's time was recovered from the settling reason; since then the coordinator logs the preempt sent, its answer, the settle with the time the fence is recorded after, and the record, and the controller logs each fence decision (9.6).

Measured and recorded outside this document's experiments: lvmlockd with sanlock as the lock, and SCSI-3 persistent reservations on an iSCSI LUN from a userspace target (section 9.3 states what was found).

Also not verified: that a blockstor satellite can run next to a `linstor-satellite` on one node without touching DRBD resources and volume groups it has no object for (section 14, the stand); that the python client's `physical-storage create-device-pool` can send `shared_space` (golinstor's struct has it); the compiled default of `use_devicesfile` in the image's lvm2, which D8 sets explicitly for that reason.

## 14. Tests

**L1 unit**

- Coordinator, with `storage.FakeExec`: the exact command lines of create, extend and delete; no `--force` and no `--activate y` anywhere; no `pvcreate` or `vgcreate` at all (D55); a leftover with the creating tag is cleaned; a metadata hash that differs stops every write, also when the sequence numbers are equal; a Lease holder does not write while `coordinator.node` names another node that is neither fenced nor reporting; the create path writes `creatingNode` before it activates; a create leftover is not removed while its creating node is unreachable; a command is not started with less than its timeout left on the Lease; nothing runs without the Lease; an empty `coordinator.node` is written again before the next write, not by a node fenced in its member, tainted or without its `Node` object, and one naming another node stops the pass (D58); a record without the role fails and leaves the caller's record as it was; an own write whose record failed is recorded on the next pass, also from a stopped space, while a foreign write on top of it or a record that moved on since still stops it; while the space refuses that record it waits as `RecordPending` in `MetadataConsistent` (Unknown) and `CoordinatorReady`, a space with no record shows `NoRecordYet` (Unknown) until its first recorded command and again after the record is cleared, writes nothing else and logs no foreign change; a stop sets `CoordinatorReady` to `MetadataChanged` and names the recorded copy and both ways out; every metadata command is logged with its LV and sequence numbers.
- Attach provider: only `lvchange` and reports are ever issued; delete and diskless-toggle deactivate and do not remove; the filter is an accept-list built from PV UUIDs; the intent write precedes every `lvchange -ay`; the direct read refuses with `releasing` not empty or with another attachment reporting a state other than `Inactive`; an orphan is wiped only after informer sync and a direct read, and never when it is the coordinator's own create; an LV found active without permission is wiped, not closed.
- Permission model: the CEL rules of 6.1 against every transition of 8.2 and against the illegal ones (epoch not incremented, three nodes, a writer outside `nodes`, a node dropped without `releasing`, `writerNode` moved to another node while the old writer stays in `nodes`, except to the other member of two unchanged nodes); the same through `pkg/validate`; `resource activate` and `deactivate`, the native CLI and a direct update of the `INACTIVE` flag all end at the same gate or change nothing.
- REST: every row of the table in 8.1; the doors of the qcow2 kind as the qcow2 design serves them (D37); a shared replica's wire and `r l` state equal a local STORAGE-only one's (D38); the resize wait over two active replicas (6.2); the wire mapping of 4.2; `external_locking: true` refused; LUKS, DRBD, mixed pools, `toggle-disk`, snapshot refused on shared pools; `ps cdp` with `shared_space` or a shared kind refused, with nothing written (D55).
- Placer and capacity: inverted affinity for the shared kinds and unchanged anti-affinity for `LVM` with a `sharedSpaceID`; per-space reservation; the CLI's `query-size-info` counts a space once.
- Store suite (`pkg/store/storetest`): round trip of the new kinds and fields on both stores; immutability of `vgUUID`, `format`, `sharedSpaceID`; `physicalSizeKib` never decreases.
- Guards: one test per row of 10.3, and each is checked to fail with its guard reverted, as the repository does for refusals.
- Reservations, with the fake device of `pkg/sharedlun/reservation`:
  - the key layout and its epoch; no command sets the ignore-key flag; only status zero is GOOD;
  - the probe is read-only and its outcomes (supported, a type mask without type 7, PTPL_C 0, unreadable keys, two devices), and a device-mapper device makes the space `Unsupported` without a command sent only when every member reports one, while otherwise those nodes are left out and a coordinator among them steps down; `Unsupported` is probed again by another coordinator and after ten minutes; a transient error repeats the probe and never makes the space `Unsupported`; `Enabling` waits for the coordinator's key and every mapped node's key; `NoPersistence` on the coordinator's node makes the space `Unsupported`; `Enabled` never falls back by itself;
  - the controller (D51): members at epoch 1, a fence only on evidence and only on a space whose reservation is enabled or enabling, an epoch raised on `RegistrationLost`, volumes released only after `preempted` at the member's epoch, re-admission only when back and clean, `Enabled` and a verified preempt of the current epoch recorded in spec and kept when status is lost, the topology property `false` only for no member, a fence or a lasting refusal;
  - a satellite does not register without a member, while fenced, or before its sweep; it does not register on a device-mapper device that is not a multipath map, or where multipathd manages keys, and says why; on a multipath map it registers every live path, a dead path does not fail its check, a path that came back gets the key, a member fenced in the API since the pass began gets no path, a preempt around a path register is undone and reported lost with the mappings killed, and a register later than `PathAddDeadline` is not sent (D52); the node reports its device kind and its map's command bound, compares and keeps them on direct reads (a cache that lags behind the API server fails these tests when a direct read is replaced by a cached one), and adds a path only on a pass after its entry says `Multipath` with a bound that covers the map as it is now (a path joining with a longer recovery is reported first); the path add is the register without retries; a node whose device refusal passed with its key held on every path, or on some, is registered again without a kill; the command bound is one recovery plus the 5 s register timeout plus the error handler's time (on iSCSI the session's task management timeouts, the kernel's defaults when absent; on FC `eh_timeout`), read from sysfs for iSCSI, FC and SRP paths, and unknown on any other transport; the register without retries is PERSISTENT RESERVE OUT, REGISTER, with the old and new keys, APTPL set and a 5 s timeout; a map over NVMe paths is refused; the device kind and the bound are reported before the pass's first command, and a pass that changed them adds no path; a remembered device whose sysfs identity holds is returned without a read, a due read that hangs keeps it, and a changed identity reads again; a read of a device that hangs holds a resolution for `ProbeWait` once, is never started twice, and never lets a path under a hanging map be taken for the PV; a new device whose read hangs holds no space whose devices are remembered, resolving one space keeps another's devices, a scan waits `ProbeWait` once for several hanging reads, skips a device whose identity holds and whose last read within `Recheck` showed another PV, and reads it again once its identity changed or `Recheck` passed; a device without an identity and a device that showed no PV label are read by every scan, and adoption's scan reads every device; one space's hanging resolution holds neither another space's pass nor the round, and its space gets no second pass meanwhile; a command on a path that does not return holds the caller for `PathCommandWait` only, leaves the path out of the check (registered on the other paths, undecided when every path is stuck, nothing killed), is never sent a second command while in flight, and keeps the path's device open until it returned; reads and a preempt move on past a stuck path, a reserve and a clear do not; the multipath configuration is read through the host's links, and a link out of `/etc` refuses; the coordinator decides the wait on a direct read, records the fence of a node reported on a single path after the target drain (30 s, or the space's `targetDrainSeconds`), of one on a map after its bound plus `SettleMargin` and at least `SettleAfter`, and of one that reported no bound after `SettleUnknown`, never before the drain, with the entry `Fenced` and `settling` meanwhile (D57), preempts a key that came back in the meantime or at the end and waits again, and keeps coordinating through a path that holds its key; an absent multipath configuration has no keys; one there but unreadable, a `config_dir` or `prkeys_file` outside `/etc/multipath`, and an unmounted host `/etc` refuse; its check reads the keys and sends REGISTER of its own key, which reports a re-login with a new port, a preempted key and a lost target state and never registers; a transient error loses nothing; a reservation conflict in the kernel log runs the check at once; it kills its mappings before a fresh registration on a held reservation, and an open LV whose table is the error target does not hold it up; it waits for the coordinator's node after a target state loss; it leaves an older key of its nexus to the coordinator; it unregisters and kills again when its member moved during the register; after its key vanished it writes `Unregistered` and waits for a new epoch; it never overwrites a `Fenced` entry;
  - the coordinator fences only what the controller decided, preempts every key of the node's prefix, counts a fence only on GOOD or a conflict the read-back confirms, never touches its own prefix, verifies before it writes `Fenced`, repeats a half-done fence, preempts stale keys and leaves foreign ones and key 0, preempts again a fenced node's key that came back, preempts stale keys and the keys of members fenced while enabling before it reserves, re-reserves a lost reservation at once with an Event, stops on a fence or taint of its own node without clearing `coordinator.node`; an istgt-style relabel after a preempt is never counted as a fence;
  - the Lease is stood for only by a registered node; `make-available` refuses an unregistered or fenced node (D50); the wire warnings of D48; the `SG_IO` decoding of READ KEYS, READ RESERVATION and REPORT CAPABILITIES against the stand's raw bytes.

**Envtest integration** (`tests/integration`, build tag `integration`), with the mock satellite extended to play coordinator and attachments:

- two satellites race for the Lease and one coordinates; the holder steps down cleanly and the other continues; the holder is killed and the other holds the Lease without writing until the first is fenced or returns;
- create through REST yields one `SharedVolume` and one LV command set, with three nodes registered;
- the node-lost cascade on the only attachment leaves the `SharedVolume`, and a later `make-available` attaches without a create;
- delete waits for an attachment on an offline node and proceeds on the taint, on `node lost` and on `node delete --force`;
- a stale status: the status a node wrote before an activation is replayed to the controller after it, with the `Resource` informer held back behind the `SharedVolume` one, and no second node is granted;
- on a space with reservations, a node with the taint is decided fenced and its volumes stay until the preempt is recorded, then move; `node lost` on such a space leaves the volumes blocked until the preempt as well; after the taint is removed the node is in `fenced`, does not reactivate, takes the kill path, and is admitted again under a new epoch; on a space without reservations the taint and `node lost` release the node's volumes at once, trusted as given;
- a new replay next to `linstor_csi_v113_test.go`: linstor-csi's calls for an RWX block volume on a shared pool through golinstor, in its order: create, with the accessible topology asserted to be the space's key for the StorageClass of 10.1 and one hostname without `allowRemoteVolumeAccess`; with the property missing on the node, no row is placed there, so the topology never degrades to "anywhere"; publish on A, publish on B with the volume in use on A, unpublish A, expand, delete; and the same with A offline, where the second publish must fail until A is fenced;

**L2 golden.** `sp l`, `r l` and `v l` responses for a shared pool with one active and one inactive attachment.

**e2e** (`tests/e2e`; written, run by the stand validation on the stand described below, whose shared LUN is an iSCSI export on the stand itself).

- `shared-lvm-lifecycle.sh`: `pvcreate` and `vgcreate` on the LUN from one node's satellite pod when the space is new, `sp c` on every node, `ps cdp` with the shared space refused and a plain one on the LUN refused without touching it, create through linstor-csi and assert the PV's node affinity is the space's key, write, checksum, move to another node, read back, resize, delete; no LV and no mapping left on any node.
- A plain `ps cdp` on the LUN from a second node does not touch it; data written before is intact (in `shared-lvm-lifecycle.sh`).
- `shared-lvm-coordinator-failover.sh`: kill the coordinator's satellite, then its node, during a create loop; every volume is created exactly once.
- `shared-lvm-node-reboot.sh`: after a reboot no LV of the VG is active before the satellite attaches one.
- `shared-lvm-fence.sh`: partition a node with a mounted volume; the attach elsewhere is refused; taint; it succeeds; heal; the old node's mapping is wiped.
- `tests/e2e/cli-matrix/shared-lvm-lifecycle.sh`: through the `linstor` client, pools on three nodes, `rd c`, `vd c`, `r c`, `make-available` and `unmake-available` handover, a second consumer, resize, the refusals (DRBD and LUKS stacks, `lvmthin` device pool, a third active node), delete; no LV or mapping left.
- A replay file `tests/operator-harness/replay/shared-lvm-lifecycle.yaml` with `replica_count`, `vd_size_kib`, `resource_absent`, `rd_absent` and the `no_orphans` invariant.

**The stand.** Three Talos v1.14.2 nodes, kernel 6.18, on OCI, with blockstor as the cluster's storage backend.

- The shared LUN is an iSCSI export from a target that runs on the stand itself: istgt for the lifecycle, failover, reboot and fence runs, and LIO, which implements reservations correctly, for the checks of stage 4b, E12 and E15. No paid shareable cloud volume is used.
- Talos machine configuration: the host LVM filter of 7.5, and for the multipath runs the host setup of 4.5.
- **Decision (D29): blockstor is the stand's storage backend.** The stand was moved from LINSTOR to blockstor with the migration tool, so linstor-csi there already talks to blockstor and no second CSI driver is needed; linstor-csi's driver name is a constant (`pkg/linstor/const.go:27`), so a second instance could not be registered next to the first.
- First, without CSI: the lifecycle, failover, reboot and fence scenarios above, driven through the `linstor` client pointed at blockstor's API, with privileged pods using the devices.
- Then, with KubeVirt: live migration of a VM on a thick volume, under I/O with verification in the guest, through linstor-csi.

**Decision (N3): the stand is the one described above.** A shared LUN exported by istgt and by LIO from the stand, which costs nothing beyond the stand, and blockstor as the backend the stand's linstor-csi talks to.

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
| D8 | Device filter | Accept-list from PV UUIDs, hints and devices file off; the topmost carrier of the label (a multipath map over its paths); LVM LVs never |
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
| D28 | Order of work | Stages 1 to 4, 4b and 7 in phase 1, stage 5 (5.1 to 5.5 in the qcow2 design) in phase 2; thick before thin, no QEMU before stage 5 |
| D29 | The stand | blockstor as the stand's storage backend; linstor-csi talks to it directly |
| D30 | Coordinator takeover | Only on evidence about the previous coordinator; metadata hash check behind it, `vgcfgbackup` files on the coordinator's node |
| D31 | Where the permission to map lives | `SharedVolume.spec.attach` with an epoch; CEL transition rules; satellites re-read before acting; confirmations name their epoch and their act |
| D32 | State of a new attachment | Inactive, the first one included |
| D33 | Write cache of thin exports | Moved to the qcow2 design |
| D34 | What two consumers may do | Their contract, as ReadWriteMany block means; two nodes at most |
| D35 | A call the gate cannot answer at once | Wait out "not created yet" and "still letting go" inside the 10 s bound; an unconfirmed report of another node counts as in use; refusals write nothing |
| D36 | A deleted replica | Released by the controller like an unmake; the satellite keeps the finalizer until unmapped and out of `nodes`; 5 s poll, 30 s orphan sweep, `fenced` trimmed oldest first at 64 |
| D37 | Phase 1 | Thick only; until phase 2 is merged `SHARED_LVM_QCOW2` is refused at pool create, resource create, autoplace and attach, and the satellite never maps a qcow2 LV; replaced by the qcow2 design |
| D38 | Status of a shared replica | As a local STORAGE-only volume: device and size, no DRBD disk state; `linstor r l` shows Created, InUse while the LV is open |
| D39 | The attach lock | API state per volume, plus a persistent-reservation fence per node when the LUN has one. Evidence: the out-of-service taint or the blockstor `Node` gone, never the Kubernetes Node's deletion. With a held reservation evidence leads to a preempt; without one it is trusted as given and must follow a power-off |
| D40 | Why reservations | They stop writes in the target with no daemon on the fenced node; lvmlockd with sanlock was measured to free locks of a dead holder while its mapping stayed writable |
| D41 | How reservations are driven | The kernel's generic ioctls on the block device; reads through the read ioctls (6.19) or `SG_IO` PERSISTENT RESERVE IN on SCSI; the path add of D52 through `SG_IO` PERSISTENT RESERVE OUT, once, with a 5 s timeout; NVMe before 6.19 is `Unsupported`; the device is taken as given, except a device-mapper device, which takes none (`reservation.Route`); no ignore-key flag, only status zero is GOOD |
| D42 | Reservation type | Write Exclusive – All Registrants |
| D43 | Keys | Marker, node prefix and member epoch; a hash collision keeps the node unregistered; observed state in `status.reservations.nodes` |
| D44 | Registration | Only on the member entry, after the sweep, and after killing every mapping of the space when the reservation is held; checked every pass, and at once on a kernel conflict message, by reading the keys and a REGISTER of its own key through its nexus, which cannot create a registration; a register refused for persistence is `NoPersistence`; after a lost key only under a new epoch, killing first, where an error table is a kill; after a target state loss the coordinator's node first |
| D45 | Preempt | By the coordinator, of every key of a member the controller fenced; PREEMPT AND ABORT only; counted on GOOD, verified by reading back, then `Fenced` and an Event; recorded in spec by the controller, and volumes released only after that; a key that comes back is preempted again |
| D46 | Key reconcile | The reservation re-taken at once when lost; lost keys reported for a new epoch; stale keys preempted, also before the reservation is first taken, the coordinator's own prefix, foreign keys and key 0 never |
| D47 | Detection | A read-only probe by the coordinator, then `Enabling` until the nodes registered; `spec.reservations` Auto or Disabled; no silent fallback; `Unsupported` probed again on a new coordinator or after ten minutes; a false `Enabled` fails closed and is left through `Disabled` |
| D48 | What the operator sees | Status, condition, Events in namespace `default`, metrics with `Enabling`, printer columns, Warnings in the pool's wire reports, the topology property `false` only for lasting states |
| D49 | A fenced node coming back | Admitted again by the controller under a new epoch once it is online, without evidence, named by no volume, and its fence was verified |
| D50 | Attaching on a space with reservations | Only on a member that is not fenced and is `Registered` at its epoch |
| D51 | Who decides a fence | The controller, in `spec.members`, with the verified preempt and `spec.reservationsEnforced` copied from the reports; CEL keeps members, monotonic epochs, the fence and the verdict; satellites and the coordinator only observe; a lost status fails closed |
| D52 | Reservations on a multipath map | Through each live SCSI path, never the map; a map over NVMe paths refused; a returning path gets the key only while another holds it, after a direct read of the member, within 5 s of it, and checked again after; the path register is sent through `SG_IO`, once, with a 5 s timeout; the entry reports the device kind and the map's command bound (one transport recovery plus 5 s plus the error handler's time: libiscsi's three task management timeouts, or `eh_timeout` on FC), read and written directly before any command of the pass, and a path is added only after it says `Multipath` with a bound that covers the map as it is now; a command on a path that has not returned after 10 s leaves the path out until it does, and is never sent twice; a fence of a node on one path is recorded after the target drain of D57, on a map after its bound plus 15 s (at least 45 s), and after 200 s when nothing is known; multipathd's `reservation_key`, its configuration unreadable, linked out of or kept outside `/etc/multipath`, or the host's `/etc` not mounted, leaves the node out; a refusal that passes kills nothing when the key stayed on any path |
| D53 | Where the node property of D26 lives | `<namespace>/shared-space.blockstor.org/<id>`, the namespace set by `--csi-topology-namespace` to linstor-csi's `--property-namespace` (default `Aux/topology`, as piraeus runs it); a property of the space under another namespace, such as the earlier `Aux/shared-space.blockstor.org/<id>`, is still read, and rewritten when a pool registers and when the REST server starts |
| D54 | `unmake-available` on a node whose device is open | Recorded, not refused: the node enters `releasing` and unmaps once its own fresh open count is zero; a stale `inUse` can no longer lose a release linstor-csi never retries |
| D55 | How a shared pool is created | The operator creates the VG once (`pvcreate --metadatasize 64m --pvmetadatacopies 2`, `vgcreate --setautoactivation n --physicalextentsize 4m`); `sp create --shared-space` registers each node, the first one adopts; `ps cdp` with a shared space or kind is refused with those commands; the satellite never writes a PV label or a VG |
| D56 | `LVM` / `LVM_THIN` with `shared_space` on `sp create` (was N1) | Not mapped: a local pool with the upstream free space manager label, as in LINSTOR, so no existing call changes meaning; shared pools come only from `blockstor storage-pool create shared-lvm`, REST `SHARED_LVM` or `kubectl apply` |
| D57 | When a preempt's GOOD lets a fence be recorded | Not at once: LIO completes writes of the preempted node it accepted before the GOOD (E12a), so every fence waits at least the target drain, 30 s or the space's `targetDrainSeconds`, with the entry `Fenced` and `settling` and `blockstor_shared_space_node_fence_settling` at 1; a target that holds a write longer is outside the bound |
| D58 | `coordinator.node` lost mid-term (B7) | Re-asserted on every pass before any command unless this node is fenced or has evidence against it; a refused record is an error; an own write proven by the pending note (base equals the record, result equals the disk) is recorded instead of stopping the space, and waits as `RecordPending` while the space refuses it; a stop without a note stays manual, with every metadata command in the coordinator's log and the steps in 5.2 |

**Decided owner questions**

| # | Question | Decision |
|---|---|---|
| N2 | Is "no failover from an unreachable node until it is fenced" the default (section 9.2) | Yes (2026-12-03); with reservations the fence is a preempt on evidence; without them the evidence (the taint or `node lost`) is trusted as given (D39) |
| N3 | The stand, and how a CSI driver reaches blockstor there (section 14) | An iSCSI LUN exported by istgt and LIO on the stand; blockstor is the stand's backend, so linstor-csi talks to it directly |
| N5 | Should blockstor check for a KubeVirt migration before admitting a second RWX consumer (section 8.3) | No: the check belongs in the CSI driver; a change to linstor-csi that applies its migration-only check to shared pools is prepared as a follow-up |

**Needs owner**

| # | Question | Proposed |
|---|---|---|
| N4 | New API surface: the kinds `SharedSpace` and `SharedVolume`, the values `SHARED_LVM` and `SHARED_LVM_QCOW2` (the second served by the qcow2 design), `Resource.status.shared`, the node property `<namespace>/shared-space.blockstor.org/<id>` and the flag `--csi-topology-namespace` | As written in sections 4.1, 5.3, 6.1 and 10.4 |
| N6 | Zeroing new thick volumes on a LUN shared by tenants (section 5.3) | An option per space, default off; the field `spec.thick.zeroOnCreate` exists and nothing acts on it yet |
| N7 | A timed coordinator takeover as an opt-in exception to rule 4 (section 5.2) | Not offered; metadata stays frozen until the old coordinator is fenced or back |
