# Shared-LUN pools, phase 3: snapshots and clones

Status: designed, reviewed; stages 6.1 to 6.5 of section 18 implemented and covered by unit and envtest tests, not yet run on a cluster. What only a cluster with real LUNs, QEMU and guests can show is Z1 to Z9 (section 16); none of them is measured yet. Phase 1 (`docs/shared-lun.md`, thick volumes on a shared volume group) and phase 2 (`docs/shared-lun-qcow2.md`, qcow2 volumes exported by `qemu-storage-daemon` over VDUSE) are stacked pull requests; this phase would be a third, stacked on phase 2. Written against `feat/shared-lun-qcow2-impl` at `9d283634e`, `piraeusdatastore/linstor-csi` at `c47bcbc` (2026-10-27) with golinstor v0.65.2, KubeVirt v1.5.2, CDI (`kubevirt/containerized-data-importer`) at `276bb004f`, QEMU v10.0.0 (`block.c`, `block/stream.c`, `block/commit.c`, `blockjob.c`, `blockdev.c`), `oVirt/vdsm` master (`lib/vdsm/virt/livemerge.py`, read for behaviour only, GPL), and the public documentation of Proxmox VE 9 and OpenStack Cinder.

This document adds snapshots, restores and clones to the qcow2 kind of a shared-LUN pool, and decides what the raw kind offers. It replaces phase 1's section 6.6 and decision D16 in part (the "never LVM snapshots" half stays), phase 2's section 13.1, the `supports_snapshots` rows of phase 1's 4.2 and phase 2's section 11, and the row "`s c`, `rd clone`, snapshot restore on a qcow2 pool: refused" of phase 2's known deltas. Section 15 lists every change this phase needs in the two earlier documents and their code. Section 21 lists what was designed and moved to a later phase.

Every choice where another option was reasonable is marked **Decision (Sn)** with the option taken, why, and the options not taken. The decisions that are the owner's (what LINSTOR clients see beyond the feature itself, scope) were taken by the owner and are marked so in section 19; no question is open. As in the earlier phases, the text keeps apart what was read in a source, what follows from it, and what nobody has run; section 16 lists the last kind.

Given, not open:

- qcow2 volumes get snapshots and clones as **external** qcow2 snapshots: chains of layers, one LV per layer, the backing of each layer given explicitly in the daemon's block graph and never read from an image header. An online snapshot is taken with `blockdev-snapshot` in the daemon of the node that has the image open.
- LVM snapshots are never used, on either kind (phase 1, D16).
- The lock is phase 1's: API state for the exclusion, SCSI-3 persistent reservations for the fence. This phase asks nothing new of the fence.

## 1. What the operator gets

- `linstor s c`, CSI `CreateSnapshot`, KubeVirt `VirtualMachineSnapshot` and CDI's snapshot clone strategy work on a `SHARED_LVM_QCOW2` pool. A snapshot costs one small LV and two metadata writes, whatever the size of the volume; it is taken while the volume is attached and written.
- Restoring a snapshot and cloning a volume (`s rsc restore`, CSI `CreateVolume` from a snapshot or from a volume, KubeVirt `VirtualMachineRestore` and `VirtualMachineClone`, CDI `snapshot` and `csi-clone`) give a new volume at once, without copying data. The new volume is attachable on any node of the space, like any volume of the pool.
- Snapshots and volumes are deleted independently, in any order, as LINSTOR allows. Data that something still needs stays on the LUN, invisible on the wire, until nothing needs it. A running VM with a rolling retention (a snapshot a day, the oldest deleted) gets its space back online, in its own daemon, as long as no other volume was restored from the snapshots being merged (S15).
- A volume whose chain gets deeper than eight layers carries a condition and a metric; nothing is flattened automatically in this phase (S17).
- On a raw `SHARED_LVM` pool: no snapshots and no clones, as on a local thick LVM pool. CDI clones raw volumes with its host-assisted copy (S20).

Not in this phase (section 21): offline merges of volumes that are attached nowhere, intermediate commits into a layer that several volumes read through, automatic flattening, trimming frozen layers, a group snapshot across nodes, clones of raw volumes. Not at all: in-place rollback (S11), snapshot shipping and backups (refused for every pool kind, known-deltas row 53), LUKS (refused on shared pools).

## 2. Where we start

### 2.1 Snapshots in blockstor today

Read in this branch; the paths are relative to the repository.

| Fact | Where |
|---|---|
| One CRD, `Snapshot`, cluster-scoped, named `<rd>.<snap>`, with `nodes`, `volumeDefinitions`, the phase flags `suspendIO` and `takeSnapshot`, `groupID`/`groupSize` for a multi-snapshot, and per-node `status.nodeStatus[]` with the pool | `api/v1alpha1/snapshot_types.go:34-171,316-388,410-417` |
| The controller drives the phases (suspend, take, resume); each node's satellite takes and deletes its copy under a per-node finalizer | `internal/controller/snapshot_controller.go:414,509,540`; `pkg/satellite/controllers/snapshot.go:53,505,596,1070,1105` |
| `POST .../snapshots` and `POST /v1/actions/snapshot/multi` answer once the take is over, LINSTOR's answer point | `pkg/rest/snapshots.go:320,427-441`; `pkg/rest/snapshot_multi.go:81` |
| Before the take, DRBD I/O is suspended (`drbdadm suspend-io`) on every node of the snapshot; nothing freezes a filesystem | `pkg/satellite/reconciler.go:807,830`; no `fsfreeze` in `pkg` or `cmd` |
| Restore: `snapshot-restore-volume-definition` copies the snapshot's volume definitions onto a definition, `snapshot-restore-resource` creates a new definition's replicas, and the satellite materialises the data | `pkg/rest/snapshot_restore.go:101,303,1573,1964` |
| `rd clone` is an internal snapshot `clone-<target>` plus a restore from it, not a direct copy; the clone owns that snapshot and deleting the clone reaps it | `pkg/rest/rd_clone.go:470-481,488,1188,1646`; `pkg/rest/resource_definitions.go:1339` |
| Rollback answers 501 for every pool kind, deliberately | `pkg/rest/snapshots.go:87,139`; known-deltas row 73 |
| A definition with snapshots cannot be deleted (`FAIL_EXISTS_SNAPSHOT_DFN`); a snapshot that a definition is still being restored from cannot be deleted | `pkg/rest/resource_definitions.go:1443-1456`; `pkg/store/restore_source.go:58-140`; known-deltas row 93 |
| ZFS keeps a snapshot that has clones, renamed and marked, until its last clone goes; LVM thin snapshots are independent LVs | `pkg/storage/zfs/delete.go:27-38,196-212` |
| `supports_snapshots` comes from the provider; it is forced `false` for both shared kinds, and snapshot create, multi-snapshot and clone on a shared pool are refused with `FAIL_SNAPSHOTS_NOT_SUPPORTED` (400) | `pkg/satellite/controllers/storagepool_shared.go:110`; `pkg/api/v1/storage_pool.go:303-306`; `pkg/validate/shared_guards.go:43,148`; `pkg/rest/shared_guards.go:91` |
| A node delete is refused while a snapshot has a copy on the node; a pool delete while one has a copy in it with no pool recorded | known-deltas rows 100, 101 |

And what phase 2 assumes about a volume's one LV, which this phase changes (section 15):

| Assumption | Where |
|---|---|
| `status.lvUUID` is immutable once set | CEL, `api/v1alpha1/sharedvolume_types.go:238` |
| `spec.physicalSizeKib`, the floor of the LV size, never decreases; the coordinator extends to the larger of it and the writer's request | `api/v1alpha1/sharedvolume_types.go:146-148`; phase 2, 7.3 |
| the watcher's highest written offset only grows, and is seeded with the largest `allocatedKib` any node reported; the space check before a daemon's start takes the larger of the two | `pkg/qsd/supervisor/watcher.go:103,199`; `pkg/qsd/supervisor/supervisor.go:1027` |
| the block graph has two fixed node names, `proto` (the LV, where the write threshold is armed and statistics are read) and `fmt` (the qcow2, where the export sits and `block_resize` goes) | `pkg/qsd/daemon/spec.go:34-40`; `pkg/qsd/supervisor/watcher.go:202,253,298`; `pkg/qsd/supervisor/supervisor.go:1070`; `pkg/qsd/daemon/daemon.go:321` |

### 2.2 What the clients send

| Client | Call | What it does | Where |
|---|---|---|---|
| linstor-csi | CreateSnapshot | always `POST /v1/actions/snapshot/multi`, a group of one volume unless a group snapshot was asked for, one call, no wait; `ReadyToUse` from the `SUCCESSFUL` flag; size is the volume definition's size. No freeze of its own | `pkg/client/linstor.go:1112-1133,2483,2499`; `pkg/driver/driver.go:1243-1262,1575` |
| linstor-csi | DeleteSnapshot | `DELETE .../snapshots/{snap}` with `delete_empty_resource_definition` | `pkg/client/linstor.go:1508-1522` |
| linstor-csi | CreateVolume from a snapshot | waits for `SUCCESSFUL`, `snapshot-restore-volume-definition`, then `snapshot-restore-resource` on exactly one node, which must be one of the snapshot's nodes and `ONLINE`, a preferred one if possible; then expands the volume definition and places the remaining replicas | `pkg/client/linstor.go:1548-1650,1724-1749,1796-1859` |
| linstor-csi | CreateVolume from a volume | `POST .../clone`, then polls `GET .../clone/{target}` every 5 s until complete; no fallback | `pkg/client/linstor.go:430-510` |
| linstor-csi | DeleteVolume while snapshots exist | truncate with `delete_empty_resource_definition`; when snapshots keep the definition, it deletes the volume definitions, and the definition goes with its last snapshot | `pkg/client/linstor.go:715-769` |
| linstor-csi | capabilities | `CREATE_DELETE_SNAPSHOT` and `CLONE_VOLUME` advertised unconditionally; `supports_snapshots` is not read; rollback never called | `pkg/driver/driver.go:1182-1192` |
| KubeVirt | `VirtualMachineSnapshot` | freezes the guest's filesystems through the guest agent, creates the VolumeSnapshots, and thaws once every VolumeSnapshot has a `creationTime`, not once they are ready; without an agent it snapshots a running VM unfrozen and says so (`NoGuestAgent`) | `pkg/storage/snapshot/snapshot.go:401-480,831-846`, `pkg/storage/snapshot/source.go:430-440` |
| KubeVirt | `VirtualMachineRestore`, `VirtualMachineClone` | a restore creates new PVCs from the VolumeSnapshots, never rolls back in place; a clone is a snapshot plus a restore | `pkg/storage/snapshot/restore.go:400-431,1394-1415`; `pkg/virt-controller/watch/clone/clone.go:397,471` |
| CDI | clone strategy | `snapshot` by default when a VolumeSnapshotClass exists for the driver, else host-assisted `copy`; set per StorageClass by the annotation `cdi.kubevirt.io/clone-strategy` or per StorageProfile by `spec.cloneStrategy`. Falls back to `copy` on a different driver, a different volume mode, or a larger target without `allowVolumeExpansion` | `pkg/controller/storageprofile-controller.go:216-241`; `pkg/controller/clone/planner.go:297-368,483-515` |
| CDI | golden images | with `dataImportCronSourceFormat: snapshot` the import PVC is snapshotted and then deleted; every VM disk is restored from the snapshot. The default for LINSTOR is `pvc` | `pkg/controller/dataimportcron-controller.go:1020-1082,1145-1158` |

Three consequences shape the design. A snapshot routinely outlives its source volume (linstor-csi's delete path, CDI's golden snapshots), and a restored volume routinely outlives its snapshot (CDI deletes the temporary snapshot of a smart clone): deletion has to be independent in both directions. KubeVirt thaws a guest as soon as the snapshot call has answered, so the cut has to happen before the answer, which blockstor's answer point already gives. And a VolumeSnapshotClass belongs to a CSI driver, not to a pool: once any class exists for `linstor.csi.linbit.com`, CDI picks the `snapshot` strategy for every StorageClass of the driver, a raw shared pool's included (13.3).

### 2.3 Prior art

- **oVirt vdsm.** Snapshots on block storage domains are qcow2 chains, one LV per volume, with the parent recorded in LV tags. A snapshot deletion is a merge with libvirt's `blockCommit`: an internal commit for a layer below the top, and an active commit with a pivot for the top. Before the pivot vdsm marks the leaf `ILLEGAL` "so that we can properly recover the VM in case we crash", persists its job state before each phase, and after a restart asks libvirt for the chain the running VM really has (`query_drive_volume_chain`, `sync_volume_chain`); a VM that went down mid-merge needs the engine's `reconcileVolumeChain`. It extends the base before a commit, by one more chunk for an active commit. It never uses `blockPull` (`lib/vdsm/virt/livemerge.py`: `Job.__init__`, `_start_commit`, `CleanupThread.tryPivot`, `_mark_leaf_illegal`, `_persist_jobs`, `_update_cleanup`, `_base_needs_extend`).
- **Proxmox VE 9.** "Snapshots as volume chains" on thick LVM storage, including LVM on a shared iSCSI or FC LUN: taking a snapshot "persists the current state under the snapshot's name and starts a new volume backed by the snapshot"; only qcow2's backing chains are used, not its internal snapshots; each snapshot LV is thick and the size of the disk; VMs only. A technology preview in 9.0, production in 9.3 (Proxmox VE storage documentation, chapter `pvesm`, and the 9.x release notes).
- **OpenStack Cinder, RBD driver.** Clones are copy-on-write children; `rbd_max_clone_depth` (default 5) flattens a clone once the chain behind it reaches that depth, and `rbd_flatten_volume_from_snapshot` (default false) flattens every volume restored from a snapshot (Cinder documentation, `cinder/volume/drivers/rbd.py`).
- **QEMU v10.0.0**, read:
  - `blockdev-snapshot` refuses an overlay that already has a backing or is in use, moves every parent of the old node, the export included, onto the overlay (`bdrv_append`), and reopens the old node read-only when it commits, ignoring an error of that reopen (`external_snapshot_commit`, `blockdev.c`). It refuses a node that a block job holds (`bdrv_op_is_blocked(..., BLOCK_OP_TYPE_EXTERNAL_SNAPSHOT)`; `block_job_add_bdrv` blocks every operation on the job's nodes, `blockjob.c`).
  - `block-stream` copies into its target and only then changes the target's backing and writes the new backing link into the target's header, `s->backing_file_str` if given, else the base's filename (`stream_prepare`, `block/stream.c`); it puts a copy-on-read filter over the target for its duration.
  - `block-commit` below the top copies the top of the range into the base and then drops the range from the graph; dropping it rewrites the backing link in the header of the layer above the range, which QEMU reopens read-write for that write if it was read-only, and reopens read-only again afterwards (`bdrv_drop_intermediate`, `bdrv_backing_update_filename`, `block.c`).
- **`qemu-storage-daemon` 9.2.3**, run by the supervisor's tests (`pkg/qsd/qmp`, `pkg/qsd/supervisor`, the tests named `TestQEMU*`):
  - `query-named-block-nodes` while a concluded `block-stream` job is not dismissed kills the daemon with SIGSEGV, five times out of five; after `block-job-dismiss` it answers. A concluded `block-commit` job and `query-blockstats` do not crash it.
  - After a stream with a base node the streamed layer's nodes stay in the graph, named; `blockdev-del` of its format node and then its protocol node removes them.
- **The LVM+qcow2 CSI driver article** that phase 2 cites (https://blog.deckhouse.io/lvm-qcow-csi-driver-shared-san-kubernetes-81455201590e) proposes snapshots as chains; phase 2 attributes nothing more to it, and neither does this document.

## 3. The model

![qcow2 snapshots as layers: objects in the API, LVs on the LUN, daemons on two nodes](img/shared-lun-snapshots.png)

<!-- Diagram source: img/shared-lun-snapshots.d2; build: d2 --pad 30 shared-lun-snapshots.d2 shared-lun-snapshots.png -->

Words used below:

| Word | Meaning |
|---|---|
| layer | one LV holding one qcow2 image of a chain |
| top | the writable layer of a volume: the image phase 2's daemon opens read-write. One per `SharedVolume` at a time; a snapshot gives the volume a new one |
| frozen layer | a layer that no consumer writes: the former top of a volume that was snapshotted. Opened read-only, by any number of daemons, for different volumes |
| chain | a volume's frozen layers, bottom to top, under its top |
| direct dependants of a layer | the layers whose backing it is, the volumes whose top it directly backs (the last entry of their chain), and the snapshots that name it |
| holders of a layer | the volumes whose chain lists it, at any depth, and the volumes in its `releasing` (7.2) |
| hidden layer | a frozen layer that no snapshot names: it exists only because something is built on it |

**Decision (S1): external snapshots as qcow2 chains, one LV per layer; not internal qcow2 snapshots.** Freezing the top and putting a new, empty top over it costs one LV and two metadata writes at any size, and the frozen layer is immutable, so any number of nodes can read it for other volumes; that is what makes restores and clones free.

| Option | Why not |
|---|---|
| Internal qcow2 snapshots (`snapshot-save` in the daemon, `qemu-img snapshot`) | The snapshot lives inside the volume's image, so it shares the volume's LV and lifetime: a definition could not be deleted while its snapshot is kept, and the image could not shrink when a snapshot is deleted, since freed clusters return to the image and not to the VG. A restore or a clone has to read the snapshot while the volume's daemon keeps writing the same image, which is two openers of one qcow2 with stale L1, L2 and refcount caches, the corruption phase 2 rules out (its 9.1). The image's size is no longer bounded by its virtual size, so phase 2's cap (Q3) does not hold |
| LVM snapshots of the top LV | phase 1, D16: copy-on-write tables in one node's kernel, which other nodes cannot share |
| An LVM thin pool in the shared VG | a thin pool's metadata is changed by whichever node has the pool active; lvmlockd itself only allows a thin pool active on one host. That would make one node the only place any volume can be attached |
| Snapshot as a full copy | minutes per snapshot of a large volume, during which the source has to be quiesced |

Four rules carry the design. Each later section applies them.

1. **What a frozen layer reads as never changes while anyone else may open it.** No process writes a frozen layer's data or metadata while another process could have it open. An intermediate commit (S15) writes two frozen layers, its base and the backing link in the header of the layer above the committed one, and it runs only when the daemon that runs it is the only process that has either open; even there it changes nothing the chain reads.
2. **A layer is held through the volumes that use it.** Its LV is removed only when it has no direct dependants and no holders, every node that could have mapped it has confirmed at an epoch that it no longer does or was fenced, and a direct read of the API showed nothing that references it (S22). This is phase 1's rule 2 (no extent freed while a node may map it), applied through the volumes instead of through attachments of the layer itself.
3. **The record moves only between descriptions with the same content.** A chain in the API changes only when the image read through the old chain and through the new one is the same at every instant the change can be observed, crashes included. Then the record may change before the act, the act may be retried, and a crash between the two cannot lose data. Every chain change of this design has that property: a snapshot (5.2), a stream into a top and an intermediate commit (8.2). An active commit does not, and is not used (S15).
4. **Background work yields to consumers and to snapshots.** A merge never keeps a volume from being attached, moved or snapshotted: a takeover ends it with the daemon, a snapshot cancels it first (S23), and so do a second node's join and a restore that adds a holder (S25). It is resumed later, from the start, which rule 3 makes harmless.

## 4. Objects

### 4.1 Layers, volumes and snapshots

```yaml
apiVersion: blockstor.org/v1alpha1
kind: SharedLayer                  # new, cluster-scoped, one per frozen LV
metadata:
  name: san-a.7f3c9e1a             # <space>.<layer id>; the id is random, 8 hex digits
  finalizers: [blockstor.org/shared-layer]
spec:
  sharedSpaceID: san-a
  id: 7f3c9e1a                     # immutable; names the LV and the block graph's nodes
  lvName: bsl_7f3c9e1a             # immutable; <rd>_<n> for the first top of a volume older than this phase
  virtualSizeKib: 104857600        # of the image in this layer; immutable
  backing: san-a.0b52d4e8          # the layer below, or empty; changes only by a merge (8.2)
  origin: {resourceDefinition: vm-a, volumeNumber: 0}   # informational
  releasing:                       # volumes that dropped this layer, not confirmed yet (7.2)
  - {volume: vm-a-00000, sinceEpoch: 12}
  removing: false                  # two-phase removal (S22)
  removeConfirmed: false           # once true, removing cannot be cleared (CEL)
  mergeHold: {reason: HolderPending, until: "2026-12-04T10:10:00Z"}   # no merge starts on this layer until then (S25)
  merge:                           # the merge that holds this layer, set by compare-and-swap (S25)
    volume: vm-a-00000             # whose writer runs it
    node: node-1                   # that writer
    epoch: 14                      # the volume's attach epoch at which the merge was recorded
    role: base                     # base | top | above | streamed
    rechecked: true                # the controller's re-check passed; the coordinator may raise the permissions (S25)
    closeGrowth: false             # close the base's growth under this record (S25)
status:
  phase: Ready                     # Freezing | Ready | Merging | Removing
  lvUUID: 9QeX1v-...
  physicalSizeKib: 15728640
  allocatedKib: 11534336           # the image's end, last known
  writeGeneration: 2               # +1 whenever a rechecked base record on this layer is cleared (S25)
  growthClosedEpoch: 14            # the merge record's epoch after which the coordinator extends no more (S25)
  permission: r                    # r | rw: what the coordinator last set (S5)
  dependants: {volumes: 1, layers: 1, snapshots: 1}   # direct; computed by the controller, for display
  conditions: []                   # Hidden, MergeWaiting (its reasons below)
---
apiVersion: blockstor.org/v1alpha1
kind: SharedVolume                 # phase 1 and 2; new fields only
metadata:
  name: vm-a-00000
spec:
  format: qcow2
  top:                             # new; absent on a volume created before this phase: its LV <rd>_<n>
    id: c41d0f77
    lvName: bsl_c41d0f77
    physicalSizeKib: 4718592       # the floor of this top's LV; never decreases while id is unchanged
    pristine: false                # true only for a top that no daemon has written (S9)
  chain:                           # new; bottom to top, the frozen layers under the top
  - {layer: san-a.0b52d4e8, id: 0b52d4e8, lvName: bsl_0b52d4e8}
  - {layer: san-a.7f3c9e1a, id: 7f3c9e1a, lvName: bsl_7f3c9e1a}
  attach: {epoch: 12, nodes: [node-1], writerNode: node-1}
  merge: {}                        # new; a merge in progress, by layer ids (8.2)
status:
  top:                             # new; the coordinator's view of spec.top
    id: c41d0f77
    lvUUID: 4bT0aa-...
    physicalSizeKib: 7340032
  conditions: []                   # ChainDeep beyond MaxChainDepth (S17)
---
apiVersion: blockstor.org/v1alpha1
kind: Snapshot                     # existing; new spec field for shared pools
spec:
  sharedLayers:                    # written by the controller when the snapshot is taken
  - {volumeNumber: 0, layer: san-a.7f3c9e1a}
```

On each node's `Resource`, every growth field of phase 2 (`requestedPhysicalSizeKib`, `allocatedKib`, `refreshedSizeKib` in `status.shared[]`) gains the id of the top it was measured on, `topID`; the coordinator and the controller ignore a value whose `topID` is not the volume's current one (S21). Growth of a layer that is not the top, the base of an intermediate commit (8.2), is reported in a list of its own, `status.shared[].layers[]` with `{id, requestedPhysicalSizeKib, allocatedKib, refreshedSizeKib}`, so the top's and the base's requests never share a slot; the coordinator serves the top's request first, since a paused guest costs more than a paused job.

The writer reports the job of the volume's `spec.merge` in `status.shared[].merge`: `{kind, layer, into, state, message}`, with `state` one of `Running`, `Paused`, `Done` and `Failed` and a message of at most 1024 characters. It reports only a job whose kind and layer ids match the volume's `spec.merge`, so a report never describes a merge the record no longer asks for. The controller records the result (8.2, after the job) on `Done` at the epoch of the records.

**Decision (S2): a frozen layer is an object of its own, `SharedLayer`, and not a `SharedVolume`.** Phase 2 kept `SharedVolume` "one LV" so that a layer could later be an object of that shape (its 13.1). The shape is close, and the lifecycle is not: a layer has no attach permission, no writer, no growth and no epoch of its own, it outlives the definition that made it, and it is removed by its references instead of by a definition's deletion. Reusing `SharedVolume` with a role field would put the attach machinery and its CEL rules on objects that must never use them. Cost: one more CRD, and the coordinator's create, remove and permission paths take a second kind.

**Decision (S3): a volume's chain and top are in its own spec, changed under its attach epoch.** The node that takes a volume's image needs the whole chain at once, from one direct read, at the epoch it acts on (phase 1, 6.1). Following `backing` links instead would cost one direct read per layer inside every acquire, and phase 2 counted the takeover's round trips one by one (its 9.3). The layer's own `backing` stays the truth for layers that no volume uses (a snapshot's chain); the controller keeps the two consistent, and the volume's list is a copy it writes. Every change of `top`, `chain` or `merge` raises `attach.epoch`, so a writer's report at an epoch says which graph it runs (S23), and phase 1's rule that a report counts only for the epoch it names covers chains too. The CEL rules on `SharedVolume` gain:

- `chain` changes only by appending one entry together with a change of `top.id` (a snapshot), or by removing one entry (a merge);
- `top.id` changes only together with such an append;
- none of these while `attach.nodes` has two entries;
- `merge` is empty whenever `attach.nodes` has two entries: `nodes` does not grow to two while `merge` is set, and `merge` is not set while there are two. A join and a merge's start then exclude each other on one object; the cancel of S25 only waits for the writer to report that the job is gone;
- `top.physicalSizeKib` never decreases while `top.id` is unchanged, and `status.top.lvUUID` is immutable while `status.top.id` is unchanged. These replace the volume-wide rules on `spec.physicalSizeKib` and `status.lvUUID` (2.1), which keep describing the volume's first LV and are no longer written once `spec.top` exists.

**Decision (S4): LVs of this phase have generated names, and their identity is in tags.** A new top and a new layer are named `bsl_<id>`, created under a temporary name and renamed once, as phase 2's create does (its 8.1), while nothing maps them. After that nothing is ever renamed: a snapshot freezes the top LV where it is and creates the next top under a new name, so the frozen LV keeps the name it had, `<rd>_<n>` for a volume older than this phase. Renaming an LV that another node has active would leave that node's device-mapper names out of step with the metadata. Tags carry what a rebuild from the LUN needs, as vdsm's do: `bs_space`, `bs_layer=<id>` or `bs_vol=<rd>/<n>` with `bs_top=<id>`, and `bs_parent=<id>`. When the coordinator freezes a top, it replaces the volume tags with layer tags in the same metadata write that sets the permission (5.2). The block graph's node names derive from the layer id (`fmt-<id>`, `proto-<id>`), not from the role, so the names a daemon uses stay valid when a layer changes from top to frozen. The backing link in a header is never read: every layer is opened with its backing given explicitly in the graph, so what a header holds decides nothing. A new top's header has no backing link; a stream, or an intermediate commit, writes the base's device path into the header it changes (2.3), as QEMU does when no backing string is given.

**Decision (S5): frozen LVs carry LVM permission `r`.** The coordinator sets it (`lvchange --permission r`) once the writer reported the switch (5.2). LVM then activates the LV read-only on every node that activates it afterwards, so the kernel refuses a write to a frozen layer whatever a daemon is told; rule 1 is enforced below QEMU. The writer that froze the layer keeps its read-write mapping until it next deactivates, with QEMU's node already read-only. An intermediate commit (S15) needs two frozen LVs writable on the writer's node for its duration: the base H, and the layer O above the committed one when O is frozen. The coordinator sets `rw` once the merge records are taken and re-checked (S25) and back to `r` when the records go, and the controller grants no volume whose chain holds a layer whose `status.permission` is `rw` while no merge record names that layer, so a lapse after a crash is closed before anything new maps it.

The LV permission covers only activations; a node that activates H or O while they are `rw` would get a writable table and keep it after the permission returns to `r`. So the permission is not the only guard: a satellite activates every frozen layer with LVM's `activation/read_only_volume_list` set to the layer tag (`--config`), which makes the kernel table read-only whatever the LV's permission, and only the writer that runs a commit activates or refreshes H and O without it, for the commit's duration. Whether `lvchange --permission`, `--refresh` and `read_only_volume_list` behave as needed on an LV that a process has open, and on other nodes, is experiment Z9; the behaviour of `read_only_volume_list` is from knowledge.

### 4.2 Who writes what

| Field | Written by |
|---|---|
| `SharedLayer` spec | the controller (create at a snapshot, `backing` at a merge, `merge` by compare-and-swap, `mergeHold`, `releasing`, `removing`, `removeConfirmed`) |
| `SharedLayer` status | the coordinator (LV identity, sizes, permission, phase, `writeGeneration`, `growthClosedEpoch`) and the controller (`dependants`, conditions) |
| `SharedVolume.spec.top`, `.chain`, `.merge` | the controller, under the attach epoch |
| `SharedVolume.status.top` | the coordinator |
| `Snapshot.spec.sharedLayers` | the controller, at the take and when a merge repoints it |

Satellites write no spec, as in phases 1 and 2. RBAC follows phase 1's section 11: satellites read `SharedLayer`, the coordinator writes its status, and only the controller and the API server write its spec.

## 5. Taking a snapshot

### 5.1 Offline: the volume is attached nowhere

1. REST writes the `Snapshot` as today. The controller asks the coordinator for a new top N: an empty qcow2 of the volume's virtual size, created as phase 2 creates a volume (its 8.1: `lvcreate` of the initial size under the creating tag, `creatingNode`, format through the coordinator's qsd pod, deactivate, rename, tag). The image is created without a backing link in its header.
2. The controller writes the volume in one update, epoch +1: `chain` gains the old top T as a new `SharedLayer`, `top` names N with `pristine: true` and phase 2's initial size as its floor (S21). It writes `Snapshot.spec.sharedLayers`, after the check of S22, and marks the snapshot taken (`SUCCESSFUL` on the wire).
3. The coordinator sets T's permission and tags (S4, S5). T is `Ready`.

### 5.2 Online: the forward-only switch

The volume has a writer, node W, whose daemon has the top T open.

1. If a merge runs in the volume, the controller cancels it first (S23).
2. As offline: the coordinator creates and formats the new top N.
3. The controller writes the volume, epoch +1: `chain` += T, `top` = N with `pristine: false`, since a writer exists. From this write on, the recorded chain is N over T, although W still writes T. That is safe by rule 3: N is empty, so N over T and T alone read the same. T's layer is `Freezing`.
4. W's satellite sees the new epoch, activates N, and passes the new graph to its supervisor (`PUT /v1/daemons/{name}` with the chain). The supervisor writes the new graph to its state first, then runs `blockdev-add` of N (driver qcow2, `backing: null`, nodes `proto-top<k>` and `fmt-top<k>`, below) and `blockdev-snapshot` with T's node as the node and N's as the overlay. QEMU drains the node, moves the export to N, and reopens T read-only. The supervisor then moves the volume's growth state to N (S21): it arms the write threshold on N's protocol node, starts the watcher on it with N's own offsets, and checks the live graph with `query-named-block-nodes`: N's node is the export's, T's node is read-only.
5. W's satellite reports `observedEpoch` of the new epoch only when the supervisor reported the live graph equal to the recorded one (S23). The controller then marks the snapshot taken and T `Ready`, and the coordinator sets T's permission and tags.

The REST call answers after step 5 (blockstor's answer point, 2.1), so a KubeVirt guest is thawed only after the cut.

**How the supervisor holds the graph.** The record it writes first (`desired/<name>.json`) is the whole truth across a restart: a daemon dies with its qsd pod, and a revive or a new pod starts the recorded chain from scratch, the top's nodes as `proto` and `fmt` and each frozen layer's by its id (S4). What a switch adds lives only as long as the daemon: the new top's nodes are named `proto-top<k>` and `fmt-top<k>`, k counting the switches of that daemon, because the started top keeps `proto` and `fmt` when it freezes; the supervisor keeps the running graph's node names in memory tied to the daemon's handle and drops them with it. A `PUT` whose chain is the running one with exactly the running top appended below a new top is switched in place; any other change of chain or top quits the daemon and starts one on the record. A switch is checked by reading the graph back: the export on the new top's format node, that node qcow2 over the new image, writable, with a backing depth equal to the chain's length, and every layer of the chain open read-only as qcow2 on its image. A fresh start is the recorded graph by construction and is not read back. The supervisor's status says `graph: {top, live, start}`: the image the export writes and whether that graph is confirmed, and while no daemon runs, the image a revive starts it on, which is the recorded top and not a top staged for a cut (S24); a failed switch or check quits the daemon and the status names only that start until the revive runs. The writer's report names the epoch while no daemon runs only when that start is the volume's top. Beside the graph, the status lists as `recorded` the images of the frozen layers the record opens, none for a standby or a teardown: the sweep and the unmap of dropped layers keep those LVs, so a revive finds every layer of its record (C4, C5, 7.2).

**What the satellite reports.** The attacher reports the writer's epoch only when the pod's `graph.top` is the recorded top's image and `live` is true. A pod too old to report `graph` is believed only while the top its last `Active` report served is still the recorded one (an activation's report leaves no daemon on another top): once the top changed under a daemon it serves, the report holds at the old epoch, so a snapshot of a volume served by an old pod stays pending until the pod is upgraded. A pod that does not report `recorded` and `graph.start` gives the attacher neither, and the attacher then loses what they protect: the layers a recorded graph opens (C4, C5) and the start a revive runs on. So on each node the qsd pod is upgraded before the satellite.

**The consumer device keeps its identity.** The consumer's device-mapper device (`bs-*`) carries a dm UUID, `BSQ-<vguuid>-<id>` (`docs/storage-pool-lost.md` 4.2), and the supervisor refuses to take over a device whose UUID names something else. A snapshot moves the image to a new top LV, so the identity must not be the top's LV: it is the volume's, fixed for the volume's life. For a volume created without a top it is the UUID of its own LV, `status.lvUUID`, which is what a device made before stage 6 already carries; for a volume created with a top (a restore or a clone, whose first top is frozen at its first snapshot) it is the `SharedVolume` object's UID. The satellite derives it from the volume object on every pass, and the teardown of a lost space finds the device by the same rule, so a device made before a snapshot is still the volume's own after it: through the switch in place, a revive on the record and a supervisor started again.

A crash anywhere is resolved by the forward-only rule: every component that starts again reads the newest chain, N over T, and opens it. If the switch had not happened, N is empty and nothing is lost; if it had, the writes since are in N and are found there. The supervisor writes the graph before it acts, so its revive (phase 2, 5.4 and 5.5) never reopens T read-write once N is recorded. The resubmitted requests of a VDUSE reconnect land in N, which is correct: they were never acknowledged. What the snapshot then holds is T as of the crash, a crash-consistent point. If `blockdev-snapshot` itself fails, the supervisor does not report the graph as live; it converges by `quit` and a revive on the recorded graph, which is the same image by rule 3. No step needs to know whether QEMU completed the switch, which is the knowledge vdsm needs a running libvirt for after an active commit (2.3).

A writer that cannot read the new epoch keeps writing T, and the snapshot stays pending. The controller marks it failed after the take timeout the existing snapshot path uses, and leaves the recorded chain as it is; T stays `Freezing` and is named by no snapshot. The layer controller then marks T `Ready` itself, by the condition of the take's step 5: T lies under the top of every volume whose chain holds it, no take or cut of those volumes is in progress, and no node reports one of them open on a top other than its current one. It looks again every 10 seconds until then, since node reports do not enqueue layers. Until W reports the epoch with the switched graph, a `Freezing` layer is not named by any snapshot or chain built later (the check of S22 refuses it), not merged, not repointed and not given permission `r`. Once W reports, T is `Ready` and hidden, and the merge of 8.2 folds it into N.

**Decision (S6): an online snapshot moves the record first and the daemon second.** The alternative order, switch in QEMU and then record, is the active-commit problem: between the two, the daemon writes N while the record names T alone, and a revive from the record would open T read-write and mask N. Its remedy is vdsm's: mark the old leaf illegal before the act and reconcile the chain from the running process afterwards, which needs a live daemon to ask and a manual path when there is none.

**Decision (S7): a snapshot is refused while two nodes are attached.** Phase 2 refuses a resize in that state because a standby device does not learn of a change (its 8.5) and announced the same rule for snapshots (its 13.1). The call answers `FAIL_IN_USE`; linstor-csi's CreateSnapshot fails and external-snapshotter retries. A live migration lasts seconds to minutes, so a scheduled snapshot is delayed by that much. The other order is allowed: a second node may join after the chain change was written and before W switched, since it maps frozen layers read-only and opens no image (S19), and a takeover in that window opens N over T, which is correct by rule 3.

**Decision (S23): a writer's report says what runs, and the volume has one chain change at a time.** The controller writes a chain change (a snapshot, a merge's record, a merge's result) only when the writer, and a standby if there is one, reported the volume's current epoch; a snapshot asked meanwhile answers `FAIL_IN_USE`. A snapshot asked while a merge runs first cancels it as S25 describes: it clears `spec.merge` (epoch +1) and waits for the writer's report at that epoch, which says the job is gone: a block job holds its nodes against `blockdev-snapshot` in QEMU (2.3), so the snapshot would fail with the record already moved. A writer reports `observedEpoch` only when its supervisor reported that the live graph, read with `query-named-block-nodes` and the job list, equals the graph recorded for that epoch; a `PUT` that was only accepted is not enough. A supervisor whose live graph cannot be brought to the record by the QMP commands of 5.2 and 8.2 quits the daemon and revives it on the record. `spec.merge` names the layers by id, so a merge recorded before a snapshot cannot be mistaken for one into the new top.

### 5.3 Consistency and groups

**Decision (S8): snapshots are crash-consistent; blockstor freezes no filesystem.** One volume: `blockdev-snapshot` drains the node, so the cut is a point in the volume's write order; with phase 2's write-through export every acknowledged write before it is in T. That is a power-loss image, what LINSTOR gives with DRBD's suspend-io, and what LVM and ZFS snapshots give. Application consistency is the consumer's: KubeVirt freezes through the guest agent and thaws after the answer (2.2), and a database in a container has its own mechanisms.

| Option | Why not |
|---|---|
| Suspend the consumer's device-mapper device with lockfs, which freezes a filesystem mounted on it | it covers only filesystems mounted on the host (containers), not VMs; and a freeze writes back dirty pages, an amount nothing bounds, into an LV that may be at its growth mark, where phase 2 suspends with `--nolockfs` for that reason (its 7.4) |
| `fsfreeze` through the guest agent from blockstor | needs KubeVirt's API and the VM behind a definition; KubeVirt already does it |

**Decision (S24): a group snapshot is served when every volume of the group has its writer on one node or is attached nowhere; a group across nodes answers 501.** A cut that spans running qcow2 volumes written on several nodes answers 501, and so does a multi-snapshot batch with a running qcow2 volume beside entries of other pools, whose suspend group the qcow2 cut cannot join; a cut of one running volume is its own switch (5.2). linstor-csi sends every CreateSnapshot as a group of one (2.2), and KubeVirt's consistency comes from the guest's freeze; a cut across nodes is needed only for a CSI VolumeGroupSnapshot whose volumes run on several nodes. For a group on one node, the work that takes seconds is done before anything is suspended: the merges of the group's volumes are cancelled (5.2, step 1), every new top is created and formatted (step 2), and every volume's chain change is recorded (step 3), which is safe for each volume alone by rule 3. Then the existing phases (suspend, take, resume, 2.1) run on the writer's node: its supervisor suspends each volume's consumer device with `dmsetup suspend --nolockfs` under a reason `snapshot` that carries a deadline, 10 s from the first suspend, which the supervisor keeps by itself, persisted like every suspend reason (phase 2, 5.4). The supervisor suspends nothing until a daemon serves every volume of the group: after a restart of the supervisor the daemons start apart from the requests that stage the group, and the group's expiry bounds that wait. Under the suspend only the switches run: `blockdev-add` and `blockdev-snapshot` for each volume, one at a time, each a few QMP round trips and a drain of a daemon whose device is held above it; the satellite reports the group taken only when every volume's live graph matches; then the devices are resumed. Z3 measures the suspended time on a group of eight volumes. When the deadline passes first, the supervisor resumes the devices on its own, the satellite reports the group failed, and the snapshot is marked failed: a resumed device can take writes before the remaining switches, so that cut is no longer one instant. The chain changes already recorded stay (forward-only), and the layers they froze are hidden ones that 8.2 merges back. A suspend for growth held at the same time is independent: phase 2's suspend reasons are a set, and a device resumes when all are gone. A detached volume of the group needs no suspend. The cut across nodes is section 21.

How the cut is carried (S44). REST decides the cut when the snapshot is requested: the running qcow2 volumes of the request, all with one `writerNode`, sorted, a random id, and a deadline of the take's own deadline from now. It records the cut on every snapshot of the request in the annotation `blockstor.org/shared-cut` (`{id, node, volumes, deadline}`) and drops one the request carried. An entry the request does not take is left out of the cut: one its volumes refuse, and one whose snapshot exists already, as in a retried request. The controller's take writes `spec.cut` on the record of each listed volume in the same update as its switch to the new top (step 3, epoch +1); a volume no longer written on the cut's node fails the take there, and so does a switch with less than 10 s of the cut left, which the writer would no longer run in the cut. The deadline is set by REST and read by the controller and the writer's satellite on their own clocks, so the nodes' clocks are assumed to agree within a few seconds, as NTP keeps them: a satellite whose clock runs ahead by more than the 10 s switches the volume alone, and the snapshot fails after its chain was recorded. A take that waits on a cut another snapshot of which already failed fails at once rather than at the deadline: that snapshot took its new top back, so the cut can never stage. Only a snapshot with a volume in the cut counts: every snapshot of the request carries the annotation, one taken offline too. A refusal that only the create of an entry finds, after the cut was decided, still leaves the other entries to wait out the deadline, as a suspend group with a refused entry does. The writer hands the pod the cut of a volume whose `spec.cut` names its node and has not passed its deadline, with the cut's volumes named as their daemons. The supervisor keeps such a switch staged, the old graph running, until every volume of the cut is staged; past the cut's deadline with one missing, the cut fails and each staged volume switches alone. Once all are staged it records the 10 s deadline, holds each device with the reason `snapshot`, switches each volume and reads its graph back, records each switch, and resumes. The writer reports the end in `status.shared[].cut {id, result, message}`, `Taken` or `Failed`. The take of a volume in a cut is done only on the writer's `Taken`, and fails on `Failed`, on a cut cleared from the record, or on a volume no longer written on the cut's node: a volume of a cut never completes alone, and a failed cut fails the snapshot as above. The controller clears `spec.cut`, outside the epoch, from the volumes of a snapshot once its take ends either way.

Restarts and deletes. The supervisor persists the cut before its first suspend and after each switch. A supervisor that restarts mid-cut ends the cut from that record and never switches as part of it again: taken when every volume had switched, failed otherwise, the devices resumed by the restart itself; a cut still staging when the pod went down goes on staging. A volume that leaves a staged cut, with a put naming no cut or another one, fails it at once. A snapshot deleted mid-take, or a controller stopped mid-take, leaves `spec.cut` that no take clears: the volume controller sweeps it from the record a minute past its deadline, the same bounded wait as an abandoned `nextTop` (S31). An older supervisor or satellite ignores the field and switches the volume alone; no `Taken` comes, and the snapshot fails at its deadline, which is safe.

### 5.4 A pristine top is not frozen again

**Decision (S9): a snapshot of a volume whose top is pristine names the layer under the top instead of freezing again.** A pristine top is empty, so the layer below it holds the volume's content. Without this rule every clone of an idle volume adds a layer to it: CDI's golden images, cloned once per VM through `csi-clone` (which blockstor serves as an internal snapshot plus a restore, 2.1), would get one frozen layer per VM, each of the initial top size (phase 2, 4.2: 4.5 GiB). With it, the first clone freezes the golden volume once and every later clone shares that layer.

The flag errs only on the safe side:

- `spec.top.pristine` is in the spec, written in the same update as `top` and under the epoch, so the two never disagree;
- it is `true` only for a top created with no writer: the new top of an offline snapshot (5.1) and of a restore (S10);
- it is cleared in the same update that grants a writer (the first `writerNode` for that top raises the epoch anyway), so no daemon opens a pristine top: a satellite's direct read before it maps (phase 1, 6.1) sees the grant and the cleared flag together;
- the top of an online snapshot is created with `pristine: false` (5.2);
- an absent field, as after a rebuild of the API from the LUN, means not pristine, and the snapshot freezes as usual.

A volume whose top is pristine and whose chain is empty (a new empty volume) is snapshotted the normal way.

## 6. Restore and clone

**Decision (S10): a restore is a new volume whose top is an empty overlay over the snapshot's layer.** `snapshot-restore-resource` and `snapshot-restore-volume-definition` create the new definition's `SharedVolume` with `chain` = the snapshot layer's chain followed by the layer itself, and a top created as in 5.1 with `pristine: true`. No data is copied, and the new volume is `Ready` as soon as its top is and the check of S22 passed. Its virtual size may be larger than the snapshot's (linstor-csi expands right after the restore, and CDI's PrepClaim does): a qcow2 overlay larger than its backing reads zeros beyond the backing's end, and the resize is phase 2's 8.5 on a volume attached nowhere. Restoring into a different pool, or into a pool of a different kind or space, is refused with `FAIL_INVLD_STOR_POOL_NAME`: the layer lives on this LUN. The same holds for the replicas of the restored definition: an autoplace keeps to pools that can hold its volumes, and one whose filter reaches none, like a replica created in such a pool, is refused with the same code. A restore into a definition that is being deleted is refused as the existing path refuses it.

| Option | Why not |
|---|---|
| Copy the snapshot into a new full volume (Cinder's `rbd_flatten_volume_from_snapshot`) | the cost of a clone becomes the size of the volume and minutes of I/O |
| A restore that streams in the background right away | doubles the space of every restored volume for no gain while chains are short |

**Decision (S11): `rd clone` stays an internal snapshot plus a restore, and on a shared qcow2 pool the internal snapshot is deleted as soon as the clone is complete; rollback is not served.** linstor-csi clones through `rd clone` (2.2), and blockstor's clone is already built that way (2.1). On other pools the internal snapshot `clone-<target>` is kept until the clone is deleted, and it keeps the source definition from being deleted (`FAIL_EXISTS_SNAPSHOT_DFN`). On a shared pool the dependency is carried by the layer, not by the snapshot, so the snapshot has nothing left to protect: deleting it at once keeps `s l` clean and lets the source be deleted while its clones live, as on LVM thin. S9 keeps a repeated clone of an idle source from adding layers. `snapshot-rollback` keeps answering 501 on shared pools, as on every pool (known-deltas row 73), by the owner's decision: on a qcow2 volume it would be cheap and would destroy no newer snapshot, but no client calls it, and KubeVirt restores into new PVCs (2.2).

**Decision (S12): a snapshot of a shared volume is listed on every member node of the space.** linstor-csi restores on exactly one node, which must be among the snapshot's nodes and `ONLINE` (2.2). The data is on the LUN, so any node of the space can restore it. Listing only the definition's attachment rows, which is what LINSTOR's "a snapshot is where the replicas are" would give, makes a restore of a `placementCount: 1` volume fail for as long as that one node is down. The wire's node list is computed when the snapshot is read, from the space's members that are not fenced, and is not stored, so a node that joins the space later can restore older snapshots. The per-node finalizers and satellite phases of the existing snapshot path (2.1) are not used for shared snapshots, except the suspend of S24 on the writer's node: no satellite has a per-node copy to take or delete. Row 100 (node delete refused while a snapshot has a copy on the node) and row 101 (pool delete) skip shared snapshots for the same reason. This is a difference on the wire, listed in 13.2.

A snapshot of a volume whose definition or volume definition is being deleted is refused, as row 121 describes for other pools.

## 7. The lock for frozen layers

### 7.1 Who may map a frozen layer

Phase 1's exclusion grants a volume to at most two nodes, under an epoch, with confirmations that name the epoch (its 6.1). A frozen layer needs the opposite: any number of nodes, for different volumes, at the same time. Phase 2 noted that its lock cannot express that (its 13.1).

**Decision (S13): a frozen layer has no lock of its own; a node may map it while it may map a volume whose chain lists it.** A frozen layer is mapped by the node that has the image of a volume whose chain contains it and by a standby member of that volume (S19). Each of those holds the volume's permission under phase 1's rules, at an epoch, with intent before act and the direct read before mapping. Since the layer is immutable (rule 1), readers do not exclude each other, and the only thing the lock has to give is rule 2: no LV is removed while a node may still map it. That follows from the volumes:

- a layer is removed only when it has no direct dependants and no holders (section 3), after the two-phase check of S22, and
- every volume that dropped it from its chain has confirmed the drop (`SharedLayer.spec.releasing`, 7.2), and
- a volume that is deleted has emptied `attach.nodes` and `releasing` before its `SharedVolume` goes (phase 1, 5.3); its release counts as the confirmation that its nodes unmapped its chain too, because a satellite reports `Inactive` with `releasedEpoch` only after it deactivated every layer of the volume's chain that no other volume it holds still lists (C17).

A satellite maps the union of the chains of the volumes it holds, and deactivates a frozen LV only when no volume it holds still lists it, and no graph its supervisor has recorded contains it: two volumes on one node that share a layer share its mapping, and a daemon that a revive brings back on a recorded graph finds every layer of it mapped.

| Option | Why not |
|---|---|
| A per-layer reader list in the API, `spec.readers` with epochs, like `attach` | every attach and every takeover would write one more object per layer of the chain and wait for it: a chain of eight adds eight writes and their watches to phase 2's 26 round trips of a takeover. It adds nothing a read-only, immutable layer needs, since readers never exclude each other |
| A shared mode of the volume lock | phase 2 rejected a shared mode for the second node of a migration (its 9.6) for the same reason: a reservation on a LUN has no mode per volume, and nothing here needs one |
| sanlock or lvmlockd shared locks on the layers | phase 1, D40: the lock lapses without a watchdog, and resets nodes with one |

### 7.2 Dropping a layer from a chain

A merge removes a layer from the chains that list it (8.2), while the volumes may be attached. For each such volume the controller writes the new chain with epoch E+1 and adds `{volume, sinceEpoch: E+1}` to the dropped layer's `releasing`. The entry leaves `releasing` when every node in the volume's `attach.nodes` reports `observedEpoch >= E+1`, or a `releasedEpoch >= E+1`, or is moved to `attach.fenced`, or when the volume is gone; that is phase 1's rule for `attach.releasing` (its 6.1) read through the volume. A writer reports `observedEpoch` only when its live graph is the recorded one (S23), and a standby only when its mapped set is the new chain's. On the node, the order is: the new graph to the supervisor, then the deactivation of the layers no held volume and no recorded graph needs, then the report (C17).

A node confirms the release of a volume, its `releasedEpoch`, only once the volume's chain is unmapped. A release or a kill cut short after the top was deactivated unmaps the chain on the next pass before it confirms, and neither confirms while a layer the volume dropped, as the layer's `releasing` names it, stays mapped for an open or a recorded graph. A writer holds back only the epoch of its report for such a layer: its growth and its cut still go out. A layer another volume dropped holds back nothing of it. A layer the volume dropped holds it back only while the layer is open, or while the volume's own recorded graph opens it: the node cannot tell whose daemon holds an open layer, so one open holds back every volume that dropped it, while one that only another volume's recorded graph opens holds back that volume alone. A kill confirms nothing while its LV is still held with the error target, and a replica being deleted keeps its finalizer meanwhile. A node that holds nothing of the volume and whose last release is confirmed confirms each new epoch without reading the chain; only a node that held it, or has not reported yet, lets go of the chain first.

### 7.3 Fencing

Nothing changes in the fence. A node is fenced per space (phase 1, D45; phase 2, QN9); its daemons are killed and its LVs deactivated by phase 2's cleanup (its 8.4), frozen layers included, with the same local rule as any deactivation. A fenced node's read-only mappings of frozen layers hold nothing up: `attach.fenced` counts as the confirmation of 7.2, and the coordinator does not wait for a fenced node to remove an LV it read, as phase 1 does not for an LV it wrote. A fenced writer that was running a merge leaves its target in a state rule 3 makes harmless; its fence releases the layers' merge records (S25), the coordinator returns any permission the merge had raised (S5), and the next writer of the volume starts the merge again.

On a space without a held reservation, phase 1 trusts the evidence as given, and phase 2 left open whether qcow2 volumes are allowed there at all (its 2.5). Snapshots add one hazard to that question: a node falsely declared dead while it runs an intermediate commit keeps writing into the commit's base. The next writer of the same volume opens that base, and with it a qcow2 image that another process still writes, which is phase 2's hazard (a falsely fenced writer keeps writing its top) carried to a frozen layer. So an intermediate commit runs only on a space whose fence is enforced by a held reservation; on other spaces the hidden layer waits (`MergeWaiting`, reason `FenceNotEnforced`). A space that stops being enforced during a commit, for instance a target restarted without persisted reservations (phase 1 changes the space's state, phase 2, 2.5), cancels its running intermediate commits as any cancel does (S25). A stream into a volume's own top stays allowed there: it writes only the top, which phase 2's hazard already covers. Phase 2's open question 2.5 gains this condition (C18).

## 8. Deletion and merges

### 8.1 Deleting

| Deleted | What happens at once | What follows |
|---|---|---|
| a snapshot | the `Snapshot` is gone from the wire; its layer loses one direct dependant | when no snapshot names the layer, it is hidden; then 8.2 |
| a volume (its volume definition, its definition, `r d` of its last attachment as phase 1 defines it, D12) | as in phase 1: refused while attached, then the top LV is removed; the last layer of its chain loses a direct dependant, every layer of its chain a holder | 8.2 for each |
| a definition with snapshots | refused with `FAIL_EXISTS_SNAPSHOT_DFN`, as today; linstor-csi deletes the volume definitions instead and the definition goes with its last snapshot (2.2) | the volumes go as above |

**Decision (S14): deletion is immediate on the wire; a layer something still depends on stays, hidden, and its dependants are counted, not stored.** The controller computes a layer's direct dependants and holders from the objects that reference it (`SharedVolume.spec.chain`, `SharedLayer.spec.backing`, `SharedLayer.spec.releasing`, `Snapshot.spec.sharedLayers`) on every pass. A stored counter would drift on every lost update; a computed one cannot. A pass over the cache only proposes; the removal itself is decided on a direct read (S22). A hidden layer is shown in `kubectl get sharedlayers` and counted in the space's status (`hiddenLayers`, `hiddenCapacityKib`), not on the LINSTOR wire.

| Option | Why not |
|---|---|
| Refuse a snapshot delete while volumes are built on it, as ZFS refuses `zfs destroy` of a snapshot with clones | CSI DeleteSnapshot would fail until every restored volume is gone, and CDI deletes its temporary snapshot right after a smart clone (2.2); known-deltas row 93 is the narrow form of this refusal and stays for other pools only |
| Merge synchronously in the delete call | a merge copies data, minutes for a large layer; the call would outlast every client timeout, and a crash would leave the delete half-done in the caller's view |
| ZFS's rename-and-mark (`pkg/storage/zfs/delete.go`) | the same idea, deferred removal; here the marker is that nothing names the layer, which needs no rename |

**Decision (S22): a layer is removed in two phases on direct reads, and every reference to a layer is written first and checked after.** The race to close: a restore reads a snapshot's layer L and creates a volume R whose chain lists L, while a snapshot delete, or a merge, makes L unreferenced in the controller's cache before R is in it. Both sides write and then read, so at least one sees the other:

- **Removal.** The controller sets `spec.removing: true` on L, then reads every `SharedVolume`, `SharedLayer` and `Snapshot` of the space directly from the API server (a quorum read, not the cache). If anything references L, it clears `removing` and L stays. Otherwise it sets `removeConfirmed: true`, after which `removing` cannot be cleared (CEL). The coordinator runs `lvremove` only on a confirmed layer whose `releasing` is empty.
- **Reference.** Any write that adds a reference to a layer (a new volume's chain at a restore or a clone, a snapshot's `sharedLayers`, a snapshot's new frozen layer) is followed by a direct read of every layer the new object references. The write stands only if each is `Ready`, not `removing`, carries no merge record of another volume (S25), and the chain is consistent with the layers' `backing` links (each entry's backing is the entry below it). Otherwise the controller undoes the write and the call answers `FAIL_IN_USE`, which linstor-csi retries; a restore from a snapshot that was deleted meanwhile then fails as it should. The undo of a restore deletes the volume only while it is still the object it read, with the chain the restore wrote and a top never granted a writer, under that object's UID and `resourceVersion`, so a grant or an offline snapshot written in between keeps it; a delete that lost to another write, a status write among them, reads the volume again, and gives up with an error after five tries. A volume is attachable only once its check passed: the first grant of a volume whose top was never granted a writer runs the check again on direct reads, so no node maps a chain whose check was refused, even when its undo failed and no retry came. Such a volume is told by its top, still pristine, and by no node holding it, not by its epoch: an offline snapshot raises the epoch without a grant. The new top of an offline snapshot is pristine too, so the first grant after one runs the check again; that costs direct reads, and a layer not `Ready` or under a merge at that moment answers the grant with a retry.

A reference written before `removing` is seen by the removal's read; a reference written after it sees `removing` in its own read. Both may give up at once, and both retry. The same order covers a restore that read a chain before a merge changed it: its chain is inconsistent with the new `backing` links and is undone. A merge's result is several writes to different objects (8.2 gives their order), and a restore whose check falls between two of them is undone although nothing was wrong with it; that answer, `FAIL_IN_USE`, is expected and transient, and linstor-csi's retry succeeds once the merge's writes are done.

A merge's result moves references without this check: the snapshots that named C, and O's `backing`, come to name H. H cannot become unreferenced meanwhile. C still names H as its `backing` until C itself goes, and C is held by V's chain, by its `releasing`, or by a snapshot that still names it; the reference graph counts each of these as a reference to H through C. So C must go before H can, and the removal of C reads the snapshots directly after the layers, so it sees a snapshot already moved to H. A delete of V in the middle of the result writes does not change this.

### 8.2 Merging

A hidden layer with no direct dependants and no holders is removed by S22. A hidden layer H with exactly one direct dependant D is merged away; one with several waits until all but one are gone. For a stream, holders deeper down do not count: a volume that lists H deeper in its chain reads H through D. An intermediate commit asks more: the whole segment from H to the top belongs to one volume (below).

**Decision (S15): two online merges, chosen by what D is; no active commit.** Both run in the daemon of a volume's current writer, as a block job beside the consumer's I/O, and both leave every chain's content unchanged at every instant (rule 3). The controller records the merge in the volume's `spec.merge`, by layer ids (`{kind, layer: <H>, into: <D>}`), never by role, and on each layer the merge touches (S25), and changes the chains only after the writer reported the job complete.

**Stream into a top.** D is a volume's top (H is the last entry of its chain, typically after the newest snapshot was deleted, or a snapshot that failed, 5.2). `block-stream` with the top as the target and H's backing as the base copies every cluster that the top lacks and H has into the top, then changes the top's backing in the graph. What the top reads does not change at any point: a cluster the top has is read from it before and after, a cluster it lacks is read from H before and from the top after, with the same bytes. The volume's chain then drops H (7.2). A crash before the record leaves a chain that is still correct and a job that is started again from the beginning. Only that volume's daemon writes its top, so nobody else is affected.

**Intermediate commit.** D is a frozen layer C (H is C's backing; typically the oldest snapshot of a rolling retention was deleted, and C is the next one). `block-commit` with C as the top of the range and H as the base copies every cluster that C has into H. It runs only on a linear segment of one volume V:

- H is hidden and C is its only direct dependant;
- exactly one image reads C as its backing, the layer O above it: V's top, or a frozen layer of V's chain. Snapshots may name C (they are repointed to H by the result) and do not count, since a snapshot reads nothing;
- every layer from H up to V's top is in V's chain and in no other volume's: H, C and, when O is frozen, O have V as their only holder;
- the space's fence is enforced by a held reservation (7.3).

Otherwise the hidden layer stays, with `MergeWaiting` and the reason, until the segment becomes linear (the other volumes go) or a later phase takes it (section 21).

`MergeWaiting` is `True` while the merge of a hidden layer waits, with one of these reasons: `Dependants` (more than one direct dependant), `SegmentShared` (a layer of a commit's segment has another holder, or C has a second reader), `NotAttached` (the volume has no writer), `TwoNodes` (a second node is attached), `Freezing` (a layer of the merge is not `Ready` yet), `Merging` (another merge holds a layer, or the volume's own merge runs), `SnapshotPending` (the volume's `nextTop` is set), `HolderPending` (a hold of S25 that has not expired), `FenceNotEnforced` (a commit on a space without an enforced fence, 7.3) and `NoSpace` (below). It is `False` with the reason `Scheduled` once the records are taken and `Merging` while the layer's own record stands, and it goes once nothing is left to merge. A waiting layer is looked at again every 30 seconds.

With that restriction the only process that opens H, C or O is the daemon of V's writer, the one that runs the commit. No second node of V can be attached during the job (S3's CEL rule, S25's cancel). No other daemon has H open with caches from before the commit, and no other daemon has to drop C from a running graph: the case where another volume's daemon would switch from C over H to H through `blockdev-reopen` and read H through an L1 table and L2 entries cached before the commit cannot arise. Section 21 keeps the recipe for the day this restriction is lifted.

Why the volume's own content does not change during the job (rule 3), crashes included:

- every reader of H reads it through C, since C is H's only direct dependant;
- a lookup in that daemon tries C before H. The commit writes into H only the offsets C has allocated, with C's data, so every offset the commit changes in H is found in C first. Offsets C lacks are not touched in H, data or L2 entries;
- the clusters the commit allocates in H are new to H's metadata: appended at the image's end, or clusters whose refcount was zero, for instance freed by a discard while H was a top (phase 2, 6.3). Nothing references them before the commit does;
- at the end QEMU drops C from the daemon's graph and rewrites the backing link in O's header (2.3). The link is never read (S4), and what O reads as is unchanged. O's header and H are the two frozen layers rule 1 lets a commit write, and nobody but this daemon has either open.

**Before the job.** Once the records are taken and the re-check of S25 passed, before the volume's `spec.merge` is written, the coordinator:

- extends H by an estimate of what the commit adds: C's allocated and zero clusters, read with `block-status` of C over its virtual range, both counted as data because `block-commit` copies a zero cluster as written zeros, plus the metadata of that many clusters by phase 2's Q3 formula, never past H's cap (Q3 of H's virtual size);
- sets permission `rw` on H and on O when O is frozen (S5); the writer refreshes its mappings of the two without the read-only list. Both go back to `r` when the records go, on every path (completion, cancel, takeover, fence, crash), before any new grant of a volume whose chain holds them.

The controller waits for the extension at most 10 minutes: it may never come, with no room in the VG, an estimate the writer failed to read, or a writer not at the current epoch. Past that it holds the merge's layers for 5 minutes with the reason `ExtensionTimedOut`, which closes the records, and plans the merge again once the hold expires. Each timeout in a row of the volume's commits of that layer doubles the hold, up to 2 hours, so a base that never gets its extension does not go round every quarter of an hour; a commit that gets past the wait starts the count again. A timeout counts once its hold is written: a write of the hold that failed and its retry count one timeout. The count is the controller's memory and starts over with it. An extension made before a cancel is not taken back: H keeps the larger LV, and the close of the records raises its `writeGeneration`, so the daemon is revived once more than it needed.

**During the job, H grows like a top.** The supervisor arms a write threshold on H's protocol node, at H's first mark by phase 2's rule (its 7.1), and runs the growth round trip of its 7.2 and 7.3 with H as the target: the writer's `Resource` reports a requested size and an allocation for H in its `layers[]` list (4.1), apart from the top's, and the coordinator extends H's LV while the merge record names it and its growth is open (S25), up to H's cap, serving a pending request of the top first. At H's second mark the supervisor pauses the job (`block-job-pause`), not the consumer's device, since the consumer writes the top, and resumes it when H grew. The job runs with `on-error: stop` as a backstop; a job stopped at the LV's end is resumed after the LV grew, not restarted.

**After the job.** H holds exactly what C over H read, so H alone and C over H read the same, and the record moves, in this order: every snapshot that named C names H; C gets V in its `releasing` at the next epoch (7.2); V's chain drops C and its `spec.merge` goes (epoch +1); when O is frozen, O's `backing` becomes H; the merge records are released (S25). The chain's write decides: a cancel before it leaves the old chain, which the records match, and once it is written the flow finishes O's `backing` whatever moved the epoch since. Until then the chain does not match the `backing` links, so a take or a restore of V in that pass is refused and retried. A restore that checks a chain between two of these writes is undone with `FAIL_IN_USE` and succeeds on retry (S22). These moves are not checked as S22's references are, for the reason given there. C loses its last direct dependant and is removed by S22 once its `releasing` drains.

A crash during the copy leaves C over H correct and a job to start again. A crash after QEMU's completion and before the record leaves a daemon whose live graph lacks C and a record that has it; a revive opens the recorded C over H, which reads the same as H. If QEMU cannot rewrite O's header at the end, for instance because O did not become writable, `commit_prepare` fails after the copy and the job ends with an error; C over H is still correct, and the job is started again from the beginning once the permission is right.

**Decision (S25): a merge holds its layers by a record on each, taken by compare-and-swap, and runs only in the current writer of its volume.** Before a merge starts, the controller writes `spec.merge` with `{volume, node, epoch, role}` on every layer the merge touches: for a commit H (`base`), C (`top`) and O when frozen (`above`); for a stream H (`streamed`). Each write is an update conditioned on the layer's `resourceVersion` and on the field being empty; if any layer already carries a record, the controller undoes the records it wrote and the merge waits. So two merges never touch one layer, whatever the volumes.

The records exclude a second merge, not a new holder, and the merge was planned from the cache. So once every record is written, and before anything else, the controller reads every `SharedVolume`, `SharedLayer` and `Snapshot` of the space directly from the API server and checks every precondition of 8.2 again: H hidden, C its only direct dependant, O the only image that reads C, H, C and O held by V alone, V attached on one node, the space's fence enforced. If any fails, it clears the records and the layer waits. Only after the re-check passed does the controller set `rechecked` on every record, in a write after the one that took it; the coordinator raises the permissions (8.2, before the job) only for records that carry it, and only once the coordinator recorded them does the controller write the volume's `spec.merge` (epoch +1, S23). The volume's `spec.merge` is what starts the job (who runs it, below), so no job ever starts before the re-check. A restore or clone that adds a holder writes first and checks the records after (S22), so of the two at least one sees the other, the same order as S22's removal.

As a second line, every layer carries `status.writeGeneration`, which the coordinator raises whenever a record with the role `base` that was rechecked goes from the layer, on every path: completion, cancel, takeover, fence. A record rolled back before its recheck passed goes without a new generation: no `spec.merge` was written under it and the coordinator raised no permission for it, so no writer worked under it. It raises it in the step that closes H's growth (below), before the controller clears the record, so no later merge can take the records while the old generation is still current. A cancelled commit has written into H too (clusters, L2 tables, L1 entries), so any period in which a commit could write H ends with a new generation; raising it at the start would not do, since a daemon that opens H after the start still sees an intermediate state. A supervisor records the generation of every layer it opens. A daemon runs a commit into a base only when it opened that base at its current generation; otherwise the supervisor first quits and revives it on the recorded graph. A daemon that opened H in the middle of an earlier commit, with H's metadata cached in an intermediate state, can then never allocate in H from those caches.

- **Who runs it.** A writer's satellite starts the job only when the volume's `spec.merge`, read directly at the epoch it holds, and every touched layer's record name its node and that volume, and the epoch of the records is not newer than the one it holds. Any other node, or the same node at an older grant, runs nothing.
- **Who clears it.** A record is cleared only by the controller, and only when the writer it names has reported an epoch at which the volume's `spec.merge` is empty (job gone, or result recorded), or has released the volume (`releasedEpoch` at or past the record's epoch), or is fenced (`attach.fenced`). A writer cut off from the API is none of these, so its records stay and no other daemon can start the merge. The record's `volume`, `node`, `epoch` and `role` do not change while it exists, and `rechecked` and `closeGrowth` are each set once and go only with the whole record; the CRD's CEL rules refuse anything else (owner).
- **Growth before the release.** A record is cleared only after the coordinator confirmed that no extension of H under it is in flight: on the writer's report that the job is gone, on its release, or on its fence (where no report comes), the controller asks the coordinator to close H's growth for that record by setting `closeGrowth` on H's record; the coordinator stops accepting requests for it, waits for an `lvextend` it already runs, writes H's final `status.physicalSizeKib`, then raises `status.writeGeneration`, and only after that writes `status.growthClosedEpoch` with the record's epoch, each in a later update than the one before. Only then does the controller clear the records. The one exception is a record the take of the records rolls back at once because a later layer of the merge is not free: it was never rechecked, so the writer asked no extension of H under it and no job ran. A node that activates H afterwards maps its final size. As a second line, the attacher compares the size of any frozen LV it has or takes mapped with the LV's size in LVM's metadata (`lvs`, read when it acts, not a cached object) and runs `lvchange --refresh` before a daemon opens it, on a standby's join and on a new writer's attach alike, since a qcow2 image read beyond its mapping returns EIO, not a pause.
- **Takeover.** A planned takeover (phase 2, 9.2) quits the old writer's daemon, which ends the job; the old writer releases, the controller clears the records and writes new ones naming the new writer at the new epoch, and the new writer starts the job from the beginning. A live migration never meets a running merge: S3's CEL rule refuses the second node while `merge` is set, so the join cancels the merge first (below), the standby maps H, C and O at their final sizes, read-only, and the merge is started again by whichever node is the writer once one node is left.
- **Fence.** A fenced writer's records are cleared once the fence holds; its partial copy in H is harmless by rule 3, and the next writer starts again. On a space without a held reservation no commit runs at all, and a space that stops holding its reservation during a commit (7.3) cancels every running intermediate commit as below.
- **Cancel.** A snapshot, a second node's join or a restore that would add a holder to H, C or O cancels the merge first. A snapshot asks for its next top before the cancel, and the planner and the re-check yield to a pending next top, so the merge is not taken again under the take. The cancel of a snapshot or a join holds the merge's layers off merges for 3 minutes while its records stand, with the reason `TakePending` or `JoinPending`, unless a hold in force already covers every layer: a merge whose job has not started has its records closed by the hold rather than waited on. For a merge whose job runs the controller clears the volume's `spec.merge` (epoch +1), waits for the writer's report at that epoch, closes H's growth (above), then clears the records and returns the permissions (S5), and only then writes what was asked. A restore whose write went first and found a foreign record in its check (S22) is undone with `FAIL_IN_USE`, and the controller starts the cancel.
- **Hold after a cancel for a holder.** A cancel started by a restore or a clone sets `spec.mergeHold` on H, C and O, `{reason: HolderPending, until}` with a deadline of 10 minutes, longer than external-provisioner's longest retry interval (5 minutes by default), and the scheduler starts no merge on a layer whose hold has not expired. The hold is removed when the restore's write stands (the segment is then shared and the layer waits anyway) or at its deadline. Without it the scheduler would see the linear segment again before linstor-csi retries, take the records, and answer the retry `FAIL_IN_USE` again, for as long as the rotation keeps a hidden layer to merge.
- **Join without a refusal.** A second node's join is not answered with a refusal: the REST path of `make-available` hands it to the controller's attach flow, which cancels the merge as above and then writes `nodes` in the same flow, so the client sees one slower answer and the CEL rule of S3 is never hit by a client. That is one epoch round trip more, plus the growth close, on a migration's publish that meets a merge, inside its 10 s bound (phase 2, 9.3); Z7 measures it. The merge does not start again while two nodes are attached (S3), so the join needs no hold. A restore that makes the segment non-linear leaves the layer waiting afterwards.

| Option | Why not |
|---|---|
| The merge recorded on the volume only (the first revision) | the rule "one chain change at a time" is per volume, so two merges in different volumes could write one layer: a commit rewriting O's header from its cached state while another commit writes into O, or a merge moved to another volume while the first writer, cut off from the API, still copies |
| A Kubernetes `Lease` per layer | the same exclusion with one more object per layer and its renewals; the record has to be in the layer's spec anyway for the coordinator's permission rule (S5) |

**Space before a merge.** A stream needs up to H's allocated size more in the top, a commit up to the estimate above in H, and both give back a whole LV afterwards. The controller starts a merge only when the space's free capacity exceeds that amount plus the growth reserve of phase 2's QN5; otherwise the layer carries `MergeWaiting` with the reason. A stream grows the top through phase 2's round trip (its 7.1 to 7.3): the job's writes pass the write threshold of the top's protocol node like the consumer's. A stream is not held by the suspend of the consumer's device, which sits above the daemon, so the supervisor pauses the volume's jobs (`block-job-pause`) whenever it suspends the device for growth and resumes them with it; a stream also runs with `on-error: stop`. A stream never takes the top past its cap (phase 2, Q3), since a top over its chain never holds more than a fully allocated image.

**What the supervisor does with a job.** The volume's `spec.merge`, passed in the `PUT` of the volume (5.2), starts the job only when the daemon runs the recorded graph and the merge fits it: a stream names the last layer of the chain, a commit names a layer and the one right above it. The supervisor follows the job in its convergence loop, with `query-block-jobs`:

- a concluded job is dismissed first, then read: QEMU 9.2 crashes on a read of the graph while a concluded stream waits (2.3);
- a job that ended with an error, or that the record no longer asks for and that was cancelled, leaves the graph as it was; a failed merge is started again after ten retry intervals, from the beginning;
- a completed job's merged layer (H for a stream, C for a commit) is deleted from the daemon's graph with `blockdev-del`, and the live graph is checked against the record less that layer. If the check fails the daemon quits and is revived on the record, which is correct by rule 3;
- the daemon then runs ahead of the record until the controller drops the layer from the chain; the supervisor neither restarts it nor starts the merge again meanwhile, and reports the merge `done` in its status with the job's progress while it runs;
- a job QEMU stopped with `on-error: stop` is resumed once the LV it writes grew, never before;
- the job is paused whenever the consumer's device is suspended for growth, and resumed after the device.

**When a merge does not run.** A merge does not start on a `Freezing` layer, while the volume has two nodes attached (S3, S7), while a snapshot of the volume is pending, while any touched layer carries another merge's record, or while a `mergeHold` on it has not expired. A takeover ends it; a snapshot, a join and a restore that adds a holder cancel it first (S23, S25).

| Option | Why not |
|---|---|
| Active commit (the top into its backing, with a pivot) | after the pivot the daemon writes the base while the record still names the top over it, and a revive from the record would open the top and mask the newer writes. vdsm closes that window by marking the leaf illegal first and asking libvirt for the live chain afterwards (2.3); a dead daemon cannot be asked, and a manual reconcile is the remedy |
| Stream only, also into frozen layers | a stream into C writes C, which every volume that descends from C reads; it is allowed by rule 1 only while none of them is attached, so a VM that never stops would never get its oldest snapshots merged. Kept for volumes attached nowhere, in a later phase (section 21) |
| Never merge; remove hidden layers only when nothing depends on them | a VM snapshotted daily with a week's retention would grow its chain by one layer a day for ever |
| `qemu-img rebase` or `qemu-img commit` | the same copies, offline only |

### 8.3 A lost space

`sp lost` on a shared pool marks the whole space lost (`docs/storage-pool-lost.md` 4.2): nothing reads or writes its LUN again, its coordinator stops, and each node tears down its mappings without LVM. The snapshots of the space are on that LUN, so they share its fate.

- **Layers go without an `lvremove`.** A layer that nothing references is removed as in 8.1, and in a lost space also while it is still `Freezing`, since no take completes there. No coordinator removes its LV, so the controller drops the layer's finalizer itself once no node lists a device of it in the space's `status.lostLeftovers`: a device whose dm UUID is `LVM-<vguuid><lvuuid>` of the layer, or, when the layer's LV UUID was never recorded, any LV device of the space. This is the rule the volumes of a lost space follow, with the leftovers in place of the replicas' reports, because a layer has no replica.
- **The node teardown covers chains.** A satellite's teardown of a volume drops its own LV's device, its top's, and the read-only devices of the frozen layers of its chain, each found by the UUID its object records; the consumer device is found by the volume's identity (5.2). The leftovers pass, every 30 seconds, also removes every closed LV device of the lost space before it reports, so a frozen layer mapped for a volume whose object is already gone does not keep the leftovers listed for good. A device still open is reported until its consumer closes it. A qsd record whose graph holds layers is purged with its volume, after its VDUSE device is gone, as any record of a lost volume.
- **Snapshots are on no node.** The node list of a snapshot of a lost space (S12) is empty. A resource or volume-definition restore from it, and `rd clone` of a definition in the space, are refused with 409 and the reason `StorageLost`; they write nothing. `s d` completes as for any shared snapshot, with or without a node list, and its layers go as above.
- **The record stays while anything names the space.** A lost space's pool rows wait, besides their replicas, for the space's shared snapshots and layers. A lost space gets the finalizer `blockstor.org/shared-space-lost`, which holds its object while a pool row, volume, layer or shared snapshot names the space; a working space's delete is unchanged.

**Decision (S43): a lost space's layers are released on the nodes' leftovers.** The alternatives were the replicas' reports, which name volumes and are gone once the volumes are, and releasing at once, which would let a new space of the same VG name meet the old layer devices; the leftovers already guard that name (`docs/storage-pool-lost.md` 4.2) and are what the satellites report about exactly these devices.

## 9. Chain length

Each layer is one more lookup for a cluster the layers above lack, one more LV to map on a node that takes a volume (S19), one more open image with its own L2 cache in the daemon, and one more LV in the VG's metadata (phase 1's E7). Hidden layers are merged away (8.2), so a volume's chain is as deep as the snapshots kept along it plus the restores it descends from.

**Decision (S17): a volume deeper than eight layers carries the condition `ChainDeep` and the gauge `blockstor_shared_volume_chain_depth`; nothing is refused or flattened in this phase.** The depth is a constant, `MaxChainDepth = 8`, by the owner's decision; it becomes a field of `SharedSpace.spec.qcow2` if Z6 shows that the right value depends on the LUN, which is a compatible change. Flattening a volume (a stream into its top with no base) is section 21.

| Option | Why not |
|---|---|
| Refuse a snapshot or a clone beyond the depth | CSI and KubeVirt have no way to act on the refusal but to retry; LINSTOR has no such limit |
| Cinder's default of 5 | Cinder counts clone generations only; a daily snapshot with a week's retention is already seven layers deep. 8 is a starting point for the condition; Z6 measures read latency and daemon memory by depth |

## 10. Capacity

| Number | Value |
|---|---|
| pool free and total capacity | the VG's, as today; frozen and hidden layers are in it as used space |
| volume `allocated_size_kib` | the current top's LV, `status.top.physicalSizeKib` |
| snapshot size on the wire | the volume definition's size, which is what linstor-csi reports anyway (2.2) |
| layer sizes | `kubectl get sharedlayers`: LV size, image end, dependants; the space's `hiddenLayers` and `hiddenCapacityKib` |

**Decision (S21): growth state belongs to the top, not to the volume; a new top starts from phase 2's initial size.** Phase 2 keeps one LV per volume for life (2.1). With a new top at every snapshot, every size and offset that phase 2 keeps per volume is kept per top instead:

- the floor and the identity: `spec.top.physicalSizeKib` and `status.top`, keyed by the top's id (S3); a new top's floor is phase 2's initial size, `min(cap, extendBelowMiB + minExtendStepMiB)`, 4.5 GiB with the defaults, and its cap is phase 2's Q3 cap of the volume's virtual size;
- the reports: `requestedPhysicalSizeKib`, `allocatedKib` and `refreshedSizeKib` carry `topID` (4.1); the coordinator extends the current top to its floor or the writer's request for that top, and ignores the rest;
- the watcher: its persisted highest offset and suspend state are kept per top, the state naming the top's image; a new top starts at its own header's size, and the seed of an attach is the largest `allocatedKib` reported for the current top only;
- a growth suspend of the old top ends with the switch: a snapshot can come while the consumer's device is suspended at T's second mark (the device is held above the daemon, so `blockdev-snapshot` still drains and switches). The new top N is created at phase 2's initial size and has room at once, so once the live graph is N over T the supervisor drops the `growth` reason that was keyed to T and the device resumes unless another reason holds it; T's pending size request is ignored by the coordinator, whose `topID` is no longer current. Without this the device would stay suspended for a request nobody serves;
- the graph: the threshold is armed on the current top's protocol node, statistics and events are read from it, `block_resize` goes to the top's format node, and the export check looks for the export on the top's node, by the node names of 5.2;
- the space check before a daemon's start (phase 2, 9.2) compares the top's free space with the top's last `allocatedKib`.

The frozen layer keeps its last LV size; the slack between its image's end and its LV, up to `extendBelowMiB` plus a step (about 4.5 GiB with phase 2's defaults), stays in it. A VM snapshotted hourly with a day's retention holds about 100 GiB of slack, which Proxmox VE accepts in a stronger form (a full-size LV per snapshot, 2.3). Trimming it needs the LV mapped nowhere (phase 1's rule 2) and is section 21. Clusters leaked into a layer by a killed daemon before it was frozen stay in it: `qemu-img check -r leaks` would write the layer. They are counted in its `allocatedKib` and in `hiddenCapacityKib`.

Every top keeps phase 2's cap: a top over a chain never holds more than a fully allocated image, so a volume's worst case is its cap plus the sizes of its frozen layers. Oversubscription keeps counting virtual sizes of volumes, as for `LVM_THIN`; snapshots, which have no virtual size of their own on the wire, are counted by what they hold, in the VG's free space. A restore or a clone passes the capacity gate with its virtual size like any new thin volume and takes one initial top from the VG. Merges wait for space (8.2), and a VG that fills pauses growing tops as in phase 2 (its 7.4), whether the writes come from a guest or from a job.

## 11. Live migration and takeover

**Decision (S19): only the top moves; frozen layers are mapped on a standby member when it joins.** Phase 2's second node holds a device and nothing else until it takes the image (its 9.1, Q16). With a chain, the node that takes the image also has to activate every frozen LV of the chain, about 66 ms each by phase 2's measurement of `lvchange -ay` (its 9.3), so a chain of eight would add half a second to the stall of every migration. A frozen layer is immutable and read-only, so mapping it early can give nothing away: the standby member activates the chain's frozen LVs when it joins, and a takeover activates only the top. The standby is in `attach.nodes`, so it holds those layers by S13 and its release confirms their unmapping as well. The standby still opens no image and runs no daemon on it. The cost moves to the publish of the migration target: phase 2's "no LVM command, nothing on A" at that publish (its 9.3) becomes one `lvchange -ay` per frozen layer on the target, within the 10 s bound of `make-available`; Z7 measures it.

Everything else of phase 2's section 9 is unchanged. The chain does not change while two nodes are attached (S3, S7). A merge running when the target joins is cancelled before the target is granted, and is started again by whichever node is the writer once one node is left (S25). The page cache drop of a takeover (phase 2, R5) covers the consumer's device and the VDUSE disk; frozen LVs are never read through the page cache, since the daemon opens every layer with `cache.direct=on`.

## 12. Raw volumes

**Decision (S20): a raw (`SHARED_LVM`) pool has no snapshots and no clones in this phase.** By the owner's decision. No copy-on-write exists on the raw path without LVM snapshots, which phase 1 rules out, or without a daemon in the path, which is what the qcow2 kind is.

- **Snapshots** are refused (`supports_snapshots: false`, `FAIL_SNAPSHOTS_NOT_SUPPORTED`), which is what a local thick LVM pool answers in blockstor and in LINSTOR. A full-copy snapshot would take minutes, and KubeVirt thaws its guest as soon as the call answers.
- **Clones** (`rd clone`) are refused the same way. A clone served as a full copy of a detached source is designed in section 21; it needs the maintenance jobs of that section.
- **CDI.** Because a VolumeSnapshotClass belongs to the driver (2.2), a cluster that has one for any linstor-csi pool makes CDI clone a raw shared StorageClass by `snapshot`, which fails, and `csi-clone` fails as well; the PVC stays `Pending` with the refusal in its events, since linstor-csi has no fallback. The raw class therefore uses CDI's host-assisted copy, set on its StorageProfile (`spec.cloneStrategy: copy`) or on the StorageClass (annotation `cdi.kubevirt.io/clone-strategy: copy`). `docs/usage.md` says so, with both forms.

## 13. On the wire

### 13.1 Calls

| Call | `SHARED_LVM_QCOW2` | `SHARED_LVM` |
|---|---|---|
| `supports_snapshots` | `true` | `false` |
| `s c` | 5.1, 5.2; refused while two nodes are attached (S7), while a chain change of the volume is unconfirmed (S23), or while the definition or volume definition is being deleted | refused, `FAIL_SNAPSHOTS_NOT_SUPPORTED` |
| `/v1/actions/snapshot/multi` | a group of one, or a group on one writer node (S24); a group across nodes answers 501 | refused |
| `s d` | immediate; the layer stays if needed (8.1) | (none exist) |
| `s l` | listed on every member node of the space that is not fenced (S12) | (none exist) |
| `s vd restore`, `s rsc restore` | S10, on any member node; into the same pool only; not into a definition being deleted | refused |
| `rd clone` | internal snapshot plus restore, the snapshot deleted on completion (S11) | refused, `FAIL_SNAPSHOTS_NOT_SUPPORTED` |
| `snapshot-rollback` | 501, as for every kind (S11) | 501 |
| backups, shipping | 501, as for every kind | 501 |

linstor-csi works unchanged. It advertises snapshots and clones for every pool already (2.2); what changes is that the calls succeed on qcow2 pools.

### 13.2 Known deltas

New rows of `docs/cli-parity-known-deltas.md`. Rows 128 and 129 there hold `s c` and `s d` with a node list (S12, S40); these follow them:

| Row | Command | Delta | Why |
|---|---|---|---|
| 130 | `s l` of a snapshot on a shared qcow2 pool | listed on every member node of the space, computed at read time, not on the definition's replica nodes | the data is on the LUN; linstor-csi restores only on a node of the snapshot (S12) |
| 131 | `s c` on a qcow2 volume attached on two nodes, or with a snapshot of it still switching | `FAIL_IN_USE`; a merge in progress is no refusal, the take cancels it | a standby device does not learn of a chain change (S7); one chain change at a time (S23) |
| 132 | `rd clone` on a shared qcow2 pool | the internal `clone-<target>` snapshot is gone once the clone is complete; the source can be deleted while the clone lives | the dependency is the layer's, not the snapshot's (S11) |
| 133 | `s c` and `/v1/actions/snapshot/multi` with running volumes of a shared pool written on several nodes, or a batch with a running qcow2 volume beside entries of other pools | 501 | a cut across nodes is a later phase (S24) |
| 134 | `s d` on a shared qcow2 pool while a restore from the snapshot runs | succeeds; row 93's refusal does not apply. A restore that has not written its volume yet fails, one that has keeps the layer | the restored volume holds the layer, and S22 orders the two |
| 135 | `n d`, `sp d` while a shared snapshot exists | not refused for it; rows 100 and 101 do not apply | a shared snapshot has no copy on a node (S12) |
| 136 | `s c`, `rd clone` on a shared raw pool | `FAIL_SNAPSHOTS_NOT_SUPPORTED` | no copy-on-write on raw volumes; CDI uses its host-assisted copy (S20) |
| 137 | `r c` and autoplace of a definition restored from a shared snapshot, into a pool outside its volumes' space or format | `FAIL_INVLD_STOR_POOL_NAME` (400) | the restored volumes exist before any replica and fix the space and format (S10, S37) |

Phase 2's row "`s c`, `rd clone`, snapshot restore on a qcow2 pool: refused" is removed. Row 73 (rollback) stays as written. What upstream LINSTOR answers for snapshots on a pool with a shared space has not been compared against an oracle, as phase 1's rows say for attachments (its E8); the rows say "not compared".

### 13.3 What a cluster configures

- A VolumeSnapshotClass for `linstor.csi.linbit.com` with no parameters (in-cluster type). linstor-csi's remote types (S3-compatible object storage, LINSTOR) are refused by blockstor for every pool (row 53).
- For KubeVirt on a qcow2 pool: nothing more. CDI picks `snapshot` once the class exists; `csi-clone` works too and is one call shorter.
- For a raw shared StorageClass: `cloneStrategy: copy` on its StorageProfile, or the StorageClass annotation (S20).
- `allowVolumeExpansion: true` on the StorageClass, so that CDI restores and clones into larger PVCs instead of falling back to host-assisted copies (2.2).

## 14. What happens when

| Event | Effect | Recovery |
|---|---|---|
| the writer's satellite crashes during a snapshot | the record names N over T; the daemon may still write T | on restart it applies the new chain (5.2); the snapshot completes then, or fails at the take timeout and T is a hidden layer once the writer switched, merged into N by 8.2 |
| the writer's daemon or supervisor crashes during the switch | the revive opens the recorded chain, N over T | none needed: rule 3 |
| `blockdev-snapshot` fails in QEMU | the supervisor does not report the live graph as recorded | it quits the daemon and revives it on the recorded graph (S23) |
| a second node joins after the chain change, before the writer switched | it maps the frozen layers read-only, T included, and opens nothing | a takeover in the window opens N over T; correct by rule 3 |
| a merge runs when a snapshot is asked for | the controller cancels the merge and waits for the writer's confirmation, then takes the snapshot (S23) | the merge is started again afterwards |
| the coordinator is unavailable | no new top can be created: snapshots, restores and clones wait; merges wait | as for any metadata change (phase 1, 9.8) |
| the writer is fenced during a snapshot or a merge | its writes stop at the LUN | the next writer opens the recorded chain and starts the merge again; the coordinator returns any raised permission (S5) |
| a group snapshot's devices stay suspended past the deadline | the supervisor resumes them by itself | the snapshot is failed; the frozen layers recorded so far are hidden and merged back (S24) |
| a snapshot is deleted while a restore from it runs | it is gone from the wire at once | a restore that already wrote its volume keeps the layer; one that had not fails its check and answers `FAIL_IN_USE` (S22) |
| a merge needs more space than is free | the layer shows `MergeWaiting` | free or add space |
| a chain gets deeper than eight | `ChainDeep` on the volume | none automatic in this phase (S17) |
| the VG fills during a stream | the job stops at the LV's end, the consumer's device is suspended at its mark | resumes when the LV grows (phase 2, 7.4) |
| two merges in different volumes would touch one layer | the second one's compare-and-swap on the layer's record fails | it waits until the first's records are cleared (S25) |
| the writer running a commit is cut off from the API but not fenced | its records stay; no other node can start the merge | it reports or releases when it reconnects, or is fenced; then the records are cleared (S25) |
| the commit's base reaches its second mark | the job is paused, the consumer is not | the coordinator grows the base and the job resumes (8.2) |
| a restore from a snapshot that names a layer under a commit | the restore's check reads the foreign merge record directly and undoes the write with `FAIL_IN_USE`; the controller cancels the commit and sets a `HolderPending` hold | linstor-csi's retry succeeds, since no merge restarts under the hold; the layer then waits while the segment is shared (S22, S25) |
| a restore wrote its volume while a commit took its records from a stale cache | the commit's direct re-check after the records, before the volume's `spec.merge`, sees the new holder | the records are cleared and no job starts; the layer waits (S25) |
| the space loses its held reservation during a commit | the commit is cancelled | it starts again when the space is enforced (7.3) |
| a node with frozen layers mapped is fenced | phase 2's cleanup, frozen LVs included | no layer waits for the fenced node (7.3) |
| a live migration starts while a merge runs on the source | the join cancels the merge before the target is granted, in one controller flow | the writer left after the migration starts it again (S25) |

## 15. What phases 1 and 2 must change

Phase 3 cannot be added on top of phases 1 and 2 as they stand; these are the changes, each in the phase where it belongs. None of them changes a decision of the lock.

| # | Where | Today | Change |
|---|---|---|---|
| C1 | phase 1, 6.6 and D16 | snapshots and clones none, LVM snapshots never, a thick clone is a follow-up | points to this document; "never LVM snapshots" stays |
| C2 | phase 1, rule 2 and 5.3 | an LV is one `SharedVolume`; it goes when `attach.nodes` and `releasing` are empty | the coordinator also removes `SharedLayer` LVs, by S22 and 7.2; its delete, extend and permission paths take the second kind |
| C3 | phase 1, `SharedVolume` (6.1) and its CEL rules | the LV is named `<rd>_<n>`; `attach` is the only thing under the epoch; `status.lvUUID` immutable, `spec.physicalSizeKib` never decreases | `spec.top`, `spec.chain`, `spec.merge`, `status.top`; chain, top and merge changes raise the epoch and follow S3's rules, `merge` empty while two nodes are attached; the two volume-wide CEL rules become per-top rules (S3, S21) |
| C4 | phase 1, D23 (orphan sweep) and D44 (the kill before a registration) | an LV of the shared VG mapped with no object permitting it is killed | a frozen LV is permitted by any volume the node holds whose chain lists it, and by any graph the node's supervisor has recorded (S13); the kill of a fenced or re-registering node covers frozen LVs too |
| C5 | phase 1, the attacher (`pkg/sharedlun/attacher`) | activates one LV per volume | activates the chain, then the top, and reports at the epoch whose graph is live (S23); deactivates by the node's union of chains and recorded graphs |
| C6 | phase 1, rows 100 and 101; `node lost` cascade | a snapshot with a copy on a node blocks the node's delete | shared snapshots have no copy on a node (S12); the cascade never touches layers |
| C7 | phase 1, 4.2 and phase 2, 11 | `supports_snapshots: false` for both shared kinds, forced in the satellite and on the wire | `true` for `SHARED_LVM_QCOW2`; the shared snapshot and clone refusals (`pkg/validate/shared_guards.go`) apply to `SHARED_LVM` only |
| C8 | phase 2, Q2, 8.1 and the coordinator's tags | tags: definition, number, format; create renames from a temporary name | layer and top tags of S4; generated names; the rename at create stays, and nothing is renamed after it; frozen LVs get permission `r` (S5) |
| C9 | phase 2, 5.3, the qsd socket and `pkg/qsd/daemon` | one image per daemon, `backing: null`, fixed node names `proto` and `fmt` | the spec carries the chain as an explicit graph, node names from layer ids, every frozen layer read-only with an explicit driver and `backing` naming the node below, the bottom one `backing: null`; a repeat `PUT` with one more layer adds the overlay and runs `blockdev-snapshot` after writing the graph to the state; jobs (`stream`, `commit`, with explicit `backing-file` strings, `on-error: stop`) and their status in `GET /v1/daemons`; `GET /v1/daemons` reports whether the live graph equals the recorded one; `POST /v1/images` creates an overlay without a backing link |
| C10 | phase 2, 7.1 to 7.4, the supervisor's watcher, and `pkg/qsd/supervisor/supervisor.go:1027,1070`, `watcher.go:103,199,202,253,298`, `daemon.go:321` | one LV for the life of a volume; threshold, statistics, `block_resize` and the export check on `proto` and `fmt` | growth state per top id (S21); the threshold moved to the new top's protocol node in the same procedure as `blockdev-snapshot`, before the report; the volume's jobs paused with the growth suspend; a suspend reason `snapshot` with a deadline the supervisor keeps (S24); the old top's `growth` reason dropped at the switch (S21); during an intermediate commit a threshold on H's protocol node and the growth round trip with H as the target, the job paused at H's second mark (8.2) |
| C11 | phase 2, Q18, the permit | covers one image | covers the volume's recorded graph; a revive opens the recorded graph, never an older one |
| C12 | phase 2, 9.1, 9.3 and Q16 | the second node has no active LV; its publish runs no LVM command | it has the frozen LVs of the chain active, read-only, from its publish on (S19); still no image, no daemon on it |
| C13 | phase 2, 8.5 and 13.1 | resize refused with two nodes; snapshot announced as refused the same way | the same rule for snapshots and chain changes (S7) |
| C14 | phase 2, 4.1 and 9.2 | `allocatedKib` and the requested size per volume; an attach seeds from the largest `allocatedKib` any node reported; the space check before a start uses it | per top, keyed by `topID` (S21) |
| C15 | the existing snapshot path (`internal/controller/snapshot_controller.go`, `pkg/satellite/controllers/snapshot.go`) | per-node phases and finalizers | for shared snapshots: suspend and resume on the writer's node only (S24), the take is 5.1 or 5.2, no per-node copies or finalizers; the node list is computed (S12) |
| C16 | `pkg/store/restore_source.go`, `pkg/rest/rd_clone.go` | a snapshot that a restore uses cannot be deleted; a clone keeps its internal snapshot | neither for shared qcow2 pools (S11, S14), with the ordering of S22 in their place |
| C17 | phase 2, 8.3 (detach, step 4) and 9.2 (giving the image up) | the release reports `Inactive` with `releasedEpoch` after the top LV is deactivated | after every layer of the chain that no other held volume and no recorded graph of the node needs is deactivated too; on a chain that shrinks, the order is the new graph to the supervisor, then the deactivations, then the report (7.2) |
| C18 | phase 2, 2.5 (qcow2 on a space without a held reservation) | open | if allowed, intermediate commits stay off on such a space; streams into a volume's own top are allowed (7.3) |
| C19 | phase 2, 7.2 and 7.3, the coordinator's extend and the `Resource` growth fields | the coordinator extends a volume's LV from one growth slot per volume | it also extends a `SharedLayer`'s LV while a merge record names it as the base and its growth is open, from a separate `layers[]` list, the top's request first; it closes that growth on request, writing the final `physicalSizeKib`, then a raised `writeGeneration`, then `growthClosedEpoch`, whenever a base record that was rechecked goes, on every path (8.2, S25) |
| C20 | phase 1, the attacher | activates an LV once | refreshes a mapped frozen LV whose mapping is shorter than its size in LVM's metadata before a daemon opens it (S25) |
| C21 | phase 1, `make-available` and the controller's attach flow | a second node is granted by one write | when the volume has a merge set, the flow cancels it first and then grants, without refusing the client (S25) |

## 16. What is not verified

Each is a run on the stand, on the iSCSI LUN of phases 1 and 2, before the stage it gates (section 18). None has run. The programs for Z2 and Z9 are tests in `tests/poc/sharedlunsnap` behind the build tag `snappoc`; the package comment says how to build and run them on a node, and each logs what it observed step by step.

| # | Question | Rests on today | If the answer is no |
|---|---|---|---|
| Z1 | `blockdev-snapshot` in `qemu-storage-daemon` 10.0 on a `vduse-blk` export under `fio --verify` writing into unallocated regions: no error, no mismatch, the stall of the switch; the old node read-only afterwards (`query-named-block-nodes`, since QEMU ignores a failure of that reopen); the new top grown under `fio` up to its second mark and past it, with the threshold on the new top; then the daemon killed at every step of 5.2 and revived from the recorded chain, 100 rounds, `qemu-img check` on every layer | QEMU's source (2.3); nothing run with an export | if the export does not follow the switch, quit and restart the daemon on the new chain at every snapshot, a pause of one daemon start |
| Z2 | A chain given only in the block graph, headers without backing links: reads through the chain; `block-stream` and `block-commit` on it with explicit `backing-file` strings, and what they write into the headers; a layer opened without an explicit backing fails | QEMU's source (2.3) | the string scheme of S4 changes; never reading headers stays |
| Z3 | A group snapshot of eight volumes on one node under writes, with the new tops created before the suspend: the suspended time from the first suspend to the last resume; the suspended devices hold every write, each layer holds the same point of a sequence the writers number; the deadline expiring mid-group fails the snapshot and resumes the devices | the DRBD path of the same phases | groups of one volume only |
| Z4 | A KubeVirt `VirtualMachineSnapshot` and `VirtualMachineRestore` of a running VM with the guest agent, and a CDI DataVolume cloned 50 times by `snapshot` and by `csi-clone`: one frozen layer for the golden volume (S9), restored disks writable at once | the sources of 2.2 | — |
| Z5 | A stream of a 20 GiB layer into a top under guest load, and a rolling retention of seven daily snapshots on a running VM with the oldest deleted each day by intermediate commit: guest latency at several job speeds, growth during the stream, the pause at the second mark, a takeover and a fence half-way through each, data compared against a checksum after each; the commit's base grown through its own threshold from an estimate set too small on purpose; a commit of a layer full of zero clusters (H's growth against the estimate); O's permission withheld so that the commit fails at its end, then retried | QEMU's source; vdsm's internal commit | a lower default speed; merges only while the volume is idle |
| Z6 | Read latency of unallocated regions and the daemon's memory at chain depths 1, 4, 8, 16, 32 | Cinder's and oVirt's experience, not measured here | another depth for `ChainDeep` |
| Z7 | The VG's metadata and LVM command times with 5 000 and 20 000 LVs (phase 1's E7 extended); the takeover time with a chain of 8 with and without S19; the publish time of a migration target with a chain of 8, and of one that meets a running intermediate commit (cancel, the writer's report, the growth close, then the activations of S19) against the 10 s bound of `make-available` | phase 1's 64 MiB metadata area, unmeasured | a cap on layers per space; S19 dropped |
| Z9 | `lvchange --permission r` and `rw` by the coordinator on an LV that another node has active and a process has open; `lvchange --refresh` of such an LV on the writer's node turning its table read-write under an open read-only descriptor, and QEMU's reopen of it read-write for the commit's header write; an activation with `activation/read_only_volume_list` matching the layer tag giving a read-only table while the LV's permission is `rw` | LVM and QEMU from knowledge | frozen LVs keep permission `rw` in LVM and rule 1 rests on QEMU's read-only nodes alone |

## 17. Tests

**L1 unit**

- The chain model: direct dependants and holders computed from volumes, layers, snapshots and `releasing`; a hidden layer with zero, one and two direct dependants; the merge planner's choice of stream or commit, of the writer that runs it, and its space check; S9's pristine flag on every path that creates or grants a top, absent meaning not pristine; S17's condition.
- S22's two phases: a removal against a restore whose volume is written before `removing`, after `removing`, and after `removeConfirmed`, with an informer that lags the API server; a restore against a merge that changed `backing` links meanwhile.
- The forward-only switch: the satellite's and the supervisor's order (record, graph on disk, `blockdev-add`, `blockdev-snapshot`, threshold on the new top, live graph check, report) against a fake QMP server with a crash injected between every two steps; a revive after each opens the newest chain and never the old top alone read-write; a failed `blockdev-snapshot` ends in a quit and a revive.
- S25: two merges with a shared layer, the second refused; the volume's `spec.merge` never written before the re-check passed; a cancelled commit raises `writeGeneration` on every path (completion, cancel, takeover, fence), and a daemon that opened the base during a commit is revived before the next commit; a restore retried against an active rotation and a live migration meeting a commit both complete (the hold, the join flow); the growth close on the fence path; a restore written between the records and the re-check, and one written before the records but missing from the planner's cache, both ending with no job started; S22's check refusing a chain through a layer with a foreign record; a daemon that opened the base at an older `writeGeneration` revived before it commits; records not cleared while an `lvextend` of the base runs, and `physicalSizeKib` written before `growthClosedEpoch`; the top's growth request served before the base's; the CEL rule on `merge` and two nodes; records cleared only on the named writer's report, release or fence, never on a stale cache; a writer at an older epoch or on another node never starts the job; a join, a snapshot and a restore each cancel a running commit before they proceed.
- The intermediate commit's preconditions: a segment shared with a restored volume, a C with two readers and a space without an enforced fence each leave the layer `MergeWaiting`; the size estimate counts zero clusters; the base's threshold and growth round trip; the job ended at the header rewrite when O's permission was not raised, then started again.
- The merges against a fake QMP server: a stream and a commit started, completed, cancelled by a snapshot, ended by a takeover, crashed before and after completion; the record moves only after completion; permissions raised and returned on every path.
- CEL rules on `SharedVolume`: chain appends only with a top change, removals one at a time, nothing with two nodes, epoch +1 on every change, the per-top size and UUID rules; `SharedLayer.spec` immutable but for `backing`, `merge`, `mergeHold`, `releasing`, `removing` and `removeConfirmed`, and `removing` not cleared after `removeConfirmed`.
- The attacher: chain activation, union of chains and recorded graphs per node, deactivation only when nothing needs a layer, release reported only after it; the orphan sweep keeps a frozen LV that a held volume or a recorded graph lists and kills one that none lists.
- The supervisor's growth state per top: a new top starts from its own offsets; the threshold, statistics, `block_resize` and the export check follow the top's node names; a `snapshot` suspend expires by itself.
- REST and the wire: `supports_snapshots` per kind; the snapshot node list computed from members; restore into another pool refused; the refusals of 13.1 with their codes; the internal clone snapshot deleted on completion.

**Envtest integration**, the mock satellite playing writer and coordinator: snapshot, restore, delete in every order of the three, with the layer removed only once nothing depends on it and `releasing` drained; a rolling retention where the oldest snapshot is merged by commit while the volume stays attached; two volumes sharing a layer, one deleted, the other's merge scheduled; a snapshot asked during a merge; a fenced writer during a merge.

**e2e on the stand**

- `shared-qcow2-snapshot.sh`: write, snapshot online under `fio`, restore on another node, compare checksums of the snapshot point; delete the snapshot, then the source, check that the layer is merged or removed and no orphan LV is left.
- `shared-qcow2-snapshot-crash.sh`: Z1's kills, with `qemu-img check` and data comparison after each.
- `shared-qcow2-retention.sh`: Z5's rolling retention on a running VM.
- `shared-qcow2-kubevirt-snapshot.sh`: Z4, and a live migration of a VM whose disk has a chain of 8 (S19), then a fence of its node.
- Replay files `tests/operator-harness/replay/shared-qcow2-snapshot.yaml` (`s c`, `s rsc restore`, `s d`, `rd clone`) with `vd_size_kib`, `resource_absent`, `rd_absent` and `no_orphans`, and a cli-matrix cell for the commands of 13.1.

## 18. Plan

Stacked on phase 2, numbered as phase 1's stage 6 so that stage numbers mean the same in all three documents.

| Stage | Content | What works after it | Gated by |
|---|---|---|---|
| 6.1 Objects | `SharedLayer`, the new `SharedVolume` and `Resource` fields and CEL rules, dependants, S22, tags, permissions; no runtime | layers exist as objects; nothing takes a snapshot yet | — |
| 6.2 Offline snapshot and restore | 5.1, S10, S11, S12, the wire of 13.1 for detached volumes; the attacher's chain activation and release (C4, C5, C17); C15, C16; removal of unreferenced layers | snapshots, restores and clones of detached qcow2 volumes through linstor-csi; space given back when nothing depends on a layer | Z2, Z9 |
| 6.3 Online snapshot | 5.2, S9, S21, S23, S24; the supervisor's chain, `blockdev-snapshot` and growth per top (C9 to C11, C14) | snapshots of running volumes, KubeVirt VM snapshots | Z1, Z3, Z4 |
| 6.4 Online merges | 8.2: stream into a top, intermediate commit, S25's records, re-check, generation, growth close and hold; the join flow (C21); S17's condition | independent deletion with space given back for attached volumes; rolling retention on running VMs | Z5, Z6 |
| 6.5 Migration with a chain | S19 (C12) | the stall of a migration does not grow with the chain | Z7 |

Known gap of stage 6.3, left for later stages: a cut across running volumes written on several nodes answers 501 (S24, section 21). A take that times out after the writer switched no longer leaves its layer `Freezing` for good: the layer controller settles it once the writers report past it (5.2).

Stage 6.4 so far: the supervisor runs, follows, pauses and resumes the job of a volume's `spec.merge` (8.2, what the supervisor does with a job). H grows under a commit: the supervisor watches H like a top and holds the job at H's second mark, the writer hands the pod the merge only under the records of S25 that name it, refreshes its mapping of the layers the job writes and reports H's growth in `layers[]`, and the coordinator extends H while H's record keeps its growth open, up to the volume's cap. The controller drives a merge from its records: it marks them `rechecked` after the re-check on a direct read, waits for the coordinator to raise the permissions, writes `spec.merge`, and on the end asks the base's growth closed with `closeGrowth`, waits for `growthClosedEpoch` and clears the records; the coordinator raises and returns the permissions, raises `status.writeGeneration` and closes the growth. A snapshot's take, a second node's join and a refused restore cancel the merge first, and a refused restore sets the `HolderPending` hold on the layers of the chain. The layer controller plans the merge of a hidden layer from its cache, takes the records and says in `MergeWaiting` why a merge waits; the writer reports the job on its `Resource`, and on the job's `Done` the controller records the result in the order of 8.2 (snapshots repointed, O's backing, the chain under a new epoch with the dropped layer's `releasing`), then closes the growth and clears the records. A layer's `releasing` drains on its volumes' confirmations (7.2). A hold goes at its deadline or once the restore's write stands, and a space that loses its enforced fence cancels its running commits and starts none. A volume deeper than `MaxChainDepth` carries `ChainDeep` and the gauge `blockstor_shared_volume_chain_depth` (S17). Before a commit's `spec.merge` is written, the writer reports in `layers[]` the estimate of 8.2 (H's last allocation plus C's allocated and zero clusters, read by the qsd pod with `qemu-img map`, and their metadata), the coordinator extends H to it up to the volume's cap, and the controller writes `spec.merge` only once H's `physicalSizeKib` reached it. What the tests do not show and the stand must: Z5 (merges under guest load, rolling retention) and Z6 (depth), and for the commit the `qemu-img map` read of a layer a running daemon has open.

Stage 6.5: a standby member maps the chain's frozen layers read-only when it joins, before it reports the epoch, and a writer that gives the image up keeps them mapped; a takeover activates only the top (S19, C12). Z7, the stall it is meant to keep flat, is not measured yet.

Until stage 6.4, deleting a snapshot or a volume leaves hidden layers that only go when nothing depends on them; that is safe and costs space, and the stage that makes it cheap follows. After stage 6.4, hidden layers of volumes that are never attached stay until section 21.

## 19. Decisions

Decisions marked "owner" were taken by the owner.

| # | Question | Decision |
|---|---|---|
| S1 | How snapshots are made | external qcow2 snapshots: one LV per layer, chains given explicitly; internal qcow2 snapshots, LVM snapshots and thin pools rejected |
| S2 | Object for a frozen layer | a new kind, `SharedLayer`; not a `SharedVolume` with a role |
| S3 | Where a volume's chain is | `spec.top` and `spec.chain` of `SharedVolume`, changed under the attach epoch, with CEL rules, size and UUID rules per top |
| S4 | LV and node names | generated (`bsl_<id>`), renamed only at create, never after; identity and parent in tags; graph node names from layer ids; backing links in headers never read, every layer opened with an explicit backing |
| S5 | Immutability below QEMU | frozen LVs carry LVM permission `r` and are activated with a read-only volume list; raised to `rw` only for an intermediate commit's base and the layer above, on the merge's writer only, and returned on every exit before a new grant |
| S6 | Online snapshot order | the record first, then the daemon (forward-only); safe in every crash order |
| S7 | Snapshot with two nodes attached | refused, `FAIL_IN_USE`, as resize; a second node may join while a switch is pending |
| S8 | Consistency | crash-consistent; no filesystem freeze by blockstor |
| S9 | Snapshot of a pristine top | names the layer below; `spec.top.pristine` under the epoch, true only for a top created without a writer, cleared with the first grant; absent means not pristine |
| S10 | Restore | a new pristine top over the snapshot's layer; same pool only; larger sizes allowed |
| S11 | `rd clone`, rollback | internal snapshot plus restore, the snapshot deleted on completion; rollback not served (owner) |
| S12 | Snapshot nodes on the wire | every non-fenced member of the space, computed at read time; no per-node copies |
| S13 | The lock of a frozen layer | none of its own: held through the volumes whose chain lists it; removal after the volumes confirm |
| S14 | Deletion | immediate on the wire; hidden layers with dependants computed, not stored |
| S15 | Merges | online in the writer's daemon: a stream into the top when the hidden layer's only direct dependant is the top, an intermediate commit when it is a frozen layer and the segment from the base to the top belongs to one volume, on a space with an enforced fence; the base grows through its own threshold; no active commit; the record moves after completion |
| S17 | Chain length | a constant of 8 (owner); deeper volumes carry `ChainDeep`; no refusal, no automatic flatten in this phase |
| S19 | Migration with a chain | the standby maps the frozen LVs when it joins; only the top moves |
| S20 | Raw volumes | no snapshots and no clones (owner); CDI uses `cloneStrategy: copy` |
| S21 | Growth state | per top: floor, identity, reports, watcher, threshold and node names; a new top starts at phase 2's initial size; the supervisor's persisted watch state names the top's image and is not applied to another top, and a state that names none is stamped with the old top before the record moves |
| S22 | Layer removal | two phases on direct reads (`removing`, `removeConfirmed`); every reference written first and checked after |
| S23 | Chain changes against jobs and reports | one chain change at a time per volume; a snapshot cancels the volume's merge first; `observedEpoch` means the live graph equals the record; a failed switch converges by quit and revive; merges recorded by layer ids |
| S24 | Group snapshots | served on one writer node; new tops created and chains recorded before the suspend, only the switches under it, with a supervisor-kept deadline; across nodes 501 |
| S25 | Merge exclusion | a record on every touched layer, taken by compare-and-swap, then every precondition checked again on a direct read, marked `rechecked` before the coordinator raises any permission, and only then the volume's `spec.merge` that starts the job; the controller asks the coordinator to close the base's growth with `closeGrowth` on the base's record; `rechecked` and `closeGrowth` are set once and cleared only with the whole record (owner); `writeGeneration` raised whenever a base record that was rechecked goes (one rolled back before its recheck reached no writer); a `HolderPending` hold after a cancel for a restore; a join cancels and grants in one flow; cleared only on the named writer's report, its release or its fence, and only after the base's growth is closed; the job runs only in the volume's current writer, in a daemon that opened the base at its current `writeGeneration`; a lost fence enforcement cancels it |
| S26 | Tag spelling | the tags of S4 take phase 2's prefix form, `blockstor_space:`, `blockstor_layer:`, `blockstor_top:`, `blockstor_parent:`, beside phase 2's `blockstor_rd:`, `blockstor_vol:` and `blockstor_fmt:`, which a top keeps; one scheme on a VG, read by one parser |
| S27 | What the read-only list matches | the LV's name, `<vg>/<lv>`, not its layer tag: a node may activate a layer the record froze before the coordinator wrote its tags (5.1, step 3), and the list must already cover it |
| S28 | Bounds of the API | `spec.chain` holds at most 64 entries (`MaxChainEntries`), a bound for the CEL cost, not a depth limit; a snapshot of a volume whose chain is full is refused with `FAIL_IN_USE` until a merge shortens it, and a switch the chain check still refuses fails the snapshot: S17's depth of 8 stays a condition; layer and top ids are 8 characters long in the schema for the same reason; `status.shared[].layers[]` holds at most 4, `Snapshot.spec.sharedLayers` at most 128 |
| S29 | The chain the reference check accepts | the whole chain from the bottom: the bottom entry's `backing` is empty, and each entry's `id` and `lvName` match its layer; a volume never lists a suffix of a chain |
| S30 | A snapshot's own layer in the check of S22 | the reference check of the write that froze a layer accepts that layer while it is `Freezing` (or has no phase yet); every other layer must be `Ready`. 5.1 writes `sharedLayers` before the coordinator marks the layer `Ready`, so the check cannot ask the snapshot's own layer to be `Ready` |
| S31 | How the controller asks for a new top (5.1, 5.2) | `SharedVolume.spec.nextTop {id, lvName, physicalSizeKib}`, written by the controller outside the epoch, one at a time per volume (S23); the coordinator creates and formats `bsl_<id>` as 8.1 of phase 2 does, with the top tags, and reports `status.nextTop {id, lvUUID}`, which it clears once `spec.nextTop` no longer names that id, so an ask under the same id is never read as created; the controller then writes `chain` and `top` in one update at epoch +1 and clears `nextTop` in it. A create that fails fails the snapshot with the volume's record unchanged; the controller clears `nextTop` on failure and when the volume is deleted, and the volume controller clears a `nextTop` that no live take's plan names, as one of a snapshot deleted or a controller stopped mid-take, once it has been found so for the take's deadline and a minute. The coordinator removes a `bsl_` LV only after a direct read shows that no top, `nextTop` or layer names it, and only once it is older than a grace period, so the sweep never races a create in flight |
| S32 | How a shared snapshot is told apart | a `Snapshot` of a definition in a shared qcow2 pool carries the label `blockstor.org/shared-space=<space>`, set by REST at create; it has no `spec.nodes` and no per-node copies, its nodes are computed when it is read (S12), and the per-node orchestration of the other pools leaves it alone (C15); the satellites never see it, since it names no node |
| S33 | How the take survives a restart | the plan of each volume's take, `<frozen id>:<next top id>` (the next top empty for a pristine top, S9), is recorded on the `Snapshot` in the annotation `blockstor.org/shared-take-<volume number>` before the take's first write; every step is keyed by it and safe to repeat. The order: `nextTop`; wait for `status.nextTop`; the old top's `SharedLayer`, with no phase; one volume write (chain plus the old top, the next top as a pristine top, `nextTop` cleared, epoch +1) and the check of S22; the layer `Ready`; `sharedLayers` and its check; `SUCCESSFUL`. The take's deadline counts from the snapshot's creation and ends the take whether its last step was still waiting or failing; before the volume's write a deadline, a refusal or a failed create clears `nextTop` and marks the snapshot `FAILED`. After it the volume keeps its new chain, and nothing is undone: a deadline, a failed check of S22 or a cut that failed (S24) still marks the snapshot `FAILED` (5.2), and the old top stays in the chain as a hidden layer, made `Ready` and merged like any other. A `NextTopCreated` failure counts only at the generation of the ask |
| S34 | A layer object whose LV is still a top | the reference graph counts a volume's `top` and `nextTop` as references of the layer with that id, and the removal pass proposes only `Ready` layers, so the layer object a take creates before the volume's write never takes a live top's LV with it |
| S35 | A snapshot of an attached qcow2 volume before stage 6.3 | superseded in stage 6.3: a volume running on one node is taken online (5.2); one attached on two nodes is refused `FAIL_IN_USE` (S7); a cut over running volumes written on several nodes answers 501 (S24) |
| S36 | The top of a volume with none | a new volume gets no `spec.top` at create, as in phase 2, so one path serves new volumes and the ones phase 2 left; the first take freezes the volume's LV `<rd>_<n>` under a generated layer id, the layer naming the LV it has, so S4's "no rename after create" holds, and the next top is the first `bsl_<id>` of the volume |
| S37 | Who creates a restored volume | the REST call creates the restored `SharedVolume` itself, over the snapshot's layer and before any replica of the target is placed, so the volume controller finds it and creates none; it is labelled `blockstor.org/restored-from=<layer>` and owned by the target definition, so a rolled-back restore takes it along; a retry finds and checks again the volume it created, a volume of that name it did not create is answered `FAIL_IN_USE` and never deleted, and a refused check (S22) deletes only the restore's own volume, made by the same call or by an earlier try of the same restore, while no writer was granted it |
| S38 | The pools of a shared snapshot's nodes | each node a shared snapshot is listed on (S12) carries the space's qcow2 pool on that node, so a restore places its replicas in that pool and stays in the space (S10); a node with only a raw pool of the space is not listed |
| S39 | Deleting a snapshot a shared restore came from | the restore markers of the definitions restored from a shared snapshot are taken off without waiting for their replicas: what the restored volume needs is the layer, which S22 keeps, not the snapshot (C16) |
| S40 | Node lists on a shared snapshot | a shared snapshot is one copy on the LUN and its nodes are computed when read (S12), so a node list has nothing per node to act on: `s c --nodes` takes the snapshot of the whole space and says in its answer that the list was ignored; `s d --nodes` deletes the snapshot when the list names every node it is listed on and is refused with HTTP 400 otherwise, since hiding it on some nodes would mean storing a per-node state S12 does not have; the listing, the restore's node check and the delete's check read the same computed list, so a node that joined the space later lists and restores older snapshots and a fenced node does neither |
| S41 | Multi-snapshot entries of a shared qcow2 definition | each becomes a shared snapshot (S32) taken by the controller, with its node list ignored, and stays out of the suspend group of its siblings: the group's size counts only the entries that join it. A batch with a running qcow2 volume has no entries of other pools, or answers 501 (S24); its running qcow2 volumes, on one writer node, switch in one cut recorded on every shared entry (S44), so nothing goes on writing while the batch is cut |
| S42 | Where and when a shared clone is made (S11) | the internal snapshot `clone-<target>` is a shared snapshot; the call waits for its take as `s c` does, then restores the clone from its layers on the nodes of the source's replicas that the snapshot is listed on (S12), and deletes the snapshot once the clone is made. A take that has not ended within the wait answers `FAIL_IN_USE` and keeps the snapshot, which the retry reuses; a take that failed deletes it and answers the failure. A replay of a finished clone answers it complete and takes nothing again |
| S43 | A lost space's layers and snapshots (8.3) | a layer's finalizer goes without an `lvremove` once no node lists a device of it in `status.lostLeftovers`; snapshots of the space are on no node, their restores and clones refused with `StorageLost`, their deletes complete; the space's object and pool rows stay while anything names the space |
| S44 | How a cut reaches the writer (S24) | REST records the cut on the snapshots as `blockstor.org/shared-cut`; the take writes it as `SharedVolume.spec.cut {id, node, volumes, deadline}` with each volume's switch, and the writer reports `Resource.status.shared[].cut {id, result, message}`: fields of the volume's own record, of the class of `nextTop` and `members`, validated by CEL (qcow2 only, set only with a new top, 2 to 64 volumes). Rejected: the satellite reading the `Snapshot` objects to find the group, which would make the satellite read snapshots and the membership implicit, racing a snapshot delete; and an annotation on the volume, which has no CEL validation and is hard to version. The take clears the cut when it ends; the volume controller sweeps one past its deadline |

S16 and S18 are in section 21.

## 20. Open questions for the owner

None. The three questions of the first version were decided by the owner: rollback is not served (S11), raw clones are refused for now (S20), and the chain depth is a constant (S17).

## 21. Later

Designed, and moved out of this phase to keep its first step small. Each needs what this phase builds and nothing it changes.

- **Offline maintenance jobs (S16).** A temporary daemon on a node granted the volume by the normal attach write with `spec.merge` set, running a merge for a volume that is attached nowhere; any `make-available` cancels it. Without it, hidden layers of a volume that is never attached stay until it is.
- **Stream into a frozen layer.** For a hidden layer whose only direct dependant is a frozen layer when no volume that descends from it is attached: copies the hidden layer into the frozen one, which no reader can then have open. Needs the jobs above, and a refusal of new chains through the target for the job's duration, with its permission returned on every exit.
- **Automatic flatten.** A stream into the top with no base when a volume is deeper than the depth of S17, online or as a job. Until then, `ChainDeep` is a condition.
- **Trim of frozen layers (S18).** `qemu-img check` for the image's end, then `lvreduce`, only while no volume that holds the layer is attached and `releasing` is empty (phase 1's rule 2). Shares the path of phase 2's reclaim follow-up (its 13.4).
- **Group snapshots across nodes.** The suspend of S24 on every writer node of the group, each with the supervisor-kept deadline, and a group that fails as a whole when any deadline passes.
- **Raw clones as full copies (S20's alternative).** A maintenance job that holds a detached source and a new target on one node and copies with direct I/O; `make-available` of the source refused for the copy's duration, as oVirt's engine locks a disk during a copy. Revisit when the jobs exist for qcow2.
- **Intermediate commit on a shared segment.** Lifting S15's restriction to one volume, so that a layer that several volumes read through can be committed into. Every other attached volume that lists C has a daemon with H open and its L1 and L2 caches from before the commit, so switching it to H in place (`blockdev-reopen` of the layer above C) would read stale metadata, and its mapping of H would end before the clusters the commit appended. The recipe kept for that day: for each such volume, after the result is recorded, `lvchange --refresh` of H on its node, then `quit` and a revive of its daemon on the recorded graph (a pause of one daemon start, phase 2, 5.4), ordered by the controller so that those volumes' reports catch up; the same refresh before any node opens H after the commit; and the negative control in Z5, two VMs sharing C and H where the reopen variant must fail.
- **Offline commit** of a small layer into a large hidden base, cheaper than a stream of the base, once offline jobs exist.
