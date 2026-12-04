# Declaring a storage pool's storage lost (`sp lost`)

Status: design, not implemented. It follows the shared-LUN pools (`docs/shared-lun.md`, `docs/shared-lun-qcow2.md`) and lands as its own change after them.

## 1. The problem

A pool whose backing storage is gone cannot have its volumes deleted. The stand lost the LUN of a shared space; it was recreated empty and the space, which is pinned to the PV UUIDs it recorded, correctly does not take the new one. A volume on it then could not be deleted by any door: linstor-csi's DeleteVolume answered "still in use", `r d` answered "the satellite has not confirmed yet that the storage is gone", and the satellite looped on "VG not found" and "no device on this node carries the PV". The only call that ended it was `node lost`, which also takes away everything else the node has.

The same holds for a local pool: a node that is up while its VG died (a failed disk, a wiped device) keeps the replicas of that pool in DELETING for good.

Every replica's deletion waits for its satellite to confirm that the storage is gone, and that confirmation needs the storage. This is the right rule for a node that is merely unreachable or a path that is merely broken. What is missing is the operator's statement that the storage is gone, after which nothing waits for it.

## 2. What upstream LINSTOR does

Read in linstor-server v1.33.2:

- A satellite deletes a volume only after `lvs <vg>` answered. On a VG that does not exist `lvs` fails, is retried once with a fresh LVM configuration, and the satellite throws `StorageException` "Failed to query 'lvs' info" before any delete (`satellite/.../layer/storage/AbsStorageProvider.java:280`, `lvm/LvmProvider.java:594`, `lvm/utils/LvmUtils.java:347` and `706-721`, `lvm/utils/LvmCommands.java:114`).
- The controller keeps the resource with its DELETE flag until the satellite answered, "to prevent deleting database entries when the node is offline / did not clean up properly" (`controller/.../CtrlRscDeleteApiHelper.java:204-223`).
- `r d` has no force flag; its only parameter is `keep_tiebreaker` (`api/rest/v1/Resources.java:297-304`). `sp d` refuses a pool that still has volumes or snapshot volumes (`CtrlStorPoolApiCallHandler.java:364-408`) and takes no parameters (`StoragePools.java:331-337`).
- There is no lost call for a pool. `DELETE /v1/nodes/{node}/lost` (`Nodes.java:264-273`) refuses a node that is connected (`CtrlNodeLostApiCallHandler.java:165-175`) and removes the node's resources, snapshots and pools from the database without asking the satellite (`:202-230`).
- When the VG exists and the LV of a deleted volume does not, the satellite takes the delete as done: the volume is marked absent (`LvmProvider.java:209-211`) and "should be deleted but does not exist; no-op" (`AbsStorageProvider.java:433-452`). Upstream's working recovery for a lost local VG is therefore `vgcreate` of an empty VG with the old name. It does not work for a shared space here, which checks the VG's UUID (`VGMismatch`, `docs/shared-lun.md` 4.3), and it asks the operator to put storage on the host to delete records.

## 3. The call

**Decision: `DELETE /v1/nodes/{node}/storage-pools/{pool}/lost`.** It is shaped like upstream's `DELETE /v1/nodes/{node}/lost`: the same verb, the `lost` suffix on the object it declares, under the collection path upstream already uses for pools (`@Path("v1/nodes/{nodeName}/storage-pools")`, `{storPoolName}`). A call upstream may add later for the same purpose would most likely take this path, and the handler then answers it unchanged. The path does not collide with `storage-pools/properties/info`, which has no pool segment. As with `node lost`, blockstor also accepts `POST` on the same path (`pkg/rest/node_lifecycle.go:73-75`).

The answer is LINSTOR's `ApiCallRc` list: a success entry naming the pool (or every pool of the space) and the replicas whose deletion it unblocked, or an error entry with the reason it was refused (section 4.3).

**CLI.** The upstream `linstor` client has no such command and cannot send it. Operators use the native CLI, `blockstor storage-pool lost <node> <pool>` (`blockstor sp lost`), or curl against the REST endpoint. The native CLI otherwise talks to the Kubernetes API directly (`docs/cli-design.md`); this command calls the REST endpoint instead, because the checks of section 4.3 need fresh reports from satellites and belong in one place. `docs/cli-parity-known-deltas.md` gets a row for it (`MISSING_FEATURE` upstream: no client command).

## 4. What the call does

### 4.1 A local pool

The pool is marked lost: `StoragePool.spec.lost` gets the time and the requester (section 4.5). The pool turns `Faulty` with a `StorageLost` condition, the placer skips it, and `sp c` of the same name on the node is refused until `sp d` removed it.

Then, in the one call:

- every replica on the node whose volumes are all in the pool and that is not in use is deleted from the store, as `node lost` deletes a node's replicas (`pkg/store/cascade.go`). Its DRBD peers stay and are told to drop the connection by the normal resource-delete path; the satellite of the node takes the DRBD resource down and deletes no volume in a lost pool, since it reads the pool's mark;
- a replica that is in use is turned diskless instead, when it has a diskful peer that is `UpToDate`: with `on-io-error detach` its disk is already detached and the consumer runs over that peer, so the device stays and only the record of its disk goes. The answer names it. A replica in use without such a peer refuses the whole call (4.3): the consumer must be stopped first;
- a replica with volumes in this pool and in another pool is deleted through the normal path: the satellite deletes the volumes of the other pool and skips those of the lost one;
- the snapshot volumes of the node in the pool are deleted from the store;
- a replica that is the last diskful one of its definition is deleted all the same; the answer says that its data is gone, as it was before the call.

Nothing on the node's storage is touched: no `lvremove`, no `zfs destroy`, no wipe. Volumes in other pools of the node, and the node itself, are not affected.

### 4.2 A shared pool

The loss belongs to the space, not to one node's pool row: every pool of the space sees the same LUN. Declaring any pool row of a space lost declares the space lost. `SharedSpace.spec.lost` gets the time, the requester and the pool the call named (section 4.5). Then:

- every pool of the space turns `Faulty` with `StorageLost`; the placer skips them, and no volume of the space is attached anywhere again;
- each satellite tears down its local mappings of the space without LVM and without I/O on the LUN: a thick LV's device-mapper device gets the error table and is removed once it is closed, as the orphan kill does (`docs/shared-lun.md` D23); for a qcow2 volume the daemon is stopped and the consumer's and the VDUSE devices are torn down first, as for a fenced node (`docs/shared-lun-qcow2.md` 8.4), then the LV's device as above;
- the coordinator, if one runs, stops writing the space's metadata, and drops the finalizers of the space's `SharedVolume` objects without `lvremove` once no node reports a mapping of them;
- a replica's deletion then completes through the normal path: the satellite's release needs no LVM call on a lost space, so DeleteVolume, `r d` and `rd d` end as they would on a working space;
- once no replica uses them, the pools are removed with `sp d` on each node. No replica is deleted by the call itself: the data of every replica of the space is gone, and which definitions to delete is the owner's decision (linstor-csi's DeleteVolume, the operator).

A new LUN is a new space. `vgUUID` is immutable and recorded PV UUIDs cannot be removed (`api/v1alpha1/sharedspace_types.go:480-481`), on purpose: they are what tells a stale or wrong LUN from the right one. After `sp d` of the old pools, `sp c` on each node with the old pool name and a new `shared_space` id adopts the new LUN; storage classes keep working, since they name the pool. The old `SharedSpace` object is deleted by the operator once no pool refers to it.

### 4.3 When it is refused

A VG that one node cannot see may be a path that is broken on that node; one that no node can see may be a SAN fabric that is down. Neither is evidence that the storage is gone, and a call that is wrong here deletes the records of data that still exists. So the call checks first, against reports taken after it arrived:

- **Local pool:** the node's satellite must be `ONLINE` and report, in a probe made after the call, that the pool's backing (the VG, the thin pool, the zpool or the directory) does not exist. The handler asks for a probe and waits for it, bounded (30 s); a satellite that does not answer, or one that is not `ONLINE`, refuses the call: a node that is down may come back with its storage, and `node lost` is the call for a node that is gone.
- **Local pool, a replica in use:** a replica of the pool on the node that is in use and has no diskful peer reported `UpToDate` refuses the call, and the answer names the resource. Turning it diskless would leave its consumer with no data under it; the consumer must be stopped first, and the call made again.
- **Shared pool:** every `ONLINE` member of the space must report, in a probe made after the call, that it sees no VG with the space's recorded `vgUUID`. One that sees it refuses the call, and the answer names the node. Members that are not `ONLINE` do not count; they hold no new mapping, since the space is lost for every attach.
- A pool that is already lost answers success with an info entry (4.4).

**The probe.** A satellite reports a pool's backing on its own schedule, and `status.poolMissing` carries no time, so a report cannot be told apart from one made before the call. The handler therefore asks for a probe: it writes a fresh random token into the annotation `blockstor.org/probe-requested` of each `StoragePool` it needs a report from (the named pool, or every pool of the space on an `ONLINE` node). The satellite's pool reconciler sees the annotation change, probes the backing at once (`vgs`, `zpool list` or `stat` for a local pool; the PV labels and the VG's UUID through the space's device filter for a shared one) and writes `status.probe`: `{token, observedAt, backingPresent, vgUUID}`. The handler waits until every `status.probe.token` equals its token, bounded by 30 s, and decides on those reports only. A token, not a time, matches the answer to the request, so the clocks of the nodes play no part; `observedAt` is for the answer and the Event. A pool whose report does not arrive in time refuses the call and is named.

A VG with the old name and a different UUID counts as absent for a shared space and as present for a local pool, as it does everywhere else.

### 4.4 Properties

- **Irreversible.** The mark has no undo; the pool is removed and created again. A storage that comes back after the call (a fabric that recovers) is not used: its records are gone, and taking it back means adopting it as a new space or a new pool and restoring the data from it by hand.
- **Idempotent.** A second call on a lost pool, or on another pool of a lost space, changes nothing and answers success with an info entry.
- **Audited.** The call emits a Warning Event `StorageLost` on each affected pool, naming the requester, the probe reports it decided on, and the replicas it deleted or made diskless, and the controller logs the same. The mark in spec keeps the time and the requester.
- **In use.** A shared volume whose device is still open, as by a VM paused on its I/O errors, gets the error table at once and is removed when the consumer closes it; the replica's deletion waits for that, as an unmake does (`docs/shared-lun.md` D54). The consumer is not killed: a VM on a lost space has to be stopped. A local replica in use turns diskless when an `UpToDate` diskful peer serves it, and refuses the call otherwise (4.1, 4.3).

### 4.5 The record

`StoragePool.spec.lost` and `SharedSpace.spec.lost` are written only by the REST handler of this call, after its checks. They are not an interface: nothing else sets them, and an operator does not patch them. Two things hold that:

- a CEL rule on each kind refuses to clear or change the field once set, so the decision survives any rewrite of the object, including the handler's own retries;
- a CRD's CEL rule cannot see who writes, and other components hold `update` on these kinds (the satellite's role updates `storagepools` for its finalizer, `config/rbac/satellite_role.yaml`), so RBAC alone does not limit the writer. A `ValidatingAdmissionPolicy` shipped with blockstor therefore admits a change of `spec.lost` (from absent to set) only from the apiserver's service account, read from `request.userInfo`, and refuses it from anyone else, a cluster administrator included. An administrator who removes the policy skips every check of 4.3; `docs/usage.md` says so.

Satellites, the coordinator and the placer read the field; the controller copies the space's mark into the conditions of its pools.

## 5. Alternatives

| Alternative | Why not |
|---|---|
| A field the operator sets with `kubectl patch` (`SharedSpace.spec.storageLost`) | No check can stand between the operator and the effect: a patch is accepted before any satellite has looked. It is also invisible to the LINSTOR surface that operators and linstor-csi use, and covers shared spaces only. The call of this document writes such a field, but only after its checks |
| `r d --force` (or `rd d --force`) | A decision per volume instead of a statement about the storage: it would be used for a path that is broken, on one volume at a time, and it skips the check that the storage is really gone. Upstream has no such flag |
| Lost after a timeout, when no node has seen the VG for N minutes | A SAN fabric that is down looks the same as a LUN that is gone. An automatic decision would delete the records of every volume of a space during an outage |
| Re-pointing a space at a new LUN by resetting `vgUUID` | Breaks the identity check that refuses a stale or wrong LUN (`VGMismatch`), and gains nothing over a new space under the old pool name |
| `vgcreate` an empty VG with the old name (upstream's recovery) | Works for local pools only, puts storage on the host to delete records, and leaves the operator to know that a missing LV counts as deleted |
| `node lost` | Removes the node with every replica and pool it has, DRBD included, for the loss of one pool |
