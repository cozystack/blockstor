# Declaring a storage pool's storage lost (`sp lost`)

Status: implemented for local pools and for marking a shared space. Of 4.2, the `BSQ-` device-mapper UUID of the consumer devices and the satellites' teardown of a lost space's mappings are implemented, and so is the release of the space's `SharedVolume` objects; the report of leftovers and the two adoption guards are not yet. It follows the shared-LUN pools (`docs/shared-lun.md`, `docs/shared-lun-qcow2.md`).

## 1. The problem

A pool whose backing storage is gone cannot have its volumes deleted. The stand lost the LUN of a shared space; it was recreated empty and the space, which is pinned to the PV UUIDs it recorded, correctly does not take the new one. A volume on it then could not be deleted by any door: linstor-csi's DeleteVolume answered "still in use", `r d` answered "the satellite has not confirmed yet that the storage is gone", and the satellite looped on "VG not found" and "no device on this node carries the PV". The only call that ended it was `node lost`, which also takes away everything else the node has.

The same holds for a local pool: a node that is up while its VG died (a failed disk, a wiped device) keeps the replicas of that pool in DELETING for good.

Every replica's deletion waits for its satellite to confirm that the storage is gone, and that confirmation needs the storage. This is the right rule for a node that is merely unreachable or a path that is merely broken. What is missing is the operator's statement that the storage is gone, after which the deletion no longer needs it.

## 2. What upstream LINSTOR does

Read in linstor-server v1.33.2:

- A satellite deletes a volume only after `lvs <vg>` answered. On a VG that does not exist `lvs` fails, is retried once with a fresh LVM configuration, and the satellite throws `StorageException` "Failed to query 'lvs' info" before any delete (`satellite/.../layer/storage/AbsStorageProvider.java:280`, `lvm/LvmProvider.java:594`, `lvm/utils/LvmUtils.java:347` and `706-721`, `lvm/utils/LvmCommands.java:114`).
- The controller keeps the resource with its DELETE flag until the satellite answered, "to prevent deleting database entries when the node is offline / did not clean up properly" (`controller/.../CtrlRscDeleteApiHelper.java:204-223`).
- `r d` has no force flag; its only parameter is `keep_tiebreaker` (`api/rest/v1/Resources.java:297-304`). `sp d` refuses a pool that still has volumes or snapshot volumes (`CtrlStorPoolApiCallHandler.java:364-408`) and takes no parameters (`StoragePools.java:331-337`).
- There is no lost call for a pool. `DELETE /v1/nodes/{node}/lost` (`Nodes.java:264-273`) refuses a node that is connected (`CtrlNodeLostApiCallHandler.java:165-175`) and removes the node's resources, snapshots and pools from the database without asking the satellite (`:202-230`).
- When the VG exists and the LV of a deleted volume does not, the satellite takes the delete as done: the volume is marked absent (`LvmProvider.java:209-211`) and "should be deleted but does not exist; no-op" (`AbsStorageProvider.java:433-452`). Upstream's working recovery for a lost local VG is therefore `vgcreate` of an empty VG with the old name. It does not work for a shared space here, which checks the VG's UUID (`VGMismatch`, `docs/shared-lun.md` 4.3), and it asks the operator to put storage on the host to delete records.

## 3. The call

**Decision: `DELETE /v1/nodes/{node}/storage-pools/{pool}/lost`.** It is shaped like upstream's `DELETE /v1/nodes/{node}/lost`: the same verb, the `lost` suffix on the object it declares, under the collection path upstream already uses for pools (`@Path("v1/nodes/{nodeName}/storage-pools")`, `{storPoolName}`). A call upstream may add later for the same purpose would most likely take this path. The path does not collide with `storage-pools/properties/info`, which has no pool segment. As with `node lost`, blockstor also accepts `POST` on the same path (`pkg/rest/node_lifecycle.go:73-75`).

The answer is LINSTOR's `ApiCallRc` list: a success entry naming the pool (or every pool of the space) and the replicas whose deletion it unblocks, or an error entry with the reason it was refused (section 4.4).

**CLI.** The upstream `linstor` client has no such command and cannot send it. Operators use the native CLI, `blockstor storage-pool lost <node> <pool>` (`blockstor sp lost`), or curl against the REST endpoint. The native CLI otherwise talks to the Kubernetes API directly (`docs/cli-design.md`); this command calls the REST endpoint instead, because the checks of section 4.4 need fresh reports from satellites and belong in one place. `docs/cli-parity-known-deltas.md` row 127 records it.

The native CLI reaches the endpoint in one of two ways:

- **By default, a port-forward.** It uses the kubeconfig and `--context` of every other command. It forwards a local port to the plain-HTTP port 3370 of a ready `blockstor-apiserver` pod. That port is bound to the pod's loopback. The pod is found by the label `app=blockstor-apiserver` in the controller's namespace (`BLOCKSTOR_NAMESPACE`, default `blockstor-system`). The operator needs `pods/portforward` in that namespace and nothing else.
- **With `--controllers` or `LS_CONTROLLERS`, the named apiserver, as the `linstor` client does.** With `--certfile`, `--keyfile` and `--cafile`, or `LS_USER_CERTIFICATE`, `LS_USER_KEY` and `LS_ROOT_CA`, it uses mutual TLS on port 3371.

**Upstream mapping.** The call is a conservative subset of what an upstream `sp lost` would most likely do: it marks the storage lost and unblocks the deletions that waited for it, and the end state after the last deletion is the one upstream's `node lost` leaves for a pool, the pool row gone (4.3). It never deletes a replica itself. If upstream adds the call with in-call deletions, blockstor's answer stays a correct, slower path to the same end state.

## 4. What the call does

### 4.1 One semantic: mark, then the normal deletions

The call marks the pool lost, or for a shared pool the whole space (4.2), and does nothing else to replicas. A local pool and a shared space mean the same thing once marked:

- the pool turns `Faulty` with a `StorageLost` condition; the placer skips it, and nothing is created, resized, attached or mapped on it again;
- the satellite treats the volumes of a lost pool as absent: it runs no storage operation on them (no `lvs`, `lvcreate`, `lvextend`, `lvremove`, `zfs`, wipe, and no read of the backing), keeps the DRBD volume detached, and takes a delete of such a volume as done, as upstream does for an LV that is not there (section 2). A live replica of a lost pool is not applied at all: it carries the condition `StorageLost` and waits for its deletion, with no retry;
- deletions then go through the normal path, `r d`, `rd d` or linstor-csi's DeleteVolume, and complete. A replica with volumes in a lost pool and in a working one deletes the working pool's volumes as usual;
- a snapshot's deletion, `s d` or linstor-csi's DeleteSnapshot, completes the same way: the satellite takes the snapshot volumes of a lost pool as absent and deletes those in working pools. Without it the pool row would never empty (4.3);
- a replica that is not being deleted is left as it is: the mark does not stop a consumer that runs over its DRBD peers. A later `r d` of a replica in use is refused by the normal in-use rule, as on any pool.

**Why the call does not delete or abandon replicas itself.** On a local pool the node is `ONLINE` (4.4), and its kernel still holds the DRBD resource. The normal two-phase delete downs it on the node, removes the satellite's finalizer only after the down, and lets every peer `del-peer` and `forget-peer` the departed node-id before the id is free. The controller's allocator keeps an id taken while any sibling still reports a connection to it (Bug 342, `internal/controller/resource_controller.go:2547-2659`): it is the union of the live siblings' own ids and the peer ids they still observe. A replica removed from the store in the call, as `node lost` removes a gone node's, takes its own id out of that union while its kernel resource is still up and its peers may already have forgotten it; the next replica of the definition can then be given the same id, connect to the old resource's peers or meet the old resource itself, and DRBD would treat two disks as one. `node lost` may do this only because the node is gone. A replica turned diskless in the call has the same problem for its disk's slot, and leaves a consumer that relies on peers no one has confirmed; it is not offered.

**Why a missing backing is not enough to delete records.** On a local node, "VG not found" is as ambiguous as on a SAN: an LVM filter or devices-file change, a disk not enumerated yet, an md array not assembled, a LUKS device closed, a zpool not imported, a directory not mounted. The mark is therefore a statement the operator makes, checked against fresh reports (4.4); it releases nothing by itself, and a deletion still needs the owner's call.

The node itself, its other pools and their replicas are not affected.

### 4.2 A shared pool

The loss belongs to the space, not to one node's pool row: every pool of the space sees the same LUN. Declaring any pool row of a space lost declares the space lost: `SharedSpace.spec.lost` gets the time, the requester and the pool the call named (section 4.6). Then, beyond 4.1:

- every pool of the space turns `Faulty` with `StorageLost`, and no volume of the space is attached anywhere again;
- each satellite tears down its local mappings of the space without LVM and without I/O on the LUN. A thick LV's device-mapper device gets the error table and is removed once it is closed, as the orphan kill does (`docs/shared-lun.md` D23). A qcow2 volume's daemon is stopped and its consumer's and VDUSE devices are torn down first, as for a fenced node (`docs/shared-lun-qcow2.md` 8.4), then the LV's device as above. The teardown of a qcow2 volume counts as done only once its consumer and VDUSE devices are gone and then its qsd supervisor record, its permit and its owner lock are purged, so no later pod revives it. The records go last: they are what names the VDUSE devices;
- leftovers are found by identity, not by name: a device-mapper device belongs to the space when its dm UUID is `LVM-` followed by the space's recorded VG UUID (the LV's UUID follows it), whatever its name. LVM writes both UUIDs into the dm UUID without their dashes, while `vgs` and `status.vgUUID` print them with dashes; every comparison removes the dashes first. A new VG with the old name has another UUID, and its devices are never taken for the lost space's, nor the other way round. Today's kill looks devices up by `vg.DMName(vg, lv)` (`pkg/sharedlun/vg/vg.go:474`); the lost space's teardown does not. The LV's UUID comes from its `SharedVolume` (`status.lvUUID`); for a volume whose object is gone, a device is the LV's only if its name is the LV's device-mapper name and its UUID carries the space's VG UUID. The teardown runs for a live replica as well as for one being deleted, and looks again every `attacher.Poll` while a device is still open; the orphan sweep (D23) skips a lost space;
- a qcow2 volume's consumer device (`bs-*`) has an empty dm UUID today, and its VDUSE device is not a device-mapper device at all, so neither is found by the LV's UUID; a VM paused on its errors keeps both open after the LV's device is gone, and a volume of the same name in a new space would meet them. This change gives the consumer device a dm UUID that carries its identity, `BSQ-<vguuid>-<lvuuid>` (both without dashes), set when the supervisor creates the device, and on a device that exists without one with `dmsetup rename --setuuid`. The prefix is chosen to match nothing that reads dm UUIDs: the PV resolver reads a device-mapper device only when its UUID starts with `mpath-` or `partN-mpath-` (`pkg/sharedlun/vg/devices.go:69`, `docs/shared-lun.md` D8), LVM claims only `LVM-`, and the host's udev rules for device-mapper key on `LVM-`, `mpath-`, `CRYPT-` and `part`; the LVM filter that rejects these devices goes by name (`hostdev.MapperPattern`) and is unchanged. `docs/shared-lun.md` D8, which says the UUID of these devices is empty, is updated with it. The supervisor then refuses to take over an existing `bs-*` device whose UUID names another LV, so a name collision is a refusal and not a shared device. The teardown counts `bs-*` devices by that UUID and VDUSE devices by the qsd supervisor's records of the space's volumes;
- the coordinator, if one runs, stops writing the space's metadata and reports `CoordinatorReady` false with reason `StorageLost`, and no member sends a reservation command to the LUN. The controller, which owns the finalizer of a `SharedVolume`, drops it for a deleted volume of the space without `lvremove` once no replica of its definition reports a mapping of it (a `status.shared` entry of the volume in a state other than `Inactive`), and looks again every 10 seconds while one does. The controller does it rather than the coordinator so that the release does not depend on a member being up to coordinate.

**A new LUN is a new space.** `vgUUID` is immutable and recorded PV UUIDs cannot be removed (`api/v1alpha1/sharedspace_types.go:480-481`), on purpose: they are what tells a stale or wrong LUN from the right one. Once the old pool rows are gone (4.3), `sp c` on each node with the old pool name and a new `shared_space` id adopts the new LUN; storage classes keep working, since they name the pool. Two guards make the adoption safe:

- a space whose `vgName` equals a lost space's is refused while any node still reports a device-mapper device with the lost space's VG UUID (an LV's device or a `BSQ-` consumer device), or a VDUSE device that its qsd records list for the lost space's volumes. Those devices carry the old LVs' and volumes' names, and a new space's would collide with them or be confused with them. The satellite reports them from its records before it purges them, so the guard cannot miss a device whose record went first;
- a re-initialised LU can be the same logical unit, with the reservation keys of the lost space still registered on it. On adoption the first coordinator reads the keys of the LU before anything registers and reports, per prefix (D43), the highest epoch of a blockstor-marked key it found. The controller, which alone writes `spec.members` (D51), sets each member's `keyEpoch` above it, and satellites register only after the controller recorded that scan, so no key the new space issues equals one the old space left behind. Marked keys of prefixes that are not members are cleared by the coordinator once the reservation is held, as keys the space did not issue. If a stale key is missed all the same (registered after the scan, or on a path the scan did not reach), its member's check fails as for any key held elsewhere: the satellite reports `RegistrationLost` (D44), the controller raises the epoch, and the member registers a new key.

The old `SharedSpace` object stays, marked lost, as the record of what was lost; the operator deletes it once no pool refers to it.

### 4.3 The end state

Once the last volume and the last snapshot volume of a lost pool are gone, the controller removes the pool row itself. This is the state upstream's `node lost` leaves for a pool (`CtrlNodeLostApiCallHandler.java:214-221` deletes the pools that no volume references), and the one `sp d` would reach. `sp d` of a lost pool with volumes left is refused as for any pool. A pool of the same name can then be created again on the node.

The deletion of a replica wakes its pool's check at once. A snapshot object does not name the pool, so a pool whose last content was a snapshot volume is removed by the controller's periodic recheck, within 30 seconds.

### 4.4 When it is refused

A VG that one node cannot see may be a path that is broken on that node; one that no node can see may be a SAN fabric that is down. Neither is evidence that the storage is gone. The call checks first, against reports taken after it arrived, and refuses unless all of these hold:

- **Local pool.** The node's satellite is `ONLINE`; a node that is not may come back with its storage, and `node lost` is the call for a node that is gone. Its probe reports that the backing (the VG, the thin pool, the zpool or the directory) does not exist, and also that nothing of it is still active on the node: no DRBD volume of the pool on the node has a disk state other than `Diskless` or `Failed` (a disk still attached is a disk still there), no device-mapper device of the VG and no zvol of the zpool exists.
- **Shared pool.** Every `ONLINE` member of the space reports, in its probe, that it sees no VG with the space's recorded `vgUUID`. A member that sees it refuses the call, and the answer names the node. A member that is not `ONLINE` and not fenced refuses the call too if its last report shows a mapping of the space: it may still write. The answer names the node and the way out: `node lost` for a node that is gone, or the `node.kubernetes.io/out-of-service` taint on a node that is powered off (`docs/shared-lun.md` 9.2), after which the member is fenced and no longer counts. A read of a PV label that hangs (`ProbeWait`, `docs/shared-lun.md` D8), and a device the resolver only remembers without a label read in this probe, count as present or unknown, and refuse.

A VG with the old name and a different UUID counts as absent for a shared space and as present for a local pool, as it does everywhere else. A pool that is already lost answers success with an info entry (4.5).

**The probe.** A satellite reports a pool's backing on its own schedule, and `status.poolMissing` carries no time, so a report cannot be told apart from one made before the call. The handler therefore asks for a probe: it writes a fresh random token into the annotation `blockstor.org/probe-requested` of each `StoragePool` it needs a report from (the named pool, or every pool of the space on an `ONLINE` node). The satellite's pool reconciler sees the annotation change and probes at once, past every cache: for a local pool `vgs`, `zpool list` or `stat` of the backing, its device-mapper devices and zvols, and the disk states of its DRBD volumes; for a shared pool a fresh label read of every candidate device through the resolver, with no remembered device taken as an answer. It writes `status.probe`: `{token, observedAt, backingPresent, active, vgUUID}`. The handler waits until every `status.probe.token` equals its token, bounded by 30 s, and decides on those reports only. A token, not a time, matches the answer to the request, so the clocks of the nodes play no part; `observedAt` is for the answer and the Event. A pool whose report does not arrive in time refuses the call and is named.

### 4.5 Properties

- **Irreversible.** The mark has no undo; the pool row goes once it is empty and is created again. A storage that comes back after the call (a fabric that recovers) is not used: taking it back means adopting it as a new space or a new pool and restoring the data from it by hand.
- **Idempotent.** A second call on a lost pool, or on another pool of a lost space, changes nothing and answers success with an info entry.
- **Audited.** The call emits a Warning Event `StorageLost` on each affected pool, naming the requester and the probe reports it decided on, and the controller logs the same. The mark in spec keeps the time and the requester.
  - Over mutual TLS the requester is the CN of the client certificate.
  - Without a client certificate the requester is the connection's address. The CLI adds a hint, sent in the `X-Blockstor-Requester-Hint` header, naming the port-forward and the kubeconfig user. The apiserver records the hint marked "client-supplied, unverified". The authoritative identity of a port-forwarded call is the kube-apiserver audit log entry of the `pods/portforward` request.
- **In use.** The mark does not touch a local replica in use; its later `r d` is refused by the normal in-use rule (4.1). A shared volume whose device is still open, as by a VM paused on its I/O errors, gets the error table at once and is removed when the consumer closes it; its replica's deletion waits for that, as an unmake does (`docs/shared-lun.md` D54). The consumer is not killed: a VM on a lost space has to be stopped.

### 4.6 The record

`StoragePool.spec.lost` and `SharedSpace.spec.lost` are written only by the REST handler of this call, after its checks. They are not an interface: nothing else sets them, and an operator does not patch them. Two things hold that:

- a CEL rule on each kind refuses to clear or change the field once set, so the decision survives any rewrite of the object, including the handler's own retries;
- a CRD's CEL rule cannot see who writes, and other components hold `update` on these kinds (the satellite's role updates `storagepools` for its finalizer, `config/rbac/satellite_role.yaml`), so RBAC alone does not limit the writer. A `ValidatingAdmissionPolicy` shipped with blockstor therefore admits a change of `spec.lost` (from absent to set) only from the apiserver's service account, read from `request.userInfo`, and refuses it from anyone else, a cluster administrator included. An administrator who removes the policy skips every check of 4.4; `docs/usage.md` says so.

Satellites, the coordinator and the placer read the field; the controller copies the space's mark into the conditions of its pools. A satellite removes its finalizer from a lost pool's row without probing the backing, so the row's removal (4.3) never waits for the storage.

## 5. Alternatives

| Alternative | Why not |
|---|---|
| A field the operator sets with `kubectl patch` (`SharedSpace.spec.storageLost`) | No check can stand between the operator and the effect: a patch is accepted before any satellite has looked. It is also invisible to the LINSTOR surface that operators and linstor-csi use, and covers shared spaces only. The call of this document writes such a field, but only after its checks |
| Deleting or abandoning the pool's replicas in the call, as `node lost` does | The node is `ONLINE` and its kernel still holds the DRBD resources: the node-id would be freed while it is in use (4.1). A missing backing is also not evidence enough to drop records (4.1) |
| Turning in-use replicas diskless in the call | Same node-id and slot problem, and a consumer left on peers no one has confirmed |
| `r d --force` (or `rd d --force`) | A decision per volume instead of a statement about the storage: it would be used for a path that is broken, on one volume at a time, and it skips the check that the storage is really gone. Upstream has no such flag |
| Lost after a timeout, when no node has seen the VG for N minutes | A SAN fabric that is down looks the same as a LUN that is gone. An automatic decision would delete the records of every volume of a space during an outage |
| Re-pointing a space at a new LUN by resetting `vgUUID` | Breaks the identity check that refuses a stale or wrong LUN (`VGMismatch`), and gains nothing over a new space under the old pool name |
| `vgcreate` an empty VG with the old name (upstream's recovery) | Works for local pools only, puts storage on the host to delete records, and leaves the operator to know that a missing LV counts as deleted |
| `node lost` | Removes the node with every replica and pool it has, DRBD included, for the loss of one pool |
