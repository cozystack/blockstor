---
title: "Nodes, failures and removal"
linkTitle: "Nodes, failures and removal"
weight: 40
description: "Attachments, node loss and fencing, persistent reservations, removing a shared space, and a LUN that is gone."
---

## What you see

```sh
linstor resource list
linstor volume list
kubectl get sharedspaces
kubectl get sharedvolumes
```

A volume has one row in `linstor resource list` per node that attached it at some point. Rows of nodes that do not have the volume mapped carry `INACTIVE`. The state is `Created`, as for any storage-only resource, and the usage column shows `InUse` while the device is open. `linstor volume list` shows the device path on an attached node: `/dev/<vg>/<resource>_00000` for a thick volume, `/dev/mapper/bs-<resource>_00000` for a qcow2 volume.

`kubectl get sharedvolumes` shows each volume's space, definition, format, attach epoch and phase.

## Attaching and detaching

- An attach on another node never takes the volume from the node that has it. The new node is added beside it, and a node lets go only on its own detach (`resource unmake-available`, `resource deactivate`) or delete. While the old node has the device open, the attach on the new node is refused with `FAIL_IN_USE`, unless it is the second consumer of a `ReadWriteMany` volume, a live migration. At most two nodes have a volume attached at once; a third is refused with `FAIL_EXISTS_LIVE_MIGRATE`.
- `resource unmake-available` is accepted while the device is still open on that node. The node unmaps the volume once its consumer has closed it.
- A node outside the space is refused with `FAIL_INVLD_STOR_POOL_NAME`.
- Resize waits until every node with the volume attached has refreshed its mapping. A qcow2 volume is not resized while two nodes are attached.
- The LV is removed when the resource definition is deleted, on a truncate (linstor-csi's DeleteVolume), or when the last replica is deleted with `linstor resource delete`. Deleting one of several replicas, `node lost` and eviction never remove it.
- `resource toggle-disk` and diskless replicas are refused: a replica in a shared pool is an attachment of the space's single copy, with no disk of its own.

## When a node is lost

A node that is not `ONLINE` and still has a volume attached blocks every attach of that volume elsewhere, until it comes back and lets go, or until there is evidence that it is down. Two statements count as evidence:

- the `node.kubernetes.io/out-of-service` taint on its Kubernetes Node, set by medik8s Self Node Remediation or Fence Agents Remediation with the `OutOfServiceTaint` strategy, or by hand;
- `linstor node lost <node>` or `node delete --force`.

Deleting the Kubernetes Node is not evidence. blockstor makes no fencing decision of its own: what the evidence does depends on whether the LUN supports SCSI-3 persistent reservations.

- **With reservations** (state `Enabled`): blockstor preempts every key of the node on the LUN, and from then on the storage rejects the node's writes, also through a mapping it still has. Only then is the volume attached elsewhere. Until then the node's pools show "being fenced".
- **Without reservations** (`Unsupported`, `Enabling`, or `Disabled`): the evidence is trusted as given, and the volume is released at once. Nothing in the storage stops the node. Set the taint, or run `node lost`, only after the node is powered off: a node that is only cut off keeps writing to the LUN, and two writers corrupt the volume. On a qcow2 volume such a write can corrupt the image beyond what `qemu-img check` repairs. The pools of such a space show a Warning saying so.

A node that comes back after a fence wipes what it still maps, registers again under a new key, and is admitted again once it is `ONLINE`, its evidence is gone and no volume names it. A VM that paused on the I/O errors has to be restarted.

## Persistent reservations

blockstor probes the LUN when the space is created, read-only, and shows the outcome:

```sh
kubectl get sharedspaces          # columns RESERVATIONS and PERSISTENT
```

| State | Meaning |
|---|---|
| `Enabling` | the LUN supports reservations; the nodes register their keys and the coordinator takes the reservation. Behaves as a space without reservations until then |
| `Enabled` | every node writes through its own registered key; a node declared down is fenced in the storage |
| `Unsupported` | the LUN cannot be fenced: it does not answer reservation commands, lacks the reservation type blockstor needs, does not persist reservations through a power loss, or the volume group spans more than one device. Probed again 10 minutes later, or when another node becomes the coordinator |
| `Disabled` | switched off with `spec.reservations: Disabled` |

On an `Enabled` space a volume is attached only on a node whose key is registered. A node that cannot register shows a Warning on its pool with the reason and cannot attach: a target that refuses persistence through power loss (`NoPersistence`), which on the coordinator's node makes the whole space `Unsupported`, or two node names whose keys collide (`KeyCollision`). On a multipathed LUN each node registers its key on every live path and adds it to a path that comes back. A node whose multipath configuration cannot be checked, or where multipathd manages keys, takes no part and says why in its pool's Warning; when no member can take part, the space is `Unsupported`.

`linstor storage-pool list` shows `Warning` in the State column, with the text, for every pool of a space that is not `Enabled`, whose target does not persist reservations, whose node is being fenced or is fenced, or whose node cannot register or check its key.

Switch reservations off for a target whose implementation misbehaves:

```sh
kubectl patch sharedspace san-a --type merge -p '{"spec":{"reservations":"Disabled"}}'
```

This clears the reservation and every registration. Fences already recorded stay in force. Setting `Auto` again probes at once. A space that read `Enabled` by mistake stays enforced, and every node without a registered key is refused; the only way out is `Disabled` and then `Auto`.

### How long a fence takes

A fence on a single path waits for the target drain: 30 seconds by default, because some targets, LIO among them, answer the preempt before they finished the node's writes already in their backstore. On a target whose backstore can hold a write longer, raise it per space:

```sh
kubectl patch sharedspace san-a --type merge -p '{"spec":{"targetDrainSeconds":120}}'
```

A fence of a node on a multipath map also waits for a path register that may still be on its way: how long a command can stay queued on the node's paths (iSCSI `recovery_tmo` and the error handler's timeouts, or the FC and SRP port's `fast_io_fail_tmo` or `dev_loss_tmo`), plus 15 seconds, at least 45 seconds. With iSCSI's default `replacement_timeout` of 120 seconds that is a little over three minutes; lower `replacement_timeout` on multipathed nodes if fences must complete sooner. A node that reported no bound is waited for 200 seconds. While a fence waits, the node's entry in the space's status says `Fenced` with `settling: true`.

### Events and metrics

- Warning Events on the `SharedSpace`: `NodeFenced` on every completed fence, `ReservationLost` when the reservation was found gone and taken again. The space is cluster-scoped, so its Events are in namespace `default`: `kubectl get events -n default --field-selector involvedObject.name=san-a`.
- `blockstor_shared_space_reservations{space,state}` is 1 for the current state. Alert on `blockstor_shared_space_reservations{state="Enabling"} == 1` for longer than a few minutes: in that state taints are trusted as given.
- `blockstor_shared_space_node_fenced{space,node}`, `blockstor_shared_space_node_fence_settling{space,node}`, and `blockstor_shared_space_node_check_failing{space,node}`, which is 1 while a node's registration checks reach no decision and 2 once the node gets no new volume. Alert on it above 0 for a few minutes.

A target that loses its reservation state (a target bug, a replaced or restored target) is taken again at once, but every node then registers again, and each first stops every volume of the space it has attached.

## Removing a space

Deleting the last pool of a space ends the space, as in LINSTOR:

```sh
linstor storage-pool delete worker-1 san
linstor storage-pool delete worker-2 san
linstor storage-pool delete worker-3 san
```

The volume group on the LUN is left as it is: no `vgremove`, no wipe. blockstor removes only what it made for the space: each node's reservation key, the reservation, the coordinator Lease, the metadata copies under `/var/lib/blockstor/shared/<space>/` and the node property. The delete of the last pool is refused with `FAIL_IN_USE` while a volume or a snapshot layer of the space is left.

A node that is offline is waited for up to 10 minutes. What it keeps is then named in a Warning Event `TeardownLeftBehind` on the `SharedSpace`, and its copies are removed when it comes back. The space's condition `Teardown` shows what it waits for. Keys left on the LUN restrict nobody's I/O once the reservation is released; outside blockstor `sg_persist` removes them.

`kubectl delete sharedspace` of a space that still has pools is held until the last pool is gone. The same volume group can be registered again afterwards with `blockstor storage-pool create shared-lvm`, under the old space id or a new one.

## A LUN that is gone

When the LUN is gone for good, deleted on the array or failed, the volumes of the space cannot be deleted, because every delete waits for the storage to answer. Declare the storage lost with `blockstor storage-pool lost` on any pool of the space; it marks the whole space lost. See [Declaring a pool's storage lost](../../operations/#declaring-a-pools-storage-lost) for the command and its checks. What is specific to a shared space:

- The call is refused while any online member still sees the volume group, and while a member that is not `ONLINE` and not fenced may still map a volume. Set the out-of-service taint on such a node, or run `node lost`, once it is powered off.
- Every node tears down its mappings of the space without LVM and without I/O on the LUN. A VM on a lost space has to be stopped: its device is removed only once it is closed.
- The snapshots of the space are on the LUN too. They are listed on no node, and a restore or a clone from them is refused with the reason `StorageLost`. Delete them as usual.
- A new LUN is a new space. Once the old pool rows are gone, register the pools again with the old pool names and a new space id, and create the StorageClass again with the new id. A new space on a volume group with the old name is refused while a node still holds devices of the lost space.
