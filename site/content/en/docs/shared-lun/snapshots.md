---
title: "Snapshots and clones"
linkTitle: "Snapshots and clones"
weight: 30
description: "Snapshots, restores and clones of qcow2 volumes on a shared LUN, and what raw pools offer instead."
---

Volumes of a `SHARED_LVM_QCOW2` pool have snapshots, restores and clones. A snapshot freezes the volume's current qcow2 image and puts a new, empty image over it, so a volume becomes a chain of layers, one LV each. A snapshot costs one small LV and two metadata writes whatever the size of the volume, and it is taken while the volume is attached and written. A restore or a clone is a new volume whose first image is an empty layer over the snapshot's layer: no data is copied, and the new volume can be attached on any node of the space.

Volumes of a `SHARED_LVM` pool have no snapshots and no clones, as on a local thick LVM pool.

## Through CSI and KubeVirt

linstor-csi needs nothing new. Create a VolumeSnapshotClass for the driver, with no parameters:

```yaml
apiVersion: snapshot.storage.k8s.io/v1
kind: VolumeSnapshotClass
metadata:
  name: blockstor-snapshots
driver: linstor.csi.linbit.com
deletionPolicy: Delete
```

Then `VolumeSnapshot`, a PVC from a snapshot, a PVC cloned from a PVC, KubeVirt's `VirtualMachineSnapshot`, `VirtualMachineRestore` and `VirtualMachineClone`, and CDI's `snapshot` and `csi-clone` clone strategies work on a qcow2 StorageClass. Set `allowVolumeExpansion: true` on the class, so that CDI restores and clones into larger PVCs instead of falling back to a host-assisted copy. linstor-csi's remote snapshot types (S3, LINSTOR) are refused, as for every pool.

## With the `linstor` client or the `blockstor` CLI

The commands are the same as for other pools:

```sh
blockstor snapshot create vm-a daily-1
blockstor snapshot list
blockstor snapshot resource restore \
    --from-resource vm-a --from-snapshot daily-1 --to-resource vm-b
blockstor resource-definition clone vm-a vm-c
blockstor snapshot delete vm-a daily-1
```

`linstor snapshot create`, `linstor snapshot resource restore`, `linstor resource-definition clone` and `linstor snapshot delete` do the same through the REST API. The `blockstor` CLI writes the objects described below and waits for the snapshot to be taken, as the REST API does.

What differs from other pools:

- A snapshot is listed on every node of the space that is not fenced, not on the nodes of the volume's replicas. A restore can run on any of them, also while the volume's own node is down.
- `snapshot create --nodes` is ignored, and the answer says so. `snapshot delete --nodes` deletes the snapshot only when the list names every node it is listed on; any other list is refused with "delete it without --nodes".
- A restore goes into the same pool. A restore, or a replica of a restored volume, in another pool, or in a pool of another kind or space, is refused with `FAIL_INVLD_STOR_POOL_NAME`: the layer lives on this LUN.
- A clone deletes its internal snapshot `clone-<target>` once it is complete. The source can be deleted while its clones live.
- A snapshot can be deleted while a restore from it runs. A restore that has not written its volume yet fails; one that has keeps the layer.
- Snapshots do not keep a node or a pool from being deleted: a shared snapshot has no copy on a node.
- In-place rollback answers 501, as for every pool.

## With kubectl

The objects are the API. The REST API and the `blockstor` CLI write them, and the controllers do the rest, so an object written with `kubectl` gets the same checks. A snapshot is a `Snapshot` named `<resource>.<snapshot>`:

```yaml
apiVersion: blockstor.org/v1alpha1
kind: Snapshot
metadata:
  name: vm-a.daily-1
spec:
  resourceDefinitionName: vm-a
  snapshotName: daily-1
```

The controller fills in the volume definitions and takes the snapshot. Its outcome is the condition `SnapshotComplete`. A refusal before the take has the condition false with one of these reasons, and the message the REST API would answer:

| Reason | Why | REST answer |
|---|---|---|
| `InUse` | a volume is attached on two nodes, has a chain change pending, or is at a full chain that a merge can still shorten. It passes later | 409 `FAIL_IN_USE` |
| `ChainSealed` | the chain is full and every layer of it is named by a snapshot. Delete snapshots of the volume | 400 `FAIL_SNAPSHOTS_NOT_SUPPORTED` |
| `GroupAcrossNodes` | a group of running volumes written on several nodes | 501 |
| `NotSupported` | the volume is in a `SHARED_LVM` pool | 400 `FAIL_SNAPSHOTS_NOT_SUPPORTED` |
| `MixedBatch` | a group written with `groupID` mixes qcow2 shared volumes with volumes of other pools | 501 |
| `Aborted` | the take failed after it started | 500 |

A restored volume is declared on its volume definition with the property `BlockstorRestoreFromSnapshot: <resource>:<snapshot>`:

```yaml
apiVersion: blockstor.org/v1alpha1
kind: ResourceDefinition
metadata:
  name: vm-b
spec:
  volumeDefinitions:
  - volumeNumber: 0
    sizeKib: 10485760
    props:
      BlockstorRestoreFromSnapshot: vm-a:daily-1
```

The controller creates the volume over the snapshot's layer and reports on the definition in the condition `SharedVolumesRestored`: `True` once every volume is restored, false with reason `Waiting` while the snapshot is being taken, and false with reason `Refused` and the reason in its message otherwise. A refused restore is tried again every 10 seconds. Once restored, the controller removes the property, and the definition is an ordinary one. Then create its replica in a pool of the same space, as for any volume. A clone written this way is a snapshot and a restore from it; delete the snapshot afterwards yourself.

## Group snapshots

A group snapshot (`/v1/actions/snapshot/multi`, a CSI VolumeGroupSnapshot) is taken as one cut when every running volume of the group is written on the same node; volumes attached nowhere can join any group. The node suspends the volumes' devices for the switch, for at most 10 seconds, and the snapshot fails if the switch does not finish in that time. A group of running volumes written on several nodes answers 501, and so does a request that mixes a running qcow2 volume with volumes of other pools. A group is all or nothing: if one snapshot of it fails, they all fail.

Snapshots are crash-consistent: blockstor freezes no filesystem. KubeVirt freezes the guest's filesystems through the guest agent before it asks for the snapshot.

## Deleting snapshots and volumes

Snapshots and volumes are deleted independently and in any order. A deleted snapshot is gone from the API at once. A layer that something still needs, a newer layer or a restored volume, stays on the LUN as a hidden layer until nothing needs it, and blockstor merges hidden layers into the volume online, in the daemon of the node that has the volume. A running VM with a rolling retention, a snapshot a day with the oldest deleted, gets its space back this way, as long as no other volume was restored from the snapshots being merged. Merges wait for free space in the volume group, and they give way to attaches, migrations and snapshots.

`kubectl get sharedlayers` lists every layer with its space, its LV, the layer below it (`Backing`), its phase and its size. A frozen layer keeps the size its LV had when it was frozen, up to about `extendBelowMiB` plus one growth step above what the image holds.

Apply the CRDs of the release you run. An older `Snapshot` CRD makes the API server drop the field that names a snapshot's layers; blockstor then cannot tell which layers are hidden, and it stops merging and removing layers until the CRD is current.

## Chain depth

A volume whose chain is deeper than 8 layers carries the condition `ChainDeep`, and `blockstor_shared_volume_chain_depth` reports the depth of every volume. Nothing is refused or flattened automatically. Each layer adds a lookup for clusters the layers above lack, and an LV to map on the node that takes the volume.

A chain holds at most 64 entries. A snapshot or a clone of a volume at that bound is refused with `FAIL_IN_USE` while a merge can still shorten the chain, and with `FAIL_SNAPSHOTS_NOT_SUPPORTED` once every layer is named by a snapshot: then delete snapshots of the volume.

## Raw pools and CDI

A `SHARED_LVM` pool refuses snapshots and clones with `FAIL_SNAPSHOTS_NOT_SUPPORTED` ("shared pools have no snapshots"). Because a VolumeSnapshotClass belongs to the driver, CDI picks the `snapshot` clone strategy for every StorageClass of linstor-csi once a class exists, and a clone into a raw shared class then stays `Pending`. Give the raw class CDI's host-assisted copy, on its StorageProfile:

```yaml
apiVersion: cdi.kubevirt.io/v1beta1
kind: StorageProfile
metadata:
  name: blockstor-shared
spec:
  cloneStrategy: copy
```

or with the annotation `cdi.kubevirt.io/clone-strategy: copy` on the StorageClass.

The design is in [`docs/shared-lun-snapshots.md`](https://github.com/cozystack/blockstor/blob/main/docs/shared-lun-snapshots.md).
