---
title: "qcow2 volumes"
linkTitle: "qcow2 volumes"
weight: 20
description: "Thin volumes on a shared LUN: qcow2 images served by qemu-storage-daemon over VDUSE."
---

A volume of a `SHARED_LVM_QCOW2` pool is a qcow2 image written straight onto an LV of the shared volume group. The LV starts small and is extended ahead of the writes, so a volume takes space as it is written. On the node that has the volume, one `qemu-storage-daemon` process opens the image and exports it as a block device over VDUSE. The consumer, a container or a KubeVirt VM, gets an ordinary block device of the full size:

```text
/dev/mapper/bs-<resource>_<volume>
```

The image has exactly one opener at a time. That is what keeps it consistent, and it is why two nodes on one qcow2 volume take turns rather than share it ([below](#live-migration)).

## Deploying

qcow2 volumes need, on every node of the space, everything of [the thick setup](../setup/) and in addition:

- **The kernel modules `vdpa`, `vduse` and `virtio_vdpa`.** On Talos they are in the base image since v1.12.0 and are loaded through the machine configuration; a container cannot load them:

  ```yaml
  machine:
    kernel:
      modules: [{name: vdpa}, {name: vduse}, {name: virtio_vdpa}]
  ```

- **`debugfs` mounted at `/sys/kernel/debug`**, as Talos has it.
- **The `blockstor-qsd` DaemonSet**, which runs the storage daemons. Its image is `ghcr.io/cozystack/blockstor-qsd`, and `stand/blockstor-qsd-daemonset.yaml` is the reference manifest. Render it like the other manifests in [Installation](../../installation/#get-the-manifests) and apply it. A chart that deploys blockstor needs the same settings: privileged, host network and host PID, the host paths `/dev`, `/run/blockstor/qsd`, `/run/udev/rules.d`, `/var/lib/kubelet` (read-only) and `/sys/kernel/debug` (read-only), its own priority class with `preemptionPolicy: Never` and no memory limit, tolerations for every taint, and a `RollingUpdate` with `maxSurge: 1` and `maxUnavailable: 0`.
- **The satellite** with the `hostPath` `/run/blockstor/qsd` mounted at the same path and the flag `--qsd-state-dir=/run/blockstor/qsd`. Without the flag a qcow2 pool can be created on the node, but it is `Faulty` and serves no qcow2 volume.

Apply them in this order: the CRDs, the controller and the apiserver, the `blockstor-qsd` DaemonSet, the satellites node by node, and only then the first `SHARED_LVM_QCOW2` pool. Upgrade every satellite of a space before that pool: a satellite of a release before qcow2 volumes does not report the kind, and as the space's coordinator it would leave new qcow2 volumes `Creating` and ignore growth requests.

### The CSI driver

On a qcow2 pool, a second pod that opens a `ReadWriteMany` block volume on the node that has the image reads and writes the guest's disk, and blockstor cannot see it. Upstream linstor-csi does not check who attaches a volume of a shared pool. The blockstor build of linstor-csi ([`cozystack/blockstor-csi`](https://github.com/cozystack/blockstor-csi), pull request 3) refuses a second pod on such a volume unless it is a KubeVirt migration target, as linstor-csi does for DRBD. Without that build there is no guard on the writer's node; this is the same as with any `ReadWriteMany` block device.

## How a volume grows

Two marks below the end of the LV decide when it grows:

| Mark | Default | When the image's highest written offset passes it |
|---|---|---|
| `extendBelowMiB` | 2048 | the node asks the coordinator to extend the LV |
| `suspendBelowMiB` | 1024 | the consumer's device is suspended until the LV has grown |

The coordinator extends the LV by a step, 2560 MiB by default, the chunk oVirt vdsm uses. A new volume starts at `extendBelowMiB` plus one step, 4.5 GiB with the defaults, or fully allocated when it is smaller than that.

A volume that runs short of space pauses, it does not fail: new I/O waits in the kernel until the LV has grown, also when the coordinator is busy or away, when the Kubernetes API is away, or when the volume group is full. The one case that fails writes with an I/O error is a storage daemon supervisor that is alive but stuck when the space runs out.

The policy is per space, in `SharedSpace.spec.qcow2`:

```yaml
apiVersion: blockstor.org/v1alpha1
kind: SharedSpace
metadata:
  name: san-a
spec:
  qcow2:
    extendBelowMiB: 2048
    suspendBelowMiB: 1024
    minExtendStepMiB: 2560
    maxExtendStepMiB: 2560
    extendHorizonSeconds: 60
    growthReservePercent: 0
```

The API server checks that `suspendBelowMiB` is below `extendBelowMiB` and at least 64, that the minimum step is not above the maximum, and that `growthReservePercent` is between 0 and 90. Equal step bounds give a fixed step; `extendHorizonSeconds` is used only when the range is widened. A LUN that sustains more than a few hundred MiB/s per volume should raise `extendBelowMiB`: the gap between the two marks is the time an extension has before a volume pauses.

An LV never grows past a cap: a fully allocated image plus headroom of 1 % of the virtual size, at least `suspendBelowMiB`. Only clusters leaked by storage daemons that were killed take an image past its fully allocated size. Such a volume pauses at the cap and its `SharedVolume` carries the condition `ImageFull`; `qemu-img check -r leaks` on the detached volume frees the clusters.

## Capacity

- A pool's free and total capacity are the volume group's, the same on every row of the space and on the thick pool of the same volume group.
- A volume's allocated size in `linstor volume list` is its LV's size, which moves in steps.
- The virtual sizes of a qcow2 pool may exceed the volume group. The oversubscription ratios apply as for `LVM_THIN` (`MaxOversubscriptionRatio`, `MaxFreeCapacityOversubscriptionRatio`, `MaxTotalCapacityOversubscriptionRatio`), and a placement needs only the volume's initial size free.
- A full volume group corrupts nothing, but it pauses every growing volume at once, and a large thick volume can take the space qcow2 volumes were going to grow into. `growthReservePercent` keeps that share of the volume group out of reach of new volumes of either pool while a qcow2 volume below its cap exists in the space. It is off by default.
- What shows starvation: the condition `GrowthStarved` on the `SharedSpace` when free space is below the open growth requests; an Event and the condition `ExtendFailed` on a volume whose extension failed; and a Warning Event `SpaceTakenFromWriters` on a new volume created while another volume of the space has `ExtendFailed`.
- A volume group too small for the first LV of a volume holds no qcow2 volume at all: the space's condition `Qcow2PolicyFits` is false with reason `PolicyLargerThanSpace`. Use a larger LUN or a lower `suspendBelowMiB`.

Every attached qcow2 volume also costs the memory of its storage daemon on the node.

## Live migration

A KubeVirt live migration attaches the volume on a second node. On a qcow2 volume the second node gets a device and nothing else: no lock, no active LV, no daemon. At the switchover, when the target VM does its first I/O, the image moves: the source node closes it and the target node opens it. The target guest waits for that once, right after the switchover. A guest disk on virtio-blk waits it out; one on virtio-scsi has a 30 s command timeout.

Two nodes on a qcow2 volume are for a live migration only. Two workloads that both do I/O on two nodes do not corrupt the image, they stall each other, and the volume carries the condition `Contended` with reason `ImageMoves` while its image changes hands four times or more within a minute. `blockstor_shared_volume_image_moves_total` counts the moves. Workloads that need two writers belong on a `SHARED_LVM` pool.

While two nodes are attached, a resize and a snapshot are refused with `FAIL_IN_USE`, and linstor-csi retries them.

## The storage daemons

- A storage daemon that dies pauses its volume, and the supervisor in the `blockstor-qsd` pod starts it again at once. Nothing acknowledged is lost: every export is write-through over an image opened with O_DIRECT.
- A restart of the `blockstor-qsd` pod pauses every qcow2 volume of the node until its daemons are running again.
- An upgrade of the `blockstor-qsd` image starts the new pod beside the old one, which hands the volumes over one at a time, so each volume pauses only for its own handover. If the old pod does not answer a handover for 3 minutes, the rollout stops on that node, the node's qcow2 pools turn `QSDHandover` false with reason `QSDHandoverStuck`, and `blockstor_qsd_handover_stuck_volumes` counts the volumes. Delete the older `blockstor-qsd` pod of that node; the new pod then takes its volumes.
- A node without a working `blockstor-qsd` pod or without the kernel modules has its qcow2 pool `Faulty`, with the pool's condition `QSD` false (`NoQSD`, `QSDUnreachable` or `Unhealthy`). Nothing new is placed there, and an attach there is refused with `FAIL_STOR_POOL_CONFIGURATION_ERROR`. Thick volumes of the same space are not affected.

## Not available on qcow2 volumes

LUKS, reclaiming space a guest freed (the LV never shrinks while attached), and a direct vhost-vdpa path for VMs. The design is in [`docs/shared-lun-qcow2.md`](https://github.com/cozystack/blockstor/blob/main/docs/shared-lun-qcow2.md).
