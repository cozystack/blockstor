---
title: "Setting up a shared space"
linkTitle: "Setup"
weight: 10
description: "Host requirements, the volume group, the pools and the StorageClass of a shared LUN."
---

This page takes a LUN that several nodes see to a StorageClass that provisions volumes on it. The examples use the LUN `/dev/sdc`, the volume group `san_a`, the shared space id `san-a` and the pools `san` (thick) and `san-thin` (qcow2) on `worker-1` to `worker-3`.

## Host requirements

Every node of the space needs:

- **The LUN as a local block device**, on a single path or as a multipath map. blockstor finds the device by its PV label and takes the topmost device that carries it, so on a multipathed LUN it uses the multipath map. It does not manage paths.
- **A host LVM `global_filter` that rejects the LVs of the shared volume group** (`/dev/<vg>/*` and their `/dev/mapper` names). Otherwise the host, and Talos's automatic activation, can find a guest's own volume group inside a VM disk and activate it on the host, which keeps the device open and blocks detach. For qcow2 volumes the filter also rejects `/dev/mapper/bs-*` and the VDUSE disks.
- **A satellite of a release that serves the shared kinds.** A pool is refused on a node whose satellite does not advertise the kind.

### Multipath

For a multipathed LUN the host runs dm-multipath, and multipathd must not manage reservation keys: leave `reservation_key` unset and `/etc/multipath/prkeys` empty, and keep `config_dir` and `prkeys_file` at their defaults under `/etc/multipath`. blockstor registers its own key on every path (see [fencing](../operations/#persistent-reservations)). The satellite checks this by reading the host's `/etc`, so a `reservation_key` there keeps the node out of the space's reservation.

On Talos this needs:

- the `siderolabs/multipath-tools` system extension in the node's image;
- `/etc/multipath.conf` written with an `EtcFileConfig` document (Talos 1.14 and later), with `find_multipaths no` and a blacklist that admits only the shared LUN's WWID. `find_multipaths strict` builds no map on Talos;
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

multipathd from the extension logs `Symbol not found: removexattrat` when it starts and carries on; the message is harmless.

dm-multipath over NVMe namespaces is not supported, and NVMe native multipath is not covered. NVMe namespaces need kernel 6.19 or later for reservations, and NVMe hosts must have distinct Host Identifiers.

### The satellite DaemonSet

`stand/blockstor-satellite-daemonset.yaml` is the reference manifest. A satellite DaemonSet kept elsewhere, such as a chart's, needs the same:

- `hostPID: true`, which the satellite already has for DRBD.
- The host's `/etc` mounted read-only at `/host/etc`, as a `hostPath` of type `Directory`: a volume `{name: host-etc, hostPath: {path: /etc, type: Directory}}` and, in the satellite container, a mount `{name: host-etc, mountPath: /host/etc, readOnly: true}`. Mount the whole directory, since a mount of a file the host does not have fails on a read-only `/etc` such as Talos's. Without it every multipathed node is left out of the reservation, with a reason saying that the host's `/etc` is not mounted in the satellite. On a single path nothing is read there.
- A `hostPath` `/var/lib/blockstor/shared` mounted at the same path, for the copies of the volume group's metadata. Without it the copies are written into the container and lost with it.
- `CAP_SYS_RAWIO`, which the privileged satellite has. A hardened deployment that drops to an explicit list of capabilities must keep it, or the satellite cannot add its key to a path that came back, and a VM gets I/O errors through that path.

For qcow2 pools the satellite also needs the flag `--qsd-state-dir=/run/blockstor/qsd` and the `hostPath` `/run/blockstor/qsd` mounted at the same path; see [qcow2 volumes](../qcow2/#deploying).

### The topology namespace

Each node with a pool of a space gets the node property `Aux/topology/shared-space.blockstor.org/<id>`, and linstor-csi turns it into the topology key `shared-space.blockstor.org/<id>`. The prefix is set by the flag `--csi-topology-namespace` of the apiserver and the controller, or the variable `BLOCKSTOR_CSI_TOPOLOGY_NAMESPACE`, which the `blockstor` CLI reads too. It must equal linstor-csi's `--property-namespace`. The default, `Aux/topology`, is what piraeus-operator, and so Cozystack, starts the driver with. A linstor-csi on its own default, `Aux`, needs `--csi-topology-namespace=Aux`; under a mismatch the key reaches the driver as `topology/shared-space.blockstor.org/<id>`, which is not a valid topology key.

## Upgrading to shared pools

Apply the pieces in this order:

1. The CRDs (`config/crd/bases`), before any new binary. A satellite whose `Node` CRD lacks the field for the kinds it serves writes its heartbeat without it, and a shared pool on that node is refused with "the node's satellite does not serve this pool kind; upgrade it first". A tool that applies older CRDs later, as a chart upgrade may, has the same effect.
2. The RBAC of `config/rbac`.
3. The controller and the apiserver, with `--csi-topology-namespace` as above.
4. The satellites, node by node, with the mounts above.
5. On the hosts, the LVM filter and multipath.
6. The volume group, once, and then the pools.

## 1. Create the volume group, once

blockstor never writes a PV label or a volume group on the LUN. Create them from one node that sees the LUN. On Talos the host has no LVM tools; use the satellite pod on that node:

```sh
kubectl -n blockstor-system exec <satellite pod on worker-1> -c satellite -- \
    pvcreate --metadatasize 64m --pvmetadatacopies 2 /dev/sdc
kubectl -n blockstor-system exec <satellite pod on worker-1> -c satellite -- \
    vgcreate --setautoactivation n --physicalextentsize 4m san_a /dev/sdc
```

`--setautoactivation n` is required: blockstor refuses a volume group with autoactivation on, because the host would activate every LV of it at boot. The metadata area cannot be grown later; 64 MiB in two copies leaves room for many thousands of volumes. Do not run these commands again on another node: the volume group is on the LUN already.

`physical-storage create-device-pool` with a shared space is refused and answers with these commands. A plain `create-device-pool` on the LUN is refused once the volume group is there.

## 2. Register every node

```sh
blockstor storage-pool create shared-lvm worker-1 san san_a --shared-space san-a
blockstor storage-pool create shared-lvm worker-2 san san_a --shared-space san-a
blockstor storage-pool create shared-lvm worker-3 san san_a --shared-space san-a
```

This writes nothing to the LUN. The shared space id names the LUN: a lowercase DNS-1123 name of at most 63 characters. The first call creates the `SharedSpace` object, and that node's satellite adopts the volume group it sees under `san_a` and records its UUID. On every later node the satellite checks that it sees the volume group with that UUID; a node that sees another volume group under that name reports the pool `Faulty`.

For qcow2 volumes, register a second pool on the same volume group with `shared-lvm-qcow2`, after the steps of [qcow2 volumes](../qcow2/#deploying):

```sh
blockstor storage-pool create shared-lvm-qcow2 worker-1 san-thin san_a --shared-space san-a
```

Shared pools are created with the `blockstor` CLI, over REST with `provider_kind: SHARED_LVM` or `SHARED_LVM_QCOW2`, or with `kubectl apply` of a `StoragePool` with that `providerKind` and a `sharedSpaceID`. `linstor storage-pool create lvm <node> <pool> <vg> --shared-space <id>` keeps its LINSTOR meaning, a local `LVM` pool with a free space manager name, and does not create a shared pool.

Check the pools and the space:

```sh
linstor storage-pool list
kubectl get sharedspaces
```

Every node shows `san` with driver `LVM` (`LVM_THIN` for a qcow2 pool), the same free space manager name `san-a` and the same capacity: the space is counted once. A qcow2 pool's `PoolName` column shows the bare volume group, where a LINSTOR `LVM_THIN` pool shows `<vg>/<thin pool>`. `kubectl get sharedspaces` shows the volume group, the coordinator node, the reservation state, whether reservations persist through a power loss, and the capacity.

A node that joins a space while its linstor-csi node plugin runs needs that csi-node pod restarted before new PVs can be scheduled there: the plugin reads its node's topology when it registers.

## 3. StorageClass

```yaml
apiVersion: storage.k8s.io/v1
kind: StorageClass
metadata:
  name: blockstor-shared
provisioner: linstor.csi.linbit.com
parameters:
  linstor.csi.linbit.com/storagePool: san
  linstor.csi.linbit.com/layerList: storage
  linstor.csi.linbit.com/placementCount: "1"
  linstor.csi.linbit.com/allowRemoteVolumeAccess: |
    - fromSame:
      - shared-space.blockstor.org/san-a
volumeBindingMode: WaitForFirstConsumer
allowVolumeExpansion: true
```

For qcow2 volumes, make a second class with `storagePool: san-thin`.

`allowRemoteVolumeAccess` is required. Without it linstor-csi pins a volume without DRBD to the node it was created on, and a PV's node affinity cannot be changed later, so the volume could never move. With `fromSame` on the space's key, the PV may be scheduled on every node of the space, including nodes that join later, and on no node outside it. The class names the space id, so a class is created again for a new space; a class's parameters cannot be changed in place.

## 4. PVCs and KubeVirt disks

For KubeVirt VM disks, request a block volume with `ReadWriteMany`, which live migration needs:

```yaml
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: vm-disk
spec:
  storageClassName: blockstor-shared
  volumeMode: Block
  accessModes: [ReadWriteMany]
  resources:
    requests:
      storage: 20Gi
```

linstor-csi accepts `ReadWriteMany` block without DRBD only on a shared pool. A filesystem volume is `ReadWriteOnce`; the node it is first attached on formats it with the class's filesystem, once, and only when it was created empty.

During a live migration both nodes have the volume attached. On a `SHARED_LVM` pool both map the LV. On a `SHARED_LVM_QCOW2` pool they take turns; see [qcow2 volumes](../qcow2/#live-migration). At most two nodes have a volume attached at once.

## CDI and snapshot classes

A VolumeSnapshotClass belongs to the CSI driver, not to a pool. Once one exists for `linstor.csi.linbit.com`, CDI clones every StorageClass of the driver by snapshot, and a `SHARED_LVM` class has no snapshots. Set its clone strategy to `copy`; see [Snapshots and clones](../snapshots/#raw-pools-and-cdi).
