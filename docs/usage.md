# Installing and using blockstor

This guide covers deploying blockstor onto a Kubernetes cluster and driving it with the upstream `linstor` command-line client. blockstor exposes a LINSTOR-compatible REST API, so the stock `linstor` client (`python-linstor` / `linstor-client`) works unchanged.

If you only want a throwaway local dev environment, use the Talos+QEMU stand instead (`make up && make blockstor`, see the [README](../README.md) Quick start). This page is for installing onto a real cluster.

## Components

blockstor ships three container images, published by CI on every version tag (see [`.github/workflows/release.yml`](../.github/workflows/release.yml)):

| Image | Dockerfile target | Role |
|-------|-------------------|------|
| `ghcr.io/cozystack/blockstor` | `controller` | controller-runtime manager hosting the RD / RG / RP / Snapshot / Resource / Node reconcilers. Runs as a Deployment. |
| `ghcr.io/cozystack/blockstor-apiserver` | `apiserver` | Stateless LINSTOR-compatible REST front end backed by the CRD store. Runs as a multi-replica Deployment behind a Service. This is what the `linstor` client, linstor-csi and piraeus-operator talk to. |
| `ghcr.io/cozystack/blockstor-satellite` | `satellite` | Per-node manager that reconciles the DRBD / LUKS / STORAGE layers and shells out to `drbdadm` / `lvs` / `zfs` / `cryptsetup`. Runs as a DaemonSet on storage nodes. |

Each tag publishes `MAJOR.MINOR.PATCH`, `MAJOR.MINOR`, and (for stable, non pre-release tags) `latest`.

## Host requirements

Storage nodes that run the satellite need:

- The DRBD 9 kernel module loaded (`modprobe drbd`).
- `drbd-utils`, `lvm2`, `cryptsetup`, and (for ZFS pools) the ZFS kernel module plus `zfsutils-linux`. The satellite image ships the userspace tools; the kernel modules come from the host (for Talos, via the `siderolabs/drbd` and `siderolabs/zfs` extensions).
- At least one spare block device or a pre-created LVM volume group / ZFS pool to back the storage pools.

## Deploy

The reference manifests live under `config/crd/bases/` (CRDs) and `stand/` (the controller / apiserver / satellite workloads). Apply in this order:

1. **CRDs** — `Resource`, `ResourceDefinition`, `ResourceGroup`, `StoragePool`, `Snapshot`, `Node`, `PhysicalDevice`, `ControllerConfig`:

   ```sh
   kubectl apply -f config/crd/bases/
   ```

2. **Node CRs** — one cluster-scoped `Node` per storage node, with `metadata.name` equal to the Kubernetes node name. These can be created up front (the satellites also reconcile against them) or registered later through the `linstor` client (see below). A minimal Node CR:

   ```yaml
   apiVersion: blockstor.org/v1alpha1
   kind: Node
   metadata:
     name: worker-1
   spec:
     type: SATELLITE
     netInterfaces:
       - name: default
         address: 10.0.0.11   # the node's InternalIP, used for DRBD replication
   ```

3. **Workloads** — the controller, apiserver, and satellite DaemonSet. The manifests in `stand/` carry an `__REGISTRY__/<image>:dev` placeholder for the dev stand; for a real cluster set the `image:` fields to the published tags, e.g. `ghcr.io/cozystack/blockstor-controller:<TAG>`, `ghcr.io/cozystack/blockstor-apiserver:<TAG>`, `ghcr.io/cozystack/blockstor-satellite:<TAG>`:

   - `stand/blockstor-deploy.yaml` — controller + RBAC + the `blockstor-system` namespace.
   - `stand/blockstor-apiserver-deploy.yaml` — apiserver Deployment + Service.
   - `stand/blockstor-satellite-daemonset.yaml` — satellite DaemonSet.

All workloads run in the `blockstor-system` namespace. Wait for them to come up:

```sh
kubectl -n blockstor-system rollout status deploy/blockstor-controller
kubectl -n blockstor-system rollout status deploy/blockstor-apiserver
kubectl -n blockstor-system rollout status daemonset/blockstor-satellite
```

## Point the `linstor` client at the apiserver

Install the client (`apt install linstor-client`, or `pip install python-linstor`). The apiserver Service exposes a mutual-TLS listener on port **3371**; a plain-HTTP debug port **3370** is bound to the pod's loopback, with no authentication, so only a port-forward reaches it. The simplest way to reach it from a workstation is a port-forward to the plain-HTTP port:

```sh
kubectl -n blockstor-system port-forward deploy/blockstor-apiserver 3370:3370
```

Then point the client at it (set this once per shell):

```sh
export LS_CONTROLLERS=http://localhost:3370
# or pass --controllers on every call:
linstor --controllers http://localhost:3370 node list
```

For in-cluster clients (linstor-csi, piraeus-operator) use the mTLS Service endpoint on 3371 with the issued client certificate instead of the port-forward.

A quick connectivity check:

```sh
linstor controller version
linstor node list
```

> Note: `linstor controller version` reports the blockstor version with a `git=blockstor` build stamp (e.g. `1.33.2+ git=blockstor`) rather than a hex commit hash — this is intentional. See [`docs/cli-parity-known-deltas.md`](cli-parity-known-deltas.md) for the full list of user-visible divergences from upstream LINSTOR (notably `advise`, `backup`, and `schedule` subcommands are not implemented).

## Basic setup, end to end

The commands below assume `LS_CONTROLLERS` is exported (otherwise add `--controllers …`). Replace node names, devices, and pool names with your own.

### 1. Register nodes

If you did not pre-create the `Node` CRs, register each satellite node:

```sh
linstor node create worker-1 10.0.0.11
linstor node create worker-2 10.0.0.12
linstor node create worker-3 10.0.0.13
linstor node list
```

The IP is the address used for DRBD replication traffic between nodes. Each node automatically gets a `DfltDisklessStorPool` (diskless) pool so it can host diskless replicas and tiebreakers.

### 2. Create a storage pool from a physical device

The one-shot way is `physical-storage create-device-pool` (short: `ps cdp`), which prepares the device and registers the pool in a single call. For a ZFS pool on `/dev/sdb`:

```sh
linstor physical-storage create-device-pool \
    --pool-name data --storage-pool data zfs worker-1 /dev/sdb
```

`zfs` selects the provider (also `lvm`, `lvmthin`, `zfsthin`). Repeat per node, or pass multiple devices to build a multi-device pool. If you already have a volume group or ZFS pool, register it directly instead:

```sh
linstor storage-pool create lvmthin worker-1 data my_vg/my_thinpool
```

Check the pools (and their free capacity) once the satellite has reported back:

```sh
linstor storage-pool list
```

### 3. Define a resource group (recommended)

A resource group captures replication and placement policy once, so each volume spawned from it inherits the settings:

```sh
linstor resource-group create mygroup --place-count 3 --storage-pool data
linstor volume-group create mygroup
linstor resource-group list
```

### 4. Create a replicated volume

There are two equivalent paths.

**One-shot via the resource group** — creates the resource-definition, volume-definition, replicas, and tiebreaker in a single call:

```sh
linstor resource-group spawn mygroup myvolume 10G
```

**Explicit, step by step** — useful when you are not using a resource group:

```sh
linstor resource-definition create myvolume
linstor volume-definition create myvolume 10G
linstor resource create myvolume --auto-place 3 --storage-pool data
```

`--auto-place N` lets the autoplacer pick N nodes (capacity-weighted, anti-affinity aware). To pin replicas to specific nodes instead, name them:

```sh
linstor resource create worker-1 worker-2 myvolume --storage-pool data
```

Every resource definition is created with DRBD peer authentication, as in LINSTOR: a random 20-character `DrbdOptions/Net/shared-secret` of its own and `DrbdOptions/Net/cram-hmac-alg sha1`, which the satellites render into the `net` section. This holds for `rd create`, `rg spawn`, clones and snapshot restores; a clone or restore gets a new secret, not its source's. A `drbd_secret` sent with the create request is used as the secret, and a secret or digest already set on the definition, its resource group or the controller is kept. Definitions that existed before the upgrade that introduced this are left as they are, because switching authentication on under live connections fails every handshake between a satellite that has applied it and one that has not. To turn it on for one of them, set `DrbdOptions/Net/shared-secret` and `DrbdOptions/Net/cram-hmac-alg` on it together, while every satellite of that definition is online and none of its nodes is being rebooted or drained: a satellite that is offline applies the change only when it comes back, and its peers cannot reconnect to it until then.

### 5. Inspect state

```sh
linstor node list                 # nodes and their online status
linstor storage-pool list         # pools, provider, free/total capacity
linstor resource-definition list  # resource definitions and their groups
linstor resource list             # per-node replica placement and DRBD state
linstor volume list               # per-volume size and device path
```

A healthy 3-way replicated volume shows two `UpToDate` diskful replicas plus one `TieBreaker` (diskless) row in `linstor resource list`, all sharing the same DRBD port.

## Dynamic provisioning: piraeus components + the `linstor-csi` driver

So far you have driven blockstor by hand with the `linstor` client. To let Kubernetes provision DRBD-replicated PVs on demand, point the LINBIT CSI driver (`linstor-csi`) at the blockstor apiserver and create a `StorageClass`. The CSI driver speaks the same LINSTOR REST API the `linstor` client does, so blockstor is a drop-in controller backend for it.

### What blockstor replaces — deploy the client side only

blockstor **is** the LINSTOR controller plus the satellites: the controller binary hosts the reconcilers, the apiserver serves the REST API, and the satellite DaemonSet drives DRBD on each node. piraeus is normally a full LINSTOR distribution (operator + `linstor-controller` + `linstor-satellite` + the CSI driver). When running against blockstor you take only the **client-side** pieces from piraeus and skip everything blockstor already provides:

| piraeus component | Against blockstor |
|-------------------|-------------------|
| `linstor-controller` | **Skip** — blockstor's controller + apiserver already are the controller. |
| `linstor-satellite` | **Skip** — blockstor ships its own satellite DaemonSet (`stand/blockstor-satellite-daemonset.yaml`). |
| `linstor-csi` (csi-controller + csi-node) | **Deploy** — this is what provisions PVs. Point it at the blockstor apiserver. |
| HA / affinity controller, `drbd-reactor` | Optional — deploy if you want failover/affinity. Point them at the apiserver the same way as the CSI driver (mTLS :3371 + client cert). |

> The dev stand's `make piraeus` (`stand/install-piraeus.sh`) installs piraeus in **external-controller mode** against the blockstor apiserver — exactly the wiring described below. The `LinstorCluster` is created with `spec.externalController.url: https://blockstor-apiserver.blockstor-system.svc:3371`, which disables piraeus's bundled in-cluster `linstor-controller` Deployment and re-renders `linstor-csi` with `LS_CONTROLLERS` pointing at blockstor. Use that script as a working reference for a blockstor-backed cluster.

### Point `linstor-csi` at the blockstor apiserver

The CSI driver's controller endpoint is the apiserver's mTLS Service on port **3371** — the `blockstor-apiserver` Service (a legacy `blockstor-controller` Service name resolves to the same apiserver pods and is also covered by the serving cert's SANs, for backward compatibility with older `LS_CONTROLLERS` values). The plain-HTTP debug port 3370 is pod-local and is not an option here. `linstor-csi` wraps `golinstor`, which upgrades the endpoint to HTTPS and presents a client certificate when the `LS_USER_*` / `LS_ROOT_CA` variables point at PEM files. The exact wiring (verbatim from `stand/csi-sanity-job.yaml`, the in-repo reference for a CSI client against blockstor):

```yaml
image: quay.io/piraeusdatastore/piraeus-csi:v1.10.1
args:
  - --csi-endpoint=$(CSI_ENDPOINT)
  - --node=$(KUBE_NODE_NAME)            # downward-API spec.nodeName; must match a blockstor Node name
  - --linstor-endpoint=$(LS_CONTROLLERS)
env:
  - {name: CSI_ENDPOINT,        value: "unix:///csi/csi.sock"}
  - name: KUBE_NODE_NAME
    valueFrom: {fieldRef: {fieldPath: spec.nodeName}}
  # mTLS endpoint — the only port the Service exposes.
  - {name: LS_CONTROLLERS,      value: "https://blockstor-apiserver.blockstor-system.svc:3371"}
  - {name: LS_USER_CERTIFICATE, value: "/etc/linstor/client/tls.crt"}
  - {name: LS_USER_KEY,         value: "/etc/linstor/client/tls.key"}
  - {name: LS_ROOT_CA,          value: "/etc/linstor/client/ca.crt"}
volumeMounts:
  - {name: client-tls, mountPath: /etc/linstor/client, readOnly: true}
volumes:
  - name: client-tls
    secret:
      secretName: blockstor-apiserver-client-tls
```

Apply the same `LS_CONTROLLERS` / `LS_USER_*` / `LS_ROOT_CA` env and the same `client-tls` mount to **both** the csi-controller Deployment and the csi-node DaemonSet. If you deploy `linstor-csi` through the piraeus operator instead of plain manifests, set the cluster's external controller URL to `https://blockstor-apiserver.blockstor-system.svc:3371` (the field is `LinstorCluster.spec.externalController.url`) and wire `spec.apiTLS.certManager` at the `blockstor-api-ca` Issuer so the operator issues and mounts the client cert onto the CSI pods for you. `stand/install-piraeus.sh` is the in-repo reference for that wiring.

### mTLS client certificate via cert-manager

The apiserver runs a `RequireAndVerifyClientCert` TLS listener and verifies every client cert against the CA it was issued from, so the CSI driver needs a client cert from that same CA. `stand/blockstor-apiserver-tls.yaml` provisions the whole chain with cert-manager:

```
ca-bootstrapper (self-signed Issuer)
  └─> blockstor-api-ca (CA Certificate, 10y)
        └─> blockstor-api-ca (CA Issuer)
              ├─> blockstor-apiserver-server  (serving cert; Service DNS SANs) → Secret blockstor-apiserver-server-tls
              └─> blockstor-apiserver-client   (client cert for in-cluster consumers) → Secret blockstor-apiserver-client-tls
```

The `blockstor-apiserver-client` Certificate emits Secret `blockstor-apiserver-client-tls` carrying `tls.crt`, `tls.key` **and** `ca.crt`. Mount that Secret into the CSI pods (as above): `tls.crt`/`tls.key` authenticate the client to the apiserver, and `ca.crt` lets the client verify the apiserver's serving cert. cert-manager rotates these in place and the apiserver hot-reloads them without a restart, so no reloader annotations are needed. The serving cert's SANs cover both `blockstor-apiserver` and the legacy `blockstor-controller` Service names, so either FQDN validates cleanly.

If the CSI driver runs in a different namespace from the apiserver, replicate the client Secret there (e.g. issue a second `Certificate` from the same `blockstor-api-ca` Issuer into that namespace) — a Secret is namespace-scoped and the Issuer must be reachable.

### Create a StorageClass and a PVC

Use the `linstor.csi.linbit.com` provisioner. The parameter keys are the standard `linstor.csi.linbit.com/*`-prefixed CSI keys; the values map onto blockstor's resource-group / storage-pool / placement semantics. The shape below mirrors `tests/smoke.sh`:

```yaml
apiVersion: storage.k8s.io/v1
kind: StorageClass
metadata:
  name: blockstor-replicated
provisioner: linstor.csi.linbit.com
parameters:
  linstor.csi.linbit.com/storagePool: "data"     # the blockstor storage pool to place diskful replicas in
  linstor.csi.linbit.com/placementCount: "2"      # number of diskful replicas (autoplacer adds a tiebreaker)
  # Optional — pin volumes to a resource group you pre-created with `linstor resource-group create`.
  # The default RG is the canonical "DfltRscGrp".
  # linstor.csi.linbit.com/resourceGroup: "mygroup"
volumeBindingMode: WaitForFirstConsumer
allowVolumeExpansion: true
---
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: blockstor-test
spec:
  accessModes: [ReadWriteOnce]
  storageClassName: blockstor-replicated
  resources:
    requests:
      storage: 1Gi
```

`storagePool` and `placementCount` are the keys exercised by blockstor's own smoke and csi-sanity tests, and `resourceGroup` is honored verbatim (the default RG is `DfltRscGrp`). Other `linstor.csi.linbit.com/*` keys that upstream `linstor-csi` supports — e.g. `layerList`, `disklessStoragePool`, `allowRemoteVolumeAccess` — are passed straight through to the LINSTOR REST API; verify the ones you rely on against your deployment before depending on them.

### Verify

```sh
kubectl get pvc blockstor-test                 # PVC should bind once a consumer schedules it
kubectl get pv                                  # the bound PV's name is the LINSTOR resource name (pvc-<uuid>)
```

Then confirm the resource shows up through the `linstor` client (port-forward or in-cluster, as above):

```sh
linstor resource-definition list   # a pvc-<uuid> RD appears
linstor resource list              # placementCount diskful replicas (UpToDate) + a TieBreaker, sharing one DRBD port
linstor volume list                # the backing volume and its device path
```

A bound PVC plus an `UpToDate` resource in `linstor resource list` confirms the CSI driver is provisioning against blockstor end to end.

## Shared-LUN pools (shared thick LVM)

A shared-LUN pool is one LVM volume group on a block device that several nodes see at once: a SAN LUN, or a cloud volume attached to several instances. There is one copy of the data, no DRBD, and a volume can be attached on any node of the pool. This is what KubeVirt VM disks on a SAN need: an RWX block volume that live-migrates between nodes. The design, with the reasons behind every rule below, is [`shared-lun.md`](shared-lun.md).

Volumes of a `SHARED_LVM` pool are thick (raw LVs). Thin volumes are qcow2 images in a `SHARED_LVM_QCOW2` pool over the same volume group ([`shared-lun-qcow2.md`](shared-lun-qcow2.md)); they have snapshots, restores and clones ([below](#snapshots-restores-and-clones), [`shared-lun-snapshots.md`](shared-lun-snapshots.md)). A raw `SHARED_LVM` pool has no snapshots and no clones, as a local thick LVM pool. LUKS and DRBD on a shared pool are not available.

### Requirements

- Every node of the pool sees the LUN as a local block device, a single path or a multipath map. blockstor finds the device by the PV label and takes the topmost device that carries it, so for a multipathed LUN it uses the multipath map; it does not manage paths.
- For a multipathed LUN on Talos: the `siderolabs/multipath-tools` system extension, `/etc/multipath.conf` written with an `EtcFileConfig` document (Talos 1.14 and later) with no `reservation_key` and with `find_multipaths no` and a blacklist that admits only the shared LUN's WWID (`find_multipaths strict` builds no map on Talos), and the modules `dm_multipath` and `dm_round_robin` in `machine.kernel.modules`. The satellite reads the host's `/etc` to check that multipathd does not manage reservation keys ([`shared-lun.md`](shared-lun.md) 4.5).
- blockstor never writes a PV label or a volume group on the LUN: you create the volume group once (step 1). `physical-storage create-device-pool` with a shared space is refused, and a plain one on the LUN is refused once the volume group is there.
- Every satellite runs a release that serves the `SHARED_LVM` kind: a pool is refused on a node whose satellite does not advertise it.
- On Talos, or any host that activates LVM volume groups on its own, the host's LVM `global_filter` rejects the LVs of the shared VG, so that a guest's volume group inside a VM disk is not activated on the host.

### 1. Create the volume group, once

Run on one node that sees the LUN, with `lvm2` and access to the device. On Talos the host has no LVM tools; use the blockstor satellite pod on that node, which has them:

```sh
kubectl -n blockstor-system exec <satellite pod on worker-1> -c satellite -- \
    pvcreate --metadatasize 64m --pvmetadatacopies 2 /dev/sdc
kubectl -n blockstor-system exec <satellite pod on worker-1> -c satellite -- \
    vgcreate --setautoactivation n --physicalextentsize 4m san_a /dev/sdc
```

`--setautoactivation n` is required: blockstor refuses to adopt a volume group with autoactivation on, since the host would activate every LV of it at boot. The metadata area cannot be grown later; 64 MiB in two copies leaves room for many thousands of volumes. Do not run these commands again on another node: the volume group already exists on the LUN.

### 2. Register every node

```sh
blockstor storage-pool create shared-lvm worker-1 san san_a --shared-space san-a
blockstor storage-pool create shared-lvm worker-2 san san_a --shared-space san-a
blockstor storage-pool create shared-lvm worker-3 san san_a --shared-space san-a
```

This writes nothing to the LUN. The shared space id (`san-a`) names the LUN: it is a lowercase DNS-1123 name, at most 63 characters. The first call creates a `SharedSpace` object for it, and that node's satellite adopts the volume group it sees under `san_a`, recording its UUID. On every later node the satellite checks that it sees the volume group with that UUID; a node that sees another VG under that name reports the pool `Faulty`.

`shared-lvm-qcow2` in place of `shared-lvm` makes a pool of the qcow2 kind, `SHARED_LVM_QCOW2`, on the same volume group: qcow2 images, which need the blockstor-qsd DaemonSet on every node of the space (docs/shared-lun-qcow2.md). `physical-storage create-device-pool ... --shared-space` is refused with the commands of steps 1 and 2.

Each node with a pool of the space gets the node property `Aux/topology/shared-space.blockstor.org/san-a`; the StorageClass below uses it as the topology key `shared-space.blockstor.org/san-a`. `Aux/topology` is the namespace piraeus-operator starts linstor-csi with; it is set by the flag `--csi-topology-namespace` of the apiserver and the controller (or the variable `BLOCKSTOR_CSI_TOPOLOGY_NAMESPACE`, also read by the native `blockstor` CLI) and must equal linstor-csi's `--property-namespace`. A node registered by an earlier build, or under another namespace, carries the property under another name; blockstor still counts it in the space and moves it under the namespace in use when the apiserver starts. Restart the csi-node pod of such a node afterwards so linstor-csi reports the key.

Create shared pools with `blockstor storage-pool create shared-lvm` only. `linstor storage-pool create lvm <node> <pool> <vg> --shared-space <id>` keeps its LINSTOR meaning, a local `LVM` pool with a free space manager name, and does not create a shared pool.

Check the pools:

```sh
linstor storage-pool list
```

Every node shows `san` with driver `LVM`, the same free space manager name `san-a`, and the same capacity: the space is counted once.

### 3. StorageClass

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

`allowRemoteVolumeAccess` is required. Without it linstor-csi pins a volume without DRBD to the node it was created on, and a PV's node affinity cannot be changed later, so the volume could never move. With `fromSame` on the space's key the PV may be scheduled on every node of the space, including nodes that join later, and on no node outside it. The key exists for linstor-csi only under its property namespace: piraeus-operator (and so Cozystack) starts the driver with `--property-namespace=Aux/topology`, which is blockstor's default. A linstor-csi deployed with its own default, `Aux`, needs blockstor started with `--csi-topology-namespace=Aux`; under a mismatch the key reaches the driver as `topology/shared-space.blockstor.org/san-a`, which is not a valid topology key. A csi-node plugin reads its node's keys when it registers, so a node that joins a space while the plugin runs needs its csi-node pod restarted before new PVs can be scheduled there.

For KubeVirt disks request `volumeMode: Block` and `accessModes: [ReadWriteMany]`; linstor-csi accepts RWX block without DRBD only on a shared pool. A filesystem volume is `ReadWriteOnce`; it is formatted with the class's filesystem by the node it is first attached on, once, and only when it was created empty: a device that already carries a filesystem is used as it is. On a `SHARED_LVM_QCOW2` pool the filesystem is made on the device the consumer mounts, `/dev/mapper/bs-<resource>_<volume>`, through the image, which grows by what `mkfs` writes.

### What you see

```sh
linstor resource list
```

A volume has one row per node that has attached it at some point. Rows of nodes that do not have the volume mapped carry `INACTIVE`. The state is `Created`, as for any storage-only resource, and the usage column shows `InUse` while the device is open. `linstor volume list` shows the device path, `/dev/<vg>/<resource>_00000`, on an attached node.

- `linstor resource unmake-available` is accepted while the device is still open on that node; the node unmaps the LV once its consumer has closed it.
- An attach on another node never takes the volume from the node that has it: the new node is added beside it, and a node lets go only on its own detach (`unmake-available`, `resource deactivate`) or delete. While the old node has the device open, the attach on the new node is refused with `FAIL_IN_USE` unless the request is a second RWX consumer (a live migration). At most two nodes have a volume attached at once.
- A node that is not `ONLINE` and still has a volume attached blocks every attach of that volume elsewhere until it comes back and lets go, or until there is evidence that it is down. Two statements count as evidence: the `node.kubernetes.io/out-of-service` taint on its Kubernetes Node (set by medik8s Self Node Remediation or Fence Agents Remediation with the `OutOfServiceTaint` strategy, or by hand), and `linstor node lost <node>` or `node delete --force`. Deleting the Kubernetes Node is not evidence. What the evidence does depends on whether the LUN supports SCSI-3 persistent reservations, which blockstor probes when the pool is created and shows in `kubectl get sharedspaces` (columns `RESERVATIONS` and `PERSISTENT`):
  - **With reservations** (`Enabled`): every node registers its own key on the LUN. On evidence, blockstor preempts every key of that node, and from then on the storage rejects the node's writes, also through a mapping it still has. Only then is the volume attached elsewhere; until then the node's pools show "being fenced". Every completed fence is a Warning Event `NodeFenced` on the SharedSpace (`kubectl get events -n default --field-selector involvedObject.name=<space>`), and the pools of a fenced node show a Warning in `linstor storage-pool list`. When the node comes back without evidence, it wipes what it still maps and registers again under a new key.
  - **Without reservations** (`Unsupported`, `Enabling`, or `Disabled` by `spec.reservations: Disabled`): the evidence is trusted as given and the volume is released at once; nothing in the storage stops the node. Set the taint, or run `node lost`, only after the node is powered off: a node that is merely cut off keeps writing to the LUN, and two writers corrupt the volume. Doing it while the node may still be alive is at the administrator's risk. The pools of such a space show a Warning saying so.
- On a space with reservations, a volume is attached only on a node whose key is registered. A node whose path cannot register shows a Warning on its pool with the reason and cannot attach: a target that refuses persistence through power loss (`NoPersistence`), which on the coordinator's node makes the whole space `Unsupported`; or two node names whose keys collide (`KeyCollision`). NVMe namespaces need kernel 6.19 or later for reservations; before that the space is `Unsupported`. NVMe hosts must have distinct Host Identifiers. On a multipathed LUN (dm-multipath) the satellite sends the reservation commands through each path of the map, registers its key on every live path, and adds the key to a path that comes back; a path that is down does not drop the node's registration. multipathd must not manage reservation keys itself: leave `reservation_key` unset and `/etc/multipath/prkeys` empty. Keep `config_dir` and `prkeys_file` at their defaults under `/etc/multipath`. The satellite checks this by reading `multipath.conf`, `multipath/conf.d` and `multipath/prkeys` from the host's `/etc`, which its DaemonSet must mount read-only at `/host/etc` (a `hostPath` of type `Directory`; the whole directory, because a mount of a file the host does not have fails on a read-only `/etc` such as Talos's). Upgrading: the mount is new. `stand/blockstor-satellite-daemonset.yaml` has it; a satellite DaemonSet kept elsewhere needs it added, in particular cozystack's chart (`packages/system/linstor/templates/blockstor-satellite.yaml`), which has to carry it in the release that ships this version: a volume `{name: host-etc, hostPath: {path: /etc, type: Directory}}` and, in the satellite container, a mount `{name: host-etc, mountPath: /host/etc, readOnly: true}`. A satellite deployed without it leaves every multipathed node out of the reservation with the reason "the host's /etc is not mounted", which fails closed but disables the lock for those nodes. The satellite adds its key to a path that came back with a PERSISTENT RESERVE OUT sent through `SG_IO` on the path, which it opens read-only; the kernel lets such a command through only with `CAP_SYS_RAWIO`. The DaemonSet runs the satellite privileged, which has it; a hardened deployment that drops to an explicit list of capabilities must keep `CAP_SYS_RAWIO`, or every path add fails with `EPERM`, the path stays without the key, and a VM gets I/O errors through it. A configuration the host does not have counts as no keys. A node where multipathd manages keys, whose multipath configuration cannot be read or lives outside `/etc/multipath`, whose satellite does not have `/host/etc`, or whose device is another kind of device-mapper device, takes no part in the reservation and says why in the Warning of its pool. When no member can take part, the space is `Unsupported` and works without reservations as described above. A fence of a node on a multipath map moves its volumes only after a wait that lets a path register already on its way land and be preempted again: the node reports how long a command can stay queued on its paths (the iSCSI session's `recovery_tmo`, or the FC or SRP port's `fast_io_fail_tmo` or `dev_loss_tmo`, plus the 5-second timeout of the path register and the time the error handler may wait for the target: on iSCSI the session's `abort_tmo`, `lu_reset_tmo` and `tgt_reset_tmo`, on FC and SRP the device's `eh_timeout`), and the wait is that plus 15 seconds, at least 45 seconds; with iSCSI's default `replacement_timeout` of 120 seconds and the kernel's task management timeouts that is a little over three minutes, so lower `replacement_timeout` on multipathed nodes if fences must complete sooner. A node that reported no bound (a transport other than iSCSI, FC or SRP) or no device is waited for 200 seconds. Every fence also waits at least the target drain, 30 seconds by default: some targets, LIO among them, answer the preempt before they finished the node's writes already in their backstore, and complete those writes afterwards. While a fence waits, the node's entry says `Fenced` with `settling: true`, its reason says until when, and `blockstor_shared_space_node_fence_settling` reads 1. A node on a single path waits for the drain only. On a target whose backstore can hold a write longer than that (a busy array, storage behind a network that can stall), raise the drain for the space with `kubectl patch sharedspace <id> --type merge -p '{"spec":{"targetDrainSeconds":120}}'`; a write the target holds longer than the drain can land after the node's volumes were given to another node. Symbolic links in the multipath configuration are followed as the host follows them; one that leads out of `/etc` leaves the node out. A multipathd that runs in a container with its own configuration is not visible to the satellite: keep `reservation_key` out of it yourself. dm-multipath over NVMe namespaces is not supported and leaves the node out with that reason. NVMe native multipath is not covered. A node checks its registration every 10 seconds, and at once when the kernel logs a reservation conflict. A node that lost its registration, for example after an iSCSI re-login with a new session identifier, stops every volume of the space it has attached and registers again under a new key; a VM paused on the I/O errors has to be restarted.
- The level a space runs at and the fences blockstor verified are kept in the SharedSpace's spec, so they survive a loss of its status. A space that stays `Enabling` for minutes is worth an alert: `blockstor_shared_space_reservations{state="Enabling"} == 1`.
- A target that cannot persist reservations through a power loss makes the space `Unsupported`. `persistThroughPowerLoss: false` on an `Enabled` space means the target did not turn persistence on although it was asked to. If a target loses its reservation state anyway (a target bug, a replaced or restored target), blockstor takes the reservation again at once and reports `ReservationLost`, but every node then has to register again, and each first stops every volume of the space it has attached: all attached volumes of the space are interrupted.
- `spec.reservations: Disabled` on the SharedSpace switches reservations off, for a target whose implementation misbehaves. Fences already recorded stay in force.
- Resize waits until every node with the volume attached has refreshed its mapping.
- The LV is removed when the resource definition is deleted, on a truncate (linstor-csi's DeleteVolume), or when the last replica is deleted with `linstor resource delete`. Deleting one of several replicas, `node lost` and eviction never remove it.
- Deleting the last pool of a space (`linstor storage-pool delete <node> san` on every node) ends the space, as in LINSTOR: the volume group on the LUN is left as it is, and blockstor removes only what it made for the space, that is each node's reservation key, the reservation, the coordinator Lease, the metadata copies under `/var/lib/blockstor/shared/<space>/` and the node property. The delete of the last pool is refused while a volume of the space is left. A node that is offline is waited for up to 10 minutes; what it keeps is then named in a Warning Event `TeardownLeftBehind` on the SharedSpace, and its copies are removed when it comes back. `kubectl delete sharedspace` of a space that still has pools is held until the last pool is gone. The same volume group can be registered again afterwards with `blockstor storage-pool create shared-lvm`, under the old space id or a new one.

### Snapshots, restores and clones

On a `SHARED_LVM_QCOW2` pool a snapshot is an external qcow2 snapshot: the volume's image is frozen as a layer, one small LV on the LUN, and the volume goes on writing into a new top. It is taken while the volume is attached and written, by the daemon of the node that has the image open, and costs the same whatever the size of the volume. Every door takes it the same way: `linstor snapshot create`, the native CLI, a `Snapshot` object applied with `kubectl`, CSI `CreateSnapshot` (a `VolumeSnapshot`) and KubeVirt `VirtualMachineSnapshot`. For CSI the cluster needs a VolumeSnapshotClass for `linstor.csi.linbit.com` with no parameters.

```sh
blockstor snapshot create pvc-1 snap1
blockstor snapshot resource restore --from-resource pvc-1 --from-snapshot snap1 --to-resource pvc-2
blockstor resource-definition clone pvc-1 pvc-3
blockstor snapshot create-multiple snap2 pvc-1 pvc-4    # one cut of both volumes
```

- A restore or a clone is a new volume at once, with no copy of data: it reads through the snapshot's layers and writes into its own top. It can be attached on any node of the space. The definition shows the condition `SharedVolumesRestored` once its volumes exist. CSI `CreateVolume` from a snapshot or from a volume, KubeVirt `VirtualMachineRestore` and `VirtualMachineClone`, and CDI's `snapshot` and `csi-clone` strategies use the same path.
- The native `snapshot resource restore` places a replica on every node of the snapshot. Through the `linstor` client a restore follows LINSTOR's steps (`resource-definition create --layer-list storage`, `snapshot volume-definition restore`, `snapshot resource restore`) and places no replica until `resource create`.
- Snapshots and volumes are deleted independently, in any order. A layer that something still needs stays on the LUN until nothing does; a running volume merges the layers it no longer needs online.
- A volume whose chain is deeper than eight layers carries the condition `ChainDeep` on its `SharedVolume` and shows in `blockstor_shared_volume_chain_depth`; nothing is flattened automatically. A rollback in place is not served.
- A snapshot is refused with `FAIL_IN_USE` while the volume is attached on two nodes (a live migration) or another change of its chain is pending; retry later. A volume whose chain is full (64 entries) and whose every layer a snapshot names is refused with `FAIL_SNAPSHOTS_NOT_SUPPORTED`: delete snapshots of it. A group snapshot of running volumes written on several nodes, and a batch that has a running qcow2 volume beside volumes of other pools, answer 501. A refused `Snapshot` object ends with the condition `SnapshotComplete=False` and the reason (`InUse`, `ChainSealed`, `GroupAcrossNodes`, `NotSupported`, `MixedBatch`).

On a raw `SHARED_LVM` pool `snapshot create`, `resource-definition clone` and CSI snapshots are refused with `FAIL_SNAPSHOTS_NOT_SUPPORTED`. CDI therefore clones a raw StorageClass only with its host-assisted copy. Once a VolumeSnapshotClass for linstor-csi exists, CDI picks the `snapshot` strategy for every linstor-csi class, which fails on a raw pool, as `csi-clone` does, and the PVC stays `Pending` with the refusal in its events. Set the copy strategy on the raw class, on its StorageProfile:

```sh
kubectl patch storageprofile blockstor-shared --type merge -p '{"spec":{"cloneStrategy":"copy"}}'
```

or on the StorageClass, with the annotation `cdi.kubevirt.io/clone-strategy: copy`.

## Declaring a pool's storage lost

When the storage behind a pool is gone for good, its replicas cannot be deleted, because the satellite waits for the storage to answer. Examples: a failed disk with its VG, a destroyed zpool, a LUN that was deleted on the array. `blockstor storage-pool lost` declares it lost (`docs/storage-pool-lost.md`):

```sh
blockstor storage-pool lost worker-1 data     # or: blockstor sp lost worker-1 data
```

The call checks first and refuses in these cases:

- the node is not `ONLINE`;
- the satellite still sees the backing, or still has a device of it active;
- for a shared pool, any online member still sees the volume group;
- for a shared pool, a member that is not `ONLINE` and not fenced may still map a volume (set the `node.kubernetes.io/out-of-service` taint on it, or run `linstor node lost`, once it is powered off).

A device left active is often a device-mapper device of a volume whose DRBD already detached from the failed disk by itself: the refusal names it, and its correction gives the node and the exact command, for example "on node worker-1 run `dmsetup remove data-pvc-1_00000`". The call never removes such a device itself, because it cannot tell one nobody uses from one a process still holds. Run the command on that node (from a debug pod with the host's `/dev`, or the node's shell); if `dmsetup` answers that the device is busy, find and stop its holder first (`dmsetup info -c`, `ls /sys/block/dm-*/holders`). Then call `sp lost` again.

When the checks pass, the call marks the pool lost, or the whole shared space with all its pools. It cannot be undone. It deletes nothing itself. Delete the replicas as usual (`linstor resource delete`, or the PVCs); they now complete without the storage. Once the pool is empty, the controller removes the pool row, and a pool of the same name can be created again. A Warning Event `StorageLost` on each pool records who called and what the satellites answered; like every blockstor Event on a cluster-scoped object it is in namespace `default`, with the REST server that took the call as its reporter, `blockstor-apiserver` or `blockstor-controller` (`kubectl get events -n default --field-selector reason=StorageLost`).

The client reaches the REST apiserver with a port-forward from your kubeconfig, or through `--controllers` with the client-certificate flags.

`spec.lost` is admitted only from the apiserver's service account. The `ValidatingAdmissionPolicy` `blockstor-storage-lost` enforces that. Deleting that policy lets anyone with `update` on the pools set the field by hand and skip every check above.

## Cleanup

Deleting the resource-definition removes every replica, frees the DRBD port, and tears down the backing volumes:

```sh
linstor resource-definition delete myvolume
```

For CSI-provisioned volumes, delete the PVC instead (`kubectl delete pvc blockstor-test`) — the CSI driver issues the resource-definition delete for you.
