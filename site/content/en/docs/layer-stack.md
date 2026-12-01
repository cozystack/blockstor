---
title: "Layer stack"
linkTitle: "Layer stack"
weight: 50
description: "Combine replication, encryption and plain local storage."
---

Each volume is built from layers. The bottom layer allocates space on the node, and each layer above adds something on top of the one below. The topmost layer is the device the pod uses.

| Layer | What it does |
|---|---|
| `STORAGE` | Allocates the block device: an LVM or LVM-thin logical volume, a ZFS zvol, or a file. Every stack ends with it. |
| `LUKS` | Encrypts the device below it with `cryptsetup`. |
| `DRBD` | Replicates the device to the other nodes over the network. |

## Supported stacks

| Stack | Use it for |
|---|---|
| `DRBD`, `STORAGE` | Replicated volumes. This is the default. |
| `DRBD`, `LUKS`, `STORAGE` | Replicated and encrypted at rest. Each replica encrypts its own copy. |
| `LUKS`, `STORAGE` | Encrypted volume with a single replica and no DRBD. |
| `STORAGE` | Plain local volume with a single replica, for caches and scratch space. |

These four are the only orders blockstor accepts. Other orders, such as LUKS on top of DRBD, are refused when the definition is created.

## Choosing the stack

A definition's stack is decided once and then read only from the definition's own `spec.layerStack`. If neither the definition nor its resource group sets a stack, it is `DRBD`, `STORAGE`.

Set it on a group, so every volume spawned from it gets the same stack:

```sh
blockstor resource-group create local --place-count 1 --storage-pool data --layer-list storage
blockstor volume-group create local
blockstor resource-group spawn local scratch-1 20G
```

Or on one definition, in YAML:

```yaml
apiVersion: blockstor.org/v1alpha1
kind: ResourceDefinition
metadata:
  name: scratch-1
spec:
  layerStack: ["STORAGE"]
  volumeDefinitions:
    - volumeNumber: 0
      sizeKib: 20971520
```

Treat the stack as fixed once a volume has replicas. Changing `layerStack` by hand later does not encrypt or decrypt data that is already there.

## How the stack is pinned

`blockstor resource-group spawn`, and a create through the REST API, copy the group's `selectFilter.layerStack` onto the new definition. A definition that ends up with no stack in a group that sets one is pinned by the controller, and the satellite builds nothing for it until then. That happens to a definition applied with `kubectl` or GitOps, created with `blockstor resource-definition create --resource-group`, or moved to another group with `blockstor resource-definition modify --resource-group`:

- A definition that holds no data yet gets the group's stack.
- A definition that already holds data keeps `DRBD`, `STORAGE`, the stack its storage was built with. It holds data once a replica has reported DRBD metadata or a device, or once `spec.initialized` is set. If the group asks for a layer this stack lacks, the controller writes the group's stack into the annotation `blockstor.org/unapplied-group-layer-stack` and emits a `LayerStackNotInherited` warning Event on the definition. Such a volume is not what its group promises: a volume with data moved into a LUKS group stays unencrypted. Copy its data to a new volume to get the group's stack.

The controller keeps checking: whenever a definition's stack lacks a layer its group asks for, whether the stack was set by hand or pinned, the annotation names the group's current stack, and a newly flagged definition gets the same warning Event. The annotation goes away once the group no longer asks for the missing layer or is deleted. Changing a group's stack later never reshapes a definition that already has one.

Clones and restores copy bytes, so the new definition takes the stack the source's data was written under. While the source is still waiting for its stack to be pinned, the API answers a clone or a restore with 503 and the CLI exits with an error; retry once the controller has pinned it.

As a last guard, the LUKS layer does not format a device that already carries a signature `blkid -p` recognises, such as DRBD metadata, a filesystem or a partition table. The replica fails with `luks: device already holds data` and names what it found. If the device was created outside blockstor and you have checked that it holds nothing you need, clear it with `wipefs -a <device>`.

List the definitions that lack a layer their group asks for:

```sh
kubectl get resourcedefinitions.blockstor.org \
  -o custom-columns='NAME:.metadata.name,GROUP_STACK:.metadata.annotations.blockstor\.org/unapplied-group-layer-stack' \
  | awk '$2 != "<none>"'
```

## Encryption

Every encrypted volume gets its own random password, stored on its replica wrapped under the cluster master key. A master passphrase unlocks that key; it never opens a disk directly. Set one up once, before the first encrypted volume:

```sh
blockstor encryption create-passphrase '<passphrase>'
```

Or, the way piraeus sets LINSTOR up, put the passphrase into a Secret in `blockstor-system` under the key `MASTER_PASSPHRASE` and name it in the ControllerConfig's `passphraseSecretRef`; the controller creates the master key from it. Keep a copy of the passphrase somewhere safe: without it and without the keyring Secret `blockstor-master-key`, encrypted volumes cannot be opened. A definition with `LUKS` in its stack is refused while the cluster has no master key.

Passphrases can be changed, added and removed without touching a volume: `blockstor encryption modify-passphrase`, `add-passphrase --name`, `remove-passphrase` and `list-passphrases`.

Then create volumes with LUKS in the stack:

```sh
blockstor resource-group create secure --place-count 2 --storage-pool data --layer-list drbd,luks,storage
blockstor volume-group create secure
blockstor resource-group spawn secure secret-volume 10G
```

Growing an encrypted volume resizes every layer in order: the storage below, then LUKS, then DRBD.

### A tenant's own key

A volume can be encrypted under a tenant's key instead of the cluster master key. Its password is then wrapped under that key alone: while the key is there the volume opens on its own, after a reboot as after a move, and once the key is deleted the volume and its snapshots cannot be read by anyone. The cluster master key plays no part.

The key is a Secret in the tenant's namespace with the passphrase under `passphrase`. blockstor only reads it, and only by name, so the namespace grants that:

```yaml
apiVersion: v1
kind: Secret
metadata: {name: volume-key, namespace: tenant-a}
stringData:
  passphrase: "a long passphrase only the tenant chose"
---
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata: {name: blockstor-tenant-key, namespace: tenant-a}
rules:
- {apiGroups: [""], resources: [secrets], resourceNames: [volume-key], verbs: [get]}
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata: {name: blockstor-tenant-key, namespace: tenant-a}
subjects:
- {kind: ServiceAccount, name: blockstor-satellite, namespace: blockstor-system}
- {kind: ServiceAccount, name: blockstor-controller, namespace: blockstor-system}
roleRef: {apiGroup: rbac.authorization.k8s.io, kind: Role, name: blockstor-tenant-key}
```

A volume takes the key its definition names when it is created, from the property `Aux/blockstor.org/tenant-key-ref` on the definition or its resource group. With linstor-csi, put it in the tenant's StorageClass:

```yaml
apiVersion: storage.k8s.io/v1
kind: StorageClass
metadata: {name: tenant-a-encrypted}
provisioner: linstor.csi.linbit.com
parameters:
  linstor.csi.linbit.com/storagePool: data
  linstor.csi.linbit.com/layerList: "drbd luks storage"
  property.linstor.csi.linbit.com/Aux/blockstor.org/tenant-key-ref: tenant-a/volume-key
```

To change the passphrase, write the new one to `passphrase` and keep the old one as `passphrase.previous`. blockstor re-wraps every password under the new one within a few minutes, without touching a disk; drop the old one once `kubectl get resourcedefinitions -o jsonpath='{.items[*].status.encryption.keyIDs}'` shows a single key ID for each of the tenant's volumes. A snapshot or clone stays under the key of its source; one into another tenant's class is refused.

Without the Secret a volume is not opened, and its DRBD replica on that node stays down rather than coming up without a disk, so no node is tainted for lost quorum; the Resource gets one `TenantKeyMissing` Warning Event. Whoever can read the Secret can still read the data, and a volume open at the moment the Secret is deleted stays readable until it is closed.

Limits today:

- A volume keeps the password it was formatted with; changing it is not supported yet.
- A volume formatted with the single cluster passphrase of earlier releases is not opened. Copy its data to a new volume.
