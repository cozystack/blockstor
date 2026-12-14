---
title: "Using the CLI"
linkTitle: "Using the CLI"
weight: 60
description: "Manage nodes, pools, volumes and snapshots with the blockstor command."
---

`blockstor` is the command-line tool for blockstor. It reads your kubeconfig and works on the blockstor custom resources directly, so it needs no port-forward and no API certificate: if `kubectl` can reach the cluster, so can `blockstor`.

The commands follow the `linstor` client's noun-verb grammar, with the same short aliases, so runbooks written for LINSTOR mostly carry over by changing the command name. Tools that speak the LINSTOR REST API, such as `linstor-csi`, keep working against the blockstor API server. The examples on this page use `blockstor`.

## Install

```sh
go install github.com/cozystack/blockstor/cmd/blockstor@v<VERSION>
```

The tool uses the same kubeconfig as `kubectl`: the `KUBECONFIG` variable, then `~/.kube/config`, or the service account when it runs inside a pod.

To pick a cluster on the command line, pass `--kubeconfig <file>` or `--context <name>` after the command, as with `kubectl`, for example `blockstor resource list --context staging`. With either flag the tool uses only that file or context and never falls back to the service account.

## Getting help

```sh
blockstor --help                    # every object and action
blockstor resource create --help    # usage of one command
```

Every object and action has a short alias: `blockstor sp l` is `blockstor storage-pool list`, `blockstor rd c` is `blockstor resource-definition create`, `blockstor r l` is `blockstor resource list`.

Output options that work on list commands:

- `-m` or `--machine-readable` prints JSON.
- `--color=auto|always|never` controls colours. They are on only for a terminal, and `NO_COLOR` turns them off.

## Nodes and storage pools

```sh
blockstor node create worker-1 10.0.0.11
blockstor node list

blockstor physical-storage list
blockstor physical-storage create-device-pool zfs worker-1 /dev/sdb --pool-name data
blockstor storage-pool create lvmthin worker-2 data my_vg/my_thinpool
blockstor storage-pool list
```

A pool on a SAN LUN that several nodes see registers each node to a volume group you created once on the LUN. `shared-lvm` makes thick volumes, `shared-lvm-qcow2` qcow2 volumes; see [Shared-LUN storage](../shared-lun/setup/):

```sh
blockstor storage-pool create shared-lvm worker-1 san san_a --shared-space san-a
```

When a pool's storage is gone for good, declare it lost so that its replicas can be deleted. See [Operations](../operations/#declaring-a-pools-storage-lost):

```sh
blockstor storage-pool lost worker-1 data
```

Take a node out of service. `evacuate` moves its replicas to other nodes; `restore` brings it back:

```sh
blockstor node evacuate worker-2
blockstor node restore worker-2
```

## Resource groups

A resource group holds the policy, and every volume spawned from it gets the same settings:

```sh
blockstor resource-group create replicated --place-count 2 --storage-pool data
blockstor volume-group create replicated
blockstor resource-group list
```

Change the policy later with `blockstor resource-group modify`, for example `--place-count 3`, then apply it to the volumes that already exist with `blockstor resource-group adjust`.

## Volumes

Spawn a volume from a group in one step. This creates the definition, its volume and the replicas:

```sh
blockstor resource-group spawn replicated my-volume 10G
```

Or step by step, without a group policy:

```sh
blockstor resource-definition create my-volume
blockstor volume-definition create my-volume 10G
blockstor resource create my-volume --auto-place 2 --storage-pool data
```

To put replicas on named nodes instead of letting blockstor choose:

```sh
blockstor resource create worker-1 worker-2 my-volume --storage-pool data
```

Inspect the state:

```sh
blockstor resource-definition list
blockstor resource list            # replicas, nodes and DRBD state
blockstor resource list --faulty   # only replicas that are not healthy
blockstor volume list              # sizes and device paths
```

A healthy replicated volume shows `UpToDate` on every replica with data, and a `TieBreaker` when there is an even number of them.

Grow a volume online. Shrinking is refused. `--force` lowers the size in the definition only: the satellite never shrinks a backing device or DRBD, so they keep their size. See [Growing a volume](../operations/#growing-a-volume).

```sh
blockstor volume-definition set-size my-volume 0 20G
```

Turn a diskless replica into one with data, or the other way round:

```sh
blockstor resource toggle-disk worker-3 my-volume --storage-pool data
blockstor resource toggle-disk worker-3 my-volume --diskless
```

Delete a volume with all its replicas:

```sh
blockstor resource-definition delete my-volume
```

## Snapshots

```sh
blockstor snapshot create my-volume before-upgrade
blockstor snapshot list
```

Restore a snapshot as a new volume. This creates the new definition, fills its volumes from the snapshot and places the replicas. The original volume is not touched:

```sh
blockstor snapshot resource restore \
    --from-resource my-volume --from-snapshot before-upgrade --to-resource my-volume-restored
```

`blockstor snapshot resource-definition restore` is another spelling of the same command. To copy a live volume without taking a snapshot yourself, use `blockstor resource-definition clone my-volume my-volume-copy`.

In-place rollback is not available on purpose: it destroys every snapshot newer than the one you roll back to. Restore into a new volume instead.

A snapshot that a restore reads from cannot be deleted until that restore has a replica with every volume `UpToDate`: until then `blockstor snapshot delete` fails with `a restore from this snapshot is not finished` (`linstor snapshot delete` gets a 409), and you retry it later.

```sh
blockstor snapshot delete my-volume before-upgrade
```

## Properties and DRBD options

Nodes, storage pools, resource groups, volume groups, resource definitions, volume definitions, resources and the controller have `set-property`, `list-properties` and `delete-property`. Volumes, snapshots, physical storage and encryption have no property verbs. Resource definitions, volume definitions and the controller also have `drbd-options`; for a resource group, set DRBD options as `DrbdOptions/...` properties. Settings resolve from the controller to the group to the definition to the replica, and the narrowest one wins. See [Resources](../resources/#how-settings-are-inherited).

```sh
blockstor resource-group set-property replicated DrbdOptions/Resource/on-no-quorum suspend-io
blockstor resource-definition list-properties my-volume
```

## Encryption

```sh
blockstor encryption create-passphrase '<passphrase>'
blockstor encryption add-passphrase --name recovery --passphrase-file ./current --new-passphrase-file ./recovery
blockstor encryption list-passphrases
blockstor encryption modify-passphrase --old-passphrase-file ./old --new-passphrase-file ./new
blockstor encryption remove-passphrase recovery
```

`add-passphrase`, `modify-passphrase` and `remove-passphrase` never take a passphrase as an argument. Without the `--*-passphrase-file` flags they ask on the terminal, or read one passphrase per line from stdin. A file is used byte for byte: a newline it ends with is part of the passphrase, as it is in the passphrase Secret, so write the file with `printf '%s'` rather than `echo` unless the newline is meant.

See [Layer stack](../layer-stack/#encryption) before you use it.
