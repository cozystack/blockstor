# Native CSI driver proposal

The [Quickstart](../site/content/en/docs/quickstart.md) uses the existing
`linstor-csi` integration. A native driver would let Kubernetes provision
volumes through the blockstor CRD store and make the LINSTOR REST API optional
for CSI-only clusters.

## First release

Use the driver name `csi.blockstor.org` and a dedicated StorageClass with
`WaitForFirstConsumer`. Start with dynamically provisioned, single-node
`ReadWriteOnce` raw block volumes on a named local LVM-thin pool. The node
chosen by the scheduler must have the pool. Return that node's topology with
the volume so a replacement pod can only mount it there.

Use a controller Deployment with the external provisioner and a node
DaemonSet with the node-driver registrar. Keep the node's block device and
kubelet mount paths in the DaemonSet. The node service reads the materialized
device path from the resource's per-volume status. It waits for the current
resource to be ready and checks that the path resolves to a block device
before publishing it. It rejects a request to publish the volume on a
different node.

The controller uses the existing store and placement logic. Persist the
volume ID, chosen node, pool and request capacity in Kubernetes so
`CreateVolume` can resume after a restart. A matching retry returns the
same volume. A retry with an incompatible capacity range or topology fails
without reassigning the volume. Deletion must check the ownership marker and
wait for the blockstor finalizers before reporting success.

Implement identity and probe, topology-aware create and delete, capability
validation, and node publish and unpublish. Advertise the raw-block
single-node capability and use `attachRequired: false` for this first
release. The node plugin bind-mounts the selected block device without
formatting it. Preserve an existing matching mount on a retry and reject
a target already mounted from a different device.

## Acceptance tests

1. Against envtest, repeat creation across controller restarts, exercise
   conflicting requests for one volume name, and verify that deleting the
   same volume twice only removes objects owned by the driver.
2. On the Talos stand, provision a raw-block PVC, write known bytes, replace
   the pod, and read the bytes back. Check that scheduling respects the PV's
   node affinity, that the driver refuses a publish on another node and that
   cleanup removes the PV, resource and its backing LV.
3. Exercise repeated stage-free publish and unpublish calls with real
   kubelet mount propagation. Include an occupied target and a missing
   device, then run CSI sanity for the declared capabilities.

Add filesystem volumes, online expansion, replicated volumes and snapshots
in separate changes with their own data-path tests. Shared-LUN attachment and
encryption depend on their respective backend support. Existing
`linstor.csi.linbit.com` PVs keep their driver and volume handles. Migration
requires an explicit procedure for handing over ownership of those volumes.
