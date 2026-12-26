# Native CSI for local raw-block volumes

The experimental driver `csi.blockstor.org` provisions local LVM-thin
volumes through the Kubernetes API. The blockstor controller and
satellite reconcile the storage objects, and the node plugin exposes the
resulting block device to kubelet.

Use a dedicated StorageClass with `WaitForFirstConsumer`. A volume stays
on the worker selected for its first consumer. This driver supports one
raw-block `ReadWriteOnce` consumer at a time with write access. It rejects
read-only publication. Use the existing
[`linstor-csi` integration](usage.md#dynamic-provisioning-piraeus-components--the-linstor-csi-driver)
for filesystem volumes, replicas, volume expansion and snapshots.

## Install on a test cluster

Install blockstor CRDs, the controller and the satellites. Register at
least one worker and a **local LVM-thin** pool named `data`, using the
[installation and pool registration guide](usage.md). Both
`blockstor storage-pool create lvmthin` and an adopted pool with
`StorDriver/StorPoolName: <vg>/<thinpool>` provide the backing configuration.

The example assumes Linux workers with `openat2` support
(Linux 5.6 or newer), kubelet using
`/var/lib/kubelet`, and mount propagation enabled. The node plugin runs
privileged in `blockstor-system` and is limited to workers labeled
`blockstor.org/native-csi=true`. Label only workers whose local pool is
ready. Build the image and push it to a registry those workers can pull
from.

```sh
CSI_IMAGE=registry.example.com/blockstor-csi:dev
docker build -f Dockerfile.csi -t "$CSI_IMAGE" .
docker push "$CSI_IMAGE"

kubectl label node worker-1 blockstor.org/native-csi=true
kubectl kustomize config/csi |
  sed "s#image: blockstor-csi:dev#image: $CSI_IMAGE#g" |
  kubectl apply -f -

kubectl -n blockstor-system rollout status deployment/blockstor-csi-controller --timeout=3m
kubectl -n blockstor-system rollout status daemonset/blockstor-csi-node --timeout=3m
kubectl get csidriver csi.blockstor.org
```

Replace `worker-1` with the worker's Kubernetes name. The registrar
advertises its node name under the `csi.blockstor.org/node` topology key.
The controller requires the external provisioner's `--strict-topology`
flag so it receives the worker selected by the scheduler.

## Provision and check a volume

Use a disposable claim for this check.

```sh
kubectl create namespace blockstor-csi-test
kubectl apply -f - <<'EOF'
apiVersion: storage.k8s.io/v1
kind: StorageClass
metadata:
  name: blockstor-native-local
provisioner: csi.blockstor.org
parameters:
  storagePool: data
reclaimPolicy: Delete
volumeBindingMode: WaitForFirstConsumer
---
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: raw-data
  namespace: blockstor-csi-test
spec:
  storageClassName: blockstor-native-local
  accessModes: [ReadWriteOnce]
  volumeMode: Block
  resources:
    requests:
      storage: 1Gi
EOF

cat > blockstor-csi-test-pod.yaml <<'EOF'
apiVersion: v1
kind: Pod
metadata:
  name: raw-block
  namespace: blockstor-csi-test
spec:
  nodeSelector:
    blockstor.org/native-csi: "true"
  containers:
    - name: shell
      image: busybox:1.36
      command: ["sleep", "3600"]
      securityContext:
        runAsUser: 0
      volumeDevices:
        - name: data
          devicePath: /dev/test-volume
  volumes:
    - name: data
      persistentVolumeClaim:
        claimName: raw-data
EOF

kubectl apply -f blockstor-csi-test-pod.yaml
kubectl -n blockstor-csi-test wait --for=condition=Ready pod/raw-block --timeout=5m
kubectl -n blockstor-csi-test get pvc raw-data
kubectl -n blockstor-csi-test exec raw-block -- sh -c 'printf blockstor | dd of=/dev/test-volume bs=9 count=1 conv=fsync'
kubectl -n blockstor-csi-test delete pod raw-block --timeout=2m
kubectl apply -f blockstor-csi-test-pod.yaml
kubectl -n blockstor-csi-test wait --for=condition=Ready pod/raw-block --timeout=5m
kubectl -n blockstor-csi-test exec raw-block -- dd if=/dev/test-volume bs=9 count=1
```

The PVC should be `Bound`. The replacement pod must be on the same
worker, and the last command should print `blockstor`. Check the PV's
node affinity and use the volume handle's part before the colon to find
the ResourceDefinition.

```sh
pv=$(kubectl -n blockstor-csi-test get pvc raw-data -o jsonpath='{.spec.volumeName}')
handle=$(kubectl get pv "$pv" -o jsonpath='{.spec.csi.volumeHandle}')
kubectl get resourcedefinitions.blockstor.org "${handle%%:*}"
```

Remove the pod before deleting its claim. The claim's `Delete` reclaim
policy removes the test data and the materialized LVM volume.

```sh
kubectl -n blockstor-csi-test delete pod raw-block --timeout=2m
kubectl -n blockstor-csi-test delete pvc raw-data --timeout=2m
kubectl wait --for=delete --timeout=3m "pv/$pv"
kubectl wait --for=delete --timeout=3m "resourcedefinitions.blockstor.org/${handle%%:*}"
kubectl delete storageclass blockstor-native-local
kubectl delete namespace blockstor-csi-test
```

## Diagnose failures

- For a Pending PVC, check its events and the free capacity of the
  `data` pool on the selected node. The pool must be local and online.
- For a FailedMount event, check the `blockstor-csi-node` pod on that
  worker. The driver requires a ready block device whose LVM path
  matches the owned storage objects.
- For a volume in deletion, check the replica and its satellite. The
  controller waits for the replica's foreground cleanup before
  acknowledging deletion.

The driver accepts volume requests from 4 MiB to 1 PiB after rounding
up to KiB, and uses 4 MiB for a smaller request. It rejects a finite CSI
`limit_bytes` because LVM can round volumes to a pool-specific extent size.
