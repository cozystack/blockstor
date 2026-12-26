---
title: "Quickstart"
linkTitle: "Quickstart"
weight: 15
description: "Install blockstor and verify that a Kubernetes volume keeps its data."
---

Install blockstor on an existing Kubernetes cluster, provision a 1 GiB
persistent volume, and read a file from it after replacing the pod. Use a
test cluster without a LINSTOR or Piraeus installation, since the example
installs the cluster-wide `linstor.csi.linbit.com` driver.

## Before you start

- Use Bash with `kubectl`, `git`, `curl`, and `sha256sum`. Check the current
  context with `kubectl config current-context`. Your account needs permission
  to install CRDs, RBAC and workloads.
- Use three schedulable Linux workers with DRBD 9 loaded. Two will hold data
  and the third can hold a diskless quorum vote. Use the standard kubelet root
  directory, `/var/lib/kubelet`, for this example. See
  [Networking and ports](../networking/) for the required node connectivity.
- Prepare an existing LVM thin pool on each of the three workers. Check the
  volume group, thin-pool name, and available space with `sudo lvs` on each
  worker. The example uses `vg_data/thin` and registers that backing pool as
  `data` in blockstor. See [Installation](../installation/) for other backends.
- Use a cluster that permits privileged CSI and satellite pods in
  `blockstor-system`. Check that [cert-manager](https://cert-manager.io/docs/installation/)
  is installed and that its webhook is ready. It issues the API server's
  serving certificate and the CSI client's certificates.

## 1. Install the release

If cert-manager is missing, install a release supported by your Kubernetes
version. The following command installs cert-manager v1.22.0 on Kubernetes 1.35.

```bash
kubectl apply -f https://github.com/cert-manager/cert-manager/releases/download/v1.22.0/cert-manager.yaml
```

See the [cert-manager release matrix](https://cert-manager.io/docs/releases/)
for other Kubernetes versions. Reuse an existing installation when present.

Use the same release for the manifest checkout, images, and CLI. This example
uses [v0.4.1](https://github.com/cozystack/blockstor/releases/tag/v0.4.1).

```bash
set -euo pipefail
release=v0.4.1
git clone --branch "$release" --depth 1 https://github.com/cozystack/blockstor.git
cd blockstor

kubectl -n cert-manager rollout status deployment/cert-manager-webhook --timeout=2m
kubectl apply -f config/crd/bases/
kubectl wait --for=condition=Established --timeout=2m \
  crd/nodes.blockstor.org crd/storagepools.blockstor.org

image_tag=${release#v}
mkdir -p rendered
for kind in deploy apiserver-deploy satellite-daemonset; do
  sed "s#__REGISTRY__/\(blockstor-[a-z]*\):dev#ghcr.io/cozystack/\1:${image_tag}#g" \
    "stand/blockstor-${kind}.yaml" > "rendered/blockstor-${kind}.yaml"
done

kubectl apply -f rendered/blockstor-deploy.yaml
kubectl apply -f stand/blockstor-apiserver-tls.yaml
kubectl -n blockstor-system wait --for=condition=Ready --timeout=3m \
  certificate/blockstor-apiserver-server certificate/blockstor-satellite-stream
kubectl apply -f rendered/blockstor-apiserver-deploy.yaml
kubectl apply -f rendered/blockstor-satellite-daemonset.yaml

kubectl -n blockstor-system rollout status deployment/blockstor-controller --timeout=5m
kubectl -n blockstor-system rollout status deployment/blockstor-apiserver --timeout=5m
kubectl -n blockstor-system rollout status daemonset/blockstor-satellite --timeout=5m
```

If cert-manager runs in a different namespace, use that namespace for its
webhook check. All blockstor workloads run in `blockstor-system`.

## 2. Register the three workers and their pools

Download the Linux CLI for your workstation's architecture. Use `arm64`
instead of `amd64` on Linux ARM64, or pick the asset for your OS from the
[release](https://github.com/cozystack/blockstor/releases/tag/v0.4.1).

```bash
cli=blockstor-linux-amd64
release_url="https://github.com/cozystack/blockstor/releases/download/${release}"
curl -fsSLO "${release_url}/${cli}"
curl -fsSLO "${release_url}/SHA256SUMS"
grep -F "  ${cli}" SHA256SUMS | sha256sum -c -
mkdir -p "$HOME/.local/bin"
install -m 0755 "$cli" "$HOME/.local/bin/blockstor"
export PATH="$HOME/.local/bin:$PATH"

kubectl get nodes -o wide
```

Replace `worker-1` through `worker-3` below with the Kubernetes node names.
This example uses their IPv4 `InternalIP` addresses for replication. If your
cluster has a dedicated storage network, use its corresponding reachable
addresses instead.

```bash
workers=(worker-1 worker-2 worker-3)
for worker in "${workers[@]}"; do
  address=$(kubectl get node "$worker" \
    -o jsonpath='{.status.addresses[?(@.type=="InternalIP")].address}')
  blockstor node create "$worker" "$address"
  blockstor node set-property "$worker" Aux/topology/linbit.com/hostname "$worker"
  blockstor storage-pool create lvmthin "$worker" data vg_data/thin
done

blockstor node list
blockstor storage-pool list
```

Wait for all three nodes to show as online and for the three `data` pools to
show free and total capacity. The CLI uses your kubeconfig, just like
`kubectl`. Node and pool registration in this example is for a fresh cluster.
The hostname property keeps Piraeus's topology checks aligned with the CSI
node registration on v0.4.1.

## 3. Install CSI in external-controller mode

Install Piraeus in `blockstor-system` so it can issue CSI client certificates
using the existing `blockstor-api-ca` Issuer. Run these commands from the
release checkout. The CSI manifests are pinned to Piraeus v2.10.0.

```bash
mkdir -p rendered/piraeus
cat > rendered/piraeus/kustomization.yaml <<'EOF'
apiVersion: kustomize.config.k8s.io/v1beta1
kind: Kustomization
namespace: blockstor-system
resources:
  - https://github.com/piraeusdatastore/piraeus-operator//config/default?ref=v2.10.0
patches:
  - target:
      kind: Namespace
    patch: |-
      $patch: delete
      apiVersion: v1
      kind: Namespace
      metadata:
        name: unused
EOF
kubectl apply --server-side -k rendered/piraeus
kubectl wait --for=condition=Established --timeout=2m crd/linstorclusters.piraeus.io
kubectl -n blockstor-system rollout status \
  deployment/piraeus-operator-controller-manager --timeout=5m

kubectl label node "${workers[@]}" blockstor.org/csi-worker=true
kubectl get nodes -l blockstor.org/piraeus-satellite=enabled
```

The last command should return no nodes. This unused selector keeps Piraeus
satellites off the cluster. The CSI workloads override it with the label on
the three workers. Blockstor's own satellites provide the data path.

```bash
kubectl apply -f - <<'EOF'
apiVersion: piraeus.io/v1
kind: LinstorCluster
metadata:
  name: linstorcluster
spec:
  externalController:
    url: https://blockstor-apiserver.blockstor-system.svc:3371
  apiTLS:
    certManager:
      name: blockstor-api-ca
      kind: Issuer
  nodeSelector:
    blockstor.org/piraeus-satellite: enabled
  csiController:
    enabled: true
    podTemplate:
      spec:
        nodeSelector:
          $patch: replace
          blockstor.org/csi-worker: "true"
  csiNode:
    enabled: true
    podTemplate:
      spec:
        nodeSelector:
          $patch: replace
          blockstor.org/csi-worker: "true"
  highAvailabilityController:
    enabled: false
  affinityController:
    enabled: false
  nfsServer:
    enabled: false
EOF

kubectl wait --for=condition=Available linstorcluster/linstorcluster --timeout=5m
kubectl -n blockstor-system rollout status deployment/linstor-csi-controller --timeout=5m
kubectl -n blockstor-system rollout status daemonset/linstor-csi-node --timeout=5m
kubectl get csidriver linstor.csi.linbit.com
kubectl get linstorsatellites.piraeus.io
```

The CSI driver should be registered and the Piraeus satellite list empty.

## 4. Provision a volume and verify persistence

Create a StorageClass for two diskful replicas, a PVC, and a pod that writes
to the volume. The sample pod runs on one of the nodes with the CSI plugin.
With `WaitForFirstConsumer`, the PVC can stay `Pending` until the scheduler
assigns the first pod to a worker.

```bash
kubectl create namespace blockstor-demo --dry-run=client -o yaml | kubectl apply -f -
cat > rendered/demo-volume.yaml <<'EOF'
apiVersion: storage.k8s.io/v1
kind: StorageClass
metadata:
  name: blockstor-demo
provisioner: linstor.csi.linbit.com
parameters:
  linstor.csi.linbit.com/storagePool: data
  linstor.csi.linbit.com/placementCount: "2"
reclaimPolicy: Delete
volumeBindingMode: WaitForFirstConsumer
---
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: demo-data
  namespace: blockstor-demo
spec:
  accessModes: [ReadWriteOnce]
  storageClassName: blockstor-demo
  resources:
    requests:
      storage: 1Gi
EOF
kubectl apply -f rendered/demo-volume.yaml

cat > rendered/demo-pod.yaml <<'EOF'
apiVersion: v1
kind: Pod
metadata:
  name: demo
  namespace: blockstor-demo
spec:
  nodeSelector:
    blockstor.org/csi-worker: "true"
  containers:
    - name: shell
      image: busybox:1.36
      command: ["sleep", "3600"]
      volumeMounts:
        - name: data
          mountPath: /data
  volumes:
    - name: data
      persistentVolumeClaim:
        claimName: demo-data
EOF
kubectl apply -f rendered/demo-pod.yaml
kubectl -n blockstor-demo wait --for=condition=Ready pod/demo --timeout=5m
kubectl -n blockstor-demo get pvc demo-data
pv=$(kubectl -n blockstor-demo get pvc demo-data -o jsonpath='{.spec.volumeName}')
volume=$(kubectl get pv "$pv" -o jsonpath='{.spec.csi.volumeHandle}')
kubectl get resourcedefinitions.blockstor.org "$volume"
blockstor resource list

kubectl -n blockstor-demo exec demo -- sh -c 'echo hello-from-blockstor > /data/hello; sync'
kubectl -n blockstor-demo delete pod demo --timeout=2m
kubectl apply -f rendered/demo-pod.yaml
kubectl -n blockstor-demo wait --for=condition=Ready pod/demo --timeout=5m
kubectl -n blockstor-demo exec demo -- cat /data/hello
```

The PVC should be `Bound`. Once replication converges, the resource list
shows two `UpToDate` diskful replicas and a diskless tiebreaker. The last
command prints `hello-from-blockstor`. Only the first pod wrote the file.

## If a step stalls

| What you see | Where to look |
|---|---|
| An API server or CSI pod reports a missing TLS Secret | Run `kubectl -n blockstor-system get certificate,issuer` and describe the Certificate that is not ready. |
| The CSI node DaemonSet has no ready pods | Check its rollout and the worker labels with `kubectl get nodes -l blockstor.org/csi-worker=true`. |
| The PVC is still Pending after scheduling | Run `kubectl -n blockstor-demo describe pvc demo-data`. Check that the `data` pools have room for two replicas on different nodes. |
| The pod is stuck mounting the volume | Run `kubectl -n blockstor-demo describe pod demo`. Start with its mount or attach event and check the CSI node pod on that worker. |

## Clean up the example

Delete the pod before the claim. With the example's `Delete` reclaim policy,
deleting the claim also deletes its PV and the blockstor volume, including the
test data. Look for its removal before deleting the test StorageClass.

```bash
kubectl -n blockstor-demo delete pod demo --timeout=2m
kubectl -n blockstor-demo delete pvc demo-data --timeout=2m
kubectl wait --for=delete --timeout=3m "pv/$pv"
kubectl wait --for=delete --timeout=3m "resourcedefinitions.blockstor.org/$volume"
kubectl delete storageclass blockstor-demo
kubectl delete namespace blockstor-demo
```

Continue with [CSI and StorageClasses](../csi/) for other provisioning
options, [Day-2 operations](../operations/) for common cluster tasks, and
[Troubleshooting](../troubleshooting/) for diagnostics.
