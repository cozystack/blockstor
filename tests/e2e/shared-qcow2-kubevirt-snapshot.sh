#!/usr/bin/env bash
#
# usage: shared-qcow2-kubevirt-snapshot.sh WORK_DIR
#
# Z4 of docs/shared-lun-snapshots.md (section 16), on a stand with
# KubeVirt, CDI and the snapshot controller:
#
#   1. a golden DataVolume imported into a shared qcow2 StorageClass is
#      cloned CLONES times with CDI's `snapshot` strategy and CLONES times
#      with `csi-clone`; the golden volume ends with one frozen layer
#      (S9: a pristine top is reused, not frozen again), and every clone
#      is writable at once;
#   2. a running VM with the guest agent is snapshotted
#      (VirtualMachineSnapshot, the guest frozen by the agent), stopped,
#      restored (VirtualMachineRestore) and started again;
#   3. the VM's disk is given a chain of 8 by eight online snapshots and
#      the VM is live-migrated (S19).
#
# The fence of the VM's node after the migration (section 17) resets a
# node and is run by hand, not here.
#
# Environment:
#   STORAGECLASS         shared qcow2 StorageClass, volumeBindingMode
#                        Immediate or WaitForFirstConsumer (required)
#   VOLUMESNAPSHOTCLASS  its VolumeSnapshotClass (required)
#   IMAGE_URL            a cloud image with qemu-guest-agent enabled
#                        (default: Fedora Cloud)
#   CLONES               clones per strategy (default 50)
#   DISK_SIZE            golden disk size (default 10Gi)
#
# Not run in CI.

set -euo pipefail

WORK_DIR=${1:?work_dir required}
export KUBECONFIG="$WORK_DIR/kubeconfig"

SCRIPT_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=lib.sh
source "$SCRIPT_DIR/lib.sh"

# The CI lanes run every script under tests/e2e/ and set neither
# variable: skip there instead of failing on the missing input.
[ -n "${STORAGECLASS:-}" ] || skip "STORAGECLASS not set (run by hand on a stand with KubeVirt, CDI and a shared qcow2 StorageClass)"
[ -n "${VOLUMESNAPSHOTCLASS:-}" ] || skip "VOLUMESNAPSHOTCLASS not set"

require_workers 2

SC=$STORAGECLASS
VSC=$VOLUMESNAPSHOTCLASS
IMAGE_URL=${IMAGE_URL:-https://download.fedoraproject.org/pub/fedora/linux/releases/41/Cloud/x86_64/images/Fedora-Cloud-Base-Generic-41-1.4.x86_64.qcow2}
CLONES=${CLONES:-50}
DISK_SIZE=${DISK_SIZE:-10Gi}
VNS=e2e-z4

for crd in virtualmachines.kubevirt.io datavolumes.cdi.kubevirt.io volumesnapshots.snapshot.storage.k8s.io; do
    kubectl get crd "$crd" >/dev/null 2>&1 || skip "no $crd on this stand"
done

kubectl get volumesnapshotclass "$VSC" >/dev/null 2>&1 || skip "no VolumeSnapshotClass $VSC"

ORIG_STRATEGY=$(kubectl get storageprofile "$SC" -o jsonpath='{.spec.cloneStrategy}' 2>/dev/null || true)

z4_cleanup() {
    kubectl delete namespace "$VNS" --ignore-not-found --wait=false 2>/dev/null || true
    if [[ -n "$ORIG_STRATEGY" ]]; then
        kubectl patch storageprofile "$SC" --type merge \
            --patch "{\"spec\":{\"cloneStrategy\":\"$ORIG_STRATEGY\"}}" >/dev/null 2>&1 || true
    else
        kubectl patch storageprofile "$SC" --type json \
            --patch '[{"op":"remove","path":"/spec/cloneStrategy"}]' >/dev/null 2>&1 || true
    fi
}
trap z4_cleanup EXIT

kubectl create namespace "$VNS" --dry-run=client -o yaml | kubectl apply -f - >/dev/null

# rd_of prints the resource definition behind a PVC.
rd_of() {
    local pv
    pv=$(kubectl -n "$VNS" get pvc "$1" -o jsonpath='{.spec.volumeName}')
    kubectl get pv "$pv" -o jsonpath='{.spec.csi.volumeHandle}'
}

# chain_len prints the length of the chain of volume 0 of a PVC.
chain_len() {
    local rd
    rd=$(rd_of "$1")
    kubectl get sharedvolumes.blockstor.org -o json |
        jq --arg rd "$rd" '[.items[] | select(.spec.resourceDefinition == $rd)][0].spec.chain // [] | length'
}

wait_dv() {
    local dv=$1 deadline=$((SECONDS + ${2:-1200}))
    until [[ "$(kubectl -n "$VNS" get dv "$dv" -o jsonpath='{.status.phase}' 2>/dev/null)" == "Succeeded" ]]; do
        if (( SECONDS > deadline )); then
            kubectl -n "$VNS" describe dv "$dv" >&2 || true
            echo "FAIL: DataVolume $dv did not succeed" >&2
            exit 1
        fi
        sleep 5
    done
}

wait_jsonpath() {
    local what=$1 path=$2 want=$3 deadline=$((SECONDS + ${4:-600}))
    until [[ "$(kubectl -n "$VNS" get "$what" -o jsonpath="$path" 2>/dev/null)" == "$want" ]]; do
        if (( SECONDS > deadline )); then
            kubectl -n "$VNS" describe "$what" >&2 || true
            echo "FAIL: $what $path != $want" >&2
            exit 1
        fi
        sleep 5
    done
}

dv_from() {
    local name=$1 source=$2
    kubectl -n "$VNS" apply -f - >/dev/null <<EOF
apiVersion: cdi.kubevirt.io/v1beta1
kind: DataVolume
metadata:
  name: $name
spec:
  source: $source
  storage:
    storageClassName: $SC
    volumeMode: Block
    accessModes: [ReadWriteMany]
    resources:
      requests:
        storage: $DISK_SIZE
EOF
}

# ---- 1. golden image and clones -------------------------------------

echo "==> golden DataVolume"
dv_from golden "{\"http\":{\"url\":\"$IMAGE_URL\"}}"
wait_dv golden 3600

for strategy in snapshot csi-clone; do
    echo "==> $CLONES clones by $strategy"
    kubectl patch storageprofile "$SC" --type merge --patch "{\"spec\":{\"cloneStrategy\":\"$strategy\"}}" >/dev/null
    for i in $(seq 1 "$CLONES"); do
        dv_from "c-$strategy-$i" '{"pvc":{"namespace":"'"$VNS"'","name":"golden"}}'
    done
    for i in $(seq 1 "$CLONES"); do
        wait_dv "c-$strategy-$i"
    done
done

got=$(chain_len golden)
if [[ "$got" != "1" ]]; then
    echo "FAIL: the golden volume has $got frozen layers after the clones, want 1 (S9)" >&2
    exit 1
fi

echo "==> every clone is writable at once"
for strategy in snapshot csi-clone; do
    for i in 1 "$CLONES"; do
        kubectl -n "$VNS" apply -f - >/dev/null <<EOF
apiVersion: v1
kind: Pod
metadata:
  name: w-$strategy-$i
spec:
  restartPolicy: Never
  containers:
    - name: w
      image: busybox
      command: ["sh", "-c", "dd if=/dev/urandom of=/dev/xvda bs=1M count=16 seek=1024 oflag=direct conv=fsync"]
      volumeDevices:
        - name: d
          devicePath: /dev/xvda
  volumes:
    - name: d
      persistentVolumeClaim:
        claimName: c-$strategy-$i
EOF
        wait_jsonpath "pod/w-$strategy-$i" '{.status.phase}' Succeeded 300
        kubectl -n "$VNS" delete pod "w-$strategy-$i" --wait=true >/dev/null
    done
done

# ---- 2. VM snapshot and restore -------------------------------------

echo "==> VM with the guest agent"
kubectl -n "$VNS" apply -f - >/dev/null <<EOF
apiVersion: kubevirt.io/v1
kind: VirtualMachine
metadata:
  name: vm1
spec:
  runStrategy: Always
  template:
    spec:
      domain:
        devices:
          disks:
            - name: root
              disk: {bus: virtio}
            - name: cloudinit
              disk: {bus: virtio}
        resources:
          requests: {memory: 1Gi}
      volumes:
        - name: root
          persistentVolumeClaim: {claimName: c-snapshot-1}
        - name: cloudinit
          cloudInitNoCloud:
            userData: |
              #cloud-config
              runcmd:
                - [systemctl, enable, --now, qemu-guest-agent]
EOF
wait_jsonpath "vmi/vm1" '{.status.conditions[?(@.type=="AgentConnected")].status}' True 900

snapshot_vm() {
    local name=$1
    kubectl -n "$VNS" apply -f - >/dev/null <<EOF
apiVersion: snapshot.kubevirt.io/v1beta1
kind: VirtualMachineSnapshot
metadata:
  name: $name
spec:
  source: {apiGroup: kubevirt.io, kind: VirtualMachine, name: vm1}
EOF
    wait_jsonpath "vmsnapshot/$name" '{.status.readyToUse}' true 600
    local ind
    ind=$(kubectl -n "$VNS" get vmsnapshot "$name" -o jsonpath='{.status.indications}')
    [[ "$ind" == *GuestAgent* ]] || { echo "FAIL: $name taken without the guest agent: $ind" >&2; exit 1; }
}

echo "==> VirtualMachineSnapshot of the running VM"
snapshot_vm s0

echo "==> VirtualMachineRestore"
kubectl -n "$VNS" patch vm vm1 --type merge --patch '{"spec":{"runStrategy":"Halted"}}' >/dev/null
kubectl -n "$VNS" wait vmi/vm1 --for=delete --timeout=300s >/dev/null 2>&1 || true
kubectl -n "$VNS" apply -f - >/dev/null <<EOF
apiVersion: snapshot.kubevirt.io/v1beta1
kind: VirtualMachineRestore
metadata:
  name: r0
spec:
  target: {apiGroup: kubevirt.io, kind: VirtualMachine, name: vm1}
  virtualMachineSnapshotName: s0
EOF
wait_jsonpath "vmrestore/r0" '{.status.complete}' true 600
kubectl -n "$VNS" patch vm vm1 --type merge --patch '{"spec":{"runStrategy":"Always"}}' >/dev/null
wait_jsonpath "vmi/vm1" '{.status.conditions[?(@.type=="AgentConnected")].status}' True 900

# ---- 3. a chain of 8, then a live migration -------------------------

echo "==> eight online snapshots"
for i in $(seq 1 8); do
    snapshot_vm "c$i"
done

root=$(kubectl -n "$VNS" get vm vm1 -o jsonpath='{.spec.template.spec.volumes[?(@.name=="root")].persistentVolumeClaim.claimName}')
echo "    chain of $root: $(chain_len "$root")"

echo "==> live migration"
from=$(kubectl -n "$VNS" get vmi vm1 -o jsonpath='{.status.nodeName}')
kubectl -n "$VNS" apply -f - >/dev/null <<EOF
apiVersion: kubevirt.io/v1
kind: VirtualMachineInstanceMigration
metadata:
  name: m1
spec:
  vmiName: vm1
EOF
wait_jsonpath "vmim/m1" '{.status.phase}' Succeeded 900
to=$(kubectl -n "$VNS" get vmi vm1 -o jsonpath='{.status.nodeName}')
[[ "$from" != "$to" ]] || { echo "FAIL: the VM did not move off $from" >&2; exit 1; }
wait_jsonpath "vmi/vm1" '{.status.conditions[?(@.type=="AgentConnected")].status}' True 300

echo "PASS: Z4 (migrated $from -> $to)"
