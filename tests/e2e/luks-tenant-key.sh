#!/usr/bin/env bash
#
# usage: luks-tenant-key.sh WORK_DIR
#
# A LUKS volume under a tenant key (docs/encryption-keys.md section 13):
# its password is wrapped under a key derived from a Secret in the tenant's
# namespace, not under the cluster master key.
#
# Setup:
#   - namespace e2e-tenant-key with a Secret `volume-key` (key `passphrase`)
#     and a Role letting blockstor's satellite and controller read it
#   - a 1-replica RD on worker-1, LayerStack=["LUKS","STORAGE"], naming the
#     Secret in spec.encryption.keySecretRef
# Steps:
#   1. the volume is formatted and opened; the replica's password is
#      wrapped under a key ID that is not the cluster keyring's
#   2. write a pattern
#   3. change the passphrase, keeping the old one as `passphrase.previous`:
#      the controller re-wraps the password under the new version and the
#      definition's status lists only it
#   4. drop the old passphrase, close the mapper, restart the satellites:
#      the volume reopens unattended and the pattern reads back
#   5. delete the Secret, close the mapper, restart the satellites: the
#      volume is not opened again (TenantKeyMissing), nothing is formatted
# Expected:
#   - the volume opens with the tenant key present and only then

set -euo pipefail

WORK_DIR=${1:?work_dir required}
export KUBECONFIG="$WORK_DIR/kubeconfig"

SCRIPT_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=lib.sh
source "$SCRIPT_DIR/lib.sh"

require_workers 1

RD=e2e-luks-tenant-key
N1=$WORKER_1
SIZE_KIB=131072    # 128 MiB
TENANT_NS=e2e-tenant-key
SECRET=volume-key
STORPOOL=${STORPOOL:-stand}
MAPPER=${RD}-0-luks

register_strict_cleanup "$RD"

echo ">> tenant namespace, key Secret, and the Role blockstor reads it with"
kubectl create namespace "$TENANT_NS" --dry-run=client -o yaml | kubectl apply -f - >/dev/null
kubectl -n "$TENANT_NS" create secret generic "$SECRET" \
    --from-literal=passphrase='first tenant passphrase' --dry-run=client -o yaml | kubectl apply -f - >/dev/null
cat <<EOF2 | kubectl apply -f - >/dev/null
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata: {name: blockstor-tenant-key, namespace: ${TENANT_NS}}
rules:
- {apiGroups: [""], resources: [secrets], resourceNames: [${SECRET}], verbs: [get]}
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata: {name: blockstor-tenant-key, namespace: ${TENANT_NS}}
subjects:
- {kind: ServiceAccount, name: blockstor-satellite, namespace: ${NS}}
- {kind: ServiceAccount, name: blockstor-controller, namespace: ${NS}}
roleRef: {apiGroup: rbac.authorization.k8s.io, kind: Role, name: blockstor-tenant-key}
EOF2

echo ">> apply ${RD} under the tenant key"
cat <<EOF2 | kubectl apply -f -
apiVersion: blockstor.org/v1alpha1
kind: ResourceDefinition
metadata: {name: ${RD}}
spec:
  layerStack: ["LUKS", "STORAGE"]
  encryption:
    keySecretRef: {namespace: ${TENANT_NS}, name: ${SECRET}}
  volumeDefinitions:
    - {volumeNumber: 0, sizeKib: ${SIZE_KIB}}
---
apiVersion: blockstor.org/v1alpha1
kind: Resource
metadata: {name: ${RD}.${N1}}
spec:
  resourceDefinitionName: ${RD}
  nodeName: ${N1}
  props: {StorPoolName: ${STORPOOL}}
EOF2

mapper_open() {
    on_node "$N1" bash -c "test -e /dev/mapper/${MAPPER}"
}

wait_mapper() {
    local deadline=$(( $(date +%s) + 90 ))
    while (( $(date +%s) < deadline )); do
        if mapper_open; then
            return 0
        fi
        sleep 2
    done
    echo "FAIL: /dev/mapper/${MAPPER} not present after 90s"
    kubectl get events -A --field-selector "involvedObject.name=${RD}.${N1}" 2>&1 | tail -10 || true
    exit 1
}

restart_satellites() {
    kubectl -n "${NS}" rollout restart daemonset blockstor-satellite
    kubectl -n "${NS}" rollout status daemonset blockstor-satellite --timeout=180s
}

key_id() {
    kubectl get resources.blockstor.org "${RD}.${N1}" -o jsonpath='{.spec.volumes[0].luksKey.keyID}'
}

echo ">> wait for luksFormat + luksOpen"
wait_mapper

first_key=$(key_id)
cluster_key=$(kubectl -n "$NS" get secret blockstor-master-key -o jsonpath='{.data.keyring\.json}' 2>/dev/null \
    | base64 -d 2>/dev/null | python3 -c 'import json,sys; print(json.load(sys.stdin)["keyID"])' 2>/dev/null || true)
if [[ -z "$first_key" ]]; then
    echo "FAIL: the replica stores no password"
    exit 1
fi
if [[ -n "$cluster_key" && "$first_key" == "$cluster_key" ]]; then
    echo "FAIL: the password is wrapped under the cluster master key ${cluster_key}"
    exit 1
fi

echo ">> write a 4 MiB pattern"
md5_pre=$(write_random "$N1" "/dev/mapper/${MAPPER}" 4194304)

echo ">> change the passphrase, keep the old one while the controller re-wraps"
kubectl -n "$TENANT_NS" create secret generic "$SECRET" \
    --from-literal=passphrase='second tenant passphrase' \
    --from-literal=passphrase.previous='first tenant passphrase' \
    --dry-run=client -o yaml | kubectl apply -f - >/dev/null
# The controller reads the Secret by name every few minutes; a spec change
# makes it look now.
kubectl patch resourcedefinitions.blockstor.org "$RD" --type=merge \
    -p '{"spec":{"props":{"Aux/e2e-rotation":"1"}}}' >/dev/null

deadline=$(( $(date +%s) + 120 ))
rewrapped=0
while (( $(date +%s) < deadline )); do
    ids=$(kubectl get resourcedefinitions.blockstor.org "$RD" -o jsonpath='{.status.encryption.keyIDs[*]}')
    now_key=$(key_id)
    if [[ -n "$ids" && "$ids" != *" "* && "$ids" == "$now_key" && "$now_key" != "$first_key" ]]; then
        rewrapped=1
        break
    fi
    sleep 3
done
if (( rewrapped == 0 )); then
    echo "FAIL: the password was not re-wrapped under the new passphrase (key ${first_key} -> $(key_id), status: ${ids:-none})"
    exit 1
fi

echo ">> drop the old passphrase; the volume reopens under the new one"
kubectl -n "$TENANT_NS" create secret generic "$SECRET" \
    --from-literal=passphrase='second tenant passphrase' --dry-run=client -o yaml | kubectl apply -f - >/dev/null
on_node "$N1" cryptsetup close "$MAPPER"
restart_satellites
wait_mapper

md5_post=$(read_md5 "$N1" "/dev/mapper/${MAPPER}" 4194304)
if [[ "$md5_pre" != "$md5_post" ]]; then
    echo "FAIL: data changed across the key change (pre=$md5_pre post=$md5_post)"
    exit 1
fi

echo ">> delete the key: the volume is not opened again"
kubectl -n "$TENANT_NS" delete secret "$SECRET" --wait=true >/dev/null
on_node "$N1" cryptsetup close "$MAPPER"
restart_satellites

deadline=$(( $(date +%s) + 60 ))
refused=0
while (( $(date +%s) < deadline )); do
    if mapper_open; then
        echo "FAIL: the volume opened again without its tenant key"
        exit 1
    fi
    if kubectl get events -A --field-selector "involvedObject.name=${RD}.${N1},reason=TenantKeyMissing" \
        -o name 2>/dev/null | grep -q .; then
        refused=1
        break
    fi
    sleep 3
done
if (( refused == 0 )); then
    echo "FAIL: no TenantKeyMissing event in 60s"
    kubectl get events -A --field-selector "involvedObject.name=${RD}.${N1}" 2>&1 | tail -10 || true
    exit 1
fi
if mapper_open; then
    echo "FAIL: the volume opened again without its tenant key"
    exit 1
fi

kubectl delete namespace "$TENANT_NS" --wait=false >/dev/null

echo ">> LUKS-TENANT-KEY OK (open under the tenant key → re-wrap on change → reopen → refused once the key is gone)"
