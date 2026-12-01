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
#   5. linstor-csi's path through REST, on a DRBD-over-LUKS group naming
#      the key the way a StorageClass does: before every volume, read the
#      group back and require the property as written (linstor-csi
#      refuses the group otherwise), set it, spawn. Two volumes on the
#      one group, then a restore of the first into a third definition of
#      the group; a restore into a definition under the master key is
#      refused by both restore doors with nothing written
#   6. delete the Secret, close the mapper, restart the satellites: the
#      volume is not opened again (TenantKeyMissing), nothing is formatted
#   7. the DRBD-over-LUKS volume, its mapper closed and brought up by hand
#      without its disk, as a pass that lost the mapper before its adjust
#      leaves it: after a satellite restart the resource is down on the
#      node, stays down, and no node carries the lost-quorum taint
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

# linstor-csi's path (step 5): a group per StorageClass, its volumes, a
# restore, and a definition under the master key to restore into.
RG=e2e-tenant-key-sc
CSI_RD1=e2e-tk-csi-1
CSI_RD2=e2e-tk-csi-2
CSI_RESTORE=e2e-tk-csi-restore
MASTER_RD=e2e-tk-master
CSI_SNAP=e2e-tk-snap
KEY_PROP=Aux/blockstor.org/tenant-key-ref

register_strict_cleanup "$RD" "$CSI_RD1" "$CSI_RD2" "$CSI_RESTORE" "$MASTER_RD"

PF_PORT=$(python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1]); s.close()')
kubectl -n "$NS" port-forward deploy/blockstor-apiserver "$PF_PORT":3370 >/tmp/luks-tenant-key-pf.log 2>&1 &
PF_PID=$!
API="http://127.0.0.1:${PF_PORT}"

local_cleanup() {
    kill "$PF_PID" 2>/dev/null || true
    wait "$PF_PID" 2>/dev/null || true
    kubectl delete resourcegroups.blockstor.org "$RG" --ignore-not-found --timeout=10s >/dev/null 2>&1 || true
}
# The strict cleanup reads the scenario's exit status first.
trap 'rc=$?; local_cleanup; (exit "$rc"); _strict_cleanup_trap' EXIT

for _ in $(seq 1 30); do
    if curl -sf -m1 "${API}/v1/healthz" >/dev/null 2>&1; then
        break
    fi
    sleep 0.5
done

# api METHOD PATH [BODY]: prints the HTTP status, the body goes to
# /tmp/luks-tenant-key-resp.json.
api() {
    local method=$1 path=$2 body=${3:-}
    if [[ -n "$body" ]]; then
        curl -s -o /tmp/luks-tenant-key-resp.json -w '%{http_code}' -X "$method" \
            -H 'Content-Type: application/json' "${API}${path}" -d "$body"
    else
        curl -s -o /tmp/luks-tenant-key-resp.json -w '%{http_code}' -X "$method" "${API}${path}"
    fi
}

# api_ok METHOD PATH [BODY]: api, failing the scenario on a status >= 300.
api_ok() {
    local code
    code=$(api "$@")
    if (( code >= 300 )); then
        echo "FAIL: $1 $2 answered ${code}: $(cat /tmp/luks-tenant-key-resp.json)"
        exit 1
    fi
}

# blockstor refuses a LUKS layer stack on a group or definition while the
# cluster has no master key, tenant key or not, and Cozystack always has
# one. The tenant key's volumes are never wrapped under it.
ensure_passphrase_secret 'this-is-a-32-byte-test-passphrase!!'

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

# mapper_open [rd]: whether the volume's mapper is open on N1.
mapper_open() {
    on_node "$N1" bash -c "test -e /dev/mapper/${1:-$RD}-0-luks"
}

# wait_mapper [rd]
wait_mapper() {
    local rd=${1:-$RD}
    local deadline=$(( $(date +%s) + 90 ))
    while (( $(date +%s) < deadline )); do
        if mapper_open "$rd"; then
            return 0
        fi
        sleep 2
    done
    echo "FAIL: /dev/mapper/${rd}-0-luks not present after 90s"
    kubectl get events -A --field-selector "involvedObject.name=${rd}.${N1}" 2>&1 | tail -10 || true
    exit 1
}

restart_satellites() {
    kubectl -n "${NS}" rollout restart daemonset blockstor-satellite
    kubectl -n "${NS}" rollout status daemonset blockstor-satellite --timeout=180s
}

# key_id [rd]: the key ID the replica's password is wrapped under.
key_id() {
    kubectl get resources.blockstor.org "${1:-$RD}.${N1}" -o jsonpath='{.spec.volumes[0].luksKey.keyID}'
}

# key_ref rd: the tenant key the definition is under, <namespace>/<name>.
key_ref() {
    kubectl get resourcedefinitions.blockstor.org "$1" \
        -o jsonpath='{.spec.encryption.keySecretRef.namespace}/{.spec.encryption.keySecretRef.name}'
}

# csi_ensure_group: what linstor-csi does with a StorageClass's group on
# every CreateVolume (pkg/client/linstor.go, pkg/volume/parameter.go,
# v1.13.2): read it back, refuse when a property it wants reads back as
# anything else ("cannot change existing property value"), set them.
csi_ensure_group() {
    api_ok GET "/v1/resource-groups/${RG}"
    local existing
    existing=$(jq -r --arg k "$KEY_PROP" '.props[$k] // ""' /tmp/luks-tenant-key-resp.json)
    if [[ -n "$existing" && "$existing" != "${TENANT_NS}/${SECRET}" ]]; then
        echo "FAIL: cannot change existing property value: existing = ${existing}, expected = ${TENANT_NS}/${SECRET}"
        exit 1
    fi
    api_ok PUT "/v1/resource-groups/${RG}" \
        "{\"override_props\":{\"${KEY_PROP}\":\"${TENANT_NS}/${SECRET}\"}}"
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

echo ">> linstor-csi's path: two volumes on one tenant key group, and a restore"
api_ok POST /v1/resource-groups "{\"name\":\"${RG}\",\"select_filter\":{\"place_count\":1,\"node_name_list\":[\"${N1}\"],\"storage_pool\":\"${STORPOOL}\",\"layer_stack\":[\"DRBD\",\"LUKS\",\"STORAGE\"]}}"
for rd in "$CSI_RD1" "$CSI_RD2"; do
    csi_ensure_group
    api_ok POST "/v1/resource-groups/${RG}/spawn" \
        "{\"resource_definition_name\":\"${rd}\",\"volume_sizes\":[${SIZE_KIB}]}"
done
for rd in "$CSI_RD1" "$CSI_RD2"; do
    wait_mapper "$rd"
    if [[ "$(key_ref "$rd")" != "${TENANT_NS}/${SECRET}" ]]; then
        echo "FAIL: ${rd} is under '$(key_ref "$rd")', not the class's tenant key"
        exit 1
    fi
    if [[ -n "$cluster_key" && "$(key_id "$rd")" == "$cluster_key" ]]; then
        echo "FAIL: ${rd}'s password is wrapped under the cluster master key"
        exit 1
    fi
done

api_ok POST "/v1/resource-definitions/${CSI_RD1}/snapshots" "{\"name\":\"${CSI_SNAP}\",\"nodes\":[\"${N1}\"]}"

# A restore as linstor-csi runs it: the group again, a definition in it
# with the class's layer list, then the volume-definition restore and the
# resource restore on a node that holds the snapshot.
csi_ensure_group
api_ok POST /v1/resource-definitions \
    "{\"resource_definition\":{\"name\":\"${CSI_RESTORE}\",\"resource_group_name\":\"${RG}\"},\"layer_list\":[\"DRBD\",\"LUKS\",\"STORAGE\"]}"
api_ok POST "/v1/resource-definitions/${CSI_RD1}/snapshot-restore-volume-definition/${CSI_SNAP}" \
    "{\"to_resource\":\"${CSI_RESTORE}\"}"
api_ok POST "/v1/resource-definitions/${CSI_RD1}/snapshot-restore-resource/${CSI_SNAP}" \
    "{\"to_resource\":\"${CSI_RESTORE}\",\"nodes\":[\"${N1}\"]}"
wait_mapper "$CSI_RESTORE"
if [[ "$(key_ref "$CSI_RESTORE")" != "${TENANT_NS}/${SECRET}" || "$(key_id "$CSI_RESTORE")" != "$(key_id "$CSI_RD1")" ]]; then
    echo "FAIL: the restore is under '$(key_ref "$CSI_RESTORE")' key $(key_id "$CSI_RESTORE"), its source under key $(key_id "$CSI_RD1")"
    exit 1
fi

echo ">> a restore into a definition under the master key is refused by both doors, nothing written"
api_ok POST /v1/resource-definitions "{\"resource_definition\":{\"name\":\"${MASTER_RD}\"}}"
for door in "snapshot-restore-volume-definition/${CSI_SNAP}" "snapshot-restore-resource/${CSI_SNAP}"; do
    code=$(api POST "/v1/resource-definitions/${CSI_RD1}/${door}" "{\"to_resource\":\"${MASTER_RD}\"}")
    if [[ "$code" != "409" ]]; then
        echo "FAIL: ${door} into the master-key definition answered ${code}, want 409: $(cat /tmp/luks-tenant-key-resp.json)"
        exit 1
    fi
done
vds=$(kubectl get resourcedefinitions.blockstor.org "$MASTER_RD" -o jsonpath='{.spec.volumeDefinitions}')
if [[ -n "$vds" && "$vds" != "[]" ]]; then
    echo "FAIL: a refused restore wrote volumes into ${MASTER_RD}: ${vds}"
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

echo ">> without the key, a DRBD replica brought up without its disk is taken down and stays down"
# down and close in one exec: between two, the satellite reopens what it
# finds still open. A pass may still slip in; the mapper is closed again.
for _ in 1 2 3 4 5; do
    on_node "$N1" bash -c "drbdadm down ${CSI_RD2} && cryptsetup close ${CSI_RD2}-0-luks" >/dev/null 2>&1 || true
    if ! mapper_open "$CSI_RD2"; then
        break
    fi
    sleep 2
done
if mapper_open "$CSI_RD2"; then
    echo "FAIL: could not close the mapper of ${CSI_RD2}"
    exit 1
fi
# What an adjust that lost the mapper leaves: the resource up, no disk.
on_node "$N1" drbdadm adjust "$CSI_RD2" >/dev/null 2>&1 || true
restart_satellites

drbd_loaded() {
    on_node "$N1" drbdsetup status "$CSI_RD2" >/dev/null 2>&1
}

deadline=$(( $(date +%s) + 90 ))
while drbd_loaded && (( $(date +%s) < deadline )); do
    sleep 3
done
if drbd_loaded; then
    echo "FAIL: ${CSI_RD2} is still up on ${N1} without its tenant key"
    on_node "$N1" drbdsetup status "$CSI_RD2" 2>&1 || true
    exit 1
fi
# Several apply passes later it is still down.
for _ in $(seq 1 10); do
    sleep 3
    if drbd_loaded || mapper_open "$CSI_RD2"; then
        echo "FAIL: ${CSI_RD2} came back up without its tenant key"
        on_node "$N1" drbdsetup status "$CSI_RD2" 2>&1 || true
        exit 1
    fi
done
if kubectl get nodes -o jsonpath='{.items[*].spec.taints[*].key}' | grep -q 'drbd.linbit.com/lost-quorum'; then
    echo "FAIL: a node carries the lost-quorum taint"
    exit 1
fi

kubectl delete namespace "$TENANT_NS" --wait=false >/dev/null

echo ">> LUKS-TENANT-KEY OK (open under the tenant key → re-wrap on change → reopen → several volumes and a restore on one group → refused once the key is gone, DRBD kept down)"
