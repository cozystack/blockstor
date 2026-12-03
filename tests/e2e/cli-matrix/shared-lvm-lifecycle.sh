#!/usr/bin/env bash
#
# usage: shared-lvm-lifecycle.sh WORK_DIR
#
# L6 cli-matrix cell — shared thick LVM, phase 1 of docs/shared-lun.md.
#
# Drives a SHARED_LVM pool through the operator surface on three nodes
# that see one LUN, and checks every step on the nodes themselves, not
# only in the REST answer:
#
#   1. Pools (D55). When the space is new and the LUN has no volume group
#      yet, the operator step of docs/usage.md: pvcreate and vgcreate with
#      autoactivation off, run once in node 1's satellite pod. Then `sp c`
#      of `SHARED_LVM` on all three nodes (REST: the python client has no
#      shared kind); the first adopts the volume group. All three rows
#      show one free space manager name and one capacity.
#   2. Refusals before anything is placed: `ps cdp` with a shared space
#      (400, with the commands to use, nothing created), a plain `ps cdp`
#      on the LUN (refused, the volume group untouched), the qcow2 kind
#      (`SHARED_LVM_QCOW2`) on `sp c`, DRBD over the shared pool.
#   3. rd c / vd c / r c node1: one row, INACTIVE (D32), a SharedVolume
#      that becomes Ready; nothing is mapped anywhere.
#   4. make-available node1: the LV is mapped on node1 only; the row shows
#      Created, no DRBD disk state (D38). A pattern is written.
#   5. Move: unmake-available node1, make-available node2. node1 unmaps,
#      node2 maps, the pattern reads back on node2.
#   6. While node2 holds the device open: make-available node3 without
#      auto_manage_dual_primary is refused (FAIL_IN_USE); with it node3
#      becomes the second consumer and both map the LV; node1 is then
#      refused as a third node (FAIL_EXISTS_LIVE_MIGRATE).
#   7. Resize with two active nodes: `vd set-size` returns only after both
#      mappings show the new size.
#   8. unmake-available node2 completes the "migration"; node3 keeps it.
#   9. Delete: unmake node3, rd d. Every row, the SharedVolume and every
#      mapping are gone.
#
# Requirements (the cell SKIPs without them):
#   SHARED_DEVICE   the LUN's device path, the same on every node (/dev/sdX)
#   SHARED_SPACE    shared space id (default: e2e-san)
#   SHARED_VG       VG name (default: e2e_san)
#   SHARED_POOL     storage pool name (default: san)
#
# The pools, the SharedSpace and the volume group are left in place:
# creating the volume group is not repeatable without wiping the LUN,
# which this cell never does. A LUN that carries any other signature
# fails the cell.

set -euo pipefail

WORK_DIR=${1:?work_dir required}
export KUBECONFIG="$WORK_DIR/kubeconfig"

SCRIPT_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=lib.sh
source "$SCRIPT_DIR/lib.sh"

[[ -n "${SHARED_DEVICE:-}" ]] || skip "SHARED_DEVICE not set: no LUN shared by the workers"

require_workers 3

SPACE=${SHARED_SPACE:-e2e-san}
VG=${SHARED_VG:-e2e_san}
POOL=${SHARED_POOL:-san}
RD=cli-matrix-shared-lvm
RD_DRBD=cli-matrix-shared-lvm-drbd
N1=$WORKER_1
N2=$WORKER_2
N3=$WORKER_3
HOLD_PID=/tmp/bs-hold-${RD}.pid

linstor_cli_setup

# rest METHOD PATH [BODY] — call the apiserver through the cell's
# port-forward; prints "<http code> <body>" and never fails the cell, so a
# refusal can be asserted.
rest() {
    local method=$1 path=$2 body=${3:-}
    local out code
    out=$(mktemp)
    code=$(curl -sS -o "$out" -w '%{http_code}' -X "$method" -H 'Content-Type: application/json' \
        "http://127.0.0.1:${LCTL_PORT}${path}" ${body:+-d "$body"} || echo 000)
    echo "$code $(cat "$out")"
    rm -f "$out"
}

# expect_rest CODE SUBSTRING METHOD PATH [BODY]
expect_rest() {
    local want=$1 needle=$2
    shift 2
    local got
    got=$(rest "$@")
    if [[ "${got%% *}" != "$want" ]] || [[ "$got" != *"$needle"* ]]; then
        die "$* answered: $got; want $want naming '$needle'"
    fi
    echo "  ok: $1 $2 -> $want"
}

# wait_until TIMEOUT DESCRIPTION CMD... — poll CMD until it succeeds.
wait_until() {
    local timeout=$1 what=$2
    shift 2
    local deadline=$(( $(date +%s) + timeout ))
    while (( $(date +%s) < deadline )); do
        if "$@" >/dev/null 2>&1; then
            echo "  ok: $what"
            return 0
        fi
        sleep 2
    done
    die "timed out after ${timeout}s: $what"
}

rsc_json() { kubectl get "resources.blockstor.org/${RD}.$1" -o json 2>/dev/null; }

shared_state() {
    rsc_json "$1" | python3 -c 'import json,sys
d=json.load(sys.stdin)
s=(d.get("status") or {}).get("shared") or []
print(s[0].get("state","") if s else "")' 2>/dev/null || echo ""
}

device_path() {
    rsc_json "$1" | python3 -c 'import json,sys
d=json.load(sys.stdin)
v=(d.get("status") or {}).get("volumes") or []
print(v[0].get("devicePath","") if v else "")' 2>/dev/null || echo ""
}

attach_nodes() {
    kubectl get sharedvolumes.blockstor.org -o json | python3 -c 'import json,sys
rd=sys.argv[1]
for v in json.load(sys.stdin)["items"]:
    if v["spec"]["resourceDefinition"]==rd:
        print(",".join(sorted(v["spec"].get("attach",{}).get("nodes") or [])))' "$RD"
}

sv_phase() {
    kubectl get sharedvolumes.blockstor.org -o json | python3 -c 'import json,sys
rd=sys.argv[1]
for v in json.load(sys.stdin)["items"]:
    if v["spec"]["resourceDefinition"]==rd:
        print((v.get("status") or {}).get("phase",""))' "$RD"
}

sv_count() {
    kubectl get sharedvolumes.blockstor.org -o json | python3 -c 'import json,sys
rd=sys.argv[1]
print(sum(1 for v in json.load(sys.stdin)["items"] if v["spec"]["resourceDefinition"]==rd))' "$RD"
}

# mapped NODE — the node has a device-mapper table for the volume's LV.
lv_dm_name() { echo "${VG//-/--}-${RD//-/--}_00000"; }
mapped() { on_node "$1" dmsetup info -c --noheadings -o name "$(lv_dm_name)" >/dev/null 2>&1; }
not_mapped() { ! mapped "$1"; }

is_state() { [[ "$(shared_state "$1")" == "$2" ]]; }
nodes_are() { [[ "$(attach_nodes)" == "$1" ]]; }

has_flag() {
    rsc_json "$1" | python3 -c 'import json,sys
d=json.load(sys.stdin); sys.exit(0 if sys.argv[1] in (d["spec"].get("flags") or []) else 1)' "$2"
}

lacks_flag() { ! has_flag "$@"; }

size_on() { on_node "$1" blockdev --getsize64 "$(device_path "$1")" 2>/dev/null; }

release_hold() {
    on_node "$N2" sh -c "[ -f $HOLD_PID ] && kill \$(cat $HOLD_PID) 2>/dev/null; rm -f $HOLD_PID" 2>/dev/null || true
}

cleanup() {
    release_hold
    for n in "$N1" "$N2" "$N3"; do
        "${LCTL[@]}" resource unmake-available "$n" "$RD" >/dev/null 2>&1 || true
    done
    "${LCTL[@]}" resource-definition delete "$RD" >/dev/null 2>&1 || true
    "${LCTL[@]}" resource-definition delete "$RD_DRBD" >/dev/null 2>&1 || true
    delete_rd "$RD"
    delete_rd "$RD_DRBD"
    assert_no_orphans "$RD"
    linstor_cli_teardown
}
trap cleanup EXIT

# ---- 1. pools -------------------------------------------------------------
echo "== 1. shared pool ${POOL} of space ${SPACE} on ${N1} ${N2} ${N3}"

# The operator step: the volume group, once, from one node. blkid exits 2
# when it finds no signature; anything else on the device is not ours.
if ! on_node "$N1" vgs "$VG" >/dev/null 2>&1; then
    rc=0
    on_node "$N1" blkid -p "$SHARED_DEVICE" >/dev/null 2>&1 || rc=$?
    [[ "$rc" == 2 ]] || die "${SHARED_DEVICE} on ${N1} carries a signature and no volume group ${VG}; refusing to touch it"
    on_node "$N1" pvcreate --metadatasize 64m --pvmetadatacopies 2 "$SHARED_DEVICE"
    on_node "$N1" vgcreate --setautoactivation n --physicalextentsize 4m "$VG" "$SHARED_DEVICE"
    echo "  ok: volume group ${VG} created on ${SHARED_DEVICE}"
fi

for n in "$N1" "$N2" "$N3"; do
    if [[ "$(rest GET "/v1/nodes/${n}/storage-pools/${POOL}")" != 200* ]]; then
        expect_rest 201 "" POST "/v1/nodes/${n}/storage-pools" \
            "{\"storage_pool_name\":\"${POOL}\",\"provider_kind\":\"SHARED_LVM\",\"shared_space\":\"${SPACE}\",\"props\":{\"StorDriver/LvmVg\":\"${VG}\"}}"
    fi
done

space_vg_uuid() { kubectl get "sharedspaces.blockstor.org/${SPACE}" -o jsonpath='{.status.vgUUID}' 2>/dev/null; }
wait_until 180 "space ${SPACE} adopted the volume group" bash -c "[[ -n \"\$(kubectl get sharedspaces.blockstor.org/${SPACE} -o jsonpath='{.status.vgUUID}')\" ]]"
VG_UUID=$(space_vg_uuid)

pool_rows_agree() {
    linstor_sp_l_json "$POOL" | python3 -c 'import json,sys
d=json.load(sys.stdin)
while isinstance(d,list) and d and isinstance(d[0],list): d=d[0]
rows=[r for r in d if r.get("storage_pool_name")==sys.argv[1]]
names={r.get("free_space_mgr_name") for r in rows}
caps={r.get("total_capacity") for r in rows}
kinds={r.get("provider_kind") for r in rows}
ok=len(rows)>=3 and names=={sys.argv[2]} and len(caps)==1 and None not in caps and kinds=={"LVM"}
sys.exit(0 if ok else 1)' "$POOL" "$SPACE"
}
wait_until 120 "three rows, one free space manager name, one capacity, kind LVM on the wire" pool_rows_agree

# ---- 2. refusals before placement ----------------------------------------
echo "== 2. refusals"

expect_rest 400 "not served" POST "/v1/nodes/${N2}/storage-pools" \
    "{\"storage_pool_name\":\"${POOL}-thin\",\"provider_kind\":\"SHARED_LVM_QCOW2\",\"shared_space\":\"${SPACE}\",\"props\":{\"StorDriver/LvmVg\":\"${VG}\"}}"

# D55: ps cdp never makes a shared pool; the answer names the commands.
expect_rest 400 "storage-pool create shared-lvm" POST "/v1/physical-storage/${N2}" \
    "{\"provider_kind\":\"LVM\",\"device_paths\":[\"${SHARED_DEVICE}\"],\"pool_name\":\"${VG}\",\"with_storage_pool\":{\"name\":\"${POOL}-cdp\",\"shared_space\":\"${SPACE}-cdp\"}}"
if kubectl get "sharedspaces.blockstor.org/${SPACE}-cdp" >/dev/null 2>&1; then
    die "the refused device pool created a space"
fi

# A plain ps cdp on the LUN: the device carries the volume group, so it is
# refused before anything is stamped (409 busy, or 404 when discovery
# does not list it), and the volume group stays the same.
got=$(rest POST "/v1/physical-storage/${N2}" \
    "{\"provider_kind\":\"LVM\",\"device_paths\":[\"${SHARED_DEVICE}\"],\"pool_name\":\"${VG}-local\",\"with_storage_pool\":{\"name\":\"${POOL}-local\"}}")
[[ "${got%% *}" == 409 || "${got%% *}" == 404 ]] || die "a plain ps cdp on the LUN answered: $got"
sleep 10
[[ "$(space_vg_uuid)" == "$VG_UUID" ]] || die "the volume group changed after a plain ps cdp"
on_node "$N2" vgs "$VG" >/dev/null 2>&1 || die "${N2} no longer sees ${VG} after a plain ps cdp"
echo "  ok: a plain ps cdp on the LUN left it alone"

"${LCTL[@]}" resource-definition create "$RD_DRBD" --layer-list drbd,storage
"${LCTL[@]}" volume-definition create "$RD_DRBD" 64M
if "${LCTL[@]}" resource create "$N1" "$RD_DRBD" --storage-pool "$POOL"; then
    die "DRBD over a shared pool was accepted"
fi
echo "  ok: DRBD over the shared pool refused"
"${LCTL[@]}" resource-definition delete "$RD_DRBD"

# ---- 3. create ------------------------------------------------------------
echo "== 3. create ${RD}"

"${LCTL[@]}" resource-definition create "$RD" --layer-list storage
"${LCTL[@]}" volume-definition create "$RD" 256M
"${LCTL[@]}" resource create "$N1" "$RD" --storage-pool "$POOL"

wait_until 120 "SharedVolume Ready" bash -c "[[ \"\$(kubectl get sharedvolumes.blockstor.org -o jsonpath='{range .items[?(@.spec.resourceDefinition==\"${RD}\")]}{.status.phase}{end}')\" == Ready ]]"
[[ "$(sv_count)" == 1 ]] || die "want one SharedVolume for ${RD}, got $(sv_count)"
wait_until 30 "the first row is born INACTIVE (D32)" has_flag "$N1" INACTIVE
for n in "$N1" "$N2" "$N3"; do
    wait_until 30 "nothing mapped on ${n}" not_mapped "$n"
done

# ---- 4. attach on node1 ---------------------------------------------------
echo "== 4. make-available ${N1}"

"${LCTL[@]}" resource make-available "$N1" "$RD"
wait_until 60 "${N1} Active" is_state "$N1" Active
wait_until 30 "${N1} not INACTIVE" lacks_flag "$N1" INACTIVE
wait_until 30 "mapped on ${N1}" mapped "$N1"
for n in "$N2" "$N3"; do not_mapped "$n" || die "mapped on ${n} without permission"; done

row=$("${LCTL[@]}" resource list --resources "$RD" --nodes "$N1")
echo "$row"
[[ "$row" == *"Created"* ]] || die "${N1} row is not Created (D38)"
[[ "$row" != *"UpToDate"* ]] || die "${N1} row shows a DRBD disk state (D38)"

DEV1=$(device_path "$N1")
[[ "$DEV1" == "/dev/${VG}/${RD}_00000" ]] || die "device path ${DEV1}"
on_node "$N1" sh -c "head -c 16777216 /dev/urandom > /tmp/${RD}.seed && dd if=/tmp/${RD}.seed of=${DEV1} bs=1M oflag=direct conv=fsync status=none"
SEED_MD5=$(on_node "$N1" md5sum "/tmp/${RD}.seed" | awk '{print $1}')
on_node "$N1" rm -f "/tmp/${RD}.seed"

# ---- 5. move to node2 -----------------------------------------------------
echo "== 5. move ${N1} -> ${N2}"

"${LCTL[@]}" resource unmake-available "$N1" "$RD"
"${LCTL[@]}" resource make-available "$N2" "$RD"
wait_until 60 "${N2} Active" is_state "$N2" Active
wait_until 60 "${N1} unmapped" not_mapped "$N1"
nodes_are "$N2" || die "attach.nodes $(attach_nodes), want ${N2}"
has_flag "$N1" INACTIVE || die "${N1} row lost INACTIVE after the move"

DEV2=$(device_path "$N2")
got=$(on_node "$N2" sh -c "dd if=${DEV2} bs=1M count=16 iflag=direct status=none | md5sum" | awk '{print $1}')
[[ "$got" == "$SEED_MD5" ]] || die "data after the move: ${got}, want ${SEED_MD5}"
echo "  ok: the pattern reads back on ${N2}"

# ---- 6. second consumer ---------------------------------------------------
echo "== 6. second consumer while ${N2} has the device open"

kubectl -n "$NS" exec "$(kubectl -n "$NS" get pods -l app=blockstor-satellite \
    --field-selector "spec.nodeName=${N2},status.phase=Running" -o jsonpath='{.items[0].metadata.name}')" -- \
    bash -c "echo \$\$ > ${HOLD_PID}; exec 3<${DEV2}; exec sleep 300" >/dev/null 2>&1 &
HOLD_KUBECTL=$!
wait_until 30 "${N2} shows InUse" bash -c "[[ \"\$(kubectl get resources.blockstor.org/${RD}.${N2} -o jsonpath='{.status.inUse}')\" == true ]]"

expect_rest 409 "" POST "/v1/resource-definitions/${RD}/resources/${N3}/make-available" '{}'
nodes_are "$N2" || die "a refusal wrote attach.nodes: $(attach_nodes)"

expect_rest 200 "" POST "/v1/resource-definitions/${RD}/resources/${N3}/make-available" '{"auto_manage_dual_primary":true}'
wait_until 60 "${N3} Active" is_state "$N3" Active
nodes_are "${N2},${N3}" || nodes_are "${N3},${N2}" || die "attach.nodes $(attach_nodes), want both"
mapped "$N2" || die "${N2} unmapped while in use"
mapped "$N3" || die "${N3} not mapped as the second consumer"

DEV3=$(device_path "$N3")
got=$(on_node "$N3" sh -c "dd if=${DEV3} bs=1M count=16 iflag=direct status=none | md5sum" | awk '{print $1}')
[[ "$got" == "$SEED_MD5" ]] || die "data on the second consumer: ${got}"

expect_rest 409 "" POST "/v1/resource-definitions/${RD}/resources/${N1}/make-available" '{"auto_manage_dual_primary":true}'
not_mapped "$N1" || die "${N1} mapped as a third node"
echo "  ok: a third node refused"

# ---- 7. resize with two active nodes --------------------------------------
echo "== 7. resize with ${N2} and ${N3} active"

"${LCTL[@]}" volume-definition set-size "$RD" 0 512M
want=$(( 512 * 1024 * 1024 ))
for n in "$N2" "$N3"; do
    got=$(size_on "$n")
    [[ "$got" == "$want" ]] || die "vd set-size returned while ${n} maps ${got} bytes, want ${want}"
done
echo "  ok: both mappings grown when the call returned"

# ---- 8. the first consumer lets go ----------------------------------------
echo "== 8. ${N2} lets go"

release_hold
kill "$HOLD_KUBECTL" 2>/dev/null || true
wait "$HOLD_KUBECTL" 2>/dev/null || true
wait_until 30 "${N2} not in use" bash -c "[[ \"\$(kubectl get resources.blockstor.org/${RD}.${N2} -o jsonpath='{.status.inUse}')\" != true ]]"

"${LCTL[@]}" resource unmake-available "$N2" "$RD"
wait_until 60 "${N2} unmapped" not_mapped "$N2"
nodes_are "$N3" || die "attach.nodes $(attach_nodes), want ${N3}"
mapped "$N3" || die "${N3} lost its mapping"

# ---- 9. delete ------------------------------------------------------------
echo "== 9. delete"

"${LCTL[@]}" resource unmake-available "$N3" "$RD"
wait_until 60 "${N3} unmapped" not_mapped "$N3"
"${LCTL[@]}" resource-definition delete "$RD"
wait_until 120 "no row of ${RD}" bash -c "[[ \$(kubectl get resources.blockstor.org --no-headers 2>/dev/null | awk '\$1 ~ /^${RD}\\./' | wc -l) -eq 0 ]]"
wait_until 120 "SharedVolume removed" bash -c "[[ \$(kubectl get sharedvolumes.blockstor.org -o jsonpath='{range .items[?(@.spec.resourceDefinition==\"${RD}\")]}x{end}') == '' ]]"
for n in "$N1" "$N2" "$N3"; do
    not_mapped "$n" || die "a mapping is left on ${n}"
done

echo "PASS: shared-lvm-lifecycle"
