#!/usr/bin/env bash
#
# usage: shared-lvm-reservations.sh WORK_DIR
#
# L6 cli-matrix cell — the attach lock of a shared space with persistent
# reservations (docs/shared-lun.md section 9, D43-D50). Runs on the space
# that shared-lvm-lifecycle.sh sets up and leaves in place.
#
#   1. The level. `status.reservations.state` of the space is read. On
#      `Unsupported` or `Disabled` every pool of the space shows Warning
#      in `sp l` with the text of D48, and the cell ends there: without
#      reservations there is nothing to fence.
#   2. Enabled: every member's entry is `Registered`, the condition
#      `Reservations` is True, the pools show Ok (or the power-loss
#      warning when the target does not persist reservations).
#   3. A volume attached on node1 with a pattern written, and a writer on
#      node1 that keeps writing to the LV with O_DIRECT.
#   4. The fence (only with SHARED_FENCE=1, see below): the out-of-service
#      taint on node1. node1's entry becomes `Fenced` with `preempted`,
#      an Event `NodeFenced` names it, its pool shows the fenced warning,
#      node1's writer fails with EBADE ("Invalid exchange": the target
#      refuses the writes, not the satellite's wipe, which gives EIO), and
#      the SharedVolume lists node1 in `attach.fenced`.
#   5. make-available node2 succeeds and the pattern reads back there.
#   6. The taint is removed: node1 wipes its mapping and is admitted again
#      under a higher key epoch (D49); its pool warning is gone.
#   7. Delete.
#
# Requirements (the cell SKIPs without them):
#   SHARED_DEVICE   as for shared-lvm-lifecycle.sh; the space must exist
#   SHARED_SPACE    shared space id (default: e2e-san)
#   SHARED_VG       VG name (default: e2e_san)
#   SHARED_POOL     storage pool name (default: san)
#   SHARED_FENCE=1  run steps 4 to 6. The out-of-service taint evicts every
#                   pod on node1 that does not tolerate it and makes
#                   Kubernetes force-detach its volumes: run it only on a
#                   stand whose node1 carries nothing else. Without it the
#                   cell checks steps 1 to 3 and 7.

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
RD=cli-matrix-shared-pr
N1=$WORKER_1
N2=$WORKER_2
N3=$WORKER_3
TAINT=node.kubernetes.io/out-of-service
WRITER_LOG=$(mktemp)
WRITER_PID=
TAINTED=

kubectl get "sharedspaces.blockstor.org/${SPACE}" >/dev/null 2>&1 ||
    skip "shared space ${SPACE} does not exist: run shared-lvm-lifecycle.sh first"

linstor_cli_setup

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

space_json() { kubectl get "sharedspaces.blockstor.org/${SPACE}" -o json; }

res_state() {
    space_json | python3 -c 'import json,sys
print(((json.load(sys.stdin).get("status") or {}).get("reservations") or {}).get("state",""))'
}

# entry NODE FIELD — a field of NODE's entry in status.reservations.nodes.
entry() {
    space_json | python3 -c 'import json,sys
node,field=sys.argv[1],sys.argv[2]
r=((json.load(sys.stdin).get("status") or {}).get("reservations") or {})
for e in r.get("nodes") or []:
    if e["node"].lower()==node.lower():
        v=e.get(field,"")
        print(str(v).lower() if isinstance(v,bool) else v)' "$1" "$2"
}

entry_is() { [[ "$(entry "$1" state)" == "$2" ]]; }
fenced_and_preempted() { entry_is "$1" Fenced && [[ "$(entry "$1" preempted)" == true ]]; }
registered_above() { entry_is "$1" Registered && (( $(entry "$1" keyEpoch) > $2 )); }

condition_true() {
    space_json | python3 -c 'import json,sys
c=[c for c in (json.load(sys.stdin).get("status") or {}).get("conditions") or [] if c["type"]==sys.argv[1]]
sys.exit(0 if c and c[0]["status"]=="True" else 1)' "$1"
}

# pool_row NODE — the `sp l` row of the space's pool on NODE.
pool_row() { "${LCTL[@]}" storage-pool list --storage-pools "$POOL" --nodes "$1"; }
pool_warns() { pool_row "$1" | grep -q Warning && pool_row "$1" | grep -qi "$2"; }
pool_ok() { ! pool_row "$1" | grep -q Warning; }

fence_event() {
    kubectl get events -A --field-selector "involvedObject.name=${SPACE},reason=NodeFenced" \
        -o jsonpath='{range .items[*]}{.message}{"\n"}{end}' | grep -qi "$1"
}

sv_fenced() {
    kubectl get sharedvolumes.blockstor.org -o json | python3 -c 'import json,sys
rd,node=sys.argv[1],sys.argv[2]
for v in json.load(sys.stdin)["items"]:
    if v["spec"]["resourceDefinition"]==rd:
        f=[x["node"] for x in v["spec"].get("attach",{}).get("fenced") or []]
        sys.exit(0 if node in f else 1)
sys.exit(1)' "$RD" "$1"
}

lv_dm_name() { echo "${VG//-/--}-${RD//-/--}_00000"; }
mapped() { on_node "$1" dmsetup info -c --noheadings -o name "$(lv_dm_name)" >/dev/null 2>&1; }
not_mapped() { ! mapped "$1"; }
satellite_on() {
    [[ -n "$(kubectl -n "$NS" get pods -l app=blockstor-satellite \
        --field-selector "spec.nodeName=$1,status.phase=Running" -o name)" ]]
}
writer_refused() { grep -q 'Invalid exchange' "$WRITER_LOG"; }

cleanup() {
    [[ -n "$WRITER_PID" ]] && kill "$WRITER_PID" 2>/dev/null || true
    if [[ -n "$TAINTED" ]]; then
        kubectl taint node "$N1" "${TAINT}:NoExecute-" >/dev/null 2>&1 || true
    fi
    for n in "$N1" "$N2" "$N3"; do
        "${LCTL[@]}" resource unmake-available "$n" "$RD" >/dev/null 2>&1 || true
    done
    "${LCTL[@]}" resource-definition delete "$RD" >/dev/null 2>&1 || true
    delete_rd "$RD"
    assert_no_orphans "$RD"
    rm -f "$WRITER_LOG"
    linstor_cli_teardown
}
trap cleanup EXIT

# ---- 1. the level ---------------------------------------------------------
STATE=$(res_state)
echo "== 1. space ${SPACE}: reservations ${STATE:-<none>}"
kubectl get "sharedspaces.blockstor.org/${SPACE}"

case "$STATE" in
Unsupported | Disabled)
    word=$([[ "$STATE" == Disabled ]] && echo "are disabled" || echo "does not support")
    for n in "$N1" "$N2" "$N3"; do
        pool_warns "$n" "$word" || die "pool on ${n} does not warn that reservations ${word}: $(pool_row "$n")"
        echo "  ok: ${n} pool warns: reservations ${word}"
    done
    echo "PASS (no reservations on this LUN: nothing to fence)"
    exit 0
    ;;
Enabled) ;;
*) die "space ${SPACE} has reservations state '${STATE}', want Enabled, Unsupported or Disabled" ;;
esac

# ---- 2. every member registered -------------------------------------------
echo "== 2. members registered"

for n in "$N1" "$N2" "$N3"; do
    wait_until 60 "${n} Registered" entry_is "$n" Registered
done
wait_until 30 "condition Reservations True" condition_true Reservations

if [[ "$(space_json | python3 -c 'import json,sys
print(json.load(sys.stdin)["status"]["reservations"].get("persistThroughPowerLoss",False))')" == True ]]; then
    for n in "$N1" "$N2" "$N3"; do pool_ok "$n" || die "pool on ${n} warns: $(pool_row "$n")"; done
    echo "  ok: pools Ok"
else
    pool_warns "$N1" "power loss" || die "no power-loss warning on ${N1}: $(pool_row "$N1")"
    echo "  ok: pools warn that the target does not persist reservations"
fi

# ---- 3. a volume on node1 and a writer ------------------------------------
echo "== 3. ${RD} on ${N1}"

"${LCTL[@]}" resource-definition create "$RD" --layer-list storage
"${LCTL[@]}" volume-definition create "$RD" 64M
"${LCTL[@]}" resource create "$N1" "$RD" --storage-pool "$POOL"
"${LCTL[@]}" resource make-available "$N1" "$RD"
wait_until 60 "mapped on ${N1}" mapped "$N1"

DEV=/dev/${VG}/${RD}_00000
on_node "$N1" sh -c "head -c 8388608 /dev/urandom > /tmp/${RD}.seed && dd if=/tmp/${RD}.seed of=${DEV} bs=1M oflag=direct conv=fsync status=none"
SEED_MD5=$(on_node "$N1" md5sum "/tmp/${RD}.seed" | awk '{print $1}')
on_node "$N1" rm -f "/tmp/${RD}.seed"

if [[ "${SHARED_FENCE:-}" != 1 ]]; then
    echo "  skip: steps 4-6 need SHARED_FENCE=1 (the taint evicts ${N1}'s pods)"
    echo "PASS (steps 1-3, 7)"
    exit 0
fi

# The writer stays outside the first 8 MiB, so the pattern is not touched.
# Its output is kept here, not on the node: the taint may evict the pod.
on_node "$N1" sh -c "while dd if=/dev/zero of=${DEV} bs=4k count=1 seek=4096 oflag=direct conv=notrunc status=none; do sleep 0.2; done" \
    >"$WRITER_LOG" 2>&1 &
WRITER_PID=$!
sleep 3
! writer_refused || die "the writer on ${N1} was refused before any fence: $(cat "$WRITER_LOG")"

# ---- 4. the fence ---------------------------------------------------------
echo "== 4. out-of-service taint on ${N1}"

EPOCH=$(entry "$N1" keyEpoch)
kubectl taint node "$N1" "${TAINT}=nodeshutdown:NoExecute"
TAINTED=1

wait_until 120 "${N1} Fenced and preempted" fenced_and_preempted "$N1"
wait_until 30 "Event NodeFenced names ${N1}" fence_event "$N1"
wait_until 60 "SharedVolume lists ${N1} in attach.fenced" sv_fenced "$N1"
wait_until 30 "${N1} pool warns it is fenced" pool_warns "$N1" "is fenced"

if writer_refused || { sleep 10; writer_refused; }; then
    echo "  ok: ${N1}'s writes refused by the target (EBADE)"
elif satellite_on "$N1"; then
    die "the writer on ${N1} was not refused with EBADE: $(tail -5 "$WRITER_LOG")"
else
    echo "  skip: ${N1}'s satellite was evicted before its writer saw a refusal: $(tail -2 "$WRITER_LOG")"
fi
kill "$WRITER_PID" 2>/dev/null || true
WRITER_PID=

# ---- 5. the volume moves ---------------------------------------------------
echo "== 5. make-available ${N2}"

"${LCTL[@]}" resource create "$N2" "$RD" --storage-pool "$POOL" 2>/dev/null || true
wait_until 60 "make-available ${N2}" "${LCTL[@]}" resource make-available "$N2" "$RD"
wait_until 60 "mapped on ${N2}" mapped "$N2"
GOT=$(on_node "$N2" sh -c "dd if=${DEV} bs=1M count=8 iflag=direct status=none | md5sum" | awk '{print $1}')
[[ "$GOT" == "$SEED_MD5" ]] || die "pattern on ${N2}: ${GOT}, want ${SEED_MD5}"
echo "  ok: pattern reads back on ${N2}"

# ---- 6. node1 comes back ---------------------------------------------------
echo "== 6. taint removed from ${N1}"

kubectl taint node "$N1" "${TAINT}:NoExecute-"
TAINTED=
wait_until 180 "satellite running on ${N1}" satellite_on "$N1"
wait_until 120 "${N1} wiped its mapping" not_mapped "$N1"
wait_until 240 "${N1} admitted again above epoch ${EPOCH}" registered_above "$N1" "$EPOCH"
wait_until 60 "${N1} pool no longer fenced" bash -c "! ${LCTL[*]} storage-pool list --storage-pools ${POOL} --nodes ${N1} | grep -qi 'is fenced'"

# ---- 7. delete -------------------------------------------------------------
echo "== 7. delete ${RD}"

"${LCTL[@]}" resource unmake-available "$N2" "$RD"
wait_until 60 "unmapped on ${N2}" not_mapped "$N2"
"${LCTL[@]}" resource-definition delete "$RD"

echo PASS
