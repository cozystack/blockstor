#!/usr/bin/env bash
#
# usage: tiebreaker-r-d-r-c-other-node.sh WORK_DIR
#
# Regression catcher for the "diskful relocate → StandAlone wedge"
# pattern. Topology: 3-node cluster with 2 diskful + 1 TIE_BREAKER.
# When the operator deletes a diskful on node A and re-creates a
# diskful on the previous TIE_BREAKER host C, the controller
# reshuffles DRBDNodeID allocations: node A returns as the new
# TIE_BREAKER but at a freshly-allocated peer-slot the on-disk
# metadata of the surviving diskful nodes has never used. The
# default-initialised v09 metadata for the new peer-slot has a
# non-zero bitmap-uuid that the kernel reads as
# `peer-disk:Outdated`. When `drbdadm adjust` then issues
# `drbdsetup peer-device-options --bitmap=no` (the declarative
# wire form for a `disk none` peer in the .res), the kernel
# refuses with:
#
#     test: Failure: (162) Invalid configuration request
#     additional info from kernel:
#     Can not drop the bitmap when both sides have a disk
#
# The first adjust fails leaving the slot StandAlone with peer-
# device entries registered (kernel allocated them via new-peer
# before peer-device-options fired). The next reconcile's
# shouldSkipNetOnAdjust gate (StandAlone + peer-devices-present)
# now permanently misfires, so subsequent adjusts skip the net
# section and the slot stays StandAlone forever. The user-visible
# symptom is the surviving diskful's `linstor r l` row showing
# `Conns: StandAlone(<departed-diskful>)` indefinitely while the
# returning TIE_BREAKER spins in `Connecting(<survivor>)`.
#
# This scenario lives in tests/e2e/ (not unit) because the failure
# mode is a four-way interaction:
#   - controller-side DRBDNodeID allocator (Bug 87 / Bug 302)
#   - satellite-side .res renderer (peer.<n>.diskless prop)
#   - drbdadm/drbdsetup peer-device-options semantics
#   - DRBD-9 kernel v09 default metadata state
# No mock can fake all four — only a real QEMU+Talos cluster can
# trigger the kernel-side bitmap-uuid behavior. See
# feedback_tiebreaker_e2e_must_exist.md in MEMORY.md.

set -euo pipefail

WORK_DIR=${1:?work_dir required}
export KUBECONFIG="$WORK_DIR/kubeconfig"

SCRIPT_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=lib.sh
source "$SCRIPT_DIR/lib.sh"

require_workers 3

if ! command -v linstor >/dev/null 2>&1; then
    echo "FAIL: linstor CLI not in PATH (apt install linstor-client)" >&2
    exit 1
fi

RD=tb-relocate-wedge
N1=$WORKER_1
N2=$WORKER_2
N3=$WORKER_3

POOL=stand
PROBE_PID=""
PROBE_LOG=""
PROBE_FLAG=""
if [[ ${BLOCKSTOR_MEASURE_RELOCATE_WRITES:-0} == 1 ]]; then
    POOL=zfs-thin
fi

# Per-step convergence budget. Worst observed re-converge after
# the wedge fix is ~25s on a healthy QEMU stand (del-peer +
# forget-peer + adjust + handshake + bitmap-no acceptance); 90s gives 3x
# headroom for CI noise.
CONVERGE=${CONVERGE:-90}

PF_PORT=$(python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1]); s.close()')
kubectl -n "$NS" port-forward deploy/blockstor-apiserver "$PF_PORT":3370 \
    >/tmp/tb-relocate-wedge-pf.log 2>&1 &
PF_PID=$!

dump_diag() {
    echo "---- dump: linstor r l -r $RD ----"
    "${LCTL[@]}" r l -r "$RD" 2>&1 || true
    echo "---- dump: per-node drbdsetup status ----"
    for n in "$N1" "$N2" "$N3"; do
        echo "  -- $n --"
        on_node "$n" drbdsetup status "$RD" 2>&1 || true
    done
    echo "---- dump: Resource.Status.connections ----"
    for n in "$N1" "$N2" "$N3"; do
        echo "  -- $n --"
        kubectl get "resources.blockstor.org/${RD}.${n}" \
            -o jsonpath='{range .status.connections[*]}{.peerNodeName}{"="}{.message}{"; "}{end}{"\n"}' \
            2>/dev/null || true
    done
    echo "---- dump: kubectl logs -n $NS daemonset/blockstor-satellite --tail=80 ----"
    kubectl logs -n "$NS" daemonset/blockstor-satellite --tail=80 2>/dev/null \
        | grep -E "(bitmap|StandAlone|del-peer|adjust|test)" | tail -40 || true
}

start_write_probe() {
    on_node "$N1" drbdadm primary "$RD"
    PROBE_LOG=$(mktemp "$WORK_DIR/relocate-writes.XXXXXX")
    PROBE_FLAG="/tmp/blockstor-$(basename "$PROBE_LOG").run"
    echo ">> write latency samples: $PROBE_LOG"

    # Measure write + fsync on the primary itself so one kubectl round
    # trip per sample does not dominate the result.
    on_node_stdin "$N1" timeout --kill-after=5s 330s bash -s -- "$RD" "$PROBE_FLAG" >>"$PROBE_LOG" 2>&1 <<'PROBE' &
set -euo pipefail
rd=$1
flag=$2
device=$(drbdadm sh-dev "$rd/0" 2>/dev/null || drbdadm sh-dev "$rd")
device=$(readlink -f -- "$device")
if [[ ! "$device" =~ ^/dev/drbd[0-9]+$ || ! -b "$device" ]]; then
    echo "invalid DRBD device for $rd: $device" >&2
    exit 1
fi
: > "$flag"
trap 'rm -f -- "$flag"' EXIT
while [[ -f "$flag" ]]; do
    start=${EPOCHREALTIME/./}
    dd if=/dev/urandom of="$device" bs=4096 count=1 conv=fsync status=none
    end=${EPOCHREALTIME/./}
    printf 'write\t%s\t%s\n' "$start" "$((end - start))"
    sleep 0.04
done
PROBE
    PROBE_PID=$!

    # Ensure the writer is running before the first topology change. In
    # particular, do not race stop_write_probe with creation of its flag.
    local attempt
    for ((attempt=0; attempt<50; attempt++)); do
        if grep -q $'^write\t' "$PROBE_LOG"; then
            return 0
        fi
        kill -0 "$PROBE_PID" 2>/dev/null || break
        sleep 0.2
    done
    echo "FAIL: no initial write sample; see $PROBE_LOG" >&2
    return 1
}

stop_write_probe() {
    [[ -n "$PROBE_PID" ]] || return 0
    local result=0
    on_node "$N1" rm -f -- "$PROBE_FLAG" || return
    wait "$PROBE_PID" || result=$?
    PROBE_PID=""
    return "$result"
}

mark_write_probe() {
    local timestamp
    timestamp=$(on_node "$N1" bash -c 'printf "%s\n" "${EPOCHREALTIME/./}"')
    printf 'event\t%s\t%s\n' "$1" "$timestamp" >> "$PROBE_LOG"
}

summarize_write_probe() {
    awk '
        $1 == "event" { marker[$2] = $3 }
        $1 == "write" && $3 >= 0 { start[NR] = $2; duration[NR] = $3 }
        END {
            if (!("baseline" in marker) || !("create" in marker) || !("uptodate" in marker)) exit 1
            for (i in start) {
                if (start[i] < marker["baseline"] || start[i] >= marker["uptodate"]) continue
                phase = start[i] < marker["create"] ? "baseline" : "reattach"
                count[phase]++
                if (duration[i] > maximum[phase]) maximum[phase] = duration[i]
            }
            if (!count["baseline"] || !count["reattach"]) exit 1
            printf "baseline: %d writes, max %.3f ms\n", count["baseline"], maximum["baseline"] / 1000
            printf "reattach: %d writes, max %.3f ms\n", count["reattach"], maximum["reattach"] / 1000
        }
    ' "$PROBE_LOG"
}

cleanup() {
    local rc=$?
    if ! stop_write_probe; then
        echo "could not stop write probe; see $PROBE_LOG" >&2
    fi
    if (( rc != 0 )); then
        dump_diag
    fi
    delete_rd "$RD" 2>/dev/null || true
    kill "$PF_PID" 2>/dev/null || true
    wait "$PF_PID" 2>/dev/null || true
}
trap cleanup EXIT

for _ in $(seq 1 30); do
    if curl -sf -m1 "http://localhost:$PF_PORT/v1/nodes" >/dev/null 2>&1; then
        break
    fi
    sleep 0.5
done

LCTL=(linstor --controllers "http://localhost:$PF_PORT")

# Clean any leftover state from a prior run.
delete_rd "$RD" 2>/dev/null || true

# assert_no_standalone <rd> — fail unless every (node,peer) pair
# in Resource.Status.connections has a non-StandAlone message
# across all three workers. Polls up to $CONVERGE seconds, exits
# 0 on first all-clear observation.
assert_no_standalone() {
    local rd=$1
    local deadline=$(( $(date +%s) + CONVERGE ))
    local saw_sa=""
    while (( $(date +%s) < deadline )); do
        saw_sa=""
        for n in "$N1" "$N2" "$N3"; do
            for p in "$N1" "$N2" "$N3"; do
                [[ "$n" == "$p" ]] && continue
                local m
                m=$(status_connection_state "$rd" "$n" "$p")
                if [[ "$m" == "StandAlone" || "$m" == StandAlone* ]]; then
                    saw_sa="${n}->${p}=${m}"
                fi
            done
        done
        if [[ -z "$saw_sa" ]]; then
            return 0
        fi
        sleep 3
    done
    echo "FAIL: a connection stayed in StandAlone after ${CONVERGE}s (last seen: $saw_sa)" >&2
    return 1
}

# ---- STEP 1: 2 diskful on N1+N2, TIE_BREAKER on N3 ----------------

echo ">> create RD $RD with 2 diskful on $N1, $N2 (auto-place=2 picks the TB host)"
"${LCTL[@]}" resource-definition create "$RD"
"${LCTL[@]}" volume-definition create "$RD" 64M
"${LCTL[@]}" resource create "$N1" "$RD" --storage-pool "$POOL"
"${LCTL[@]}" resource create "$N2" "$RD" --storage-pool "$POOL"

echo ">> wait both diskful replicas UpToDate (<=180s)"
wait_disk_state "$RD" "$N1" UpToDate 180 0
wait_disk_state "$RD" "$N2" UpToDate 180 0

# The auto-managed TIE_BREAKER landed on the only uninvolved node.
echo ">> wait for the TIE_BREAKER witness to settle on $N3"
wait_disk_state "$RD" "$N3" Diskless 60 0

# Baseline assert: no StandAlone in the initial steady state.
if ! assert_no_standalone "$RD"; then
    echo "FAIL: pre-step baseline already shows StandAlone — test cannot trust the wedge assert"
    exit 1
fi
echo "   baseline OK: 2 diskful + 1 TB, all peers connected"

# ---- STEP 2: r d worker-2 → 1 diskful left + (transient) TB --------

delete_flags=()
if [[ ${BLOCKSTOR_MEASURE_RELOCATE_WRITES:-0} == 1 ]]; then
    start_write_probe
    delete_flags+=(--keep-tiebreaker)
fi

echo ">> linstor r d $N2 $RD (delete the second diskful)"
"${LCTL[@]}" resource delete "${delete_flags[@]}" "$N2" "$RD"

# Allow the controller to reach the post-r-d steady state. We
# don't pin a specific tiebreaker shape here — the post-r-d
# topology may be 1-diskful + 0-witness (Bug 338 carve-out) or
# 1-diskful + 1-witness depending on transient observations.
# What we need before triggering the wedge is just that the
# delete finished propagating to the kernel.
echo ">> wait for $N2 Resource to be gone from the controller"
deadline=$(( $(date +%s) + 60 ))
while (( $(date +%s) < deadline )); do
    if ! kubectl get "resources.blockstor.org/${RD}.${N2}" >/dev/null 2>&1; then
        break
    fi
    sleep 2
done

# ---- STEP 3: r c worker-3 → diskful relocate, expose the wedge ----
#
# Pre-fix symptom: the controller re-allocates DRBDNodeID for
# both N3 (now becoming diskful, fresh slot) and N2 (returning as
# TIE_BREAKER on a peer-slot that the surviving diskful's v09
# metadata has not yet used). adjust on the surviving diskful's
# satellite fails with `Can not drop the bitmap when both sides
# have a disk`. The kernel slot for the returning TB stays
# StandAlone; shouldSkipNetOnAdjust then misfires forever.

# Bug 359: the immediate `r d $N2 → r c $N3` sequence races the
# RD reconciler's Bug-338 carve-out — the controller's witness
# collapse on $N3 oscillates with the operator's relocate Create
# on the same node. The REST handler retries the create-or-promote
# race (Bug 359 fix in createOrPromoteResource), but in the worst
# case it surfaces 503 to let the caller back off. A second-level
# retry here covers both that 503 and the ensure-tiebreaker
# thrashing window: wait for the controller to settle on a stable
# post-r-d topology (either 1-diskful or 1-diskful + 1-witness)
# before issuing the relocate.
echo ">> wait for post-r-d controller topology to stabilise (<=20s)"
stable_since=0
last_witness_count=-1
deadline=$(( $(date +%s) + 20 ))
while (( $(date +%s) < deadline )); do
    witness_count=$(kubectl get resources.blockstor.org \
        -l "blockstor.org/resource-definition=$RD" \
        -o json 2>/dev/null \
        | jq '[.items[] | select(.spec.flags // [] | contains(["TIE_BREAKER"]))] | length' 2>/dev/null \
        || echo "0")
    if [[ "$witness_count" == "$last_witness_count" ]]; then
        if (( stable_since == 0 )); then
            stable_since=$(date +%s)
        fi
        # Require 4s of stability before proceeding.
        if (( $(date +%s) - stable_since >= 4 )); then
            echo "   topology settled: witness_count=$witness_count"
            break
        fi
    else
        stable_since=0
        last_witness_count=$witness_count
    fi
    sleep 1
done

if [[ -n "$PROBE_PID" ]]; then
    flags=$(kubectl get "resources.blockstor.org/${RD}.${N3}" -o jsonpath='{.spec.flags[*]}')
    if [[ " $flags " != *" TIE_BREAKER "* ]]; then
        echo "FAIL: the write latency probe requires a witness on $N3 before re-add" >&2
        exit 1
    fi
    mark_write_probe baseline
    sleep 5
    mark_write_probe create
fi

echo ">> linstor r c $N3 $RD (relocate diskful onto the old TIE_BREAKER host)"
# Retry on Bug 359 503 envelope (witness-collapse race).
for attempt in 1 2 3 4 5; do
    if "${LCTL[@]}" resource create "$N3" "$RD" --storage-pool "$POOL" 2>&1 | tee /tmp/rc-attempt-$attempt.out; then
        rc_status=0
    else
        rc_status=$?
    fi
    if (( rc_status == 0 )); then
        break
    fi
    if grep -qE "tiebreaker collapse|503|Service Unavailable" /tmp/rc-attempt-$attempt.out 2>/dev/null; then
        echo "   r c attempt $attempt hit the Bug 359 503 race, sleeping 2s and retrying"
        sleep 2
        continue
    fi
    echo "FAIL: r c returned non-503 error on attempt $attempt"
    cat /tmp/rc-attempt-$attempt.out
    exit 1
done

if (( rc_status != 0 )); then
    echo "FAIL: r c never succeeded within 5 attempts (Bug 359 race did not settle)"
    exit 1
fi

echo ">> wait $N3 UpToDate after relocate (<=180s)"
wait_disk_state "$RD" "$N3" UpToDate 180 0

if [[ -n "$PROBE_PID" ]]; then
    mark_write_probe uptodate
    stop_write_probe
    if ! summarize_write_probe; then
        echo "FAIL: missing write samples around replica re-add; see $PROBE_LOG" >&2
        exit 1
    fi
fi

# This is the assertion the bug fails: the surviving diskful
# (N1) must NOT have a StandAlone slot toward the returning
# TIE_BREAKER (N2), and the returning TB (N2) must not be
# spinning in Connecting toward N1 either. We check the union
# across all 6 (node,peer) pairs because either side could be
# the one that misfires depending on race order.

echo ">> assert no StandAlone slots across the 3-node mesh (<=${CONVERGE}s)"
if ! assert_no_standalone "$RD"; then
    echo "ASSERT FAILED: r d $N2 + r c $N3 left a StandAlone slot in the kernel"
    echo "  This is the bitmap-bothdisks wedge — see scenario header for the chain."
    exit 1
fi

# Stability tail: hold for 15s and re-check. The pre-fix wedge
# is sticky (StandAlone slots don't self-heal), but a flaky
# fix that resolves on the first reconcile then bounces back on
# a subsequent adjust would slip past a single-shot probe.
echo ">> stability tail: hold 15s, no StandAlone may reappear"
deadline=$(( $(date +%s) + 15 ))
while (( $(date +%s) < deadline )); do
    for n in "$N1" "$N2" "$N3"; do
        for p in "$N1" "$N2" "$N3"; do
            [[ "$n" == "$p" ]] && continue
            m=$(status_connection_state "$RD" "$n" "$p")
            if [[ "$m" == "StandAlone" || "$m" == StandAlone* ]]; then
                echo "ASSERT FAILED (oscillation): ${n}->${p} flipped to ${m} during stability tail"
                exit 1
            fi
        done
    done
    sleep 2
done

echo ">> PASS: r d + r c relocate converged without StandAlone wedge"
