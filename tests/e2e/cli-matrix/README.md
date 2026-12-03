# cli-matrix — L6 mandatory operator-CLI e2e

This directory holds the L6 tier of the blockstor test pyramid (see CLAUDE.md → Test tiers). Every user-reported operator-CLI bug must have a cell here that runs the real `linstor` CLI against the stand and asserts Status convergence via observer-stamped Resource.Status + a kernel probe — never via the REST "200 OK".

Why this layer exists: bug-hunt waves v1–v40 caught ~250 REST-handler-level issues via unit tests + `tests/integration/group_*_test.go`. None of those exercise the real `python-linstor → apiserver SSA → satellite cache lag → events2 observer → Status.DiskState` pipeline end-to-end. Bugs 326-330 are the post-mortem of that gap.

## Structure

Each cell is a self-contained shell script `<verb>-<shape>.sh` that:

1. Sources `lib.sh` (which re-sources `../lib.sh`).
2. Calls `linstor_cli_setup` to port-forward the apiserver + build the `LCTL[]` array.
3. Lays down a cluster shape (2r / 2r-tb / 3r / 1r-2d / flip) via `kubectl apply` or by chaining `linstor rd c / vd c / r c` calls.
4. Issues the operator command under test through `"${LCTL[@]}" ...`.
5. Waits for convergence using the helpers in `lib.sh`:
   - `wait_status_state RD NODE EXPECTED [TIMEOUT]` — observer-stamped DiskState.
   - `wait_status_diskless RD NODE [TIMEOUT]` — flag+disk+kernel cross-check.
   - `wait_sync_done RD NODE PEER [TIMEOUT]` — Bug 329: bare `UpToDate` + `Established`, no `(NN%)` suffix.
   - `wait_conns_ok RD NODE PEER [TIMEOUT]` — peer connection Connected/Established.
6. Tears down with `delete_rd` (inherited from parent `lib.sh`) and calls `assert_no_orphans` to verify nothing leaked.

## PASS vs FAIL

A cell counts as **PASS** only when both legs converge inside the bounded timeout:

- **Observer-stamped Status**: `kubectl get resource <rd>.<node> -o json` shows the expected `status.volumes[].diskState`, `status.connections[].message`, `status.role`, or `status.suspended` — whichever the cell under test asserts.
- **Kernel probe** (when applicable): `on_node <node> drbdsetup status <rd>` reports the matching kernel-side state.

A cell counts as **FAIL** if either leg times out, the `linstor` CLI exits non-zero on a path expected to succeed, or `assert_no_orphans` flags residue with `STRICT_ORPHANS=1`.

## Cells

| File | Bug | What it pins |
|---|---|---|
| `ps-cdp-zfs-vdo_enable.sh` | 326 | `linstor ps cdp ... zfs` accepts wire body with `vdo_enable` + sibling VDO/RAID fields without 400. |
| `r-c-on-shape-2r-tb.sh` | 327 | After deleting a diskful replica and re-creating it on a cluster that already carries a TIE_BREAKER witness on another node, the new replica is **diskful** (DRBD,STORAGE layers, UpToDate) — NOT Diskless. |
| `r-d-then-r-c-stuck.sh` | 339 | After `r d <node> <rd>` + bare `r c <node> <rd>` on the SAME node, the recreated replica must converge to UpToDate AND peer connections (both directions) must reach Connected/Established within 90s — no stuck `Connecting` / `StandAlone` / `WFBitMap*`. Standalone catcher for the stuck-state pattern reported as task #532. |
| `r-c-autoplace-3r.sh` | 328 | `linstor r c <rd> --auto-place=3 -s lvm-thin` succeeds on a 3-node cluster with healthy lvm-thin SPs; no "Not enough nodes" string on stderr. |
| `sync-final-uptodate-transition.sh` | 329 | After a 3rd replica is added to a 2-replica RD, the new replica's State converges from `UpToDate(NN%)` to a bare `UpToDate` AND replication state reaches `Established`. |
| `r-td-diskless.sh` | 330 | `linstor r td --diskless <node> <rd>` on a diskful replica flips Spec.Flags + Status.DiskState to Diskless within 30s, and `drbdsetup status` on the satellite confirms `disk:Diskless`. |
| `r-td-diskless-reaps-tiebreaker.sh` | parity | Sibling of `r-d-collapses-tiebreaker` for the toggle path: on a 2-diskful + TIE_BREAKER RD, `linstor r td --diskless <node> <rd>` drops diskful to 1 and the auto-witness is reaped within 30s, settling on exactly 2 rows (1 diskful UpToDate + 1 user-diskless) with no TIE_BREAKER. Pins the upstream-parity contract that no witness is managed below 2 diskful (quorum=off at 1 diskful). |
| `r-l-conns-shapes.sh` | 331 | Conns/State column contract: parses `linstor r l` JSON across (Healthy, Disconnected peer, Diskless, TieBreaker) shapes and pins observer's events2 translation. |
| `snap-restore-snapshotless-node-rejected.sh` | 397 | P0 DATA INTEGRITY. `snapshot resource restore` onto a node NOT holding the snapshot is rejected (no silent empty replica, no orphan RD); restoring onto the snapshot's own nodes converges UpToDate AND every replica holds the real snapshot bytes (marker read per-replica), never a silently-empty UpToDate copy. |
| `rd-clone-vd-data-plane.sh` | 020 | `linstor rd clone <src> <dst>` on a VD-bearing source (plain CLI body, no `use_zfs_clone`) AND the raw-REST `use_zfs_clone=true` body linstor-csi sends both materialise a real clone: 2 replicas UpToDate, marker bytes from the source present on EVERY clone replica (promote each in turn), clone status COMPLETE, internal `clone-<dst>` snapshot visible on the source. Pre-fix: 400 on `use_zfs_clone`, 501 on VD-bearing sources (Bug 114 gate). |
| `rd-clone-retry-semantics.sh` | parity | The clone endpoint's retry contract. `linstor rd clone <src> <dst>` run twice answers the same way twice, and still does after `vd set-size` grows the source: a finished clone is a copy of a point-in-time and owes the source nothing, and judging the replay against the live source would make an ordinary resize refuse every later retry permanently (the snapshot outlives the clone by design, so deleting it is no way out). Also pins a clone body carrying `delete_namespaces`, driven over raw REST because the verb has no flag for it — it is a wire field from golinstor's `GenericPropsModify`. |
| `snap-restore-retry-semantics.sh` | parity | The resource restore's retry contract. LINSTOR's documented restore sequence, `rd c`, `s vd restore`, then `s rsc restore`, is the one linstor-csi issues, and the resource restore takes the definition the first two steps made as its own target. Run again with the same argv, the retry CSI issues when a response is lost, it answers success and places nothing more. |
| `snap-d-restore-source.sh` | 197 | A snapshot a restore still reads from is kept until the restore is done. `s d` of the source of a bare `s rsc restore`, whose target has no replica yet, is refused and the snapshot stays; once a replica of the target is UpToDate, `s d` succeeds and takes the restore marker off, a repeated `s d` of the snapshot that is gone still exits 0, and a later replica of the target syncs from its peer. Pre-fix `s d` deleted the snapshot at once, and the next replica came up blank. |
| `encryption-passphrase-luks-rd.sh` | 023 | Secret-only LUKS flow: `linstor encryption create-passphrase` alone (legacy `DrbdOptions/EncryptPassphrase` controller prop asserted ABSENT throughout, and `controller set-property DrbdOptions/EncryptPassphrase` asserted REFUSED) unlocks `rd c -l drbd,luks,storage` + autoplace to UpToDate, and the Secret-backed passphrase actually opens the LUKS header on each replica's backing device. Requires the Bug-023 fix (PR #143); pre-fix the rd-create is rejected with "LUKS layer requires DrbdOptions/EncryptPassphrase to be set first". |
| `vd-modify-preserves-drbd-minor.sh` | 433 | A legal in-bounds VD-scoped modify (`vd set-size` grow / `vd set-property`) must NOT change the per-volume DRBDMinor — the /dev/drbd<N> device identity. Creates rd-a (lowest minor Ma) + rd-b (next minor Mb), frees Ma by deleting rd-a, then modifies rd-b: its DRBDMinor AND device path must stay Mb over a settle window. Pre-fix `wireToCRDVD` dropped the minor on the VD-scoped write-back and the allocator re-stamped the freed lower Ma — a permanent device-identity change on a live resized volume. |
| `rg-modify-invalid-layer-rejected.sh` | 434 | `rg modify --layer-list storage,drbd` (STORAGE-before-DRBD, the ordering the create path refuses) must be rejected, the RG must keep its valid `[DRBD,STORAGE]` stack, and an RD inheriting from the RG must get the valid stack — never `[STORAGE,DRBD]`. Pre-fix `rg modify` gated only place_count and `handleRDCreate` validated the explicit layer_list BEFORE the RG inherit, so an invalid stack reached a persisted RD via the modify→inherit chain. |
| `rd-sp-unwhitelisted-drbd-option-rejected.sh` | alpha.14 #02 | `rd sp` of a DrbdOptions key LINSTOR's whitelist does not list (`DrbdOptions/AutoSnapshot/Keep`), or of a value its rule refuses (`quorum-minimum-redundancy bogus`), must be refused with FAIL_INVLD_PROP and store nothing; a whitelisted option still lands. Before the check the key was stored and rendered into every replica's `.res`, which drbdadm refused. |
| `shared-lvm-lifecycle.sh` | shared-LUN phase 1 | Shared thick LVM (`docs/shared-lun.md`) on three nodes that see one LUN (`SHARED_DEVICE`; SKIP without it): the pool initialised once and registered on every node with one free space manager name and one capacity; the qcow2 kind and DRBD over the pool refused; a row born `INACTIVE`, `Created` with no DRBD disk state once attached; a move that unmaps the old node before the new one maps and keeps the data; a second consumer while the first has the device open, a refused move without `auto_manage_dual_primary` and a refused third node; a resize answered only after both mappings grew; delete with no mapping left. The pools and the space stay for the next run. |
| `shared-lvm-reservations.sh` | shared-LUN phase 1, the attach lock | The persistent reservation of a shared space (`docs/shared-lun.md` section 9), on the space `shared-lvm-lifecycle.sh` leaves: without reservations every pool of the space shows Warning in `sp l`; with them every member is `Registered` and the pools are Ok. With `SHARED_FENCE=1` (the taint evicts node1's pods) the out-of-service taint on node1 leads to `Fenced` with `preempted`, an Event `NodeFenced`, a fenced warning on its pool, node1's O_DIRECT writes refused with EBADE by the target, and the volume attachable on node2 with its data; after the taint is removed node1 wipes its mapping and is admitted again under a higher key epoch. |

## Running

On the stand (any worktree with `kubectl` pointing at a healthy 3-worker blockstor cluster):

```sh
# single cell:
make e2e NAME=<cluster> SCENARIO=cli-matrix/r-td-diskless

# whole matrix (sequential):
for cell in tests/e2e/cli-matrix/*.sh; do
    [ "$(basename "$cell")" = "lib.sh" ] && continue
    bash "$cell" .work/<cluster> || true
done
```

The nightly dispatcher (`/tmp/run14-dispatch.sh` on the dev host) is extended to run the `cli-matrix/*` cells on the e2e2 lane alongside the existing scenarios — they share the same stand resources and complete in ~5 min apiece.

## Adding a new cell

1. Pick a `<verb>-<shape>.sh` filename. Keep verbs aligned with the CLI nouns (`r-c`, `r-d`, `r-td`, `ps-cdp`, `sp-c`, `rd-c`, etc.).
2. Start from the boilerplate at the top of any existing cell (shebang, source lib, `require_workers`, `trap delete_rd` + `assert_no_orphans`, `linstor_cli_setup`).
3. Bound every wait with a hard timeout. Use `wait_*` helpers — do NOT add bespoke polling loops unless the contract is genuinely new.
4. Land the cell in the **same commit** that closes the bug it covers. Per the L6 rules: without the L6 cell the bug counts as not closed.
