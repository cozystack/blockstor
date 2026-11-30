# Changelog

All notable changes to blockstor are recorded here. The format follows
[Keep a Changelog](https://keepachangelog.com/), and the project follows
[Semantic Versioning](https://semver.org/).

## v0.4.1 — 2026-11-30

blockstor gives every new resource definition DRBD peer authentication, as LINSTOR does, and fixes what running v0.4.0 turned up: LUKS volumes sized for a header shorter than the one cryptsetup wrote, an apiserver that kept idle connections until it ran out of memory, a stale device size after an online resize, and a stalled-resync action that did not release a stall with a writing Primary.

### Upgrade notes

- **Existing definitions keep running without peer authentication (#346).** Only definitions created after the upgrade get a shared secret. Switching it on under live connections fails every handshake between a satellite that has applied it and one that has not, so an existing definition is left as it is. To turn it on for one, set `DrbdOptions/Net/shared-secret` and `DrbdOptions/Net/cram-hmac-alg` on it together while every satellite of that definition is online and none of its nodes is being rebooted or drained, as `docs/usage.md` describes. Definitions adopted from LINSTOR are not changed either.
- **LUKS volumes created short keep their size until resized (#350).** A LUKS volume created on a device where cryptsetup wrote a 32 MiB header came out 16 MiB short. It stays that size after the upgrade, nothing shrinks, and its next resize ends at the requested size. A LUKS resize stuck since v0.4.0 completes after the upgrade.

### Added

- **DRBD peer authentication on every new resource definition (#346).** Every create path, `rd create`, `rg spawn`, clone and snapshot restore over REST and `rd c`, `rg spawn-resources` and `s resource restore` in the CLI, sets a random 20-character `DrbdOptions/Net/shared-secret` and `DrbdOptions/Net/cram-hmac-alg sha1`, the way LINSTOR does. A clone or a restore gets a new secret instead of its source's. `drbd_secret` on `rd create` is now used as the secret instead of being ignored, and a value the .res file cannot carry is refused with a 400. A secret or digest already set on the definition, its resource group or the controller is kept.

### Fixed

- **LUKS volumes are sized by the header cryptsetup wrote (#350).** The LUKS layer assumed a 16 MiB LUKS2 header, but cryptsetup aligns the data offset to the device and on some zvols writes 32 MiB, so new LUKS volumes came out 16 MiB short and a LUKS resize never finished. The satellite now reads the data offset from the header once per device and uses it for resize, for the grow before attach and for the mapper size check, and grows a freshly formatted backing by what the header takes beyond 16 MiB before the mapper is opened.
- **The apiserver closes idle keep-alive connections (#352).** A client that makes a new transport per call, as piraeus-operator does on every reconcile, left a connection behind each time, and the apiserver held them all until it was OOM-killed. Both listeners now close a connection idle for 2 minutes, longer than the 90 s default of Go's transport; a running request, including the SSE endpoints, is not affected.
- **`deviceSizeKib` follows an online resize (#354).** The satellite rereads the size of every DRBD device it knows from sysfs every 5 seconds, so a replica's status no longer keeps the size from before a resize until some other state change. A device sysfs does not list, or lists at zero, keeps the size it had.
- **The stalled-resync action reconnects a Primary the resync pulls from (#359).** With a Primary in sight, an Inconsistent Secondary whose stalled resync pulled from the Primary was never reconnected, which on a test stand left the Primary's writes blocked until the link was reconnected by hand. The action now first disconnects the paused peer and keeps it apart while a Primary is in sight, then reconnects the Primary, rereading the status before each step and leaving the stall to an operator when a third peer with a disk could become the source. The owed reconnect of the Primary survives a satellite restart. A paused peer stuck `Connecting` is no longer taken for an initial sync, a paused peer that is the Primary is never dropped, and the advice in the Event for that case no longer waits for a Primary to go away.
- **A failed stalled-resync disconnect is forced on the next action (#361).** The plain `drbdadm disconnect` hit drbdadm's 10 s limit every time on a test stand, the failure went only to the log, and the same command was retried for as long as the stall lasted. A failed disconnect or connect is now a `DRBDWorkaroundFailed` Warning Event, and the next action runs `drbdsetup disconnect <res> <node-id> --force`, bounded at 30 s. If the forced disconnect of the paused peer fails too, the next action reconnects the active peer instead. Report-only mode still runs no command.
- `linstor encryption status` works again: `GET /v1/encryption/passphrase` answers one `{"status": "..."}` object, as the LINSTOR controller and python-linstor do, instead of an array (#348).
- The kernel status the DRBD workaround loop reads is bounded like every other `drbdsetup status` call, so a hung netlink dump no longer stops the loop or blocks applies and deletes of the resource it holds (#356).
- An integration test retries the snapshot finalizer stamp on a version conflict instead of failing now and then with a 409 (#344).

## v0.4.0 — 2026-11-27

blockstor serves linstor-csi v1.13 with server-side dual Primary and REST API 1.29, deletes storage only when it is asked to, the way LINSTOR does, and takes over the DRBD workarounds of the LINSTOR plunger. Most of the other changes come from running a cluster adopted from LINSTOR: migration and adoption fixes, DRBD peer slots and block sizes as LINSTOR sets them, and faster bring-up of busy and rebooted nodes.

### Breaking changes

- **Storage is deleted only on request (#271).** The orphan-storage sweeper is gone: a volume that no replica claims is never deleted, and the `blockstor.org/skip-orphan-storage-sweeper` annotation has no effect. A ZFS zvol that still has snapshots is marked `linstor:marked_for_deletion` and renamed to `_deleted_<name>_<suffix>` instead of being destroyed recursively, and it is destroyed once its last snapshot or clone goes. `StorDriver/Zfs/DeleteStrategy` is honoured. A thick LVM volume with snapshots is no longer removed while they exist. `node lost` leaves the node's storage in place, and a pool or node delete is refused while snapshots have copies on it unless `--force` is given. A replica or definition delete that is still in progress answers with a warning and keeps the object flagged `DELETE` until its satellite has deleted the storage.
- **`vd d` deletes the volume on every replica first (#273).** A volume definition delete used to drop the definition at once and leave every replica's backing volume on disk, so a volume created again under the same number picked up the old data. The definition is now flagged `DELETE` and stays listed until every replica's satellite has deleted its volume, a `vd c` reusing the number succeeds only after that, and the flag cannot be cleared. Removing the last volume of a resource that is Primary or open on a node is refused on that node, even with `--force`. Snapshots, auto-snapshots and clones taken while a volume is flagged leave it out.
- **`DrbdOptions/*` properties are checked against LINSTOR's whitelist (#313).** A key LINSTOR does not allow on the object, or a value its rule refuses, is refused with `FAIL_INVLD_PROP` on the REST API and in the CLI. Values already stored are kept, but a request that sends one again is refused, so a StorageClass carrying a refused `DrbdOptions` parameter fails every new PVC after the upgrade.

### Upgrade notes

- **Check StorageClass parameters before the upgrade (#313).** Compare the `property.linstor.csi.linbit.com/DrbdOptions/*` parameters of every StorageClass, and the props of groups and definitions that clients write back, against LINSTOR's whitelist.
- **Roll out the CRDs before the controller (#292, #273, #325).** The Snapshot, ResourceDefinition and Resource CRDs get new optional fields, which an older API schema prunes. In a mixed-version cluster a `vd d` waits for the upgraded satellites instead of skipping a replica.
- **Group snapshots with a failed member turn FAILED (#292).** After the upgrade every snapshot of a multi-snapshot whose sibling failed is flagged FAILED and can no longer be restored, as in LINSTOR.
- **Clean up `_deleted_` ZFS datasets left behind by pre-release builds (#330).** On a build that had #271 but not #330, such as the earlier v0.4.0 alpha pre-releases, deleting a source volume, its snapshot and the snapshot's restores together could leave the source zvol and its snapshot renamed to `_deleted_...` and marked for deletion, with no clone left. No later delete reaches them, so they stay until removed by hand. On each storage node:
  1. List them: `zfs list -t all -o name,used,origin,clones | grep _deleted_`.
  2. Check that nothing references them. A snapshot must have an empty `clones` column, and no blockstor Snapshot (`blockstor s l`, or `kubectl get snapshots.blockstor.org`) may still list it, since a marked zvol whose snapshot is still in use is kept on purpose for restores. A zvol must not be open: `/dev/zvol/<pool>/<dataset>` must not be named by any `/etc/drbd.d/*.res` file or `drbdsetup show`, and the holders of its device must be empty (`ls /sys/block/$(basename $(readlink -f /dev/zvol/<pool>/<dataset>))/holders/`).
  3. Destroy the snapshot before its zvol, and run each command with `-nv` first to see what it would destroy: `zfs destroy -nv <pool>/_deleted_<name>_<suffix>@<snapshot>`, then the same without `-nv`; then `zfs destroy -nv <pool>/_deleted_<name>_<suffix>` and the same without `-nv`. Do not add `-r` or `-R`: a dataset that still has children or dependents is one the checks above missed.
- **New definitions get 7 DRBD peer slots (#325).** A definition created after the upgrade resolves its peer-slot count the way LINSTOR does and defaults to 7 instead of 15. Set `PeerSlotsNewResource` on the controller or the resource group to keep 15.
- **Block size on pools blockstor creates (#287).** Volumes on pools adopted from LINSTOR get LINSTOR's 4096-byte block size. Pools blockstor creates itself record no minimum I/O size yet, so their volumes still come up with 512-byte sectors.

### Added

- **linstor-csi v1.13 and REST API 1.29 (#315).** blockstor serves every call linstor-csi v1.13 makes, including `make-available` with `auto_manage_dual_primary` and `unmake-available` for a VM live migration, truncate and `delete_empty_resource_definition`, and advertises REST API 1.29.0 and LINSTOR 1.35.0. linstor-csi v1.11 keeps working as before. `docs/linstor-csi-compatibility.md` lists the calls one by one.
- **DRBD workarounds of the LINSTOR plunger (#314).** The satellite runs the four checks the `linstor-plunger` sidecar ran in LINSTOR mode, each with its own flag: an idle Primary is demoted, a Secondary still failing I/O is taken down and up, stale loop devices are detached, and a stalled resync (LINBIT/drbd#149) is reported as a `DRBDResyncStalled` Warning Event naming the `drbdadm` commands that would recover it. The stalled-resync check only reports by default; `--drbd-workaround-stalled-resync-act` makes it run those commands, which is risky with a Primary writing (see the flag's help). `--drbd-workarounds-interval=0` turns all checks off, and every action is recorded as a Warning Event.
- **DRBD peer slots with LINSTOR's semantics (#325).** A definition records its peer-slot count, each replica copies it, metadata and the lower disk are sized for it, and a replica the count cannot hold is refused with `FAIL_INSUFFICIENT_PEER_SLOTS`. Replicas adopted from LINSTOR take their count from their superblock.
- **Prebuilt CLI binaries (#319).** Every release carries `blockstor-<os>-<arch>` binaries for linux, darwin and windows on amd64 and arm64, with `SHA256SUMS`.
- A diskless attach stays diskless once the volume has as many diskful replicas as its group's place count (#285).
- The images report the release they were built from (#332).

### Fixed

#### LINSTOR migration and adoption

- `linstor-migrate` keeps LINSTOR's DRBD net options and peer authentication, including the satellite-level `/STLT` options (#270).
- `linstor-migrate` reads the DELETE flag from each table's own bits, so definitions being restored are no longer dropped and deleted ones are no longer converted as live (#274); a volume definition's DELETE flag is read from bit 0, so an encrypted volume definition is no longer dropped as deleted (#273).
- The runbook dumps LINSTOR's tables at their storage version, so no field is lost on the way (#293).
- An adopted replica is never promoted for mkfs (#269), and an adopted LUKS replica keeps the dm-crypt mapper LINSTOR left open (#276).
- Volume definition disk options such as `block-size` are rendered the way LINSTOR does, so an adopted volume keeps its 4096-byte sectors on the next attach (#275), and new and restored volumes get LINSTOR's block size (#287).
- A restore from a LINSTOR snapshot uses its own peer slots instead of 15-slot metadata that could overwrite the end of the data (#279), and a restore target takes the snapshot's layer stack (#286).
- A new replica of an adopted volume gets a lower disk sized for its DRBD metadata (#321).
- The satellite prunes only kernel peers it knows are stale (#268) and leaves DRBD slots alone unless it provably owns them (#272), so a live resource of another DRBD manager is never taken down.

#### DRBD

- A resource is never taken down over a bitmap refusal (#323).
- Every `drbdsetup status` call is bounded, so one hung resource no longer stops every pass on its node (#327).
- A peer DRBD refuses for its disk size is reported as `PeerDiskTooSmall` instead of a silent successful apply (#328).
- A snapshot never runs `sync` while it holds I/O suspended (#282), and a snapshot abort orders the resume even when a status write fails (#324).
- A failed `drbdadm adjust` is retried in full instead of with `--skip-net` (#299).
- Only a replica born as the only copy is force-promoted (#312).
- A tiebreaker is re-added only after the survivors dropped the old peer (#307).
- A resize runs only on a DRBD device short of its definition (#333).
- The GI is read from the kernel through any peer it still has, not from the backing device (#305, #335).
- A port handover no longer raises `ApplyFailed`, and a clean shutdown is quiet (#329).
- The satellite's resource queue stops while passes finish, so a satellite no longer hangs on shutdown (#342).

#### Storage and ZFS

- The deletes of one zpool run one at a time, so a namespace teardown no longer leaves `_deleted_` datasets behind (#330).
- A failed replica delete backs off between retries (#331).
- A volume is formatted from the `FileSystem/*` props linstor-csi v1.13 writes on the volume definition (#338).

#### REST and linstor-csi

- `/v1/view/resources` answers linstor-csi and the scheduler extender the way LINSTOR does (#278), and `linstor r l` from python-linstor 1.29.1 no longer fails with `KeyError: 'data'` (#339).
- A resize answers only after every replica has grown (#281), a snapshot create once the snapshot is listed (#284), and a resource create once its replicas are ready (#291).
- linstor-csi can delete the definition of a volume it deletes (#288), also after a retried snapshot delete (#306), a volume can be deleted during its initial sync (#310), and a clone source is deleted once its clone lets go (#341).
- A snapshot stays SUCCESSFUL after its source is deleted (#292), a restore from a snapshot whose source volume is gone works (#294), and every member of a multi-snapshot is recorded SUCCESSFUL (#340).
- The satellite writes a replica's whole status every time, so `r l` no longer flickers to Unknown and resync progress keeps up with the kernel (#297).
- An Outdated resync source is no longer reported as UpToDate, so `r l --faulty` lists every replica that lost its last UpToDate copy (#334).
- Sync progress is reported per volume (#296), an offline node's replicas show as Unknown (#302), and non-DRBD replicas show as Created in the CLI (#283).
- A healthy node stays ONLINE when one API server dies (#304).
- An ignored per-definition key Secret is flagged with an `EncryptionKeyIgnored` Condition (#192).

#### Controller

- Rebalance no longer re-places a definition whose replicas were deleted (#280).
- No DRBD port or minor is allocated for a definition without DRBD (#289).
- Auto-snapshots run on LINSTOR's schedule (#301).
- Self-healing write conflicts are no longer logged at ERROR (#316).
- The `MetadataCreated` backfill uses the resource's own name (#290).

### Performance

- A new resource on a busy node is reconciled within seconds (#277), and a rebooted node brings its resources up in parallel, every local replica before any repeat pass (#295, #298).
- DRBD identities are handed out without stalling a provisioning burst (#300).
- The controller and the satellites read only a definition's replicas (#303), the controller no longer re-reads every definition every 5 s (#308), and the encryption state is served from name-limited watches (#311).

### Build

- The satellite ships drbd-utils 9.36.0 from LINBIT's repository, the version LINSTOR's satellite runs (#275).
- Each image architecture is built on a native runner (#309).

## v0.3.0 — 2026-11-16

Every LUKS volume gets its own password under a cluster master key that several passphrases can open, and the LINSTOR migration keeps each replica's DRBD port.

### Breaking changes

- **LUKS volumes get a password each, wrapped under a master key (#258).** The master key lives in the keyring Secret `blockstor-master-key`, wrapped once per master passphrase, and the passphrase comes from a Secret in piraeus's shape named by `ControllerConfig.spec.passphraseSecretRef` (key `MASTER_PASSPHRASE`). A LUKS volume formatted with the single cluster passphrase of earlier releases is neither opened nor re-formatted: its replica reports `LUKSKeyMissing` and the data stays on disk, so copy such volumes to volumes created after the upgrade. The Secret key `passphrase`, the default Secret `blockstor-cluster-passphrase` and the `LuksPassphrase` property are gone, and the satellite reads only three named Secrets in its namespace.

### Added

- `blockstor encryption add-passphrase`, `remove-passphrase` and `list-passphrases`, and `modify-passphrase` while LUKS volumes exist (#258). Changing a passphrase touches no volume.
- `linstor-migrate` imports LINSTOR's LUKS volume passwords: it decrypts them with the LINSTOR master passphrase and re-wraps them under a blockstor keyring whose first passphrase is LINSTOR's, so the piraeus Secret keeps opening the cluster (#258, #257).

### Fixed

- **`linstor-migrate` gives each replica its own node's DRBD port (#256).** LINSTOR 1.33 can give each node its own port for one definition, and the converter kept one per definition, so a replica could be adopted on another node's port and reconnect under live I/O. The port map now takes `<rd> <node> <port>` lines, two replicas on one node port are refused, the capture script in the runbook covers IPv6, and every warning that ends in a fresh port says `no DRBD port` (#261).

## v0.2.1 — 2026-11-12

Bugfix release.

### Fixed

- **An LVM thin pool left inactive by a reboot is activated (#229).** After a node reboot a thin pool comes back as metadata only, `lvs` reports its size with an empty `data_percent`, and the satellite took that for a destroyed pool: it zeroed the pool's capacity and the placer skipped the node. On a rolling upgrade that left every LVM thin pool without capacity and volume creation failing cluster-wide with `Not enough available nodes`. The satellite now reads `lv_attr` with the capacity, activates an inactive pool once and probes it again. An active pool still costs a single `lvs`, and a pool that reports nothing is still marked missing.

## v0.2.0 — 2026-11-12

The API group moves to `blockstor.org`, so this release is installed from scratch: an installation of v0.1.17 or earlier is not upgraded in place. It also brings the native CLI, the LINSTOR migration converter and the project site.

### Breaking changes

- **API group is `blockstor.org` (#221).** Every kind moves to `blockstor.org/v1alpha1`, and label and annotation keys from `blockstor.io/` to `blockstor.org/`. The old group and keys are not read and there is no migration; see "Upgrading from v0.1.17 or earlier" on the site.
- **The LUKS master passphrase is read from its Secret only (#222).**
- **The snapshot stream between satellites moved to port 3372 (#190) and runs over mutual TLS with its own CA (#219).**
- **The API server's plain HTTP port listens on loopback only (#215).**

### Added

- Native `blockstor` CLI that talks to Kubernetes directly (#181).
- LINSTOR to blockstor migration converter (#180), with adoption fixes for live clusters (#183): definitions whose replicas disagree on the layer stack are skipped (#223), an unreadable layer stack is reported (#226), and replicas with external DRBD metadata are refused (#227).
- The blockstor.org site (#205).
- A clone reaps the internal snapshot it took on its source (#200).

### Fixed

- CSI clone and restore work again, and their retries are idempotent (#190). A clone or restore is rolled back when its parent group is deleted (#193). A restore keeps its source, refuses orphan targets and takes over stale rollback marks (#218).
- A definition's layer stack is decided once, and LUKS never formats a device that already holds data (#206).
- A crashed replica's activity log is repaired instead of the replica being re-initialised (#220), and only valid hex generations are recorded (#225).
- A removed DRBD peer is forgotten through the kernel, and `drbdmeta` is addressed without a minor (#224).
- Create endpoints refuse props edits and honour `definitions_only` (#216).
- Replicas, snapshots and nodes are found under any spelling of their names, and layer stacks are stored in canonical case (#217).

### Performance

- The store and the CLI no longer read the whole cluster to answer narrow questions (#191).

### Testing

- The REST and e2e harnesses no longer depend on the project's own stands, and the `pkg/rest` "server did not stop within 2s" flake is fixed (#199).

## v0.1.17 — 2026-07-04

Adversarial-hardening release. A red/blue agent loop attacked the control-plane / API / store / controller surface through the public REST + `linstor` CLI interfaces (concurrency, cache-lag, autoplace/tiebreaker/quorum, VolumeNumber races, snapshot bookkeeping, node evict/restore/lost/drain, input-boundary fuzzing, reconciler races). Two adversarial passes across the V1–V5 sweep, snapshot-restore, resource-connection-path, pagination-under-mutation and every CRD↔wire transcode surfaced THREE real breaks — all the same class: a `modify` path skipping the validation or field-carry-across the `create` path enforces — fixed below (that seam is now mined dry and guarded by a carry-across tripwire). DRBD-kernel scenarios (satellite mkfs/attach, split-brain, real sync) and two parity/product questions were deferred to the live stand (see "Deferred").

### Fixed

- **VD-scoped modify no longer drops the per-volume DRBD minor / device identity (#177, Bug 433)** — a legal `vd set-size` grow or `vd set-property` silently dropped `RD.Spec.VolumeDefinitions[].DRBDMinor` (the `/dev/drbd<N>` identity): `PatchVolumeDefinitionSpec` rebuilt the entry through `wireToCRDVD`, whose wire type carries no minor field. It self-heals in isolation (the allocator re-picks the same value) but once a lower minor is freed by routine RD churn the allocator re-stamps a DIFFERENT minor — a permanent device-identity change on a live resized volume, violating the CRD's own carry-across invariant (`ResourceDefinitionVolume.DRBDMinor` — "never overwritten … preserved through a REST modify"). Same wire-rebuild-drops-operator-only-field class as Bug 206/208. Fix: `wireToCRDVDPreserving` carries the minor across both write-backs, and `ResourceDefinitionVolume` is now registered in the carry-across tripwire test so the class can't silently ship again. Pinned at L1 (store) + integration fail-on-bug, with L6 cli-matrix + L7 replay (new `drbd_minor` await kind) authored (on-stand run deferred).
- **`rg modify` no longer accepts an invalid layer_stack that a resource then inherits (#178, Bug 434)** — `linstor resource-group modify --layer-list` stored a `select_filter.layer_stack` the CREATE path refuses, and an RD created against that RG inherited it unvalidated (`handleRDCreate` validated BEFORE `inheritLayerStackFromRG`), persisting an unmaterializable layer stack in the RD spec even though a direct rd-create 400s the same stack. Same modify-bypasses-create-validation class as the resize-bounds fix. Fix: `rgUpdateWireGate` validates the layer_stack on rg-modify, plus a defense-in-depth re-validation of the inherited stack after `inheritLayerStackFromRG`. Pinned at L1 (rest) + integration fail-on-bug, with L6 cli-matrix + L7 replay authored (on-stand run deferred).
- **`vd set-size` no longer stores an unmaterializable out-of-range volume size (#175)** — the CREATE path refuses `size_kib` outside `[4 MiB, 16 TiB]` via `validateVDSize` (Bug 155) so the satellite never hot-loops on `drbdadm create-md`, but the RESIZE path (`PUT .../volume-definitions/{vn}`, `linstor vd set-size`) skipped that gate: a below-floor force-shrink (e.g. 3 MiB) or an over-ceiling grow (> 16 TiB) returned 200 and stored the size verbatim, reproducing the exact Bug-155 hot-loop through the resize verb — and it did not self-heal. `rejectVDPatchSize` now runs the create path's bounds gate (`validateVDSize` + byte-identical `writeVDSizeRejection` FAIL_INVLD_VLM_SIZE envelope) BEFORE the shrink-vs-force gate; `force` waives the shrink-direction opt-in, never the physical floor/ceiling. In-bounds resizes (incl. in-bounds force-shrink) are unaffected. Pinned at L1 (handler) + integration (envtest) fail-on-bug, with the L6 cli-matrix `vd-resize-bounds-rejected` cell + L7 replay authored (on-stand run deferred, stand-pending task).

### Testing & infrastructure

- **Integration lane no longer rotate-flakes on the heaviest autoplace-convergence cases (#176)** — the per-group Eventually budgets were already scaled ×3 on CI (v0.1.16), but `TestGroupFRToggleDiskful2DisklessReapsTieBreaker` and `TestGroupJ/CSICreateVolumeFromEmpty` still timed out at exactly 90s under full-suite runner contention while completing in ~8s locally — placer/mock-satellite starvation, not a hang. The CI scale is now ×5 (30s → 150s); fail-safe (green runs return the instant the predicate passes; a genuine hang still fails at the job `-timeout=15m` ceiling).

### Deferred (pending the live dev-kvaps DRBD stand + LINSTOR oracle)

- **DRBD-kernel tier** — satellite mkfs/attach, split-brain, real sync, finalizer drain: unexercisable by the mock satellite; the real remaining production risk.
- **N3 (product decision)** — a transient diskful-node drain-and-return permanently over-replicates (place_count=2 ends at 3 diskful + 0 witness): evict backfills the witness→diskful to keep redundancy and blockstor has no excess-replica trim, diverging from upstream `evacuate`'s net-neutral migrate. No data loss / wedge.
- **N4 (parity decision)** — `linstor r td --diskless` on the last diskful replica is accepted, leaving a diskless-only (dataless) resource. blockstor deliberately allows deleting the last diskful (bug-hunt #6); whether the toggle should be refused needs the LINSTOR oracle (cli-parity-refresh) to settle. Proposed fix: force-gated guard mirroring the U130 delete escape.

## v0.1.16 — 2026-07-02

Bugfix release. Production-readiness hardening pass over v0.1.15: a multi-replica read-consistency alignment in the apiserver, an auto-snapshot bookkeeping race fix, and an Integration-lane reliability fix surfaced while re-validating the release on CI.

### Fixed

- **apiserver answers VD GETs consistently with RD GETs on a lagging replica (#172)** — volume-definitions are embedded in the RD CRD spec, so after the v0.1.15 RD-404 fix the same committed RD answered differently by path on a multi-replica apiserver: `GET /v1/resource-definitions/{rd}` resolved through the RD store's uncached fallback while `GET .../volume-definitions/{vn}` read only the lagging informer cache and returned a spurious 404 (observed live on the cozystack e2e stand with the REST cache-retry budget exhausted). `volumeDefinitions.Get` now does one live re-read on a cache miss or a stale cached RD revision, mirroring the RD path. The uncached fallback is deliberately NOT extended to other stores — raw store Gets stay cache-only (REST existence probes and read-your-writes flows depend on it; `get*WithCacheRetry` absorbs cross-replica lag at the REST layer), and `NewWithAPIReader`'s doc now pins that boundary. Pinned at L1 (`store_cache_miss_fallback_internal_test`, which fails on the pre-fix path).
- **auto-snapshot tick no longer loses its RD bookkeeping to a reconciler race (#173)** — the RD object the tick stamps (`NextAutoId` + last-at annotation) came from Tick's List, and the Snapshot create right before the stamp wakes reconcilers that update the RD concurrently, so the stamp's bare Update landed on a stale resourceVersion and 409'd; Tick swallows per-RD errors, so the bookkeeping was silently dropped and the next tick re-derived the SAME id every interval (only the create's AlreadyExists guard kept the loop idempotent). The stamp now re-reads the RD fresh inside `RetryOnConflict`. Pinned at L1 (`autosnapshot_stamp_conflict_test`, which fails on the pre-fix path) and at L-integration (`TestGroupG/AutoSnapshotPeriodicTick`, red 3/3 → green 3/3).

### Testing & infrastructure

- **Integration lane no longer rotate-flakes on loaded CI runners (#173)** — the per-group 30s convergence budgets were tuned on dev machines; GitHub-hosted runners under a full suite run are several times slower, so a random group blew its budget each run (GroupI one run, GroupJ the next). `harness.Eventually` budgets are now scaled ×3 on CI; green runs pay nothing (Eventually returns the moment the predicate passes).

## v0.1.15 — 2026-06-22

Bugfix release. Two satellite/apiserver robustness fixes surfaced while validating blockstor as the cozystack storage backend (full heavy-app e2e on a 3-node Talos+QEMU stand). Primary backend focus: ZFS thin (zvol-backed).

### Fixed

- **Satellite waits for the backing zvol device before mkfs/attach (#170)** — on ZFS-thin, `zfs create` returns before udev has created the `/dev/zvol/...` device node, so the satellite's mkfs/attach could fire against a not-yet-present device and fail with "does not exist" on the first reconcile, leaving the volume unattached until a later retry. The satellite now polls the backing block device (`blockdev --getsize64`, with a best-effort `udevadm settle`) up to a bounded timeout before mkfs/attach, closing the zfs/udev race. Pinned at L1 (`reconciler_zvol_device_wait_test`, which fails on the pre-fix path).
- **apiserver resolves a cache-missed resource-definition via the direct API reader (#170)** — the apiserver runs multiple replicas with no leader election, so a `GET /v1/resource-definitions/{rd}` can load-balance to a replica whose informer cache has not yet observed a just-committed RD and return a spurious 404 (surfaced by linstor-csi as `ControllerPublishVolume failed: 404`). The RD GET now falls back to the uncached API reader on a cache NotFound — mirroring the existing volume-definition cache-lag handling — so a committed-but-not-yet-cached RD is resolved instead of 404'd. Pinned at L1 (`resource_definitions_rd404_internal_test`, which fails on the pre-fix path).

## v0.1.14 — 2026-06-17

Bugfix release. Completes the BUG-048 concurrent late-volume-add fix (noted as a known issue in v0.1.13): late volume-definition adds now converge, and a kernel-DRBD resize deadlock that the first fix attempt introduced is guarded out. Validated by an independent release gate on the live Talos+QEMU stand plus a completed 24-hour ZFS-thick endurance burn-in. Primary backend focus: ZFS thick.

### Fixed

- **Concurrent / rapid late `vd c` no longer drops or wedges the second volume (#164, BUG-048)** — two back-to-back manual `volume-definition create` calls on an existing multi-replica resource-definition could silently drop the second volume-definition, or leave the second volume `Inconsistent` with no SyncSource. The lost-update race in auto-numbered volume-definition creation is closed (the smallest-free VolumeNumber is allocated under an optimistic-locked store write and the create is verified live against the apiserver), and the satellite seeds the late-added volume race-free and elects a deterministic SyncSource. Both the operator-CLI concurrent path and the linstor-csi single-VD path converge. Pinned at L1 + L6 cli-matrix (`multi-volume-late-vd-create`) + L7 replay (`vd-late-concurrent-no-drop`).
- **No resize deadlock from the late-add self-heal (#168, BUG-048)** — the late-add metadata/self-heal pass added by #164 was gated to fire on every diskful reconcile, so its per-volume metadata probe and cluster-wide self-heals contended for the DRBD metadata buffer with an in-flight `vd s` resize. On the ZFS-thin 2-diskful + 1-diskless-client shape this could spiral into a never-converging cluster-wide size-change loop that held the metadata buffer indefinitely and deadlocked DRBD state changes (down / disconnect) cluster-wide — unrecoverable without a coordinated rebuild. The pass now fires only when a desired volume is genuinely not yet attached in the kernel (a race-free `drbdsetup status` check) and is skipped during an in-flight resize, removing the contention while preserving late-add convergence. Pinned at L1 (`reconciler_bug048_resize_deadlock_test`, which fails on the pre-fix gate) + L6 (`bug-048-resize-deadlock-zfs-thin`) + L7 (`bug048-resize`); validated over a 24-hour ZFS-thick burn-in with zero metadata-buffer waits.

### Testing & infrastructure

- **Releases are cut automatically on a version tag (#167)** — pushing a `vX.Y.Z` tag now builds and publishes the three ghcr.io images and creates the GitHub Release from the matching CHANGELOG section (pre-release tags marked accordingly; idempotent on re-run), so the Release object is no longer a manual step.

## v0.1.13 — 2026-06-15

Release-gate hardening release. A full independent acceptance gate (default NO-GO, re-verify-everything against the live Talos+QEMU stand plus a completed 24-hour ZFS-thick endurance burn-in) was run against this candidate; the fixes below were mined and validated over that campaign. Primary backend focus is ZFS thick. Every fix is pinned at L1 unit and, where operator-CLI-reachable, L6 cli-matrix + L7 replay, and was exercised on the live stand.

### Fixed

- **day0 first-activation `mkfs` is never lost (#147, BUG-028)** — a fresh volume's first activation could skip the initial `mkfs` under a reconcile race, leaving the device unformatted. The day0 path now guarantees the format step runs exactly once before the volume is presented.
- **Last-UpToDate replica delete race on a Secondary SyncSource (#159, BUG-045)** — deleting a replica that was the Secondary SyncSource mid-resync could remove the last UpToDate copy. The guard now stamps `DiskState=UpToDate` on a SyncSource Secondary and refuses the delete that would drop the last good copy (HTTP 409) — a data-availability hole closed.
- **Cross-node clone/restore converges; cross-backend clone rejected (#153, BUG-038)** — clone/restore across nodes now regenerates the replica mesh and converges to UpToDate; a clone that would cross storage backends is rejected instead of silently producing an inconsistent target.
- **Consistency-group snapshots are atomic (#160, BUG-046)** — multi-volume group snapshots take a coordinated suspend-IO barrier so the snapshot is crash-consistent across all member volumes.
- **Auto-tiebreaker witness honours `AutoplaceTarget=false` (#154, BUG-040)** — an auto-managed witness could land on a node excluded from autoplacement, producing a phantom-quorum state that could wedge IO. The witness now respects the exclusion, avoiding the deadlock.
- **Witness-reap vs redundancy-backfill race closed (#157, BUG-041)** — concurrent witness removal and redundancy restore could race on the same node; the reap now uses ResourceVersion+UID preconditions so it never deletes a row another path is reusing.
- **Invalid `lvcreate --kernel` flag dropped (#158, BUG-043/044)** — was breaking LVM-thin clone/restore; removed, with a regression harness for the restore path.
- **`ControllerProps` synced with the `ControllerConfig` CRD (#138, BUG-022)** — controller-level properties round-trip through the backing CRD instead of living only in process memory.
- **Uppercase LINSTOR identifiers accepted for CSI conformance (#163, BUG-047)** — the RD-name validator was stricter than upstream and rejected valid uppercase identifiers (e.g. csi-sanity uppercase-hex names). It now mirrors the upstream LINSTOR ruleset (case-insensitive); k8s-name folding verified collision-safe.
- **Read-after-write reliability under informer-cache lag (#149/#150/#151)** — read-modify-write REST handlers retry on store conflict and the CSI create/restore hot paths absorb informer-cache lag, so a read immediately after a write no longer returns a transient 404/stale view.
- **Ghost tiebreaker witness no longer re-created on a just-deleted node (#140)** and **rebalance-pending annotation strip now reaches the CRD (#139)**.
- **`use_zfs_clone` accepted and VD-bearing RD clones materialised (#142)**; **encryption create-passphrase unlocks LUKS provisioning (#143)**.

### Known issues

- **Concurrent rapid late `vd c` (BUG-048; "Bug 50" in `docs/known-issues.md`, since removed)** — two back-to-back manual `volume-definition create` calls on an existing multi-replica RD can intermittently drop or wedge the second volume. Operator-only (NOT reachable via CSI, which creates exactly one volume-definition per resource-definition), availability-only (no data loss, no node-reboot deadlock), recoverable by deleting and re-adding the volume-definition sequentially. A code fix is in progress.

### Testing & infrastructure

- **Honest CI (#135, #137)** — `set -o pipefail` before piped `tee` so test jobs fail when tests fail (a non-zero test exit could previously be masked); the integration suite made honest under pipefail and re-pinned.
- **Independent release-gate validation** — an extensive cli-matrix / operator-replay / cli-parity sweep plus a completed 24-hour ZFS-thick endurance burn-in, with triage and harness fixes (#155, #156, #161, #162) and a 2 TiB quorum-loss + no-reboot recovery scenario (#146, COV-011).
- **Coverage & harness** — RD `layer_data` oracle delta whitelisted in the contract layer (#133); burn-in storage-pool override and worktree-aware build-SHA detection (#131, #132); concurrent-reader-safe FakeExec (#134); DRBD device resolution via `drbdadm sh-dev` across remaining cli-matrix cells (#136, #141); LUKS cli-matrix and rd-clone data-plane coverage repaired (#152/BUG-039, #143, #145, #144, #148).

## v0.1.12 — 2026-06-08

Bugfix release. Two operator-CLI parity fixes mined against the upstream LINSTOR 1.33.2 oracle, both validated on the live Talos+QEMU stand.

### Fixed

- **Auto-tiebreaker no longer kept below 2 diskful (#129)** — blockstor kept (and in a post-toggle race re-created) an auto-managed `TIE_BREAKER` witness for the "1 diskful + 1 diskless" shape, which upstream LINSTOR never does. At 1 diskful `quorumPolicy` returns `quorum=off`, so there is no majority to freeze and the witness only occupied a node for no benefit. The keep and race-repair branches rested on the false premise that "1 diskful + 1 diskless freezes quorum:majority" and are removed together; the auto-witness now lives iff there are exactly 2 diskful replicas, matching upstream's `shouldTieBreakerExist`. Subsumes the former single-diskful witness-collapse carve-out. Pinned at L1, L6 cli-matrix (`r-td-diskless-reaps-tiebreaker`), and L7 replay.
- **`linstor r list` CreatedOn was blank (#128)** — upstream fills the `create_timestamp` wire field on every resource (rendered as the `CreatedOn` column); blockstor left it unset, verified divergent against the 1.33.2 oracle. Now sourced, persistence-free, from the backing Resource CRD's `metadata.creationTimestamp` (per replica) in `crdToWireResource` — read path only, ignored on writes. Pinned at L1 + L6 cli-matrix (`r-l-created-on`).

## v0.1.11 — 2026-06-08

Campaign-2 release. 48 corner cases mined from user-reported bugs in the LINBIT/linstor-server GitHub issue tracker were reproduced and validated on the live Talos+QEMU stand, ⚖️-ambiguous cases compared against the upstream LINSTOR oracle. This release also restores day0 skip-initial-sync on the default FILE_THIN pool — a performance regression introduced in v0.1.10 — and fixes a spawn-size unit bug.

### Fixed

- **day0 skip-initial-sync restored on FILE_THIN pools (#121)** — v0.1.10's #112 set an explicit `discard-zeroes-if-aligned=no` on FILE_THIN to avoid a loop-backing bitmap-dirtying wedge, but that also defeated DRBD's day0 skip-initial-sync, so every fresh `resource create` on the default (FILE_THIN) pool did a full whole-device resync (minutes for a 512 MiB volume) instead of coming up instantly UpToDate. Restored via three coordinated changes: `discard-zeroes-if-aligned` is back to `yes` on FILE_THIN (the kernel treats the whole fresh device as an assumed-zeroed new region — Path A of the attach clean-bitmap logic — so the loop-wedge no longer occurs); the non-winner replica is GI-seeded `WasUpToDate` without `Consistent`, so it carries no authority yet still skips the sync; and the `RD.Spec.Initialized` latch is gated on a *proven* observed GI to close a mid-create stamping race. Bundled with two related satellite fixes the same full-lifecycle gate surfaced: a mid-delete promote against a DELETE-flagged tiebreaker row is now routed into the retry loop instead of silently promoting a dying witness (Bug 359), and a healthy SyncSource/WFBitMapS peer is no longer force-promoted by the recovery-promote scan (Bug 366). The full `resource create` lifecycle now converges in ~45 s with zero resync.
- **`rg spawn-resources <rg> <rd> 32M` created a 32 KiB volume (#124, Bug 391)** — the spawn handler divided every `volume_sizes` entry by 1024 (treating the field as bytes), but it is KiB: the python linstor client encodes the operator's size with `parse_volume_size_to_kib` before POSTing (`32M` → `32768`), and the REST spec documents the field as KiB. Each entry is now stamped directly as `size_kib`, matching the `vd c` path; every `rg spawn-resources` with a human size was previously provisioned 1024× too small.
- **`node evacuate` / eviction never drops the last diskful copy (#114)** — evacuate and evict guards aligned with upstream so the final diskful replica is preserved; node-lifecycle and tiebreaker-reliability corner cases pinned (U18–U427).
- **A lone, peerless diskful replica wedged below UpToDate is force-promoted (#120)** — a single diskful replica with no peers that comes up Consistent-but-not-UpToDate is promoted to UpToDate, matching upstream's single-node behavior, instead of staying unpromotable.
- **Mid-sync delete of the last diskful replica is guarded; DELETING stays idempotent and relocation-safe (#115, U130)** — deleting the last diskful while a sync is in flight no longer risks data, and the DELETING flag survives repeated delete calls and relocation.

### Corner-case parity coverage (mined from upstream user-reported issues)

48 issue-mined corner cases were validated on the live stand (⚖️-ambiguous cases against the oracle) and pinned at L1 / L6 cli-matrix / L7 replay:

- **Sync correctness (#122)** — adding a diskful replica over written data syncs rather than silently coming up empty (U145); add-peer regenerates the connection mesh with no StandAlone (U216); an Inconsistent replica with no source is never classified SyncTarget (U203); a rejoined node's resyncs drain cleanly with no stuck done-% (U251); bulk create converges (U268).
- **Snapshot robustness (#113)** — IO-unwind on snapshot failure, delete-retry idempotency, and related guards (U138/U52/U258/U32/U282/U290/U464/U318).
- **Resize family (#119)** — volume-size / resize cases vs user reports (U48/U329/U389/U204/U388/U421/U360).
- **Placement family (#117)** and **props / envelopes / scale (#118)** — placement and property-surface cases (upstream-issues U6; U337/U302/U222/U64/U110/U187).
- **Residual quorum / lifecycle (#123)** — quorum held across a `toggle-disk --migrate-from` migration with no transient quorum loss (U341); `node lost` with live resources prunes cleanly with no dangling refs (U173); the migrate source is pruned as diskful while an auto-quorum tiebreaker legitimately re-occupies the vacated node (U435); redundancy is auto-restored after a node failure (U236).

### Testing & infrastructure

- **vd-resize CSI leg now runs end-to-end (#126)** — the resize lifecycle's pod-attach cross-check (in-pod block-device growth + PVC capacity propagation + md5 data preservation across `vd s` 1G→2G→4G) previously SKIPped because it bound through a non-existent `blockstor.io/existing-rd` provisioner. It now attaches the pod to the CLI-created resource via a static pre-provisioned PV on stock linstor-csi (pre-formatting the device, since linstor-csi only `fsck`s a static volume, never `mkfs`s it), validated on both lvm-thin and zfs-thin.
- **E2E tolerance for python-linstor's blind POST-resend (#125)** — when a dropped read makes the python client re-send a `resource create`, the server's correct `409 already-exists` is now tolerated in the harness only when the step expected success. The upstream-faithful 409 is unchanged: the only production consumer, linstor-csi, is already idempotent (FindByID-first) and uses the Go client, not the python blind-resend path.
- Replay harness gained a `quorum` await kind and a `show_defaults` option on `drbd_option`.

## v0.1.10 — 2026-06-06

Corner-case parity campaign release. Every behavior in this release was validated on a live Talos+QEMU stand, with the ⚖️-ambiguous cases compared against an upstream LINSTOR 1.33.2 oracle cluster (controller + 3 satellites) running side-by-side on the same DRBD kernel. 61 corner-case plan items closed; 15 new rows added to the known-deltas whitelist.

### Fixed

- **`DrbdOptions/auto-quorum disabled` was silently ignored (#97, #105)** — the opt-out gate read the camelCase `DrbdOptions/AutoQuorum` key that no production path writes (#97), and after the key fix it still read `Spec.Props` while the store transcoder routes the kebab key into `Spec.ExtraProps` (#105) — so the reconciler kept re-stamping `quorum=majority` over an operator's manual `quorum off`. Both layers fixed; the gate now honors the canonical key in both property bags. Caught at operator-CLI level by the L7 replay — twice — after unit fixtures passed.
- **Empty `set-property` value now deletes the key everywhere (#97, #107)** — upstream semantics ("empty value = delete the property") were implemented for RD/RG modify first (#97) and then rolled out to all remaining CLI-reachable handlers: node, storage-pool, controller, resource, volume-definition, volume-group, storage-pool-definition (#107). KV-store and log-level handlers are deliberately exempt (empty is real data there).
- **Controller-tier DRBD options no longer beat closer scopes (#98)** — `linstor controller drbd-options` values used to override RD-level overrides; the effective-properties resolver now applies the upstream precedence (controller < resource-group < resource-definition < resource) uniformly. The rewrite initially dropped non-DRBD upper-scope properties (`FileSystem/Type` never reached the satellite, breaking mkfs seeding) — caught by 3× CI failures and an isolated-stand A/B repro, fixed in the same PR.
- **Autoplace now upgrades a tiebreaker witness in place (#111)** — `resource create --auto-place +1` (and the absolute form) on a 2-diskful + witness shape failed with "Not enough nodes": the placer counted the witness-holding node as taken. It is now an upgrade candidate, promoted via the same flag transition the explicit `r c --storage-pool` path uses; wire result matches upstream (in-place witness upgrade, no fourth node).
- **`node delete` on an EVICTED node is rejected; `AutoplaceTarget=false` excludes a node from autoplace (#102)** — both upstream-documented guards were missing.
- **Deprecated `--diskless` wire alias accepted (#103)** — `DRBD_DISKLESS` is normalized to `DISKLESS` at the resource-create boundary, so older clients and scripts behave identically to upstream.
- **Snapshot edge guards (#100)** — in-place `snapshot rollback` is rejected with an actionable pointer to the safe `snapshot resource restore` path (upstream's rollback both destroys newer snapshots and, on ≥1.31.2, silently resurrects deleted replicas — verified live against the oracle); restore into an RD that already has volume definitions returns the upstream-typed `FAIL_EXISTS_VLM_DFN` envelope; `AutoSnapshot/Keep ≤ 0` falls back to 10; snapshots on thick-LVM pools are rejected with the upstream envelope.
- **Finalizer-blocked deletions surface the `DELETE` flag (#94)** — a resource-definition held by node teardown now shows `DELETING` in `rd l`, matching upstream's two-phase deletion visibility.
- **`--layer-list` duplicate-layer rejection reports the real fault (#108)** — duplicate detection now runs before the position check, so `drbd,drbd,storage` says "appears more than once" instead of a misleading ordering error.

- **Resync transfers only written data on real-block thin pools (#112)** — the rendered `disk {}` section now includes `rs-discard-granularity` on LVM-thin/ZFS pools (matching upstream), so DRBD discards provably-zero ranges during resync instead of byte-copying them — measured ~2x faster recovery of partially-written volumes. FILE_THIN (loop-backed) pools deliberately omit the option: a full-device mkfs discard on loop backing dirties the bitmap against the day0-seeded peers and wedges fresh-create convergence (found by CI, isolated on the stand, recorded as a known delta).

### Parity pins and recorded divergences

- Volume-number allocation (smallest-free reuse after `vd d`, explicit `--vlmnr` gap fill) pinned oracle-identical; multi-volume RDs render as one DRBD resource with nested `volume {}` blocks (#96).
- Deletion semantics pinned byte-identical to upstream: `rd d` blocked by snapshots while `r d` is not; `rg delete` with live RDs rejected with the upstream envelope (#94).
- Placement contracts pinned: unsatisfiable place-count accepted at `rg c` and failing only at spawn (FAIL_NOT_ENOUGH_NODES); `--x-replicas-on-different` empty-bucket semantics; bare-flag autoplace property reset; `--providers` order-independence (#99). The plan's assumption that `rg c --place-count +1` is rejected upstream was disproven by the oracle and documented.
- BalanceResources: blockstor's `RGRebalanceReconciler` already provides the equivalent of upstream's periodic balancer and honors `BalanceResourcesEnabled=false`; residual divergences recorded (#108).
- Quorum behavior pinned at the DRBD-kernel level: a diskless tiebreaker can hold but never return quorum — a severed node stays UpToDate yet unpromotable (`drbdadm primary` → "No quorum"), exactly per the DRBD documentation (#106).
- New known-deltas rows for: shrink rejection (BS stricter, `force=true` escape), default `on-no-quorum=suspend-io` seed (data-safety choice vs upstream's unset), quorum-property strip-vs-stamp on `r d`, permissive property-value validation, resource-connection/node-connection peer-options surfaces, per-object option-class enforcement, StorPoolName resolution chain, autoplacer weight defaults, DRBD port/minor base ranges (20000+ to coexist with upstream on shared kernels), `rd lp` inherited-property inlining, layer-list error envelope shape.

### Testing & infrastructure

- Upstream LINSTOR 1.33.2 oracle cluster install script for the dev stand: controller + 3 satellites with disjoint DRBD port/minor ranges, enabling live A/B parity validation (#95).
- `state-standalone-partition` hardened against its dominant CI flake modes: the partition rule is verified applied before the detect wait, transient empty status reads are retried instead of sampled, and an evidence dump precedes any failure (#104).
- Replay harness: `hold_s` await option — an assertion must stay true for N consecutive seconds, catching value-flapping that a first-match await false-passes (#105); `prop_value` await extended to node/controller objects (#107); `vd_size_kib` await fixed (an environment-variable-across-pipe bug made it pass-proof since introduction) and `{{rg}}`/`{{device}}` substitutions added (#110); fixture-gated replays now SKIP cleanly when the stand lacks the fixture (#110).
- Replay assertions made auto-tiebreaker-aware: after operations that leave two diskful replicas, the witness legitimately re-occupies the vacated node — `resource_absent` assertions replaced with `replica_diskless`/`tiebreaker_present` (#103, #109, #110).
- `stand/up.sh`: backticks in heredoc comments no longer execute as command substitution on hosts that have the named binaries; respawn-wedge latch wait widened for loaded CI runners (#101).
- Slow-stand resync headroom on large-volume replay gates; L4 quorum scenario and corner-case L6/L7 coverage across all campaign groups (#99, #100, #102, #103, #106, #107, #108, #110).

## v0.1.9 — 2026-06-03

Patch release with a single operator-reported fix. Versions v0.1.6–v0.1.8 are skipped: those tags pre-exist in the repository from an inherited lineage and do not correspond to blockstor releases.

### Fixed

- **Resource flaps forever after `vd d` (Bug 399, #92)** — deleting a volume definition removed the volume from the RD and the DRBD kernel, but two add-only projections never forgot it: the controller's RD → `Resource.spec.volumes` projection kept a stale entry, and the satellite observer's volume cache only evicted on the events2 `destroy device` frame — which a DISKLESS/tiebreaker replica never receives (it has no local disk to destroy) — so the observer re-emitted a phantom `status.volumes[n]=Diskless` every kernel tick, oscillating the resource status and PATCH-storming the apiserver ~1/s indefinitely. The controller now prunes `spec.volumes` entries absent from the RD, and the observer converges its volume cache against the live RD volume set (the `blockstor.io/volume-numbers` annotation), so both diskful and diskless replicas settle to exactly the remaining volumes. The e2e `volumes_settled` flap gate was also made kine-safe (volume-set stability across polls instead of resourceVersion equality, which k3s/kine inflates with the global store revision).

## v0.1.5 — 2026-06-03

Large bug-fix release. Spans the REST API wire-validation surface (Bugs 356–383: input validation, typed `FAIL_*` envelopes, idempotency), the satellite DRBD / LUKS / metadata paths, and a multi-round operator-lifecycle bug-hunt that closed the four operator-reported DRBD lifecycle bugs the REST sweep missed plus their adjacent classes (Bugs 384–397). Every operator-facing fix lands with an L1/L2 unit/contract test, an L6 `cli-matrix` cell, and an L7 operator-replay workflow, validated on the live Talos+DRBD stand.

### Fixed

- **Late `vd c` leaves the new volume `Inconsistent` on every replica (Bug 384, data integrity, #83)** — adding a volume to an already-initialized multi-replica resource ran the seed path with `isWinner=false` unconditionally (first-activation election is gated on `!rdInitialized`), so no replica seeded the new volume `UpToDate` and it latched `Inconsistent` forever. The satellite now re-runs the lowest-node-id winner election per freshly-added volume, so exactly one replica becomes the SyncSource. Class regression of the Bug 79/332 family.
- **`node evict` demotes a healthy diskful replica to TieBreaker (Bug 385, #83)** — `ensureTiebreaker` counted a witness stranded on a just-EVICTED node as live, so the witness was never relocated and a healthy diskful drifted into the tiebreaker role. Replicas on EVICTED/LOST nodes are now excluded from the witness/quorum decision and stranded witnesses are reaped.
- **`node restore` does not recreate the auto-TieBreaker (Bug 386, #83)** — the RD reconciler did not watch `Node`, so clearing the EVICTED flag never re-ran the tiebreaker invariant, leaving two diskful UpToDate with no witness (split-brain risk). Adds a Node watch.
- **`r d` of a diskful on a 2-diskful + 1-INACTIVE resource grows a useless TieBreaker (Bug 387, #83)** — an INACTIVE (`drbdadm down`) replica is not a voting peer but was counted as a diskful, so the delete spuriously converted to a witness. INACTIVE replicas are excluded from the voting set.
- **`node evacuate` never prunes the source replica (Bug 389, #81)** — evacuate gap-filled a replacement but never deleted the source on the drained node, leaving the resource permanently at place_count+1. Now does strict add-before-drop (prune only after the replacement reaches UpToDate) and derives the redundancy target from the current diskful count, so it works on RDs that inherit `place_count=0` from `DfltRscGrp`.
- **auto-diskful ignores EVICTED/LOST nodes and INACTIVE replicas (Bug 390, #82)** — the deficit count and promotion-candidate set treated drained-node and deactivated replicas as healthy diskful, masking deficits and promoting onto draining nodes. Both are now filtered.
- **Autoplace under-places when an INACTIVE replica is present (Bug 393, #85)** — `placer.countDiskfulReplicas` counted INACTIVE replicas toward `place_count`, so a replacement active replica was never placed. INACTIVE is now excluded, mirroring the auto-diskful and tiebreaker invariants.
- **`snapshot create` fails on any resource with an INACTIVE replica (Bug 394, #86)** — snapshot node-selection and the success denominator included the INACTIVE node, whose down DRBD device cannot ack the suspend-io barrier, aborting the whole group. INACTIVE replicas are excluded from snapshot targets.
- **Thick-LVM volume resize silently diverges the replicas (Bug 395, data integrity, #87)** — `drbdadm resize --assume-clean` ran unconditionally; on a thick `LVM` pool the grown extents hold node-distinct stale content, so replicas disagreed on the grown region with no resync (out-of-sync 0) and a failover changed the bytes an application read. Resize is now provider-aware: zero-on-allocate providers (ZFS, thin, file) keep the `--assume-clean` fast path; thick LVM omits it so DRBD resyncs the grown region. Cozystack's default (ZFS) was unaffected.
- **Snapshot-restore onto a snapshot-less node (Bug 397, #89)** — the explicit `--node-name` restore path did not constrain targets to the nodes that hold the snapshot (unlike the auto-place path), so a replica could be placed on a node lacking the data. The restore handler now rejects a snapshot-less target with a typed error, and the seed path refuses the skip-init-sync fast path for a blank-fallback replica so it SyncTargets the real copy; a legitimate all-clone restore keeps the fast path.
- **Tiebreaker / toggle-disk / LUKS / metadata satellite fixes** — `r toggle-disk --diskful` no longer leaves a stale `TIE_BREAKER` flag on the promoted replica (#54); `r d --keep-tiebreaker` keeps the auto-witness instead of collapsing it (#57); `r c` retries through the tiebreaker-collapse race instead of failing (Bug 359, #61); a TB-relocate that wedged `StandAlone` on a both-disks-bitmap state now recovers (#53); `r td --diskless` closes the LUKS mapper so the backing zvol can be reclaimed (#55); and per-volume `drbdadm create-md` stops `vd c` on an existing RD from EBUSY-looping against vol-0's attached minor (Bug 332, #58).

### Fixed — REST API wire validation & idempotency

Closes Bugs 356–383: the REST surface now validates operator input at the wire boundary (before any partial state lands) and returns upstream-matching `FAIL_*` ApiCallRc envelopes instead of bare 200s or generic 500s.

- **Name & volume-number validation** — RD/RG/Node names are capped at the 48-char k8s-label limit (Bug 360, #59) and invalid names are rejected on `s r rst` / `rg spawn` before partial state lands (#56); `volume_number` is validated in `[0, 65535]` at create (#60) and on `vd d` / `vd l` / `vd m` (Bug 365, #62); a non-numeric volume-number in the URL path returns an operator-grade envelope (Bug 380, #73).
- **Size, type & placement validation** — non-positive `volume_sizes` in spawn (Bug 381, #74) and non-positive `size_kib` on a `vd` PUT regardless of `--force` (Bug 383, #75) are rejected; `select_filter.place_count` is validated at RG create + modify (Bug 367 / 361, #64); node `Type` is validated, defaulting empty to `SATELLITE`, at `POST /v1/nodes` (Bug 370, #65); a `PUT` resource-definition validates its `resource_group` (Bug 372, #66); net-interface `PUT` validates address + port at the wire (Bug 371 / 368 / 369, #63); the fresh-create pool resolver walks the RG `StoragePoolList` (Bug 364, #67).
- **Immutability & idempotency** — `StorDriver/*` mutation is rejected on `PUT` storage-pools (Bug 373, #68) and storage-pool-definitions (Bug 375, #70); five bare-200 write endpoints now emit an ApiCallRc envelope (Bug 374, #69); `drop-property` (Bug 378, #71) and net-interface `DELETE` (Bug 379, #72) are idempotent on a missing parent.

### Test infrastructure

- **L7 replay convergence assertions were silent no-ops (Bug 388, #83 / #84)** — `all_uptodate` / `wait_settle` filtered replicas on `spec.resourceName`, but the CRD field is `spec.resourceDefinitionName`, so the most-used "did the cluster converge" check passed vacuously across every replay. Fixed the field, tolerate Diskless/TieBreaker rows, and gave `no_orphans` a settle window. (This immediately caught a real drop-without-add defect in the first Bug-389 fix.)
- **e2e flake hardening (Bugs 392 / 396 / 398 — #84 / #88 / #90)** — `state-standalone-partition` and siblings flaked under CI on three substrate-level read/scan races, none of them blockstor data bugs (DRBD partition recovery is forensically correct — the writer stays SyncSource, ZFS checksums clean). The connection-state waits now read kernel ground truth instead of the lagging CRD projection; the marker round-trip distinguishes a real (stable) on-disk corruption from a non-deterministic nested-QEMU read-path glitch; and the stand's Talos config narrows the LVM `global_filter` so the node-side `pvscan` no longer races the satellite for DRBD/dm/zvol/loop backing devices (`open(/dev/loopN): Device or resource busy`).

## v0.1.4 — 2026-05-31

Bug-hunt + REST safety release. Closes issue #45 (autoplace capacity gate on the real linstor-csi single-node create path) and re-enables the corresponding e2e scenario.

### Fixed

- **Autoplace / spawn / single-node-create capacity gate (issue #45)** — when a StorageClass set `placementCount: 1` + `nodeList`, linstor-csi's `manual` scheduler bypassed the existing autoplace gate and accepted placement on a 100%-full pool, leaving the PVC `Bound` with a broken backing volume. The capacity check now lives inside `createOneResource` (shared by both the bulk `/v1/resource-definitions/{rd}/resources` and the single-node alias `/v1/resource-definitions/{rd}/resources/{node}`), reads `pool.FreeCapacity` directly, and rejects with 409 + `FAIL_NOT_ENOUGH_NODES`. A separate gate also runs on `/v1/resource-definitions/{rd}/autoplace` and `/v1/resource-groups/{rg}/spawn`. The 4-tier pool-name resolver honours `RG.SelectFilter.StoragePoolList`, which is the field linstor-csi posts.
- **Recovery after operator `drbdadm down` no longer reverts** — the satellite's `shouldSkipNetOnAdjust` gate was too broad: it skipped the net section of `drbdadm adjust` whenever any peer device was `StandAlone`, which then masked the operator-driven `down` and let the reconciler re-up the resource into the wrong topology. The gate is now narrowed to `StandAlone AND peer-devices-present`, matching the actual respawn case it was meant to cover.
- **Resource DELETE / SP DELETE / Node DELETE typed envelopes** — these endpoints used to return generic 500s or unparseable error bodies. They now return upstream-matching `FAIL_*` envelopes (`FAIL_EXISTS_RSC`, `FAIL_EXISTS_STOR_POOL`, `FAIL_IN_USE`, `FAIL_NOT_FOUND_RSC_DFN`, etc.), and the CSI driver treats `FAIL_EXISTS_SNAPSHOT_DFN` as idempotent success.
- **Duplicate storage-pool POST is refused, not silently mutated** — `POST /v1/nodes/{n}/storage-pools` against an existing SP used to overwrite the existing object. It now returns 409 + `FAIL_EXISTS_STOR_POOL`.
- **Internal annotations are stripped from REST reads** — `blockstor.io/*` and `*.blockstor.cozystack.io/*` annotations are now stripped on the wire boundary for `r l`, `rd l`, `rg l`, `snap l`, autoplace GETs, and the single-node alias.
- **Recovery-down-reverses regression** — narrowed satellite skip-net gate so the StandAlone-after-respawn path doesn't revert operator-driven `drbdadm down`.

### Added

- **Missing REST routes wired** — `/v1/storage-pool-definitions`, `/v1/migrate-disk`, and the `properties/info` family are now wired with real handlers and OpenAPI shapes.
- **DRBD promotion + node event streams** — `GET /v1/events/drbd/promotion` and `GET /v1/events/nodes` now serve newline-delimited JSON events.

### Test infrastructure

- **`observability-capacity-correlation` and `csi-pvc-local` restored to the piraeus-interop lane** — both e2e scenarios now PASS after the fixes above; `csi-pvc-local` was held back by `nodeName` (immune to taints) and is now driven by `nodeSelector`. `node-replace-hardware` remains excluded pending a separate fix in the node-replacement satellite path.
- **Flaky scenarios hardened** — `state-offline-unknown` (pod-name race), `state-auto-resync` (timeout 240s → 300s + grace re-check), `recovery-down-reverses` (timeout 60s → 120s), `recovery-deleting-convert` (CRD-status fallback to kernel pair). Origins are documented inline per scenario.
- **Bare-blockstor 6-lane matrix excludes piraeus-only scenarios** — `observability-capacity-correlation` is excluded from the 6-lane matrix because it requires piraeus's `LinstorCluster` CRD, which is installed only in the e2e-piraeus job.
- **`stand/up.sh` ported to talosctl 1.13's `cluster create qemu` subcommand** + skip-list for `/24` slots inside Talos's default `10.96.0.0/12` service CIDR (slots 96-111).

### Refactor

- **`createOneResource` extracted from the bulk and single-node REST handlers** so the capacity gate, pool resolver, and create-shape validator have one home.

## v0.1.3 — 2026-05-30

### Fixed

- **CSI storage-only auto-mkfs** — `local` StorageClass (no DRBD, single replica) now reaches Pod-ready end-to-end. The satellite was leaving storage-only resources unformatted because the mkfs path was wired only for the DRBD bring-up sequence; linstor-csi then failed `NodeStageVolume` with `wrong fs type`. The reconciler now formats the backing block device on the storage-only path before exposing it to the kubelet, and the `csi-pvc-local` e2e scenario is restored to gate the contract. Also wires the missing `POST /v1/resource-definitions/{rd}/resources/{node}` alias (linstor-csi v1.10.1 issues this single-node create — pre-fix the apiserver returned HTTP 405).
- **Orphan-witness collapse grace removed** — the controller used to keep a TieBreaker witness alive for several reconcile cycles after the last diskful peer left, on the theory that a fresh diskful might race in. In practice the grace window only ever surfaced as stuck `Off` peers after `r d` + immediate `r c` on the same node. The collapse is now instant: when no diskful peer remains and no fresh placement is pending, the witness is deleted in the same reconcile.

### Test infrastructure

- **`tests/e2e/lib.sh` DS-converge barrier** — `reset_cluster_state` now waits up to 90s for the satellite DaemonSet to converge (`desiredNumberScheduled == numberReady`) before declaring the cluster reset. Pre-fix, fast successive scenarios occasionally started against a not-yet-rolled satellite and the failure looked like a flaky test rather than a missed barrier.

## v0.1.2 — 2026-05-28

Bug-fix and test-coverage release.

### Fixed

- **TieBreaker remains after `r d`** (Bug 338 re-regression) — adds the missing e2e regression catcher (`tests/e2e/tiebreaker-r-d-cleanup.sh`). The controller-side fix landed earlier in `resourcedefinition_controller.go` (`shouldKeepExistingWitness`), but the lack of a real-DRBD test let it silently re-regress on the dev stand. Future TieBreaker changes are now gated by an e2e scenario that exercises `linstor r d` one-by-one and asserts the witness invariant on the QEMU+Talos lane.

### Test infrastructure

- **e2e cascade attribution** — when a scenario leaves the cluster dirty, the next scenario is no longer wrongly blamed. New `strict_cleanup_on_exit` helper + `register_strict_cleanup` trap demote a leaving-PASS to FAIL if the cluster cleanup fails, and a pre-flight check at the top of each scenario rewrites the previous scenario's verdict to FAIL with a `LEFTOVER` reason when satellite pods or RDs are still present from the prior run.
- **piraeus interop in CI** — the CI matrix now ships an `E2E (piraeus interop)` job that installs the upstream piraeus-operator against the blockstor apiserver and runs the linstor-csi scenarios (`rwx-ganesha`, `observability-three-way`, `observability-capacity-correlation`, `csi-pvc-replicated-rwo`) on a dedicated stand. Main lanes 1-6 keep running bare blockstor; the interop scenarios that need linstor-csi v1.10.1 + LinstorCluster CRD are isolated to the piraeus job.
- **`csi-pvc-replicated-rwo` e2e** — new test pins the linstor-csi DRBD path end-to-end against the user-facing `replicated` StorageClass shape (3 DRBD replicas, full `DrbdOptions/*` prop set, write→delete pod→read back on another node).

### Refactor

- **`FilesystemFormatted` Stamper API** — adds `StampFilesystemObserved` (`Reason=FilesystemObserved`) alongside the existing `StampFilesystemFormatted` (`Reason=MkfsSucceeded`), plus a byte-identity SSA-shape test that prevents the PR #32-class `.status.volumes:null` regression. The observe call site is intentionally not wired yet — it requires routing from the observer event path rather than the per-RD apply lane and will land in a follow-up.

## v0.1.1 — 2026-05-28

### Fixed

- **Respawn StandAlone wedge** — deleting a diskful replica and immediately recreating it on the same node no longer wedges the resource. The recreated replica was force-promoting itself and minting a DRBD Current-UUID unrelated to the surviving peer, which the kernel rejected as `unrelated-data` (the connection dropped to `StandAlone` and never recovered). Auto-primary is now gated on the resource's persisted `Initialized` latch, so only a brand-new resource ever seeds a primary.
- **ZFS clone-source deletion** — deleting a volume that still has a dependent ZFS clone no longer hot-loops on `zfs destroy ... volume has dependent clones`. Dependent clones are now `zfs promote`d before the source is destroyed; the surviving clone keeps its data.

## v0.1.0 — 2026-05-27

First public release.

### Added

- **LINSTOR-compatible REST API**, served over mTLS — drives the existing client ecosystem (`linstor` CLI, `linstor-csi`, `piraeus-operator`, `ha-controller`, `golinstor`) unchanged.
- **DRBD-replicated volumes** on LVM, LVM-thin, ZFS, ZFS-thin, and file backends, with autoplacement (zones, node properties, replicas-on-different), TieBreaker + quorum, and online resize.
- **Run without DRBD** — plain local storage, single-replica diskful or diskless.
- **LUKS encryption** layer (volume-level, at rest).
- **Snapshots** — create, restore as a new resource, roll back, and clone; intra-cluster snapshot shipping via `zfs send`/`recv` and `thin-send-recv`.
- **Device-pool creation** from physical disks (`physical-storage create-device-pool`).
- **Kubernetes-native architecture** — all state in CRDs, controller and per-node satellite as `controller-runtime` managers, no external database.
- **Multi-arch images** (`linux/amd64`, `linux/arm64`) published to GHCR: `blockstor-controller`, `blockstor-apiserver`, `blockstor-satellite`.

### Notes

- Default DRBD allocation windows are disjoint from upstream LINSTOR's — TCP ports `20000–20999`, minors `20000–65535` — so blockstor can run alongside a live LINSTOR on the same nodes. Resources adopted from LINSTOR keep their original ports and minors.
- Not yet implemented (the API returns `501 Not Implemented`): cross-cluster snapshot shipping, backup create/restore/ship, schedules, and remote backends (S3, LINSTOR remotes). See the README for the current roadmap.
