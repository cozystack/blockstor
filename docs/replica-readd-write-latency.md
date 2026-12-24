# Replica re-add write latency

The experiment for [#336](https://github.com/cozystack/blockstor/issues/336)
uses the disposable Talos/QEMU stand and the existing tiebreaker relocation
scenario. It writes repeated random 4 KiB blocks and calls `fsync` on the
test volume's Primary. Measurement mode uses the stand's `zfs-thin` pools
and keeps the witness when deleting the second diskful replica so `create`
promotes that witness.

```bash
BLOCKSTOR_MEASURE_RELOCATE_WRITES=1 \
  make e2e NAME=blockstor SCENARIO=tiebreaker-r-d-r-c-other-node
```

The scenario prints the sample path under `.work/<stand>/`. The tab-separated
records contain `write`, start time in Unix microseconds, and elapsed
microseconds. The matching `event` records contain `baseline` after the old
replica is removed and topology settles, `create` just before the first
request to add the new replica, and `uptodate` when that replica is observed
UpToDate. All timestamps come from the Primary. The output summarizes the
largest write in each measured window.

When comparing releases, keep the same stand, DRBD module, storage pool and
topology. Record the deployed Blockstor version and retain the raw samples
alongside the Primary's DRBD kernel log. This probe measures node-side
synchronous block I/O. Guest filesystem and virtual disk latency require
guest-side measurement as well.
