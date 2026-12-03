# Clone transform: copies that change their encryption

A clone with a `transform` copies a volume into a new resource definition and changes how the copy is encrypted on the way. Each side is either plain or a LUKS2 volume above DRBD, the format [blockstor-csi](https://github.com/cozystack/blockstor-csi) opens on the attach node with the tenant's key. blockstor-csi uses it for copies that cross a key boundary: an image into another tenant's encrypted volume, an encrypted volume into a plain one, or one tenant key into another.

It is a blockstor extension of LINSTOR's `POST /v1/resource-definitions/{rd}/clone`. A request without `transform` is LINSTOR's clone, unchanged. The transform only handles LUKS above DRBD; blockstor's own LUKS layer below DRBD (`layer_list` with `luks`) is a different thing and is refused here.

## Request

The field names below are a contract with blockstor-csi and stay stable.

```json
POST /v1/resource-definitions/{source}/clone
{
  "name": "pvc-target",
  "resource_group": "optional, as for any clone",
  "layer_list": ["optional, the source's stack"],
  "override_props": {},
  "transform": {
    "source": {"luks_above_drbd": true, "slot_key": "<base64>"},
    "target": {"luks_above_drbd": true, "slot_key": "<base64>",
               "pbkdf_memory_kib": 262144, "pbkdf_iter_time_ms": 2000}
  }
}
```

| Field | Meaning |
|---|---|
| `source`, `target` | Each side; absent, or `luks_above_drbd: false`, is plain. Both plain is refused: that is an ordinary clone. |
| `luks_above_drbd` | The side is a LUKS2 header on the DRBD device. |
| `slot_key` | The keyslot key, base64. These are the bytes blockstor-csi hands `cryptsetup --key-file -`, not a passphrase. At most 1024 bytes. |
| `pbkdf_memory_kib`, `pbkdf_iter_time_ms` | Target only: the Argon2id cost of the new keyslot. Pass blockstor-csi's own so the header matches; without them the memory is capped at 256 MiB and the time is cryptsetup's default. |

The source is opened read-only with its key. The target gets a fresh LUKS2 header with a random volume key and one keyslot for its key, in blockstor-csi's layout: `luks2`, `aes-xts-plain64`, 512-bit key, `--luks2-metadata-size 16k`, `--luks2-keyslots-size 16352k` (a 16 MiB header), Argon2id. The payload is copied mapper to mapper, or raw where a side is plain.

Sizes: the target's volumes are the source's size, plus 32 MiB when a plain source gets a header. The payload copied is the source's DRBD device size, less the 16 MiB header when the source has one, and has to fit the target's.

## Answers

| Status | When |
|---|---|
| 201 | Started, resumed, or already finished. The body is the usual CloneStarted answer. |
| 400 | A malformed `transform`: a LUKS side without a key, a key on a plain side, both sides plain, a PBKDF cost on the source, an unknown field. |
| 403 | The request did not come over the mutual-TLS listener with a client certificate. Keys are not taken on the plain debug port. |
| 409 | The source has blockstor's own LUKS layer below DRBD, or no DRBD layer, or no replica with a disk; a definition of the target's name exists that this transform did not create; a retry asks for another transform than the one started. |
| 501 | The apiserver has no stream certificate to reach the satellites with (`--stream-tls-*`). |
| 503 | The keys could not be delivered to the copying satellite. The target stays; the retry delivers them again. |

`GET /v1/resource-definitions/{source}/clone/{target}` answers `COMPLETE` once the copy is done and releases the clone's snapshot then. Until then it answers 404, as for every unfinished clone, which sends the driver back to the POST: while the copy runs the POST delivers the keys again under the same job, after a failure it starts over under a new job from the same snapshot, and once it is done it only answers 201.

## How it runs, and where the keys go

1. The apiserver takes the request over its mutual-TLS listener. It picks the copying node: the first, by name, with a disk of the source.
2. It takes the clone's snapshot of the source, as an ordinary clone does.
3. It creates the target: the source's group and stack, one replica on the copying node, and in the property `Blockstor/CloneTransform` the record of the transform. The record holds the job ID, the node, the snapshot and which side has a header, and no key. The property is server-owned and does not travel to copies of the target.
4. It delivers the keys to the satellite of the copying node: `PUT /v1/satellite/clone-transform/{target}/{job}` on the satellites' stream port (3372), under mutual TLS, presenting its own stream client certificate. Only then does it answer 201.
5. That satellite keeps the keys in memory, under the job. Once its replica of the target is up to date, a copy slot is free (one per node by default, `--clone-transform-concurrency`) and the snapshot is on the node, it:
   - restores the snapshot into a scratch volume beside the target;
   - opens the source's header read-only on it (`cryptsetup open --readonly`);
   - makes the target Primary and formats a fresh header on its DRBD device;
   - copies the payload with `dd` (direct I/O, fsync), through DRBD, so the target's other replicas receive it as ordinary writes;
   - closes both mappers, demotes the target and deletes the scratch volume, whatever happened.

   It reports in the `CloneTransformed` condition of its replica of the target: `Copying`, `Done`, or `Failed` with the error. The message starts with the job.
6. The keys leave the satellite's memory when the copy is done or failed, when the target is deleted or records another job, when they reach `--clone-transform-max-key-age` (24 h by default; a copy that has not started by then fails with that reason, one already running keeps its own copy of them until it ends), or when the satellite restarts. A copy that was running when its satellite restarted fails with that reason; one that never received its keys fails ten minutes after the target was created.

Keys travel in two places only: the request body to the apiserver, and the stream request to one satellite, both under mutual TLS. They are not written to a CR, a property, a status, an Event, an error report or a log line, and cryptsetup gets them on stdin, never in argv. cryptsetup runs with `DM_DISABLE_UDEV=1`, which Talos needs.

The copy is a full rewrite of the target. A copy interrupted part-way is run again from the start, which formats the target's header again. The target's other replicas are added afterwards by the caller's placement (linstor-csi reconciles placement after COMPLETE) and sync from the copying node.

## Certificates

The stream channel carries two identities, both issued by the stream CA (`stand/blockstor-apiserver-tls.yaml`):

| Certificate | Name | May |
|---|---|---|
| `blockstor-satellite-stream` | `blockstor-satellite` | fetch snapshots from other satellites (cross-node restore) |
| `blockstor-apiserver-stream` | `blockstor-apiserver` | deliver clone transform keys |

A satellite serves each path only to its name: a satellite's certificate cannot deliver keys, and the apiserver's cannot fetch a snapshot. The apiserver takes `--stream-tls-cert-file`, `--stream-tls-key-file` and `--stream-tls-ca-file`; without them a transform answers 501.

## Memory

Formatting the target's keyslot runs Argon2id inside the satellite and takes up to the keyslot's PBKDF memory, 256 MiB unless the request names another cost. With the satellite's usual 512 Mi limit that leaves room for one copy at a time, which is the default; raise `--clone-transform-concurrency` only together with the satellite's memory limit. A waiting copy stays waiting.

## What it does not do

- LUKS below DRBD (blockstor's own LUKS layer) is not transformed, either way.
- A source with several volumes takes the same keys for all of them.
- Opening, resizing or changing the key of a LUKS2 volume above DRBD is blockstor-csi's, on the attach node. The satellite code that formats, opens and copies (`pkg/luksabove`) is kept apart so it can serve those later.
