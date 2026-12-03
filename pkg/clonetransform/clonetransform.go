// SPDX-License-Identifier: Apache-2.0

/*
Copyright 2026 Cozystack contributors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

// Package clonetransform carries a clone that changes how its copy is
// encrypted on the way (docs/clone-transform.md): the source and the
// target each either plain or a LUKS2 volume above DRBD, the format
// blockstor-csi opens on the attach node. The REST server records what is
// not secret on the target definition (Spec), hands the keys to the
// satellite that copies over the satellites' mutual-TLS stream channel
// (Keys), and the satellite keeps them in memory only (Vault) until the
// copy is over.
package clonetransform

import (
	"encoding/json"
	"strings"
	"sync"
	"time"

	"github.com/cockroachdb/errors"
)

// SpecProp is the target definition's property that records the transform.
// It holds no key. It is server-owned, like the other Blockstor/ props.
const SpecProp = "Blockstor/CloneTransform"

// ConditionType is the Resource status condition the copying satellite
// sets on its replica of the target: True when the copy is done, False
// with ReasonFailed when it failed for good. The message names the job.
const ConditionType = "CloneTransformed"

// Condition reasons.
const (
	ReasonDone    = "Done"
	ReasonFailed  = "Failed"
	ReasonCopying = "Copying"
)

// LUKS2 format of a volume above DRBD, the one blockstor-csi writes
// (pkg/luks in cozystack/blockstor-csi): a 16 MiB header of two 16 KiB
// metadata copies and 16352 KiB of keyslots, AES-XTS with a 512-bit key,
// Argon2id keyslots. A volume encrypted that way is provisioned
// ReserveBytes above its payload.
const (
	HeaderBytes  = 16 << 20
	ReserveBytes = 32 << 20
	Cipher       = "aes-xts-plain64"
	KeySizeBits  = "512"
	MetadataSize = "16k"
	KeyslotsSize = "16352k"

	// DefaultPBKDFMemoryKiB caps the Argon2id memory of the new keyslot
	// when the request names none: cryptsetup's own default can reach
	// 1 GiB, more than a satellite is given.
	DefaultPBKDFMemoryKiB = 256 * 1024
)

// MaxKeyBytes bounds a slot key: a key file of this size is far above any
// derived key, and below what cryptsetup reads.
const MaxKeyBytes = 1024

// Spec is the non-secret half of a transform, stored in SpecProp.
type Spec struct {
	// Job names this transform; the keys are delivered under it.
	Job string `json:"job"`

	// Node is the node that copies: it holds a diskful replica of the
	// source and of the target.
	Node string `json:"node"`

	// Snapshot is the source snapshot copied, `<rd>:<snapshot>`.
	Snapshot string `json:"snapshot"`

	// SourceLUKS and TargetLUKS say which side is a LUKS2 volume above
	// DRBD.
	SourceLUKS bool `json:"sourceLuksAboveDrbd,omitempty"`
	TargetLUKS bool `json:"targetLuksAboveDrbd,omitempty"`

	// PBKDFMemoryKiB and PBKDFIterTimeMs are the Argon2id cost of the
	// target's keyslot.
	PBKDFMemoryKiB  int `json:"pbkdfMemoryKiB,omitempty"`
	PBKDFIterTimeMs int `json:"pbkdfIterTimeMs,omitempty"`
}

// SnapshotParts splits Snapshot.
func (s *Spec) SnapshotParts() (string, string, bool) {
	rd, snap, ok := strings.Cut(s.Snapshot, ":")

	return rd, snap, ok && rd != "" && snap != ""
}

// ErrBadSpec is a SpecProp value that does not parse.
var ErrBadSpec = errors.New("invalid clone transform record")

// Encode renders s for SpecProp.
func (s *Spec) Encode() (string, error) {
	raw, err := json.Marshal(s)
	if err != nil {
		return "", errors.Wrap(err, "encode the clone transform record")
	}

	return string(raw), nil
}

// SpecOf reads SpecProp from props; ok is false when there is none.
func SpecOf(props map[string]string) (*Spec, bool, error) {
	raw, ok := props[SpecProp]
	if !ok || raw == "" {
		return nil, false, nil
	}

	var spec Spec

	err := json.Unmarshal([]byte(raw), &spec)
	if err != nil || spec.Job == "" || spec.Node == "" {
		return nil, true, errors.Wrapf(ErrBadSpec, "%s", raw)
	}

	if _, _, snapOK := spec.SnapshotParts(); !snapOK {
		return nil, true, errors.Wrapf(ErrBadSpec, "snapshot %q", spec.Snapshot)
	}

	return &spec, true, nil
}

// Keys are the slot keys of one transform. A side that is plain has none.
type Keys struct {
	Source []byte `json:"source,omitempty"`
	Target []byte `json:"target,omitempty"`
}

// Clear overwrites the keys.
func (k *Keys) Clear() {
	clear(k.Source)
	clear(k.Target)
}

// clone is a copy of k the caller may clear on its own.
func (k *Keys) clone() Keys {
	return Keys{Source: append([]byte(nil), k.Source...), Target: append([]byte(nil), k.Target...)}
}

// DefaultMaxKeyAge is how long the vault keeps keys at most when the
// satellite is not told otherwise. A copy normally drops its keys when it
// is done or failed; this only bounds keys left behind by a copy that
// never finished, and a copy still running when it is reached fails with
// ErrKeysExpired.
const DefaultMaxKeyAge = 24 * time.Hour

// ErrKeysExpired is a job whose keys the vault dropped at its maximum age.
var ErrKeysExpired = errors.New("the transform keys reached their maximum age and were dropped")

// Vault holds transform keys in memory, by job, for the life of the copy:
// until it is done or failed, its definition is deleted, or the satellite
// restarts. It is never written anywhere; a caller that sees the clone
// fail delivers the keys again with its retry.
type Vault struct {
	mu      sync.Mutex
	keys    map[string]vaultEntry
	expired map[string]bool
	maxAge  time.Duration
	now     func() time.Time
}

type vaultEntry struct {
	target  string
	keys    Keys
	expires time.Time
}

// NewVault is an empty vault; maxAge 0 is DefaultMaxKeyAge.
func NewVault(maxAge time.Duration) *Vault {
	if maxAge <= 0 {
		maxAge = DefaultMaxKeyAge
	}

	return &Vault{keys: map[string]vaultEntry{}, expired: map[string]bool{}, maxAge: maxAge, now: time.Now}
}

// Put stores a copy of keys for job, a transform into the definition
// target, replacing any earlier ones.
func (v *Vault) Put(target, job string, keys Keys) {
	v.mu.Lock()
	defer v.mu.Unlock()

	v.expireLocked()

	if old, ok := v.keys[job]; ok {
		old.keys.Clear()
	}

	delete(v.expired, job)
	v.keys[job] = vaultEntry{target: target, keys: keys.clone(), expires: v.now().Add(v.maxAge)}
}

// Get returns a copy of job's keys, which the caller clears when done.
// ErrKeysExpired: they were there and reached their maximum age.
func (v *Vault) Get(job string) (Keys, bool, error) {
	v.mu.Lock()
	defer v.mu.Unlock()

	v.expireLocked()

	if v.expired[job] {
		return Keys{}, false, errors.Wrapf(ErrKeysExpired, "after %s", v.maxAge)
	}

	entry, ok := v.keys[job]
	if !ok {
		return Keys{}, false, nil
	}

	return entry.keys.clone(), true, nil
}

// Forget drops job's keys, and any note that they expired.
func (v *Vault) Forget(job string) {
	v.mu.Lock()
	defer v.mu.Unlock()

	if entry, ok := v.keys[job]; ok {
		entry.keys.Clear()
		delete(v.keys, job)
	}

	delete(v.expired, job)
}

// Jobs maps every job the vault holds keys for to its target definition.
func (v *Vault) Jobs() map[string]string {
	v.mu.Lock()
	defer v.mu.Unlock()

	jobs := make(map[string]string, len(v.keys))
	for job, entry := range v.keys {
		jobs[job] = entry.target
	}

	return jobs
}

func (v *Vault) expireLocked() {
	now := v.now()

	for job, entry := range v.keys {
		if now.After(entry.expires) {
			entry.keys.Clear()
			delete(v.keys, job)
			v.expired[job] = true
		}
	}
}
