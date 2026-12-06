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

package supervisor

import (
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/cockroachdb/errors"

	"github.com/cozystack/blockstor/pkg/qsd/daemon"
)

// MapperDir is where the consumer's device-mapper devices appear.
const MapperDir = "/dev/mapper/"

const (
	desiredDir = "desired"
	watchDir   = "watch"
	holderDir  = "holders"
	dirMode    = 0o700
	// maxDMName is the longest device-mapper name the kernel takes,
	// without the terminating NUL.
	maxDMName = 127
	// ConsumerUUIDPrefix starts the dm UUID of a consumer's device. It
	// matches nothing that reads dm UUIDs: LVM claims LVM-, the PV
	// resolver reads mpath- and partN-mpath- (docs/shared-lun.md D8).
	ConsumerUUIDPrefix = "BSQ-"
	// minRequestKiB is the smallest request size limit: a page.
	minRequestKiB = 4
	kibShift      = 10
)

// VolumeSpec is what the satellite asks the supervisor to serve: the
// image daemon's spec, whose Size is the volume's virtual size, the
// consumer's device-mapper name, the growth policy and the allocation
// the satellite last reported (docs/shared-lun-qcow2.md 5.3).
type VolumeSpec struct {
	daemon.Spec

	// DMName is the consumer's device, /dev/mapper/<DMName>.
	DMName string `json:"dmName"`
	// DMUUID is the consumer device's dm UUID, BSQ-<vguuid>-<lvuuid>
	// (docs/storage-pool-lost.md 4.2): it names the LV the device
	// serves. Empty from a satellite that predates it.
	DMUUID string `json:"dmUuid,omitempty"`
	// Policy is the growth policy, cap included.
	Policy Policy `json:"policy"`
	// Allocated is the volume's allocatedKib in bytes, as last reported:
	// the watcher's seed after a reboot, and the base of the start rule
	// for a device with requests waiting (7.4, 9.2).
	Allocated int64 `json:"allocated,omitempty"`
	// Cut puts the switch to this spec's top into a cut of a group
	// snapshot (docs/shared-lun-snapshots.md S24); nil switches alone.
	Cut *CutSpec `json:"cut,omitempty"`
	// Merge is the merge the writer runs (docs/shared-lun-snapshots.md
	// 8.2); nil runs none, and cancels one that runs.
	Merge *MergeSpec `json:"merge,omitempty"`
	// MergeAllocated is the allocation of a commit's base last reported,
	// in bytes: the seed of the base's growth loop (8.2).
	MergeAllocated int64 `json:"mergeAllocated,omitempty"`
	// Generations are the writeGeneration of the chain's frozen layers,
	// by layer id, as the satellite read them (S25): a daemon runs a
	// commit into a base only when it opened the base at the generation
	// the record names.
	Generations map[string]int64 `json:"generations,omitempty"`
}

// DevicePath is the consumer's device.
func (v *VolumeSpec) DevicePath() string { return MapperDir + v.DMName }

// ConsumerUUID is the dm UUID of the consumer's device of the LV lvUUID
// in the VG vgUUID, both without their dashes, as LVM writes them into
// its own dm UUIDs. Empty when either is not known.
func ConsumerUUID(vgUUID, lvUUID string) string {
	if vgUUID == "" || lvUUID == "" {
		return ""
	}

	return ConsumerUUIDPrefix + strings.ReplaceAll(vgUUID, "-", "") + "-" + strings.ReplaceAll(lvUUID, "-", "")
}

// Validate checks a spec the satellite sent. Only image volumes are
// asked for; drain daemons are the supervisor's own.
func (v *VolumeSpec) Validate(layout daemon.Layout) error {
	err := v.Spec.Validate(layout)
	if err != nil {
		return errors.WithStack(err)
	}

	full := v.WithDefaults()

	switch {
	case full.Kind != daemon.KindImage:
		return errors.Wrapf(daemon.ErrInvalidSpec, "kind %q is not asked for", full.Kind)
	case full.Size <= 0:
		return errors.Wrap(daemon.ErrInvalidSpec, "no virtual size")
	case v.DMName == "" || len(v.DMName) > maxDMName || strings.ContainsAny(v.DMName, "/\x00 \n"):
		return errors.Wrapf(daemon.ErrInvalidSpec, "device-mapper name %q", v.DMName)
	case v.DMUUID != "" && (!strings.HasPrefix(v.DMUUID, ConsumerUUIDPrefix) || len(v.DMUUID) > maxDMName ||
		strings.ContainsAny(v.DMUUID, "/\x00 \n")):
		return errors.Wrapf(daemon.ErrInvalidSpec, "device-mapper uuid %q", v.DMUUID)
	}

	err = v.Policy.Validate()
	if err != nil {
		return err
	}

	if v.Cut != nil {
		err = v.Cut.validate(v.Name)
		if err != nil {
			return err
		}
	}

	_, err = v.requestLimitKiB()

	return err
}

// requestLimitKiB is the largest request the VDUSE disk may take so
// that a full set of virtqueues stays within the policy's in-flight
// budget (7.4), rounded down to a page.
func (v *VolumeSpec) requestLimitKiB() (int64, error) {
	full := v.WithDefaults()
	slots := full.InflightBound(1)
	kib := v.Policy.InflightBudget() / slots >> kibShift / minRequestKiB * minRequestKiB

	if kib < minRequestKiB {
		return 0, errors.Wrapf(ErrBadPolicy, "%d requests in flight do not fit into %d bytes", slots,
			v.Policy.InflightBudget())
	}

	return kib, nil
}

// Standby is the state of a standby device (docs/shared-lun-qcow2.md
// 9.2): the device of a node that is attached to a volume another node
// has. Empty means the node has the volume and serves the image.
type Standby string

const (
	// StandbyRefusing: a drain daemon behind the device fails every
	// request; the image is not open.
	StandbyRefusing Standby = "refusing"
	// StandbyArmed: no daemon behind the device; a request waits in the
	// virtqueue and asks for the image.
	StandbyArmed Standby = "armed"
)

// Record is a volume as the store keeps it.
type Record struct {
	Spec VolumeSpec `json:"spec"`
	// Standby is set while the node does not have the image. It is
	// written before the image daemon is asked to quit, so that a
	// restart does not open the image again (9.2, step 2).
	Standby Standby `json:"standby,omitempty"`
	// Teardown is set before an image daemon is killed: a supervisor
	// that restarts then finds a volume to tear down behind a drain
	// daemon, not one to serve (5.3, 8.4).
	Teardown bool `json:"teardown,omitempty"`
	// Staged is a switch into a cut that waits for the cut, the record
	// running meanwhile (docs/shared-lun-snapshots.md S24).
	Staged *VolumeSpec `json:"staged,omitempty"`
}

// recorded is the images of the layers a revive opens under the image:
// none for a standby or a teardown.
func (r *Record) recorded() []string {
	if r.Teardown || r.Standby != "" {
		return nil
	}

	out := make([]string, 0, len(r.Spec.Backing))
	for _, frozen := range r.Spec.Backing {
		out = append(out, frozen.Image)
	}

	return out
}

// start is the image a revive starts the daemon on: the recorded top,
// not a staged one; none for a standby or a teardown.
func (r *Record) start() string {
	if r.Teardown || r.Standby != "" {
		return ""
	}

	return r.Spec.Image
}

// kind is the volume's kind as the status shows it.
func (r *Record) kind() string {
	switch {
	case r.Teardown:
		return KindTeardown
	case r.Standby != "":
		return KindStandby
	default:
		return KindImage
	}
}

// Store keeps the desired volumes and their watch state in the state
// directory, so that a restarted supervisor serves the same set (5.5).
type Store struct {
	Root string
}

// Load returns every recorded volume, sorted by name.
func (s Store) Load() ([]Record, error) {
	entries, err := os.ReadDir(filepath.Join(s.Root, desiredDir))
	if os.IsNotExist(err) {
		return nil, nil
	}

	if err != nil {
		return nil, errors.Wrap(err, "qsd: read the desired set")
	}

	var out []Record

	for _, entry := range entries {
		name, ok := strings.CutSuffix(entry.Name(), ".json")
		if entry.IsDir() || !ok {
			continue
		}

		var rec Record

		err = readJSON(s.path(desiredDir, name), &rec)
		if err != nil {
			return nil, err
		}

		// A file that is not a record of its own name (a spec file of
		// an earlier version) is not served.
		if rec.Spec.Name != name {
			continue
		}

		out = append(out, rec)
	}

	slices.SortFunc(out, func(a, b Record) int { return strings.Compare(a.Spec.Name, b.Spec.Name) })

	return out, nil
}

// Put records rec durably.
func (s Store) Put(rec *Record) error {
	return writeJSON(s.path(desiredDir, rec.Spec.Name), rec)
}

// Get returns the record of name, and false when there is none.
func (s Store) Get(name string) (Record, bool, error) {
	var rec Record

	err := readJSON(s.path(desiredDir, name), &rec)
	if os.IsNotExist(errors.UnwrapAll(err)) {
		return Record{}, false, nil
	}

	if err != nil {
		return Record{}, false, err
	}

	return rec, rec.Spec.Name == name, nil
}

// Remove forgets name: its spec, its watch state and its holders'
// history.
func (s Store) Remove(name string) error {
	for _, path := range []string{s.path(desiredDir, name), s.path(watchDir, name), s.path(holderDir, name)} {
		err := os.Remove(path)
		if err != nil && !os.IsNotExist(err) {
			return errors.Wrapf(err, "qsd: forget %s", name)
		}
	}

	return nil
}

// Watch returns the recorded watch state of name; none is the zero
// state.
func (s Store) Watch(name string) (WatchState, error) {
	var st WatchState

	err := readJSON(s.path(watchDir, name), &st)
	if os.IsNotExist(errors.UnwrapAll(err)) {
		return WatchState{}, nil
	}

	return st, err
}

// SaveWatch records the watch state of name.
func (s Store) SaveWatch(name string, st *WatchState) error {
	return writeJSON(s.path(watchDir, name), st)
}

// Holders returns the recorded holders' history of name, and false when
// there is none.
func (s Store) Holders(name string) (HolderHistory, bool, error) {
	var hist HolderHistory

	err := readJSON(s.path(holderDir, name), &hist)
	if os.IsNotExist(errors.UnwrapAll(err)) {
		return HolderHistory{}, false, nil
	}

	if err != nil {
		return HolderHistory{}, false, err
	}

	return hist, true, nil
}

// SaveHolders records the holders' history of name; nil forgets it.
func (s Store) SaveHolders(name string, hist *HolderHistory) error {
	if hist == nil {
		err := os.Remove(s.path(holderDir, name))
		if err != nil && !os.IsNotExist(err) {
			return errors.Wrapf(err, "qsd: forget the holders of %s", name)
		}

		return nil
	}

	return writeJSON(s.path(holderDir, name), hist)
}

func (s Store) path(dir, name string) string { return filepath.Join(s.Root, dir, name+".json") }

func readJSON(path string, out any) error {
	raw, err := os.ReadFile(path)
	if err != nil {
		return errors.Wrapf(err, "qsd: read %s", path)
	}

	return errors.Wrapf(json.Unmarshal(raw, out), "qsd: decode %s", path)
}

// writeJSON replaces path atomically and durably: a crash leaves the
// old or the new content.
func writeJSON(path string, value any) error {
	raw, err := json.Marshal(value)
	if err != nil {
		return errors.Wrapf(err, "qsd: encode %s", path)
	}

	dir := filepath.Dir(path)

	err = os.MkdirAll(dir, dirMode)
	if err != nil {
		return errors.Wrapf(err, "qsd: create %s", dir)
	}

	// A file of its own per write: the put that stamps a watch state
	// and the watcher's own save may write one path at once, and a
	// shared temporary name would let one rename the other's away. The
	// name does not end in .json, so Load never reads it.
	file, err := os.CreateTemp(dir, filepath.Base(path)+".*.tmp")
	if err != nil {
		return errors.Wrapf(err, "qsd: write %s", path)
	}

	tmp := file.Name()

	_, err = file.Write(raw)
	if err == nil {
		err = file.Sync()
	}

	closeErr := file.Close()
	if err != nil || closeErr != nil {
		return errors.Wrapf(errors.Join(err, closeErr), "qsd: write %s", path)
	}

	err = os.Rename(tmp, path)
	if err != nil {
		return errors.Wrapf(err, "qsd: record %s", path)
	}

	return syncDir(dir)
}

func syncDir(dir string) error {
	handle, err := os.Open(dir)
	if err != nil {
		return errors.Wrapf(err, "qsd: open %s", dir)
	}

	err = handle.Sync()
	closeErr := handle.Close()

	return errors.Wrapf(errors.Join(err, closeErr), "qsd: sync %s", dir)
}
