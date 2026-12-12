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

package vg

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"sync"
)

// ErrFake is what the fake returns for a refused command.
var ErrFake = errors.New("fake LVM")

// Fake is an in-memory volume group behind the LVM interface, for tests:
// it records every command and keeps the LVs, a sequence number that
// grows with every metadata write, and a device signature. Several
// coordinators of one test share one Fake, as nodes share one LUN.
type Fake struct {
	mu sync.Mutex

	// Calls records the commands, as "name arg…".
	Calls []string

	// VGName and UUID describe the VG the operator created; empty for a
	// LUN without one.
	VGName string
	UUID   string
	// Seqno grows with every metadata write.
	Seqno int64
	// SizeKib is the VG's size.
	SizeKib int64
	// Signatures maps a device to what Signature reports.
	Signatures map[string]string
	// Labels maps a device to the PV UUID pvcreate wrote.
	Labels map[string]string
	// AutoActivation is the VG's setting.
	AutoActivation bool

	lvs map[string]*LVInfo
	// readOnly are the LVs with LVM permission r; readOnlyMapped the
	// LVs this node mapped read-only.
	readOnly       map[string]bool
	readOnlyMapped map[string]bool

	// Block, when set, makes the next metadata write wait for it to be
	// closed, ignoring the context: a command stuck on a stalled path.
	// The write that takes it clears it, so later writes run.
	Block chan struct{}
	// Fail, when set, fails the commands whose name it holds.
	Fail map[string]bool
	// Extra is text added to the metadata section, as a second writer
	// would add.
	Extra string
}

var _ LVM = (*Fake)(nil)

// NewFake returns a fake whose devices are blank.
func NewFake() *Fake {
	return &Fake{Signatures: map[string]string{}, Labels: map[string]string{}, lvs: map[string]*LVInfo{}}
}

// Commands returns a copy of the recorded commands.
func (f *Fake) Commands() []string {
	f.mu.Lock()
	defer f.mu.Unlock()

	return slices.Clone(f.Calls)
}

// Writes returns the recorded metadata-writing commands.
func (f *Fake) Writes() []string {
	var out []string

	for _, call := range f.Commands() {
		name, _, _ := strings.Cut(call, " ")
		if slices.Contains([]string{"pvcreate", "vgcreate", "lvcreate", "lvrename", "lvtags", "lvextend", "lvremove"}, name) {
			out = append(out, call)
		}
	}

	return out
}

// LV returns a copy of an LV.
func (f *Fake) LV(name string) (LVInfo, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()

	lv, ok := f.lvs[name]
	if !ok {
		return LVInfo{}, false
	}

	return *lv, true
}

// SetLV adds or replaces an LV, as another writer or an earlier run would.
func (f *Fake) SetLV(lv *LVInfo) {
	f.mu.Lock()
	defer f.mu.Unlock()

	cp := *lv
	f.lvs[lv.Name] = &cp
}

// Signature implements LVM.
func (f *Fake) Signature(_ context.Context, dev string) (string, error) {
	err := f.record("blkid " + dev)

	f.mu.Lock()
	defer f.mu.Unlock()

	return f.Signatures[dev], err
}

// PVs implements LVM.
func (f *Fake) PVs(_ context.Context, devs []string) ([]PVInfo, error) {
	err := f.record("pvs " + strings.Join(devs, ","))

	f.mu.Lock()
	defer f.mu.Unlock()

	var out []PVInfo

	for _, dev := range devs {
		if uuid, ok := f.Labels[dev]; ok {
			out = append(out, PVInfo{UUID: uuid, Device: dev, VGName: f.VGName})
		}
	}

	return out, err
}

// ReadVG implements LVM.
func (f *Fake) ReadVG(_ context.Context, vgName string, _ []string) (Info, error) {
	err := f.record("vgs " + vgName)

	f.mu.Lock()
	defer f.mu.Unlock()

	if err != nil || f.VGName != vgName {
		return Info{}, errors.Join(err, fmt.Errorf("vgs %s: %w", vgName, ErrFake))
	}

	used := int64(0)
	for _, lv := range f.lvs {
		used += lv.SizeKib
	}

	return Info{
		UUID: f.UUID, Seqno: f.Seqno, ExtentSizeKib: 4096, SizeKib: f.SizeKib, //nolint:mnd // 4 MiB extents
		FreeKib: f.SizeKib - used, AutoActivation: f.AutoActivation,
	}, nil
}

// MetadataText implements LVM: a section that changes with every write.
func (f *Fake) MetadataText(_ context.Context, vgName string, _ []string) ([]byte, error) {
	err := f.record("vgcfgbackup " + vgName)
	if err != nil {
		return nil, err
	}

	f.mu.Lock()
	defer f.mu.Unlock()

	names := make([]string, 0, len(f.lvs))
	for name := range f.lvs {
		names = append(names, name)
	}

	sort.Strings(names)

	var text strings.Builder

	fmt.Fprintf(&text, "%s {\n\tid = %q\n\tseqno = %d\n", vgName, f.UUID, f.Seqno)

	for _, name := range names {
		lv := f.lvs[name]
		fmt.Fprintf(&text, "\t%s { id = %q size = %d tags = %q }\n", name, lv.UUID, lv.SizeKib, strings.Join(lv.Tags, ","))
	}

	text.WriteString(f.Extra)
	text.WriteString("}\n")

	return []byte(text.String()), nil
}

// LVs implements LVM.
func (f *Fake) LVs(_ context.Context, vgName string, _ []string) ([]LVInfo, error) {
	err := f.record("lvs " + vgName)

	f.mu.Lock()
	defer f.mu.Unlock()

	out := make([]LVInfo, 0, len(f.lvs))
	for _, lv := range f.lvs {
		cp := *lv
		cp.Tags = slices.Clone(lv.Tags)
		cp.ReadOnly = f.readOnly[lv.Name]
		out = append(out, cp)
	}

	return out, err
}

// LVCreate implements LVM.
func (f *Fake) LVCreate(_ context.Context, _ string, _ []string, name string, sizeKib int64, tags []string) error {
	return f.write(fmt.Sprintf("lvcreate %s %d %s", name, sizeKib, strings.Join(tags, ",")), func() {
		f.lvs[name] = &LVInfo{Name: name, UUID: "lv-" + name, SizeKib: sizeKib, Tags: slices.Clone(tags)}
	})
}

// LVActivate implements LVM.
func (f *Fake) LVActivate(_ context.Context, _ string, _ []string, name string) error {
	err := f.record("lvchange -ay " + name)

	f.mu.Lock()
	defer f.mu.Unlock()

	if lv, ok := f.lvs[name]; ok && err == nil {
		lv.Active, lv.Killed = true, false

		f.mapReadOnly(name, f.readOnly[name])
	}

	return err
}

// LVActivateReadOnly implements LVM.
func (f *Fake) LVActivateReadOnly(_ context.Context, _ string, _ []string, name string) error {
	err := f.record("lvchange -ay --readonly " + name)

	f.mu.Lock()
	defer f.mu.Unlock()

	if lv, ok := f.lvs[name]; ok && err == nil {
		lv.Active, lv.Killed = true, false

		f.mapReadOnly(name, true)
	}

	return err
}

// LVPermission implements LVM.
func (f *Fake) LVPermission(_ context.Context, _ string, _ []string, name string, readOnly bool) error {
	return f.write("lvchange --permission "+PermissionArg(readOnly)+" "+name, func() {
		if f.readOnly == nil {
			f.readOnly = map[string]bool{}
		}

		f.readOnly[name] = readOnly
	})
}

// ReadOnly reports whether the LV has LVM permission r.
func (f *Fake) ReadOnly(name string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()

	return f.readOnly[name]
}

// MappedReadOnly reports whether this node's mapping of the LV is
// read-only: activated through the read-only list, or with permission r.
func (f *Fake) MappedReadOnly(name string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()

	return f.readOnlyMapped[name]
}

// LVDeactivate implements LVM.
func (f *Fake) LVDeactivate(_ context.Context, _ string, _ []string, name string) error {
	err := f.record("lvchange -an " + name)

	f.mu.Lock()
	defer f.mu.Unlock()

	if lv, ok := f.lvs[name]; ok && err == nil {
		lv.Active, lv.Killed = false, false
	}

	return err
}

// LVRefresh implements LVM; like the real one it refuses a killed mapping.
func (f *Fake) LVRefresh(_ context.Context, _ string, _ []string, name string) error {
	f.mu.Lock()
	killed := f.lvs[name] != nil && f.lvs[name].Killed
	f.mu.Unlock()

	if killed {
		return fmt.Errorf("refresh %s: %w", name, ErrKilled)
	}

	err := f.record("lvchange --refresh " + name)

	// A refresh is made without the read-only list: the mapping follows
	// the LV's permission (docs/shared-lun-snapshots.md S5).
	f.mu.Lock()
	defer f.mu.Unlock()

	if lv, ok := f.lvs[name]; ok && lv.Active && err == nil {
		f.mapReadOnly(name, f.readOnly[name])
	}

	return err
}

// LVKill implements LVM. Like the real one it leaves an open LV active
// and fails.
func (f *Fake) LVKill(_ context.Context, _ string, _ []string, name string) error {
	err := f.record("dmsetup wipe_table " + name)

	f.mu.Lock()
	defer f.mu.Unlock()

	if logical, ok := f.lvs[name]; ok && err == nil {
		logical.Killed = true

		if logical.Open {
			return fmt.Errorf("%w: lvchange -an %s: the LV is open: %w", ErrKilledButActive, name, ErrFake)
		}

		logical.Active, logical.Killed = false, false
	}

	return err
}

// LVRename implements LVM.
func (f *Fake) LVRename(_ context.Context, _ string, _ []string, from, target string) error {
	return f.write("lvrename "+from+" "+target, func() {
		if lv, ok := f.lvs[from]; ok {
			delete(f.lvs, from)

			lv.Name = target
			f.lvs[target] = lv
		}
	})
}

// LVTags implements LVM.
func (f *Fake) LVTags(_ context.Context, _ string, _ []string, name string, add, del []string) error {
	return f.write("lvtags "+name+" +"+strings.Join(add, ",")+" -"+strings.Join(del, ","), func() {
		if lv, ok := f.lvs[name]; ok {
			lv.Tags = slices.DeleteFunc(lv.Tags, func(t string) bool { return slices.Contains(del, t) })

			lv.Tags = append(lv.Tags, add...)
		}
	})
}

// LVExtend implements LVM.
func (f *Fake) LVExtend(_ context.Context, _ string, _ []string, name string, sizeKib int64) error {
	return f.write(fmt.Sprintf("lvextend %s %d", name, sizeKib), func() {
		if lv, ok := f.lvs[name]; ok {
			lv.SizeKib = sizeKib
		}
	})
}

// LVRemove implements LVM. Like lvremove, it refuses an active LV.
func (f *Fake) LVRemove(_ context.Context, _ string, _ []string, name string) error {
	f.mu.Lock()
	lv, ok := f.lvs[name]
	active := ok && lv.Active
	f.mu.Unlock()

	if active {
		return fmt.Errorf("lvremove %s: the LV is active: %w", name, ErrFake)
	}

	return f.write("lvremove "+name, func() { delete(f.lvs, name) })
}

// Wipe implements LVM.
func (f *Fake) Wipe(_ context.Context, device string) error {
	return f.record("wipefs " + device)
}

func (f *Fake) mapReadOnly(name string, readOnly bool) {
	if f.readOnlyMapped == nil {
		f.readOnlyMapped = map[string]bool{}
	}

	f.readOnlyMapped[name] = readOnly
}

func (f *Fake) record(call string) error {
	name, _, _ := strings.Cut(call, " ")

	f.mu.Lock()
	f.Calls = append(f.Calls, call)
	fail := f.Fail[name]
	f.mu.Unlock()

	if fail {
		return fmt.Errorf("%s: %w", call, ErrFake)
	}

	return nil
}

// write records a metadata write; it blocks on Block first.
func (f *Fake) write(call string, apply func()) error {
	err := f.record(call)
	if err != nil {
		return err
	}

	f.mu.Lock()
	block := f.Block
	f.Block = nil
	f.mu.Unlock()

	if block != nil {
		<-block
	}

	f.mu.Lock()
	defer f.mu.Unlock()

	apply()

	f.Seqno++

	return nil
}
