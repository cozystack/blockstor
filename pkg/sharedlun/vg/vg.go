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

// Package vg runs the LVM commands on the volume group of a shared LUN
// (docs/shared-lun.md, sections 4.3, 5.2 and 5.3). Every command carries
// the accept-list device filter of D8, so it sees the devices of the LUN
// and nothing else: not the host's other disks, not a guest's PVs inside
// an exported volume.
package vg

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/cozystack/blockstor/pkg/storage"
)

// LV tags the coordinator writes. A tag names what the LV holds, so an LV
// found on the LUN can be matched to its SharedVolume without the object.
const (
	// TagCreating marks an LV the coordinator has allocated and not yet
	// given its name (5.3). An LV with it was never handed to a consumer.
	TagCreating = "blockstor_creating"
	// TagDefinitionPrefix is followed by the resource definition's name.
	TagDefinitionPrefix = "blockstor_rd:"
	// TagVolumePrefix is followed by the volume number.
	TagVolumePrefix = "blockstor_vol:"
	// TagFormatPrefix is followed by raw or qcow2.
	TagFormatPrefix = "blockstor_fmt:"
	// TagQcow2 marks the LV of a qcow2 volume: it holds the image.
	TagQcow2 = TagFormatPrefix + "qcow2"
)

// ErrNoDevices is returned when a command would run with an empty accept
// list. LVM with filter ["r|.*|"] sees nothing and reports the VG missing,
// which reads like a lost LUN; the caller should not ask in the first place.
var ErrNoDevices = errors.New("no device of the shared LUN is known on this node")

// ErrNoMetadata is returned when a metadata backup holds no section for the
// volume group.
var ErrNoMetadata = errors.New("no volume group section in the metadata backup")

// ErrUnexpectedOutput is returned when vgs does not print one row for the
// volume group.
var ErrUnexpectedOutput = errors.New("unexpected output")

// Info is what vgs reports about the volume group.
type Info struct {
	UUID           string
	Seqno          int64
	ExtentSizeKib  int64
	SizeKib        int64
	FreeKib        int64
	AutoActivation bool
}

// PVInfo is what pvs reports about one physical volume.
type PVInfo struct {
	UUID   string
	Device string
	VGName string
}

// LVInfo is what lvs reports about one logical volume.
type LVInfo struct {
	Name    string
	UUID    string
	SizeKib int64
	Tags    []string
	// Active is true when the LV is mapped on this node.
	Active bool
	// Open is true when this node's mapping has a non-zero open count.
	Open bool
	// Killed is true when this node's mapping is the error target (D23's
	// kill): the LV is active, and nothing reaches the LUN through it.
	Killed bool
	// ReadOnly is true when the LV's metadata has permission r
	// (docs/shared-lun-snapshots.md S5).
	ReadOnly bool
}

// HasTag reports whether the LV carries tag.
func (lv *LVInfo) HasTag(tag string) bool {
	return slices.Contains(lv.Tags, tag)
}

// Owner reads the definition and volume number from the LV's tags.
func (lv *LVInfo) Owner() (string, int32, bool) {
	var (
		rdName string
		vn     int64 = -1
	)

	for _, tag := range lv.Tags {
		if name, ok := strings.CutPrefix(tag, TagDefinitionPrefix); ok {
			rdName = name
		}

		if num, ok := strings.CutPrefix(tag, TagVolumePrefix); ok {
			parsed, err := strconv.ParseInt(num, 10, 32)
			if err == nil {
				vn = parsed
			}
		}
	}

	if rdName == "" || vn < 0 {
		return "", 0, false
	}

	return rdName, int32(vn), true
}

// Initializer holds the commands that put a volume group on a blank LUN
// (4.3).
type Initializer interface {
	// Signature reports the first signature found on dev ("" for none):
	// a partition table, a filesystem, a PV label, anything blkid or
	// wipefs recognise.
	Signature(ctx context.Context, dev string) (string, error)
	// PVs lists the physical volumes on devs.
	PVs(ctx context.Context, devs []string) ([]PVInfo, error)
}

// Reader holds the commands that read the volume group and write nothing.
type Reader interface {
	// ReadVG reads the volume group's identity and capacity.
	ReadVG(ctx context.Context, vgName string, devs []string) (Info, error)
	// MetadataText returns the volume group's metadata section as
	// vgcfgbackup writes it, without the header that changes per backup.
	MetadataText(ctx context.Context, vgName string, devs []string) ([]byte, error)
	// LVs lists the logical volumes of the volume group.
	LVs(ctx context.Context, vgName string, devs []string) ([]LVInfo, error)
}

// Writer holds the commands that change the volume group's metadata. Only
// the coordinator runs them, each under its guard (5.2).
type Writer interface {
	// LVCreate allocates an inactive LV.
	LVCreate(ctx context.Context, vgName string, devs []string, name string, sizeKib int64, tags []string) error
	// LVRename renames the LV.
	LVRename(ctx context.Context, vgName string, devs []string, from, to string) error
	// LVTags adds and removes tags.
	LVTags(ctx context.Context, vgName string, devs []string, name string, add, del []string) error
	// LVExtend grows the LV to sizeKib.
	LVExtend(ctx context.Context, vgName string, devs []string, name string, sizeKib int64) error
	// LVRemove removes the LV.
	LVRemove(ctx context.Context, vgName string, devs []string, name string) error
	// LVPermission sets the LV's LVM permission, r or rw
	// (docs/shared-lun-snapshots.md S5): every later activation of an LV
	// with permission r is read-only, on every node.
	LVPermission(ctx context.Context, vgName string, devs []string, name string, readOnly bool) error
}

// Activator holds the commands that map and unmap an LV on this node and
// do not change the metadata.
type Activator interface {
	// LVActivate maps the LV on this node.
	LVActivate(ctx context.Context, vgName string, devs []string, name string) error
	// LVActivateReadOnly maps the LV read-only on this node whatever its
	// permission, through activation/read_only_volume_list (S5): how a
	// satellite maps every frozen layer.
	LVActivateReadOnly(ctx context.Context, vgName string, devs []string, name string) error
	// LVDeactivate unmaps the LV on this node.
	LVDeactivate(ctx context.Context, vgName string, devs []string, name string) error
	// LVRefresh reloads this node's mapping of an active LV, so it
	// reflects a size another node changed (6.2).
	LVRefresh(ctx context.Context, vgName string, devs []string, name string) error
	// LVKill replaces this node's mapping with the error target, so no
	// further I/O reaches the LUN even while the device is open, then
	// deactivates the LV; the deactivation fails while it is still open
	// (D23), with ErrKilledButActive: the mapping is killed all the same.
	LVKill(ctx context.Context, vgName string, devs []string, name string) error
	// Wipe erases the signatures on an active LV's device.
	Wipe(ctx context.Context, device string) error
}

// LVM is every command the coordinator and the satellite run on a shared
// volume group. devs is the accept list of D8: the device paths of the
// LUN's PVs on this node.
type LVM interface {
	Initializer
	Reader
	Writer
	Activator
}

// Config is the --config value of every command on a shared VG: the
// accept list of D8, no hints because other nodes change the VG, no
// devices file because it would override the filter, and the udev-less
// activation the satellite container needs (pkg/storage/lvm).
func Config(devs []string) string {
	return config(devs, "")
}

// ReadOnlyConfig is Config with the LV vgName/lvName in
// activation/read_only_volume_list: the kernel table of an activation is
// read-only whatever the LV's permission. The list names the LV, not its
// layer tag, so an LV the record froze is mapped read-only before the
// coordinator wrote its tags (S27).
func ReadOnlyConfig(devs []string, vgName, lvName string) string {
	return config(devs, ` read_only_volume_list=["`+vgName+"/"+lvName+`"]`)
}

func config(devs []string, activation string) string {
	accept := make([]string, 0, len(devs)+1)
	for _, dev := range devs {
		accept = append(accept, `"a|^`+regexp.QuoteMeta(dev)+`$|"`)
	}

	accept = append(accept, `"r|.*|"`)

	return `devices { filter=[` + strings.Join(accept, ",") + `] hints="none" use_devicesfile=0 }` +
		` activation { udev_sync=0 udev_rules=0` + activation + ` }`
}

// Commands runs the LVM interface through storage.Exec.
type Commands struct {
	Exec storage.Exec
	// TempDir holds the metadata backups MetadataText reads; empty means
	// os.TempDir().
	TempDir string
	// ReadFile reads a backup; nil means os.ReadFile. Tests replace it,
	// since a fake exec writes no file.
	ReadFile func(name string) ([]byte, error)
}

var _ LVM = (*Commands)(nil)

// blkidNothingFound is blkid's exit status when it finds no signature.
const blkidNothingFound = 2

// Signature implements LVM. blkid -p probes the device itself, without the
// cache; it exits 2 when it finds nothing. wipefs -n lists what blkid may
// not report, such as a second partition table at the end of the disk.
func (c *Commands) Signature(ctx context.Context, dev string) (string, error) {
	out, err := c.Exec.Run(ctx, "blkid", "-p", "-o", "export", dev)
	if err != nil {
		var coded interface{ ExitCode() int }
		if !errors.As(err, &coded) || coded.ExitCode() != blkidNothingFound {
			return "", fmt.Errorf("blkid %s: %w", dev, err)
		}
	}

	for line := range strings.SplitSeq(string(out), "\n") {
		if kind, ok := strings.CutPrefix(strings.TrimSpace(line), "TYPE="); ok && kind != "" {
			return kind, nil
		}

		if kind, ok := strings.CutPrefix(strings.TrimSpace(line), "PTTYPE="); ok && kind != "" {
			return kind, nil
		}
	}

	out, err = c.Exec.Run(ctx, "wipefs", "--no-act", "--noheadings", "--output", "TYPE", dev)
	if err != nil {
		return "", fmt.Errorf("wipefs %s: %w", dev, err)
	}

	for line := range strings.SplitSeq(string(out), "\n") {
		if kind := strings.TrimSpace(line); kind != "" {
			return kind, nil
		}
	}

	return "", nil
}

// PVs implements LVM.
func (c *Commands) PVs(ctx context.Context, devs []string) ([]PVInfo, error) {
	out, err := c.run(ctx, devs, "pvs", "--noheadings", "--separator", ";", "-o", "pv_uuid,pv_name,vg_name")
	if err != nil {
		return nil, err
	}

	var pvs []PVInfo

	for _, f := range rows(out, 3) { //nolint:mnd // three columns
		pvs = append(pvs, PVInfo{UUID: f[0], Device: f[1], VGName: f[2]})
	}

	return pvs, nil
}

// ReadVG implements LVM.
func (c *Commands) ReadVG(ctx context.Context, vgName string, devs []string) (Info, error) {
	out, err := c.run(ctx, devs, "vgs", "--noheadings", "--separator", ";", "--units", "k", "--nosuffix",
		"-o", "vg_uuid,vg_seqno,vg_extent_size,vg_size,vg_free,vg_autoactivation", vgName)
	if err != nil {
		return Info{}, err
	}

	got := rows(out, 6) //nolint:mnd // six columns
	if len(got) != 1 {
		return Info{}, fmt.Errorf("vgs %s: %d rows: %w", vgName, len(got), ErrUnexpectedOutput)
	}

	row := got[0]
	info := Info{UUID: row[0], AutoActivation: row[5] == "enabled"}

	for i, dst := range []*int64{&info.Seqno, &info.ExtentSizeKib, &info.SizeKib, &info.FreeKib} {
		*dst, err = parseKib(row[i+1])
		if err != nil {
			return Info{}, fmt.Errorf("vgs %s: %w", vgName, err)
		}
	}

	return info, nil
}

// MetadataText implements LVM.
func (c *Commands) MetadataText(ctx context.Context, vgName string, devs []string) ([]byte, error) {
	file, err := os.CreateTemp(c.TempDir, "blockstor-vg-*.vg")
	if err != nil {
		return nil, fmt.Errorf("metadata backup of %s: %w", vgName, err)
	}

	path := file.Name()
	_ = file.Close()

	defer func() { _ = os.Remove(path) }()

	_, err = c.run(ctx, devs, "vgcfgbackup", "-f", path, vgName)
	if err != nil {
		return nil, err
	}

	read := c.ReadFile
	if read == nil {
		read = os.ReadFile
	}

	text, err := read(path)
	if err != nil {
		return nil, fmt.Errorf("metadata backup of %s: %w", vgName, err)
	}

	return MetadataSection(text, vgName)
}

// LVs implements LVM.
func (c *Commands) LVs(ctx context.Context, vgName string, devs []string) ([]LVInfo, error) {
	out, err := c.run(ctx, devs, "lvs", "--noheadings", "--separator", ";", "--units", "k", "--nosuffix",
		"-o", "lv_name,lv_uuid,lv_size,lv_tags,lv_active,lv_device_open,lv_permissions", vgName)
	if err != nil {
		return nil, err
	}

	var lvs []LVInfo

	for _, row := range rows(out, 7) { //nolint:mnd // seven columns
		size, err := parseKib(row[2])
		if err != nil {
			return nil, fmt.Errorf("lvs %s: %w", vgName, err)
		}

		var tags []string
		if row[3] != "" {
			tags = strings.Split(row[3], ",")
		}

		lvs = append(lvs, LVInfo{
			Name: row[0], UUID: row[1], SizeKib: size, Tags: tags, Active: row[4] == "active", Open: row[5] == "open",
			ReadOnly: row[6] == "read-only",
		})
	}

	for i := range lvs {
		if !lvs[i].Active {
			continue
		}

		var present bool

		lvs[i].Killed, present, err = c.killed(ctx, vgName, lvs[i].Name)
		if err != nil {
			return nil, err
		}

		// Deactivated between lvs and dmsetup (m3 of review r4).
		lvs[i].Active = lvs[i].Active && present
	}

	return lvs, nil
}

// KilledTable reports whether a `dmsetup table` output maps nothing but
// the error target.
func KilledTable(table string) bool {
	for line := range strings.Lines(table) {
		fields := strings.Fields(line)
		if len(fields) >= 3 && fields[2] != "error" {
			return false
		}
	}

	return true
}

// LVCreate implements LVM. --activate n: the LV is mapped only once its
// creator is recorded (5.3). -Wn -Zn: no wipe inside lvcreate, which needs
// the LV active.
func (c *Commands) LVCreate(ctx context.Context, vgName string, devs []string, name string, sizeKib int64, tags []string) error {
	args := make([]string, 0, 10+2*len(tags))
	args = append(args, "--activate", "n", "-Wn", "-Zn", "--yes", "--name", name, "--size", storage.SizeArg(sizeKib))

	for _, tag := range tags {
		args = append(args, "--addtag", tag)
	}

	_, err := c.run(ctx, devs, "lvcreate", append(args, vgName)...)

	return err
}

// LVActivate implements LVM. -K is not used: the VG has autoactivation off
// and no LV is skipped from activation.
func (c *Commands) LVActivate(ctx context.Context, vgName string, devs []string, name string) error {
	_, err := c.run(ctx, devs, "lvchange", "--activate", "y", vgName+"/"+name)

	return err
}

// LVActivateReadOnly implements LVM.
func (c *Commands) LVActivateReadOnly(ctx context.Context, vgName string, devs []string, name string) error {
	if len(devs) == 0 {
		return fmt.Errorf("lvchange: %w", ErrNoDevices)
	}

	_, err := c.Exec.Run(ctx, "lvchange", "--config", ReadOnlyConfig(devs, vgName, name),
		"--activate", "y", vgName+"/"+name)
	if err != nil {
		return fmt.Errorf("lvchange: %w", err)
	}

	return nil
}

// LVPermission implements LVM.
func (c *Commands) LVPermission(ctx context.Context, vgName string, devs []string, name string, readOnly bool) error {
	_, err := c.run(ctx, devs, "lvchange", "--permission", PermissionArg(readOnly), vgName+"/"+name)

	return err
}

// PermissionArg is lvchange's spelling of an LV permission.
func PermissionArg(readOnly bool) string {
	if readOnly {
		return "r"
	}

	return "rw"
}

// LVDeactivate implements LVM.
func (c *Commands) LVDeactivate(ctx context.Context, vgName string, devs []string, name string) error {
	_, err := c.run(ctx, devs, "lvchange", "--activate", "n", vgName+"/"+name)

	return err
}

// LVRefresh implements LVM. A killed mapping is not refreshed: the
// refresh would load the linear table again and undo the kill without the
// permission check of 6.1 (B1 of review r3).
func (c *Commands) LVRefresh(ctx context.Context, vgName string, devs []string, name string) error {
	killed, _, err := c.killed(ctx, vgName, name)
	if err != nil {
		return err
	}

	if killed {
		return fmt.Errorf("refresh %s/%s: %w", vgName, name, ErrKilled)
	}

	_, err = c.run(ctx, devs, "lvchange", "--refresh", vgName+"/"+name)

	return err
}

// ErrKilled: the LV's mapping is the error target; only a deactivation
// and the activation of 6.1 map it again.
var ErrKilled = errors.New("the mapping is killed")

// LVKill implements LVM. dmsetup takes the device-mapper name, in which
// LVM doubles every dash of the VG and LV names.
func (c *Commands) LVKill(ctx context.Context, vgName string, devs []string, name string) error {
	_, err := c.Exec.Run(ctx, "dmsetup", "wipe_table", DMName(vgName, name))
	if err != nil {
		return fmt.Errorf("dmsetup wipe_table %s/%s: %w", vgName, name, err)
	}

	err = c.LVDeactivate(ctx, vgName, devs, name)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrKilledButActive, err)
	}

	return nil
}

// ErrKilledButActive: the LV's mapping is the error target, so nothing
// it is asked to write reaches the LUN, but the LV stays active because
// its device is open (a paused VM keeps it).
var ErrKilledButActive = errors.New("the mapping is the error target but the LV stays active while open")

// DMName is the device-mapper name LVM gives an LV.
func DMName(vgName, lvName string) string {
	return strings.ReplaceAll(vgName, "-", "--") + "-" + strings.ReplaceAll(lvName, "-", "--")
}

// LVRename implements LVM.
func (c *Commands) LVRename(ctx context.Context, vgName string, devs []string, from, to string) error {
	_, err := c.run(ctx, devs, "lvrename", vgName, from, to)

	return err
}

// LVTags implements LVM.
func (c *Commands) LVTags(ctx context.Context, vgName string, devs []string, name string, add, del []string) error {
	args := make([]string, 0, 2*(len(add)+len(del))+1)
	for _, tag := range add {
		args = append(args, "--addtag", tag)
	}

	for _, tag := range del {
		args = append(args, "--deltag", tag)
	}

	_, err := c.run(ctx, devs, "lvchange", append(args, vgName+"/"+name)...)

	return err
}

// LVExtend implements LVM.
// An LV active here with its mapping killed is refused: lvextend would
// load the linear table again (m2 of review r4); the extend is retried
// once the attacher deactivated it.
func (c *Commands) LVExtend(ctx context.Context, vgName string, devs []string, name string, sizeKib int64) error {
	killed, _, err := c.killed(ctx, vgName, name)
	if err != nil {
		return err
	}

	if killed {
		return fmt.Errorf("extend %s/%s: %w", vgName, name, ErrKilled)
	}

	_, err = c.run(ctx, devs, "lvextend", "--size", storage.SizeArg(sizeKib), vgName+"/"+name)

	return err
}

// LVRemove implements LVM. --force skips the prompt only; an active LV is
// still refused, which is the last line behind rule 2.
func (c *Commands) LVRemove(ctx context.Context, vgName string, devs []string, name string) error {
	_, err := c.run(ctx, devs, "lvremove", "--force", vgName+"/"+name)

	return err
}

// Wipe implements LVM.
func (c *Commands) Wipe(ctx context.Context, device string) error {
	_, err := c.Exec.Run(ctx, "wipefs", "--all", "--force", device)
	if err != nil {
		return fmt.Errorf("wipefs %s: %w", device, err)
	}

	return nil
}

// killed reads this node's table of an active LV: the error target, or
// no table at all, is a killed mapping.
// killed reads this node's table of the LV: whether it is killed, and
// whether the device exists at all; a device that does not is neither.
func (c *Commands) killed(ctx context.Context, vgName, name string) (bool, bool, error) {
	out, err := c.Exec.Run(ctx, "dmsetup", "table", DMName(vgName, name))
	if err != nil && (strings.Contains(err.Error(), "does not exist") || strings.Contains(err.Error(), "No such device")) {
		return false, false, nil
	}

	if err != nil {
		return false, false, fmt.Errorf("dmsetup table %s/%s: %w", vgName, name, err)
	}

	return KilledTable(string(out)), true, nil
}

func (c *Commands) run(ctx context.Context, devs []string, name string, args ...string) ([]byte, error) {
	if len(devs) == 0 {
		return nil, fmt.Errorf("%s: %w", name, ErrNoDevices)
	}

	full := append([]string{"--config", Config(devs)}, args...)

	out, err := c.Exec.Run(ctx, name, full...)
	if err != nil {
		return out, fmt.Errorf("%s: %w", name, err)
	}

	return out, nil
}

// MetadataSection cuts the volume group's section out of a vgcfgbackup
// file: from the line that opens `<vg> {` to the end. The lines before it
// (generator, description, creation host and time) change with every
// backup and are not part of what is compared (5.2); MetadataDigest drops
// the node-local text inside the section as well.
func MetadataSection(text []byte, vgName string) ([]byte, error) {
	open := vgName + " {"

	for i := 0; i < len(text); {
		end := i + bytes.IndexByte(text[i:], '\n')
		if end < i {
			end = len(text)
		}

		if strings.TrimRight(string(text[i:end]), " \t\r") == open {
			return text[i:], nil
		}

		i = end + 1
	}

	return nil, fmt.Errorf("%s: %w", vgName, ErrNoMetadata)
}

var seqnoLine = regexp.MustCompile(`(?m)^\s*seqno = (\d+)\s*$`)

// MetadataDigest returns the sequence number and the SHA-256 of a section
// MetadataSection returned, taken over NormalizeSection of it.
func MetadataDigest(section []byte) (int64, string, error) {
	match := seqnoLine.FindSubmatch(section)
	if match == nil {
		return 0, "", fmt.Errorf("seqno: %w", ErrNoMetadata)
	}

	seqno, err := strconv.ParseInt(string(match[1]), 10, 64)
	if err != nil {
		return 0, "", fmt.Errorf("seqno: %w", err)
	}

	sum := sha256.Sum256(NormalizeSection(section))

	return seqno, hex.EncodeToString(sum[:]), nil
}

// LegacyDigest is the SHA-256 of a section as it is: the digest that
// builds before NormalizeSection recorded. Such a record holds the
// device-name hints and the comments of the node that recorded it.
func LegacyDigest(section []byte) string {
	sum := sha256.Sum256(section)

	return hex.EncodeToString(sum[:])
}

// NormalizeSection drops from a section the text that is not shared
// metadata but depends on the node that printed it:
//
//   - a PV's `device = "/dev/sdX"	# Hint only` line: the kernel name of
//     the PV on the reading node, which LVM itself calls a hint; another
//     node, a reboot or an iSCSI re-login gives the same PV another name;
//   - every comment, from a `#` outside a quoted string to the end of the
//     line: the exporter writes them (`# 4 Megabytes`, `# informational`,
//     an LV's creation time in the node's local time zone) and the parser
//     ignores them.
//
// Every value stays: ids, seqno, status, flags, tags, extents, segments,
// creation_host and creation_time. MetadataNormalizeSed is the same for
// the operator's sha256sum (docs/shared-lun.md D58).
func NormalizeSection(section []byte) []byte {
	out := make([]byte, 0, len(section))

	for line := range bytes.Lines(section) {
		body, newline := bytes.CutSuffix(line, []byte("\n"))
		if hintLine.Match(body) {
			continue
		}

		out = append(out, commentTail.ReplaceAll(body, nil)...)
		if newline {
			out = append(out, '\n')
		}
	}

	return out
}

// MetadataNormalizeSed is the sed program that normalizes a section the
// way NormalizeSection does.
const MetadataNormalizeSed = `/` + hintPattern + `/d; s/` + commentPattern + `//`

const (
	hintPattern    = `^[[:blank:]]*device = "[^"]*"[[:blank:]]*# Hint only[[:blank:]]*$`
	commentPattern = `[[:blank:]]*#[^"]*$`
)

var (
	hintLine = regexp.MustCompile(hintPattern)
	// A comment starts at a `#` with no quote after it on its line: a `#`
	// inside a string, as a tag may hold, has the closing quote after it.
	commentTail = regexp.MustCompile(commentPattern)
)

// LVName is the name of the LV of a volume: `<definition>_<volume number>`,
// the name every LVM provider uses (pkg/storage/lvm).
func LVName(definition string, volumeNumber int32) string {
	return fmt.Sprintf("%s_%05d", definition, volumeNumber)
}

// CreatingLVName is the name an LV has between lvcreate and lvrename.
// It does not end in a five-digit volume number, so it never matches an
// LVName.
func CreatingLVName(definition string, volumeNumber int32) string {
	return LVName(definition, volumeNumber) + "_new"
}

func rows(out []byte, columns int) [][]string {
	var got [][]string

	for line := range strings.SplitSeq(string(out), "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}

		fields := strings.Split(line, ";")
		if len(fields) != columns {
			continue
		}

		for i := range fields {
			fields[i] = strings.TrimSpace(fields[i])
		}

		got = append(got, fields)
	}

	return got
}

func parseKib(s string) (int64, error) {
	f, err := strconv.ParseFloat(strings.TrimSpace(s), 64)
	if err != nil {
		return 0, fmt.Errorf("parse %q: %w", s, err)
	}

	return int64(f), nil
}
