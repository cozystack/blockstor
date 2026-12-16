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

package coordinator

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/naming"
	"github.com/cozystack/blockstor/pkg/sharedlun/vg"
)

// backupMode is the mode of a metadata copy: it holds LV names, not data.
const backupMode = 0o600

// write runs one metadata command under the guards of 5.2: the holder's
// deadline leaves room for it, the on-disk metadata is what the last
// coordinator recorded, and the command is bounded by its timeout. After
// it, failed or not, the metadata is read again and recorded, with a copy
// on this node: a command that failed may still have written. what names
// the command and its LV for the log line every command leaves, which is
// what an operator compares a metadata difference with (D58).
func (c *Coordinator) write(ctx context.Context, space *crdv1alpha1.SharedSpace, devs []string, what string,
	command func(ctx context.Context) error,
) error {
	if !c.deadline.Allows(c.cfg.Timings.CommandTimeout) {
		return ErrDeadline
	}

	section, err := c.readMetadata(ctx, space, devs)
	if err != nil {
		return err
	}

	seqno, sum, differs, err := c.against(ctx, space, section)
	if err != nil {
		return err
	}

	if differs {
		proven, err := c.recordPending(ctx, space, section, seqno, sum)
		if !proven {
			c.markInconsistent(ctx, space, seqno, sum)

			return ErrMetadataInconsistent
		}

		if err != nil {
			return errors.Join(ErrRecordPending, err)
		}
	}

	// The read took time of its own.
	if !c.deadline.Allows(c.cfg.Timings.CommandTimeout) {
		return ErrDeadline
	}

	cmdCtx, cancel := context.WithTimeout(ctx, c.cfg.Timings.CommandTimeout)
	err = command(cmdCtx)

	cancel()

	// A term that ended while its command ran stops here: what it would
	// write next, the record and the volume's status, belongs to the next
	// coordinator, and the next write's check will see this one.
	if ctx.Err() != nil {
		c.cfg.Log.Info("metadata command", "space", c.cfg.SpaceID, "command", what, "seqnoBefore", seqno,
			"err", errors.Join(err, ErrTermEnded))

		return errors.Join(err, ErrTermEnded)
	}

	after, recErr := c.record(ctx, space, devs)
	c.cfg.Log.Info("metadata command", "space", c.cfg.SpaceID, "command", what, "seqnoBefore", seqno,
		"seqno", after, "err", err, "recordErr", recErr)

	return errors.Join(err, recErr)
}

// readMetadata reads the volume group's metadata section, bounded by the
// command timeout.
func (c *Coordinator) readMetadata(ctx context.Context, space *crdv1alpha1.SharedSpace, devs []string) ([]byte, error) {
	readCtx, cancel := context.WithTimeout(ctx, c.cfg.Timings.CommandTimeout)
	defer cancel()

	section, err := c.cfg.LVM.MetadataText(readCtx, space.Spec.VGName, devs)
	if err != nil {
		return nil, fmt.Errorf("read the metadata of %s: %w", space.Spec.VGName, err)
	}

	return section, nil
}

// record stores the sequence number and hash of the on-disk metadata in
// the space, and a copy of the text on this node. The copy and a pending
// note (the record before the command and the one after it) are written
// first; the note is removed once the space holds the new record. A
// record the space refuses is an error, and the caller's copy of the
// space keeps the old record, so the next pass does not take its own
// write for a foreign one unless the note proves it (recordPending).
func (c *Coordinator) record(ctx context.Context, space *crdv1alpha1.SharedSpace, devs []string) (int64, error) {
	section, err := c.readMetadata(ctx, space, devs)
	if err != nil {
		return 0, err
	}

	seqno, sum, err := vg.MetadataDigest(section)
	if err != nil {
		return 0, fmt.Errorf("metadata of %s: %w", space.Spec.VGName, err)
	}

	err = c.backup(seqno, section)
	if err != nil {
		return seqno, err
	}

	err = c.writePending(pendingRecord{
		BaseSeqno: space.Status.VGSeqno, BaseSum: space.Status.VGMetadataSHA256, Seqno: seqno, Sum: sum,
	})
	if err != nil {
		return seqno, err
	}

	return seqno, c.persist(ctx, space, seqno, sum)
}

// persist writes seqno and sum into the space and the caller's copy, and
// removes the pending note. Only the node in coordinator.node records: a
// term that lost the role while a command hung must not record the
// metadata its late write produced, since that would make the check
// accept it; that is ErrNotRecorded, never a silent success.
func (c *Coordinator) persist(ctx context.Context, space *crdv1alpha1.SharedSpace, seqno int64, sum string) error {
	recorded := false

	err := c.updateSpace(ctx, func(fresh *crdv1alpha1.SharedSpace) bool {
		if !naming.Same(fresh.Status.Coordinator.Node, c.cfg.Node) {
			return false
		}

		fresh.Status.VGSeqno = seqno
		fresh.Status.VGMetadataSHA256 = sum
		recorded = true

		return true
	})
	if err != nil {
		// The write is this node's own and its note says so; what the
		// space shows is a wait, not a foreign change to restore.
		c.setCondition(ctx, crdv1alpha1.SharedSpaceConditionMetadataConsistent, metav1.ConditionUnknown,
			ReasonRecordPending, fmt.Sprintf("the coordinator's own write, seqno %d sha256 %s, is not recorded yet: %v; "+
				"nothing else is written until it is. This is not a foreign change: do not restore (docs/shared-lun.md D58)",
				seqno, sum, err))
		c.cfg.Log.Info("the record of this node's own write was refused; it stays pending",
			"space", c.cfg.SpaceID, "seqno", seqno, "err", err)

		return err
	}

	if !recorded {
		c.cfg.Log.Info("the metadata of this node's write was not recorded; status.coordinator does not name this node",
			"space", c.cfg.SpaceID, "seqno", seqno)

		return fmt.Errorf("%w (seqno %d)", ErrNotRecorded, seqno)
	}

	space.Status.VGSeqno = seqno
	space.Status.VGMetadataSHA256 = sum

	return c.removePending()
}

// mismatch: the space has a record, and the on-disk metadata is not it.
func mismatch(space *crdv1alpha1.SharedSpace, seqno int64, sum string) bool {
	return space.Status.VGMetadataSHA256 != "" && (sum != space.Status.VGMetadataSHA256 || seqno != space.Status.VGSeqno)
}

// against digests the on-disk section and compares it with the space's
// record: its seqno, its digest (vg.MetadataDigest) and whether it
// differs. A record that a build before the normalized digest wrote is
// vg.LegacyDigest of the text its coordinator read, device-name hints and
// comments included. It still matches when the seqno is the same and
// either the on-disk text hashes to it as it is (no hint changed), or
// this node's copy of that seqno hashes to it and normalizes to the
// on-disk digest (a hint changed: another node, a reboot, a re-login).
// Such a record is rewritten with the normalized digest at once, so the
// next coordinator, which may not hold the copy, compares the new way.
func (c *Coordinator) against(ctx context.Context, space *crdv1alpha1.SharedSpace, section []byte) (
	int64, string, bool, error,
) {
	seqno, sum, err := vg.MetadataDigest(section)
	if err != nil {
		return 0, "", false, fmt.Errorf("metadata of %s: %w", space.Spec.VGName, err)
	}

	if !mismatch(space, seqno, sum) {
		return seqno, sum, false, nil
	}

	if seqno != space.Status.VGSeqno || !c.legacyRecord(space, section, sum) {
		return seqno, sum, true, nil
	}

	c.migrateRecord(ctx, space, seqno, sum)

	return seqno, sum, false, nil
}

// legacyRecord: the space's record is the legacy digest of metadata whose
// normalized digest is sum.
func (c *Coordinator) legacyRecord(space *crdv1alpha1.SharedSpace, section []byte, sum string) bool {
	recorded := space.Status.VGMetadataSHA256
	if vg.LegacyDigest(section) == recorded {
		return true
	}

	text, err := os.ReadFile(c.backupPath(space.Status.VGSeqno))
	if err != nil || vg.LegacyDigest(text) != recorded {
		return false
	}

	_, copySum, err := vg.MetadataDigest(text)

	return err == nil && copySum == sum
}

// migrateRecord replaces a legacy record of seqno with its normalized
// digest. It changes nothing but the form of the record, so a refusal is
// logged and left for the next pass or the next write's record, never a
// stop or a pending write.
func (c *Coordinator) migrateRecord(ctx context.Context, space *crdv1alpha1.SharedSpace, seqno int64, sum string) {
	legacy := space.Status.VGMetadataSHA256
	migrated := false

	err := c.updateSpace(ctx, func(fresh *crdv1alpha1.SharedSpace) bool {
		if !naming.Same(fresh.Status.Coordinator.Node, c.cfg.Node) ||
			fresh.Status.VGSeqno != seqno || fresh.Status.VGMetadataSHA256 != legacy {
			return false
		}

		fresh.Status.VGMetadataSHA256 = sum
		migrated = true

		return true
	})
	if err != nil || !migrated {
		c.cfg.Log.Info("the legacy metadata record matches; it is rewritten with the next record",
			"space", c.cfg.SpaceID, "seqno", seqno, "err", err)

		return
	}

	space.Status.VGMetadataSHA256 = sum
	c.cfg.Log.Info("rewrote the legacy metadata record with the normalized digest", "space", c.cfg.SpaceID,
		"seqno", seqno, "sha256", sum)
}

// recordPending ends a stop that this node's own write caused (B7): the
// on-disk metadata is exactly what this node read right after one of its
// commands, and the space still holds exactly the record that this node
// checked the metadata against right before that command. Nothing else
// can have written in between without changing the text, so the change
// is the command's, and it is recorded now. proven reports whether the
// note proves the difference; err whether the record failed again, in
// which case the space waits with MetadataConsistent Unknown, reason
// RecordPending, and is never marked as changed behind the coordinator.
//
// A note that a build before the normalized digest wrote holds legacy
// digests (vg.LegacyDigest); its result is compared in that form.
func (c *Coordinator) recordPending(ctx context.Context, space *crdv1alpha1.SharedSpace, section []byte,
	seqno int64, sum string,
) (bool, error) {
	pending, ok := c.readPending()
	if !ok || pending.Seqno != seqno || pending.Sum != sum && pending.Sum != vg.LegacyDigest(section) ||
		pending.BaseSeqno != space.Status.VGSeqno || pending.BaseSum != space.Status.VGMetadataSHA256 {
		return false, nil
	}

	err := c.persist(ctx, space, seqno, sum)
	if err != nil {
		return true, err
	}

	c.cfg.Log.Info("recorded this node's own write whose record had failed", "space", c.cfg.SpaceID,
		"seqno", seqno, "recordedSeqno", pending.BaseSeqno)

	return true, nil
}

// ReasonRecordPending is MetadataConsistent's reason, with status Unknown,
// while this coordinator's own write waits for its record (D58).
const ReasonRecordPending = "RecordPending"

const (
	reasonMatches  = "Matches"
	messageMatches = "the on-disk metadata matches the recorded hash"
)

// heldBack: writes wait for the metadata, stopped by a difference or for
// an own write whose record is pending.
func heldBack(space *crdv1alpha1.SharedSpace) (*metav1.Condition, bool) {
	cond := meta.FindStatusCondition(space.Status.Conditions, crdv1alpha1.SharedSpaceConditionMetadataConsistent)

	return cond, cond != nil && (cond.Status == metav1.ConditionFalse ||
		cond.Status == metav1.ConditionUnknown && cond.Reason == ReasonRecordPending)
}

// ReasonNoRecordYet is MetadataConsistent's reason, with status Unknown,
// while the space has no recorded hash to compare with: no metadata
// command has run on it yet.
const ReasonNoRecordYet = "NoRecordYet"

const messageNoRecordYet = "no metadata command has been recorded on this space yet; " +
	"the first one records the seqno and hash that later ones are checked against"

// settled: the condition already says what the record says, so a pass
// that has its copy written has nothing to set. A record that appeared
// since NoRecordYet is checked once and turns the condition True.
func settled(space *crdv1alpha1.SharedSpace, cond *metav1.Condition) bool {
	if space.Status.VGMetadataSHA256 == "" {
		return cond != nil && cond.Reason == ReasonNoRecordYet
	}

	return cond != nil && cond.Status == metav1.ConditionTrue
}

// consistent checks the metadata once per pass. While MetadataConsistent
// is False it re-reads the metadata and clears the condition once the
// on-disk text matches the recorded hash again, which is how an operator's
// vgcfgrestore ends the stop. On the first pass of a term whose hash
// matched it writes the copy of 5.2. It reports whether writes may go on.
func (c *Coordinator) consistent(ctx context.Context, space *crdv1alpha1.SharedSpace, devs []string) (bool, error) {
	cond, stopped := heldBack(space)
	if !stopped && c.backedUp && settled(space, cond) {
		return true, nil
	}

	section, err := c.readMetadata(ctx, space, devs)
	if err != nil {
		return false, err
	}

	seqno, sum, differs, err := c.against(ctx, space, section)
	if err != nil {
		return false, err
	}

	if differs {
		proven, err := c.recordPending(ctx, space, section, seqno, sum)
		if !proven && (!stopped || cond.Reason == ReasonRecordPending) {
			c.markInconsistent(ctx, space, seqno, sum)
		}

		if !proven {
			return false, nil
		}

		if err != nil {
			return false, errors.Join(ErrRecordPending, err)
		}
	}

	c.reportConsistent(ctx, space, cond, stopped, seqno)

	if !c.backedUp {
		err = c.backup(seqno, section)
		if err != nil {
			return false, err
		}

		c.backedUp = true
	}

	return true, nil
}

// reportConsistent sets MetadataConsistent for metadata found to match
// the record: Unknown, NoRecordYet, while there is no record, True
// otherwise, and logs the end of a stop.
func (c *Coordinator) reportConsistent(ctx context.Context, space *crdv1alpha1.SharedSpace,
	cond *metav1.Condition, stopped bool, seqno int64,
) {
	switch {
	case space.Status.VGMetadataSHA256 == "":
		if cond == nil || cond.Reason != ReasonNoRecordYet {
			c.setCondition(ctx, crdv1alpha1.SharedSpaceConditionMetadataConsistent, metav1.ConditionUnknown,
				ReasonNoRecordYet, messageNoRecordYet)
		}
	case stopped:
		c.setCondition(ctx, crdv1alpha1.SharedSpaceConditionMetadataConsistent, metav1.ConditionTrue,
			reasonMatches, messageMatches)
		c.cfg.Log.Info("the on-disk metadata matches the record again; writes resume", "space", c.cfg.SpaceID,
			"seqno", seqno)
	case cond == nil || cond.Status != metav1.ConditionTrue:
		c.setCondition(ctx, crdv1alpha1.SharedSpaceConditionMetadataConsistent, metav1.ConditionTrue,
			reasonMatches, messageMatches)
	}
}

// ReasonMetadataChanged is MetadataConsistent's reason, with status False,
// for the fail-stop of 5.2.
const ReasonMetadataChanged = "MetadataChanged"

// markInconsistent is the fail-stop of 5.2.
func (c *Coordinator) markInconsistent(ctx context.Context, space *crdv1alpha1.SharedSpace, seqno int64, sum string) {
	where := c.backupPath(space.Status.VGSeqno)

	_, err := os.Stat(where)
	if err == nil {
		where += " on node " + c.cfg.Node
	} else {
		where += " on a previous coordinator's node"
	}

	c.setCondition(ctx, crdv1alpha1.SharedSpaceConditionMetadataConsistent, metav1.ConditionFalse,
		ReasonMetadataChanged, fmt.Sprintf("on-disk metadata has seqno %d sha256 %s, recorded are seqno %d sha256 %s; "+
			"nothing is written until they match. A foreign change is undone by restoring the recorded text, %s; "+
			"a change this coordinator made itself (its log has a line \"metadata command\" for it) is kept by "+
			"recording the on-disk seqno and hash instead (docs/shared-lun.md 5.2, D58)",
			seqno, sum, space.Status.VGSeqno, space.Status.VGMetadataSHA256, where))
	c.cfg.Log.Info("shared space metadata changed behind the coordinator; writes stopped",
		"space", c.cfg.SpaceID, "seqno", seqno, "recordedSeqno", space.Status.VGSeqno)
}

// pendingRecord is a record this node has not written into the space yet:
// the record the metadata was checked against before its command, and
// the metadata read after it.
type pendingRecord struct {
	BaseSeqno int64
	BaseSum   string
	Seqno     int64
	Sum       string
}

// pendingPath is the pending note of the space on this node.
func (c *Coordinator) pendingPath() string {
	return filepath.Join(c.cfg.BackupDir, c.cfg.SpaceID, "pending")
}

func (c *Coordinator) writePending(note pendingRecord) error {
	path := c.pendingPath()

	err := os.MkdirAll(filepath.Dir(path), 0o700) //nolint:mnd // owner only
	if err != nil {
		return fmt.Errorf("pending record directory: %w", err)
	}

	err = MarkRecordDir(filepath.Dir(path), c.cfg.SpaceID)
	if err != nil {
		return err
	}

	text := fmt.Sprintf("%d %s %d %s\n", note.BaseSeqno, orDash(note.BaseSum), note.Seqno, note.Sum)

	err = os.WriteFile(path, []byte(text), backupMode)
	if err != nil {
		return fmt.Errorf("pending record: %w", err)
	}

	return nil
}

func (c *Coordinator) readPending() (pendingRecord, bool) {
	text, err := os.ReadFile(c.pendingPath())
	if err != nil {
		return pendingRecord{}, false
	}

	var note pendingRecord

	_, err = fmt.Sscanf(string(text), "%d %s %d %s", &note.BaseSeqno, &note.BaseSum, &note.Seqno, &note.Sum)
	if err != nil {
		return pendingRecord{}, false
	}

	if note.BaseSum == "-" {
		note.BaseSum = ""
	}

	return note, true
}

func (c *Coordinator) removePending() error {
	err := os.Remove(c.pendingPath())
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("remove the pending record: %w", err)
	}

	return nil
}

func orDash(s string) string {
	if s == "" {
		return "-"
	}

	return s
}

// backupPath is the copy of seqno on this node.
func (c *Coordinator) backupPath(seqno int64) string {
	return filepath.Join(c.cfg.BackupDir, c.cfg.SpaceID, "vg-"+strconv.FormatInt(seqno, 10)+".vg")
}

// backup writes the section as vg-<seqno>.vg and keeps the newest Keep.
func (c *Coordinator) backup(seqno int64, section []byte) error {
	path := c.backupPath(seqno)

	err := os.MkdirAll(filepath.Dir(path), 0o700) //nolint:mnd // owner only
	if err != nil {
		return fmt.Errorf("metadata copy directory: %w", err)
	}

	err = MarkRecordDir(filepath.Dir(path), c.cfg.SpaceID)
	if err != nil {
		return err
	}

	err = os.WriteFile(path, section, backupMode)
	if err != nil {
		return fmt.Errorf("metadata copy: %w", err)
	}

	return c.prune(filepath.Dir(path))
}

// prune removes the copies past the newest Keep, by sequence number.
func (c *Coordinator) prune(dir string) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return fmt.Errorf("list metadata copies: %w", err)
	}

	var seqnos []int64

	for _, entry := range entries {
		name, ok := strings.CutPrefix(entry.Name(), "vg-")
		if !ok {
			continue
		}

		seqno, err := strconv.ParseInt(strings.TrimSuffix(name, ".vg"), 10, 64)
		if err == nil && strings.HasSuffix(name, ".vg") {
			seqnos = append(seqnos, seqno)
		}
	}

	slices.Sort(seqnos)

	for len(seqnos) > c.cfg.Keep {
		err = os.Remove(c.backupPath(seqnos[0]))
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("remove an old metadata copy: %w", err)
		}

		seqnos = seqnos[1:]
	}

	return nil
}
