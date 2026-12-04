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
// on this node: a command that failed may still have written.
func (c *Coordinator) write(ctx context.Context, space *crdv1alpha1.SharedSpace, devs []string,
	command func(ctx context.Context) error,
) error {
	if !c.deadline.Allows(c.cfg.Timings.CommandTimeout) {
		return ErrDeadline
	}

	section, err := c.readMetadata(ctx, space, devs)
	if err != nil {
		return err
	}

	seqno, sum, err := vg.MetadataDigest(section)
	if err != nil {
		return fmt.Errorf("metadata of %s: %w", space.Spec.VGName, err)
	}

	if mismatch(space, seqno, sum) && !c.recordPending(ctx, space, seqno, sum) {
		c.markInconsistent(ctx, space, seqno, sum)

		return ErrMetadataInconsistent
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
		return errors.Join(err, ErrTermEnded)
	}

	return errors.Join(err, c.record(ctx, space, devs))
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
func (c *Coordinator) record(ctx context.Context, space *crdv1alpha1.SharedSpace, devs []string) error {
	section, err := c.readMetadata(ctx, space, devs)
	if err != nil {
		return err
	}

	seqno, sum, err := vg.MetadataDigest(section)
	if err != nil {
		return fmt.Errorf("metadata of %s: %w", space.Spec.VGName, err)
	}

	err = c.backup(seqno, section)
	if err != nil {
		return err
	}

	err = c.writePending(pendingRecord{
		BaseSeqno: space.Status.VGSeqno, BaseSum: space.Status.VGMetadataSHA256, Seqno: seqno, Sum: sum,
	})
	if err != nil {
		return err
	}

	return c.persist(ctx, space, seqno, sum)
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

// recordPending ends a stop that this node's own write caused (B7): the
// on-disk metadata is exactly what this node read right after one of its
// commands, and the space still holds exactly the record that this node
// checked the metadata against right before that command. Nothing else
// can have written in between without changing the text, so the change
// is the command's, and it is recorded now. It reports whether it was.
func (c *Coordinator) recordPending(ctx context.Context, space *crdv1alpha1.SharedSpace, seqno int64, sum string) bool {
	pending, ok := c.readPending()
	if !ok || pending.Seqno != seqno || pending.Sum != sum ||
		pending.BaseSeqno != space.Status.VGSeqno || pending.BaseSum != space.Status.VGMetadataSHA256 {
		return false
	}

	err := c.persist(ctx, space, seqno, sum)
	if err != nil {
		c.cfg.Log.Info("record this node's pending write", "space", c.cfg.SpaceID, "seqno", seqno, "err", err)

		return false
	}

	c.cfg.Log.Info("recorded this node's own write whose record had failed", "space", c.cfg.SpaceID,
		"seqno", seqno, "recordedSeqno", pending.BaseSeqno)

	return true
}

// consistent checks the metadata once per pass. While MetadataConsistent
// is False it re-reads the metadata and clears the condition once the
// on-disk text matches the recorded hash again, which is how an operator's
// vgcfgrestore ends the stop. On the first pass of a term whose hash
// matched it writes the copy of 5.2. It reports whether writes may go on.
func (c *Coordinator) consistent(ctx context.Context, space *crdv1alpha1.SharedSpace, devs []string) (bool, error) {
	stopped := meta.IsStatusConditionFalse(space.Status.Conditions, crdv1alpha1.SharedSpaceConditionMetadataConsistent)
	if !stopped && c.backedUp {
		return true, nil
	}

	section, err := c.readMetadata(ctx, space, devs)
	if err != nil {
		return false, err
	}

	seqno, sum, err := vg.MetadataDigest(section)
	if err != nil {
		return false, fmt.Errorf("metadata of %s: %w", space.Spec.VGName, err)
	}

	if mismatch(space, seqno, sum) && !c.recordPending(ctx, space, seqno, sum) {
		if !stopped {
			c.markInconsistent(ctx, space, seqno, sum)
		}

		return false, nil
	}

	if stopped {
		c.setCondition(ctx, crdv1alpha1.SharedSpaceConditionMetadataConsistent, metav1.ConditionTrue,
			"Matches", "the on-disk metadata matches the recorded hash")
	}

	if !c.backedUp {
		err = c.backup(seqno, section)
		if err != nil {
			return false, err
		}

		c.backedUp = true
	}

	return true, nil
}

// markInconsistent is the fail-stop of 5.2.
func (c *Coordinator) markInconsistent(ctx context.Context, space *crdv1alpha1.SharedSpace, seqno int64, sum string) {
	where := c.lastBackup
	if where == "" {
		where = c.backupPath(space.Status.VGSeqno) + " on this node or on a previous coordinator's"
	} else {
		where += " on node " + c.cfg.Node
	}

	c.setCondition(ctx, crdv1alpha1.SharedSpaceConditionMetadataConsistent, metav1.ConditionFalse,
		"MetadataChanged", fmt.Sprintf("on-disk metadata has seqno %d sha256 %s, recorded are seqno %d sha256 %s; "+
			"nothing is written until it is restored, for example from %s (docs/shared-lun.md 5.2)",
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

	err = os.WriteFile(path, section, backupMode)
	if err != nil {
		return fmt.Errorf("metadata copy: %w", err)
	}

	c.lastBackup = path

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
