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
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

// RecordMarker is the file blockstor writes into every directory of a
// space's metadata copies (5.2): it holds the space id, so that the
// directory can be told from anything else kept under the backup root,
// such as an operator's renamed copy of it (D61).
const RecordMarker = ".blockstor-space"

const recordMarkerPrefix = "blockstor shared space "

// MarkRecordDir writes the marker of spaceID into dir, an existing
// directory of the space's copies, unless it is there already.
func MarkRecordDir(dir, spaceID string) error {
	id, ok := RecordDirID(dir)
	if ok && id == spaceID {
		return nil
	}

	err := os.WriteFile(filepath.Join(dir, RecordMarker), []byte(recordMarkerPrefix+spaceID+"\n"), backupMode)
	if err != nil {
		return fmt.Errorf("mark the metadata copy directory: %w", err)
	}

	return nil
}

// RecordDirID reads the space id from the marker of dir; false when dir
// has no marker blockstor wrote.
func RecordDirID(dir string) (string, bool) {
	raw, err := os.ReadFile(filepath.Join(dir, RecordMarker))
	if err != nil {
		return "", false
	}

	id, ok := strings.CutPrefix(strings.TrimSuffix(string(raw), "\n"), recordMarkerPrefix)
	if !ok || id == "" || strings.ContainsAny(id, "\n/") {
		return "", false
	}

	return id, true
}

// IsRecordFile reports whether name is a file the coordinator writes into
// the directory of a space: a copy vg-<seqno>.vg, the pending note, or the
// marker.
func IsRecordFile(name string) bool {
	if name == "pending" || name == RecordMarker {
		return true
	}

	seqno, ok := strings.CutPrefix(name, "vg-")
	if !ok {
		return false
	}

	seqno, ok = strings.CutSuffix(seqno, ".vg")
	if !ok || seqno == "" || strings.TrimLeft(seqno, "0123456789") != "" {
		return false
	}

	_, err := strconv.ParseInt(seqno, 10, 64)

	return err == nil
}

// errNotRecords: a directory holds something the coordinator does not
// write.
var errNotRecords = errors.New("holds files blockstor does not write")

// OnlyRecords reports whether every entry of dir is a regular file the
// coordinator writes, and how many there are.
func OnlyRecords(dir string) (int, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return 0, fmt.Errorf("list %s: %w", dir, err)
	}

	for _, entry := range entries {
		if !entry.Type().IsRegular() || !IsRecordFile(entry.Name()) {
			return 0, fmt.Errorf("%w: %s", errNotRecords, entry.Name())
		}
	}

	return len(entries), nil
}
