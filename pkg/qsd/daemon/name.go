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

package daemon

import (
	"crypto/sha256"
	"encoding/hex"
	"regexp"
	"strings"

	"github.com/cozystack/blockstor/pkg/qsd/hostdev"
)

// DefaultPrefix starts the VDUSE name of every blockstor thin volume, so
// that devices of other users of VDUSE on the host are never touched.
const DefaultPrefix = hostdev.VDUSEPrefix

// MaxNameLen bounds a VDUSE name built by VDUSEName. The kernel takes
// 255 bytes (vdpa.MaxNameLen); the tighter bound comes from the QMP
// socket, /run/blockstor/qsd/<name>.qmp, whose path must fit sun_path
// (108 bytes on Linux, including the terminating NUL). 63 leaves room
// for a state root of up to 39 bytes and keeps names readable in
// `vdpa dev show`.
const MaxNameLen = 63

const hashLen = 8

var plainName = regexp.MustCompile(`^[a-z0-9]([a-z0-9.-]*[a-z0-9])?$`)

var unsafeRune = regexp.MustCompile(`[^a-z0-9.-]+`)

// VDUSEName derives the VDUSE device name of a volume. The same volume
// always gets the same name, which is what lets a restarted daemon
// reattach to the kernel device of its predecessor (7.4). A volume name
// that fits and needs no change is used as it is after the prefix;
// otherwise the name is cut, cleaned and suffixed with a hash of the
// full volume name, so that two volumes never share a name.
func VDUSEName(prefix, volume string) string {
	if plainName.MatchString(volume) && len(prefix)+len(volume) <= MaxNameLen {
		return prefix + volume
	}

	sum := sha256.Sum256([]byte(volume))
	suffix := "-" + hex.EncodeToString(sum[:])[:hashLen]

	clean := strings.Trim(unsafeRune.ReplaceAllString(strings.ToLower(volume), "-"), ".-")

	room := max(MaxNameLen-len(prefix)-len(suffix), 0)
	if len(clean) > room {
		clean = strings.TrimRight(clean[:room], ".-")
	}

	return prefix + clean + suffix
}
