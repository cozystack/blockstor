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

package member

import (
	"fmt"
	"io"
	"os"
)

// OpenKmsg opens /dev/kmsg at its end, so only records logged from now on
// are read; each read returns one record.
func OpenKmsg() (io.ReadCloser, error) {
	kmsg, err := os.Open("/dev/kmsg")
	if err != nil {
		return nil, fmt.Errorf("open /dev/kmsg: %w", err)
	}

	_, err = kmsg.Seek(0, io.SeekEnd)
	if err != nil {
		_ = kmsg.Close()

		return nil, fmt.Errorf("seek /dev/kmsg: %w", err)
	}

	return kmsg, nil
}
