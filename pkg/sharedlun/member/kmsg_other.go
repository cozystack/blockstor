// SPDX-License-Identifier: Apache-2.0

//go:build !linux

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
	"errors"
	"io"
)

// OpenKmsg has no kernel log to open off Linux.
func OpenKmsg() (io.ReadCloser, error) {
	return nil, errors.New("no /dev/kmsg off Linux") //nolint:err113 // a fixed answer
}
