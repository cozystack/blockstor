// SPDX-License-Identifier: Apache-2.0

//go:build !linux

package holders

import "syscall"

// rdevOf widens a dev_t, which is signed outside Linux.
func rdevOf(st *syscall.Stat_t) uint64 { return uint64(st.Rdev) } //nolint:gosec // a device number is never negative
