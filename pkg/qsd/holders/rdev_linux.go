// SPDX-License-Identifier: Apache-2.0

//go:build linux

package holders

import "syscall"

func rdevOf(st *syscall.Stat_t) uint64 { return st.Rdev }
