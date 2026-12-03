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

package vdpa_test

import (
	"errors"
	"testing"

	"github.com/cozystack/blockstor/pkg/qsd/vdpa"
)

func TestMsgTimeout(t *testing.T) {
	h := newHost(t)
	mkdir(t, h.sys, "class", "vduse", "bsq-a")
	write(t, "30\n", h.sys, "class", "vduse", "bsq-a", "msg_timeout")

	if err := h.bus.SetMsgTimeout("bsq-a", vdpa.NoMsgTimeout); err != nil {
		t.Fatal(err)
	}

	if got := read(t, h.sys, "class", "vduse", "bsq-a", "msg_timeout"); got != "0" {
		t.Fatalf("msg_timeout = %q", got)
	}

	if got, err := h.bus.MsgTimeout("bsq-a"); err != nil || got != 0 {
		t.Fatalf("MsgTimeout = %d, %v", got, err)
	}

	if err := h.bus.SetMsgTimeout("bsq-missing", 0); err == nil {
		t.Fatal("a device without the attribute must be an error")
	}

	if err := h.bus.SetMsgTimeout("../x", 0); !errors.Is(err, vdpa.ErrBadName) {
		t.Fatalf("bad name: %v", err)
	}
}

func TestInflightAndLimits(t *testing.T) {
	h := newHost(t)
	mkdir(t, h.sys, "block", "vdb", "queue")
	write(t, "       2        3\n", h.sys, "block", "vdb", "inflight")
	write(t, "1280\n", h.sys, "block", "vdb", "queue", "max_sectors_kb")

	if n, err := h.bus.Inflight("/dev/vdb"); err != nil || n != 5 {
		t.Fatalf("Inflight = %d, %v", n, err)
	}

	if kib, err := h.bus.MaxSectorsKiB("/dev/vdb"); err != nil || kib != 1280 {
		t.Fatalf("MaxSectorsKiB = %d, %v", kib, err)
	}

	if err := h.bus.SetMaxSectorsKiB("/dev/vdb", 512); err != nil {
		t.Fatal(err)
	}

	if got := read(t, h.sys, "block", "vdb", "queue", "max_sectors_kb"); got != "512" {
		t.Fatalf("max_sectors_kb = %q", got)
	}

	write(t, "x y\n", h.sys, "block", "vdb", "inflight")

	if _, err := h.bus.Inflight("/dev/vdb"); !errors.Is(err, vdpa.ErrBadSysfs) {
		t.Fatalf("garbage: %v", err)
	}
}

// 9.2, R3: flushes held by the driver, from debugfs, which inflight
// leaves out; the format is blk_mq_debugfs_rq_show's.
func TestFlushes(t *testing.T) {
	h := newHost(t)

	if _, err := h.bus.Flushes("/dev/vdb"); !errors.Is(err, vdpa.ErrNoDebugfs) {
		t.Fatalf("without debugfs: %v", err)
	}

	mkdir(t, h.sys, "kernel", "debug", "block", "vdb", "hctx0")
	mkdir(t, h.sys, "kernel", "debug", "block", "vdb", "hctx1")
	write(t, "00000000a1b2c3d4 {.op=FLUSH, .cmd_flags=PREFLUSH, .rq_flags=FLUSH_SEQ, .state=in_flight, .tag=3, .internal_tag=-1}\n"+
		"00000000a1b2c3d5 {.op=READ, .cmd_flags=SYNC, .rq_flags=STARTED, .state=in_flight, .tag=4, .internal_tag=-1}\n",
		h.sys, "kernel", "debug", "block", "vdb", "hctx0", "busy")
	write(t, "00000000a1b2c3d6 {.op=FLUSH, .cmd_flags=PREFLUSH, .rq_flags=FLUSH_SEQ, .state=in_flight, .tag=1, .internal_tag=-1}\n",
		h.sys, "kernel", "debug", "block", "vdb", "hctx1", "busy")

	if n, err := h.bus.Flushes("/dev/vdb"); err != nil || n != 2 {
		t.Fatalf("Flushes = %d, %v", n, err)
	}
}
