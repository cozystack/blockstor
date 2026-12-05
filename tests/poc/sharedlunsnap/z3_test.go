//go:build linux && snappoc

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

package sharedlunsnap_test

import (
	"bytes"
	"encoding/binary"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

const (
	z3Volumes = 8
	z3Size    = 256 << 20
	z3Block   = 4096
)

const z3Magic = "BSLPOCZ3"

// z3Write is one write of the sequence the writers number: which
// volume, which block, when it was issued and when it completed.
type z3Write struct {
	seq             uint64
	vol             int
	issued, settled time.Time
}

// z3Group is eight volumes on one node, each a daemon exported as
// vduse-blk under a dm-linear consumer device, the shape the supervisor
// gives a volume.
type z3Group struct {
	vols  []*vduseVolume
	dms   []string
	olds  []string
	nexts []string
}

func z3Open(t *testing.T, dir string) *z3Group {
	t.Helper()

	g := &z3Group{}

	for i := range z3Volumes {
		vdir := filepath.Join(dir, "v"+strconv.Itoa(i))
		if err := os.MkdirAll(vdir, 0o700); err != nil {
			t.Fatal(err)
		}

		old, next := filepath.Join(vdir, "t.qcow2"), filepath.Join(vdir, "n.qcow2")
		newTop(t, old, z3Size)

		v := openVolume(t, vdir, "bslpoc-z3-"+strconv.Itoa(i), old)
		dm := "bslpoc-z3-" + strconv.Itoa(i)

		run(t, "dmsetup", "create", dm, "--table", "0 "+itoa(z3Size/512)+" linear "+v.dev+" 0")
		t.Cleanup(func() {
			_, _ = try("dmsetup", "resume", dm)
			_, _ = try("dmsetup", "remove", dm)
		})

		g.vols = append(g.vols, v)
		g.dms = append(g.dms, dm)
		g.olds = append(g.olds, old)
		g.nexts = append(g.nexts, next)
	}

	return g
}

// z3Writers writes through every consumer device, each write a fresh
// block stamped with the next number of one sequence, until stop closes.
type z3Writers struct {
	next uint64
	mu   sync.Mutex
	log  []z3Write
	wg   sync.WaitGroup
	stop chan struct{}
}

func startWriters(t *testing.T, g *z3Group) *z3Writers {
	t.Helper()

	w := &z3Writers{stop: make(chan struct{})}

	for i, dm := range g.dms {
		fd, err := unix.Open("/dev/mapper/"+dm, unix.O_RDWR|unix.O_DIRECT, 0)
		if err != nil {
			t.Fatal(err)
		}

		buf, err := unix.Mmap(-1, 0, z3Block, unix.PROT_READ|unix.PROT_WRITE, unix.MAP_ANON|unix.MAP_PRIVATE)
		if err != nil {
			t.Fatal(err)
		}

		w.wg.Add(1)

		go func() {
			defer w.wg.Done()
			defer func() { _ = unix.Close(fd) }()

			for block := range int64(z3Size / z3Block) {
				select {
				case <-w.stop:
					return
				default:
				}

				seq := atomic.AddUint64(&w.next, 1)
				copy(buf, z3Magic)
				binary.LittleEndian.PutUint64(buf[8:], seq)

				issued := time.Now()

				if _, err := unix.Pwrite(fd, buf, block*z3Block); err != nil {
					t.Errorf("write to %s: %v", dm, err)

					return
				}

				w.mu.Lock()
				w.log = append(w.log, z3Write{seq: seq, vol: i, issued: issued, settled: time.Now()})
				w.mu.Unlock()
			}
		}()
	}

	return w
}

func (w *z3Writers) finish() []z3Write {
	close(w.stop)
	w.wg.Wait()

	return w.log
}

// layerSeqs returns the sequence numbers a qcow2 layer holds on its own.
func layerSeqs(t *testing.T, image string) map[uint64]bool {
	t.Helper()

	raw := image + ".raw"
	run(t, "qemu-img", "convert", "-U", "-f", "qcow2", "-O", "raw", image, raw)

	defer func() { _ = os.Remove(raw) }()

	data, err := os.ReadFile(raw)
	if err != nil {
		t.Fatal(err)
	}

	out := map[uint64]bool{}

	for off := 0; off+z3Block <= len(data); off += z3Block {
		if bytes.HasPrefix(data[off:], []byte(z3Magic)) {
			out[binary.LittleEndian.Uint64(data[off+8:])] = true
		}
	}

	return out
}

// Z3 (docs/shared-lun-snapshots.md, section 16, S24): a group snapshot of
// eight volumes on one node under writes, the new tops created before the
// suspend. Logged: the suspended time from the first suspend to the last
// resume. Checked: no write completes on a suspended device; the frozen
// layers hold one cut of the writers' sequence, so every write that had
// completed before a write in the cut was issued is in the cut too; the
// devices take writes after the resume.
func TestZ3GroupOnOneNode(t *testing.T) {
	requireVDUSE(t)

	g := z3Open(t, scratch(t))

	for _, next := range g.nexts {
		newTop(t, next, z3Size)
	}

	w := startWriters(t, g)
	time.Sleep(3 * time.Second)

	suspended := make([]time.Time, len(g.dms))
	resumed := make([]time.Time, len(g.dms))

	start := time.Now()

	for i, dm := range g.dms {
		run(t, "dmsetup", "suspend", "--nolockfs", dm)
		suspended[i] = time.Now()
	}

	for i, v := range g.vols {
		stall := v.switchTop(t, g.nexts[i])
		t.Logf("volume %d: blockdev-snapshot took %v", i, stall)
	}

	for i, v := range g.vols {
		if p := v.graphProblem(t); p != "" {
			t.Errorf("volume %d: %s", i, p)
		}
	}

	for i, dm := range g.dms {
		run(t, "dmsetup", "resume", dm)
		resumed[i] = time.Now()
	}

	t.Logf("suspended from the first suspend to the last resume: %v", time.Since(start))

	time.Sleep(2 * time.Second)

	writes := w.finish()

	for _, v := range g.vols {
		v.d.stop()
	}

	checkImages(t, append(append([]string{}, g.olds...), g.nexts...)...)

	cut := map[uint64]bool{}
	for _, old := range g.olds {
		for seq := range layerSeqs(t, old) {
			cut[seq] = true
		}
	}

	checkCut(t, writes, cut, suspended, resumed)
}

// checkCut checks the cut against the writers' log.
func checkCut(t *testing.T, writes []z3Write, cut map[uint64]bool, suspended, resumed []time.Time) {
	t.Helper()

	after := 0

	for _, wr := range writes {
		if wr.settled.After(suspended[wr.vol]) && wr.settled.Before(resumed[wr.vol]) {
			t.Errorf("write %d completed on volume %d while its device was suspended", wr.seq, wr.vol)
		}

		if wr.issued.After(resumed[wr.vol]) {
			after++
		}
	}

	if after == 0 {
		t.Error("no write after the resume")
	}

	for _, in := range writes {
		if !cut[in.seq] {
			continue
		}

		for _, before := range writes {
			if before.settled.Before(in.issued) && !cut[before.seq] {
				t.Errorf("write %d is in the cut, write %d completed before it was issued and is not", in.seq, before.seq)

				return
			}
		}
	}

	t.Logf("%d writes, %d in the cut, %d after the resume", len(writes), len(cut), after)
}

// Z3, the deadline: the devices are resumed by a timer while the
// switches are held up, as the supervisor does when a `snapshot` suspend
// expires. Every device takes writes again at the deadline whatever the
// switches reached, and no write completed while it was suspended.
// SNAPPOC_DEADLINE, 10s by default.
func TestZ3DeadlineResumes(t *testing.T) {
	requireVDUSE(t)

	deadline := 10 * time.Second

	if s := os.Getenv("SNAPPOC_DEADLINE"); s != "" {
		d, err := time.ParseDuration(s)
		if err != nil {
			t.Fatal(err)
		}

		deadline = d
	}

	g := z3Open(t, scratch(t))

	for _, next := range g.nexts {
		newTop(t, next, z3Size)
	}

	w := startWriters(t, g)
	time.Sleep(time.Second)

	suspended := make([]time.Time, len(g.dms))
	resumed := make([]time.Time, len(g.dms))

	for i, dm := range g.dms {
		run(t, "dmsetup", "suspend", "--nolockfs", dm)
		suspended[i] = time.Now()
	}

	expired := make(chan struct{})

	time.AfterFunc(deadline-time.Since(suspended[0]), func() {
		for i, dm := range g.dms {
			_, _ = try("dmsetup", "resume", dm)
			resumed[i] = time.Now()
		}

		close(expired)
	})

	switched := 0

	for i, v := range g.vols {
		select {
		case <-expired:
		default:
			v.switchTop(t, g.nexts[i])
			switched++
			time.Sleep(deadline / z3Volumes)

			continue
		}

		break
	}

	<-expired
	time.Sleep(2 * time.Second)

	writes := w.finish()
	t.Logf("%d of %d switches before the deadline; the snapshot is failed and the switched tops stay", switched, z3Volumes)

	checkCut(t, writes, map[uint64]bool{}, suspended, resumed)
}
