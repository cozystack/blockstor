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

package luksabove_test

import (
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/cozystack/blockstor/pkg/luksabove"
	"github.com/cozystack/blockstor/pkg/storage"
)

const dev = "/dev/drbd1000"

// The header is blockstor-csi's: LUKS2, AES-XTS-512, a 16 KiB metadata
// area and 16352 KiB of keyslots, Argon2id at the cost given; the key goes
// on stdin and cryptsetup runs without udev.
func TestFormatWritesBlockstorCSIsHeader(t *testing.T) {
	t.Parallel()

	fx := storage.NewFakeExec()
	fx.Expect("blkid --probe --output export "+dev, storage.FakeResponse{Err: storage.FakeExitError{Code: 2}})

	key := []byte("slot key bytes")

	err := (&luksabove.Cryptsetup{Exec: fx}).Format(t.Context(), dev, key, luksabove.FormatParams{PBKDFMemoryKiB: 262144, IterTimeMs: 2000})
	if err != nil {
		t.Fatalf("Format: %v", err)
	}

	want := "env DM_DISABLE_UDEV=1 cryptsetup luksFormat --batch-mode --type luks2 --cipher aes-xts-plain64 --key-size 512 " +
		"--luks2-metadata-size 16k --luks2-keyslots-size 16352k --pbkdf argon2id --pbkdf-memory 262144 --iter-time 2000 " +
		"--key-file - " + dev

	idx := slices.Index(fx.CommandLines(), want)
	if idx < 0 {
		t.Fatalf("ran %q, want %q", fx.CommandLines(), want)
	}

	if fx.Stdins[idx] != string(key) {
		t.Errorf("stdin %q, want the key", fx.Stdins[idx])
	}

	for _, line := range fx.CommandLines() {
		if strings.Contains(line, string(key)) {
			t.Errorf("the key is on argv: %q", line)
		}
	}
}

// A device that carries anything but a LUKS header is not formatted; one
// with a header is formatted again, the copy starting over.
func TestFormatRefusesADeviceHoldingData(t *testing.T) {
	t.Parallel()

	for signature, refused := range map[string]bool{"ext4": true, "crypto_LUKS": false} {
		fx := storage.NewFakeExec()
		fx.Expect("blkid --probe --output export "+dev, storage.FakeResponse{Stdout: []byte("TYPE=" + signature + "\n")})

		err := (&luksabove.Cryptsetup{Exec: fx}).Format(t.Context(), dev, []byte("k"), luksabove.FormatParams{})

		formatted := slices.ContainsFunc(fx.CommandLines(), func(l string) bool { return strings.Contains(l, "luksFormat") })

		if refused != errors.Is(err, luksabove.ErrDeviceHoldsData) || refused == formatted {
			t.Errorf("%s: err %v, formatted %v", signature, err, formatted)
		}
	}
}

// Open closes a leftover mapper of the same name first, opens read-only
// when asked, and tells a wrong key from a failure.
func TestOpen(t *testing.T) {
	t.Parallel()

	fx := storage.NewFakeExec()
	fx.Expect("env DM_DISABLE_UDEV=1 cryptsetup status m", storage.FakeResponse{})

	path, err := (&luksabove.Cryptsetup{Exec: fx}).Open(t.Context(), dev, "m", []byte("k"), true)
	if err != nil || path != "/dev/mapper/m" {
		t.Fatalf("Open: %q, %v", path, err)
	}

	lines := fx.CommandLines()
	closed := slices.Index(lines, "env DM_DISABLE_UDEV=1 cryptsetup close m")
	opened := slices.Index(lines, "env DM_DISABLE_UDEV=1 cryptsetup open --type luks2 --key-file - --readonly "+dev+" m")

	if closed < 0 || opened < closed {
		t.Fatalf("ran %q, want close then a read-only open", lines)
	}

	wrong := storage.NewFakeExec()
	wrong.Expect("env DM_DISABLE_UDEV=1 cryptsetup status m", storage.FakeResponse{Err: storage.FakeExitError{Code: 4}})
	wrong.Expect("env DM_DISABLE_UDEV=1 cryptsetup open --type luks2 --key-file - "+dev+" m",
		storage.FakeResponse{Err: storage.FakeExitError{Code: 2}})

	_, err = (&luksabove.Cryptsetup{Exec: wrong}).Open(t.Context(), dev, "m", []byte("bad"), false)
	if !errors.Is(err, luksabove.ErrWrongKey) {
		t.Fatalf("wrong key: %v, want ErrWrongKey", err)
	}
}

// Copy moves exactly the payload, bypassing the cache.
func TestCopy(t *testing.T) {
	t.Parallel()

	fx := storage.NewFakeExec()

	err := (&luksabove.Cryptsetup{Exec: fx}).Copy(t.Context(), "/dev/mapper/src", "/dev/mapper/dst", 1048576)
	if err != nil {
		t.Fatalf("Copy: %v", err)
	}

	want := "dd if=/dev/mapper/src of=/dev/mapper/dst bs=4M count=1048576 iflag=direct,count_bytes oflag=direct conv=fsync status=none"
	if !slices.Contains(fx.CommandLines(), want) {
		t.Fatalf("ran %q, want %q", fx.CommandLines(), want)
	}
}
