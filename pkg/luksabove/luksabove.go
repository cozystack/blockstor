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

// Package luksabove handles a LUKS2 volume above DRBD: the format
// blockstor-csi writes and opens on the attach node, a 16 MiB header on the
// DRBD device itself, so replicas and resync carry only ciphertext. It is
// distinct from blockstor's own LUKS layer (pkg/luks), which sits below
// DRBD on each replica's backing device with a password blockstor keeps.
//
// Keys are handed to cryptsetup on stdin, never in argv, and never kept:
// the caller holds them for one call. cryptsetup runs with
// DM_DISABLE_UDEV=1, without which it waits for udev forever on Talos.
package luksabove

import (
	"bytes"
	"context"
	"strconv"
	"strings"

	"github.com/cockroachdb/errors"

	"github.com/cozystack/blockstor/pkg/clonetransform"
	"github.com/cozystack/blockstor/pkg/storage"
)

// ErrDeviceHoldsData is a device Format refuses: it carries a signature
// other than a LUKS header.
var ErrDeviceHoldsData = errors.New("luksabove: device holds data")

// ErrWrongKey is a key no keyslot of the header takes.
var ErrWrongKey = errors.New("luksabove: no keyslot opens with the key")

// exitWrongKey is cryptsetup's exit status for a key no keyslot takes.
const exitWrongKey = 2

// FormatParams is the Argon2id cost of the keyslot Format writes; zero
// fields leave cryptsetup's own default.
type FormatParams struct {
	PBKDFMemoryKiB int
	IterTimeMs     int
}

// Cryptsetup runs cryptsetup, blkid, blockdev and dd for a LUKS2 volume
// above DRBD.
type Cryptsetup struct {
	Exec storage.Exec
}

func (c *Cryptsetup) cryptsetup(ctx context.Context, key []byte, args ...string) ([]byte, error) {
	full := append([]string{"DM_DISABLE_UDEV=1", "cryptsetup"}, args...)

	var stdin *bytes.Reader
	if key != nil {
		stdin = bytes.NewReader(key)
	}

	if stdin == nil {
		return c.Exec.Run(ctx, "env", full...) //nolint:wrapcheck // callers wrap with the device
	}

	return c.Exec.RunWithStdin(ctx, stdin, "env", full...) //nolint:wrapcheck // callers wrap with the device
}

// Format writes a fresh LUKS2 header on dev: a random volume key and one
// keyslot that key opens, in blockstor-csi's layout. A device that already
// carries a LUKS header is formatted again (a copy started over); one that
// carries anything else is refused.
func (c *Cryptsetup) Format(ctx context.Context, dev string, key []byte, params FormatParams) error {
	signature, err := c.signature(ctx, dev)
	if err != nil {
		return err
	}

	if signature != "" && signature != "crypto_LUKS" {
		return errors.Wrapf(ErrDeviceHoldsData, "%s carries %s", dev, signature)
	}

	args := []string{
		"luksFormat", "--batch-mode", "--type", "luks2",
		"--cipher", clonetransform.Cipher, "--key-size", clonetransform.KeySizeBits,
		"--luks2-metadata-size", clonetransform.MetadataSize, "--luks2-keyslots-size", clonetransform.KeyslotsSize,
		"--pbkdf", "argon2id",
	}

	if params.PBKDFMemoryKiB > 0 {
		args = append(args, "--pbkdf-memory", strconv.Itoa(params.PBKDFMemoryKiB))
	}

	if params.IterTimeMs > 0 {
		args = append(args, "--iter-time", strconv.Itoa(params.IterTimeMs))
	}

	args = append(args, "--key-file", "-", dev)

	_, err = c.cryptsetup(ctx, key, args...)
	if err != nil {
		return errors.Wrapf(err, "luksFormat %s", dev)
	}

	return nil
}

// Open maps dev under name with key and returns the mapper's path. A
// mapper of that name left from an earlier attempt is closed first.
func (c *Cryptsetup) Open(ctx context.Context, dev, name string, key []byte, readOnly bool) (string, error) {
	err := c.Close(ctx, name)
	if err != nil {
		return "", err
	}

	args := []string{"open", "--type", "luks2", "--key-file", "-"}
	if readOnly {
		args = append(args, "--readonly")
	}

	args = append(args, dev, name)

	_, err = c.cryptsetup(ctx, key, args...)
	if err != nil {
		if exitCode(err) == exitWrongKey {
			return "", errors.Wrapf(ErrWrongKey, "open %s", dev)
		}

		return "", errors.Wrapf(err, "open %s", dev)
	}

	return "/dev/mapper/" + name, nil
}

// Close removes the mapper name; one that is not there is not an error.
func (c *Cryptsetup) Close(ctx context.Context, name string) error {
	_, err := c.cryptsetup(ctx, nil, "status", name)
	if err != nil {
		return nil //nolint:nilerr // not active: nothing to close
	}

	_, err = c.cryptsetup(ctx, nil, "close", name)
	if err != nil {
		return errors.Wrapf(err, "close %s", name)
	}

	return nil
}

// SizeBytes is dev's size.
func (c *Cryptsetup) SizeBytes(ctx context.Context, dev string) (int64, error) {
	out, err := c.Exec.Run(ctx, "blockdev", "--getsize64", dev)
	if err != nil {
		return 0, errors.Wrapf(err, "size of %s", dev)
	}

	size, err := strconv.ParseInt(strings.TrimSpace(string(out)), 10, 64)
	if err != nil {
		return 0, errors.Wrapf(err, "size of %s: %q", dev, out)
	}

	return size, nil
}

// Copy writes the first n bytes of src over dst, bypassing the page cache,
// and flushes them.
func (c *Cryptsetup) Copy(ctx context.Context, src, dst string, n int64) error {
	_, err := c.Exec.Run(ctx, "dd", "if="+src, "of="+dst, "bs=4M",
		"count="+strconv.FormatInt(n, 10), "iflag=direct,count_bytes", "oflag=direct", "conv=fsync", "status=none")
	if err != nil {
		return errors.Wrapf(err, "copy %d bytes from %s to %s", n, src, dst)
	}

	return nil
}

// signature is the low-level signature blkid finds on dev, "" for none.
func (c *Cryptsetup) signature(ctx context.Context, dev string) (string, error) {
	out, err := c.Exec.Run(ctx, "blkid", "--probe", "--output", "export", dev)
	if err != nil {
		// Exit 2: nothing found.
		if exitCode(err) == 2 {
			return "", nil
		}

		return "", errors.Wrapf(err, "probe %s", dev)
	}

	for line := range strings.SplitSeq(string(out), "\n") {
		if typ, ok := strings.CutPrefix(line, "TYPE="); ok {
			return typ, nil
		}
	}

	return "unknown", nil
}

func exitCode(err error) int {
	var coded interface{ ExitCode() int }
	if errors.As(err, &coded) {
		return coded.ExitCode()
	}

	return -1
}
