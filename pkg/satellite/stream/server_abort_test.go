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

package stream

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/cozystack/blockstor/pkg/storage"
)

var errStreamBroken = errors.New("stream broken")

type fakeStreamProvider struct {
	body io.ReadCloser
}

func (*fakeStreamProvider) Kind() string { return "FAKE" }

func (*fakeStreamProvider) PoolStatus(context.Context) (storage.PoolStatus, error) {
	return storage.PoolStatus{}, nil
}

func (*fakeStreamProvider) CreateVolume(context.Context, storage.Volume) error { return nil }
func (*fakeStreamProvider) DeleteVolume(context.Context, storage.Volume) error { return nil }
func (*fakeStreamProvider) ResizeVolume(context.Context, storage.Volume) error { return nil }

func (*fakeStreamProvider) VolumeStatus(context.Context, storage.Volume) (storage.VolumeStatus, error) {
	return storage.VolumeStatus{}, nil
}

func (*fakeStreamProvider) CreateSnapshot(context.Context, storage.Snapshot) error { return nil }
func (*fakeStreamProvider) DeleteSnapshot(context.Context, storage.Snapshot) error { return nil }

func (*fakeStreamProvider) RestoreVolumeFromSnapshot(context.Context, storage.Volume, storage.Snapshot) error {
	return nil
}

func (p *fakeStreamProvider) SendSnapshot(context.Context, storage.Snapshot) (io.ReadCloser, error) {
	return p.body, nil
}

func (*fakeStreamProvider) RecvSnapshot(context.Context, storage.Volume, storage.Snapshot, io.Reader) error {
	return nil
}

type fakePools struct {
	provider storage.Provider
}

func (p fakePools) ProviderForResource(string) (storage.Provider, error) {
	return p.provider, nil
}

type brokenReader struct {
	read bool
}

func (r *brokenReader) Read(p []byte) (int, error) {
	if !r.read {
		r.read = true
		n := copy(p, "partial")
		return n, nil
	}

	return 0, errStreamBroken
}

func (*brokenReader) Close() error { return nil }

func snapshotRequest(t *testing.T) *http.Request {
	t.Helper()

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/snapshot/rd/snap/0", nil)
	req.SetPathValue("rd", "rd")
	req.SetPathValue("snap", "snap")
	req.SetPathValue("vol", "0")

	return req
}

// TestHandleSnapshotAbortsOnCopyError proves a mid-stream sender failure
// does not terminate the HTTP response cleanly. A clean chunked EOF could
// be mistaken by the receiver for a complete snapshot.
func TestHandleSnapshotAbortsOnCopyError(t *testing.T) {
	s := NewServer(fakePools{provider: &fakeStreamProvider{body: &brokenReader{}}})

	w := httptest.NewRecorder()

	defer func() {
		r := recover()
		err, _ := r.(error)
		if !errors.Is(err, http.ErrAbortHandler) {
			t.Fatalf("expected http.ErrAbortHandler on copy error, got %v", r)
		}
	}()

	s.handleSnapshot(w, snapshotRequest(t))

	t.Fatal("handleSnapshot returned normally after a copy error")
}

// TestHandleSnapshotStreamsCompleteBody proves the abort path does not
// interfere with a successful stream.
func TestHandleSnapshotStreamsCompleteBody(t *testing.T) {
	s := NewServer(fakePools{provider: &fakeStreamProvider{body: io.NopCloser(strings.NewReader("ok"))}})

	w := httptest.NewRecorder()
	s.handleSnapshot(w, snapshotRequest(t))

	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", w.Code)
	}

	if w.Body.String() != "ok" {
		t.Fatalf("body = %q, want ok", w.Body.String())
	}
}
