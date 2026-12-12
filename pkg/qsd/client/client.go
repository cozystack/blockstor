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

// Package client talks to the blockstor-qsd pod of the same node over its
// unix socket (pkg/qsd/server).
package client

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/cozystack/blockstor/pkg/qsd/server"
	"github.com/cozystack/blockstor/pkg/qsd/supervisor"
)

// ErrAPI is a call the pod answered with an error.
var ErrAPI = errors.New("qsd")

// Error is a call the pod answered with an error; it unwraps to ErrAPI.
type Error struct {
	Method, Path string
	// Status is the HTTP status: 400 for a bad request, 409 for one that
	// conflicts with the volume's state, 503 for one that may pass later.
	Status  int
	Message string
}

func (e *Error) Error() string {
	return fmt.Sprintf("qsd: %s %s: %d %s", e.Method, e.Path, e.Status, e.Message)
}

// Unwrap makes errors.Is(err, ErrAPI) hold.
func (*Error) Unwrap() error { return ErrAPI }

// Client calls the API on one socket.
type Client struct {
	http *http.Client
}

// idleTimeout is how long a connection to the pod stays open unused.
const idleTimeout = time.Minute

// New returns a client for the socket at path. A client keeps its
// connections open for reuse: build one per socket and keep it, not one
// per call.
func New(path string) *Client {
	dialer := &net.Dialer{}

	return &Client{http: &http.Client{Transport: &http.Transport{
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return dialer.DialContext(ctx, "unix", path)
		},
		IdleConnTimeout: idleTimeout,
	}}}
}

// Close closes the connections the client keeps open for reuse; a
// client built for one call is closed after it.
func (c *Client) Close() {
	c.http.CloseIdleConnections()
}

// Put serves the volume of spec, or grows it to a larger virtual size,
// and returns the consumer's device path.
func (c *Client) Put(ctx context.Context, spec *supervisor.VolumeSpec) (string, error) {
	var out server.Volume

	err := c.call(ctx, http.MethodPut, "/v1/daemons/"+url.PathEscape(spec.Name), spec, &out)

	return out.DevicePath, err
}

// Standby asks for a standby device of spec, or gives up the image of a
// volume the pod serves, keeping the device (docs/shared-lun-qcow2.md
// 9.2). It returns the consumer's device path once no daemon of the pod
// has the image open.
func (c *Client) Standby(ctx context.Context, spec *supervisor.VolumeSpec) (string, error) {
	var out server.Volume

	err := c.call(ctx, http.MethodPut, "/v1/daemons/"+url.PathEscape(spec.Name)+"?standby=true", spec, &out)

	return out.DevicePath, err
}

// Stop tears the volume down in order: the image is flushed and closed.
// A volume the pod does not serve is not an error.
func (c *Client) Stop(ctx context.Context, name string) error {
	return c.call(ctx, http.MethodDelete, "/v1/daemons/"+url.PathEscape(name), nil, nil)
}

// Kill takes the image away at once (8.4).
func (c *Client) Kill(ctx context.Context, name string) error {
	return c.call(ctx, http.MethodDelete, "/v1/daemons/"+url.PathEscape(name)+"?kill=true", nil, nil)
}

// Refuse turns an armed standby device back to refusing: what waits on
// it fails (docs/shared-lun-qcow2.md 9.2).
func (c *Client) Refuse(ctx context.Context, name string) error {
	return c.call(ctx, http.MethodPost, "/v1/daemons/"+url.PathEscape(name)+"/refuse", nil, nil)
}

// Visibility returns whether the pod sees QEMU's locks and counts
// flushes.
func (c *Client) Visibility(ctx context.Context) (supervisor.Visibility, error) {
	var out supervisor.Visibility

	err := c.call(ctx, http.MethodGet, "/v1/visibility", nil, &out)

	return out, err
}

// List returns the volumes the pod serves.
func (c *Client) List(ctx context.Context) ([]supervisor.Status, error) {
	var out []supervisor.Status

	err := c.call(ctx, http.MethodGet, "/v1/daemons", nil, &out)

	return out, err
}

// Health reports whether the node can serve qcow2 volumes. A node that
// cannot is answered with a Health and an error.
func (c *Client) Health(ctx context.Context) (server.Health, error) {
	var out server.Health

	err := c.call(ctx, http.MethodGet, "/v1/health", nil, &out)

	return out, err
}

// HandOver asks the pod to give name to the supervisor of generation,
// which must be newer (5.6). It returns once the pod no longer serves
// the volume; one that never served it is no error.
func (c *Client) HandOver(ctx context.Context, name string, generation int64) error {
	return c.call(ctx, http.MethodPost,
		"/v1/handover/"+url.PathEscape(name)+"?generation="+strconv.FormatInt(generation, 10), nil, nil)
}

// Ready reports nil once the pod serves every volume it knows.
func (c *Client) Ready(ctx context.Context) error {
	return c.call(ctx, http.MethodGet, "/v1/ready", nil, nil)
}

// Live reports nil while the pod's supervisor does its work.
func (c *Client) Live(ctx context.Context) error {
	return c.call(ctx, http.MethodGet, "/v1/live", nil, nil)
}

// Changes waits until the pod's change counter differs from since and
// returns it (docs/shared-lun-qcow2.md 9.3). It also returns, with the
// same counter, after the server's bound.
func (c *Client) Changes(ctx context.Context, since uint64) (uint64, error) {
	var out server.Changes

	err := c.call(ctx, http.MethodGet, "/v1/changes?since="+strconv.FormatUint(since, 10), nil, &out)

	return out.Seq, err
}

// Format writes a qcow2 header for an image of virtualBytes on path.
func (c *Client) Format(ctx context.Context, path string, virtualBytes int64) error {
	return c.call(ctx, http.MethodPost, "/v1/images", server.Image{Path: path, VirtualBytes: virtualBytes}, nil)
}

// Allocation is how many bytes of the image's virtual range the image
// at path allocates itself, data and zero clusters alike.
func (c *Client) Allocation(ctx context.Context, path string) (int64, error) {
	var out server.Allocated

	err := c.call(ctx, http.MethodPost, "/v1/images/allocation", server.Image{Path: path}, &out)

	return out.Bytes, err
}

func (c *Client) call(ctx context.Context, method, path string, body, out any) error {
	var reader io.Reader

	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			return fmt.Errorf("qsd: encode %s %s: %w", method, path, err)
		}

		reader = bytes.NewReader(raw)
	}

	req, err := http.NewRequestWithContext(ctx, method, "http://qsd"+path, reader)
	if err != nil {
		return fmt.Errorf("qsd: %s %s: %w", method, path, err)
	}

	resp, err := c.http.Do(req)
	if err != nil {
		return fmt.Errorf("qsd: %s %s: %w", method, path, err)
	}

	defer func() { _ = resp.Body.Close() }()

	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return fmt.Errorf("qsd: read %s %s: %w", method, path, err)
	}

	if resp.StatusCode >= http.StatusBadRequest {
		var failure struct {
			Error string `json:"error"`
		}

		_ = json.Unmarshal(raw, &failure)

		// A health answer carries its body with the error.
		if out != nil {
			_ = json.Unmarshal(raw, out)
		}

		return &Error{Method: method, Path: path, Status: resp.StatusCode, Message: failure.Error}
	}

	if out == nil || resp.StatusCode == http.StatusNoContent {
		return nil
	}

	err = json.Unmarshal(raw, out)
	if err != nil {
		return fmt.Errorf("qsd: decode %s %s: %w", method, path, err)
	}

	return nil
}
