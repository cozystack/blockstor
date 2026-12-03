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

	"github.com/cozystack/blockstor/pkg/qsd/daemon"
	"github.com/cozystack/blockstor/pkg/qsd/server"
)

// ErrAPI is a call the pod answered with an error.
var ErrAPI = errors.New("qsd")

// Client calls the API on one socket.
type Client struct {
	http *http.Client
}

// New returns a client for the socket at path.
func New(path string) *Client {
	dialer := &net.Dialer{}

	return &Client{http: &http.Client{Transport: &http.Transport{
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return dialer.DialContext(ctx, "unix", path)
		},
	}}}
}

// Start runs the daemon of spec, or finds it running, and returns the
// host disk of its VDUSE device.
func (c *Client) Start(ctx context.Context, spec *daemon.Spec) (string, error) {
	var out server.Daemon

	err := c.call(ctx, http.MethodPut, "/v1/daemons/"+url.PathEscape(spec.Name), spec, &out)

	return out.Disk, err
}

// Stop stops the daemon of name in order: the image is flushed and
// closed. A daemon that does not run is not an error.
func (c *Client) Stop(ctx context.Context, name string) error {
	return c.call(ctx, http.MethodDelete, "/v1/daemons/"+url.PathEscape(name), nil, nil)
}

// Kill ends the daemon of name with SIGKILL (D23).
func (c *Client) Kill(ctx context.Context, name string) error {
	return c.call(ctx, http.MethodDelete, "/v1/daemons/"+url.PathEscape(name)+"?kill=true", nil, nil)
}

// Highest returns the highest offset written to the LV of name's daemon.
func (c *Client) Highest(ctx context.Context, name string) (int64, error) {
	var out server.Highest

	err := c.call(ctx, http.MethodGet, "/v1/daemons/"+url.PathEscape(name)+"/highest", nil, &out)

	return out.Bytes, err
}

// Resize grows the virtual size of name's image to size bytes.
func (c *Client) Resize(ctx context.Context, name string, size int64) error {
	return c.call(ctx, http.MethodPost, "/v1/daemons/"+url.PathEscape(name)+"/resize", server.Resize{Bytes: size}, nil)
}

// List returns the daemons the pod runs.
func (c *Client) List(ctx context.Context) ([]server.Daemon, error) {
	var out []server.Daemon

	err := c.call(ctx, http.MethodGet, "/v1/daemons", nil, &out)

	return out, err
}

// Format writes a qcow2 header for an image of virtualBytes on path.
func (c *Client) Format(ctx context.Context, path string, virtualBytes int64) error {
	return c.call(ctx, http.MethodPost, "/v1/images", server.Image{Path: path, VirtualBytes: virtualBytes}, nil)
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

	if resp.StatusCode >= http.StatusBadRequest {
		var failure struct {
			Error string `json:"error"`
		}

		_ = json.NewDecoder(resp.Body).Decode(&failure)

		return fmt.Errorf("%w: %s %s: %d %s", ErrAPI, method, path, resp.StatusCode, failure.Error)
	}

	if out == nil || resp.StatusCode == http.StatusNoContent {
		return nil
	}

	err = json.NewDecoder(resp.Body).Decode(out)
	if err != nil {
		return fmt.Errorf("qsd: decode %s %s: %w", method, path, err)
	}

	return nil
}
