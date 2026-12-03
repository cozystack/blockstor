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
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/url"
	"time"

	"github.com/cockroachdb/errors"

	"github.com/cozystack/blockstor/pkg/clonetransform"
)

// TransformPath is where the REST server delivers the keys of a clone
// transform to the satellite that copies (docs/clone-transform.md):
// `PUT <TransformPath>/<target definition>/<job>` with clonetransform.Keys
// as JSON. Only this
// mutual-TLS listener serves it, so the keys travel encrypted between two
// holders of the stream certificate, and they are kept in memory only.
const TransformPath = "/v1/satellite/clone-transform"

// maxTransformBody bounds the keys request: two keys of at most
// clonetransform.MaxKeyBytes, base64-encoded, with room for the JSON.
const maxTransformBody = 4 * clonetransform.MaxKeyBytes

// transformTimeout bounds a key delivery.
const transformTimeout = 30 * time.Second

// ErrTransformRefused is a satellite that did not take the keys.
var ErrTransformRefused = errors.New("the satellite refused the clone transform keys")

func (s *Server) handleTransformKeys(w http.ResponseWriter, r *http.Request) {
	if !peerIs(r.TLS, APIServerClientName) {
		http.Error(w, "clone transform keys are taken from the apiserver's stream certificate only", http.StatusForbidden)

		return
	}

	target, job := r.PathValue("target"), r.PathValue("job")
	if target == "" || job == "" {
		http.Error(w, "no job", http.StatusBadRequest)

		return
	}

	var keys clonetransform.Keys

	dec := json.NewDecoder(io.LimitReader(r.Body, maxTransformBody))
	dec.DisallowUnknownFields()

	err := dec.Decode(&keys)
	if err != nil || (len(keys.Source) == 0 && len(keys.Target) == 0) ||
		len(keys.Source) > clonetransform.MaxKeyBytes || len(keys.Target) > clonetransform.MaxKeyBytes {
		keys.Clear()
		// The decoder's message is not echoed: it could quote the body.
		http.Error(w, "malformed clone transform keys", http.StatusBadRequest)

		return
	}

	s.vault.Put(target, job, keys)
	keys.Clear()

	w.WriteHeader(http.StatusNoContent)
}

// PushTransformKeys delivers the keys of job, a transform into the
// definition target, to the satellite at peerAddr (host:port), over the
// stream's mutual TLS.
func (c *Client) PushTransformKeys(ctx context.Context, peerAddr, target, job string, keys clonetransform.Keys) error {
	if c == nil || !c.files.Configured() {
		return ErrStreamDisabled
	}

	tlsConfig, err := c.files.clientConfig()
	if err != nil {
		return errors.Wrap(err, "clone transform keys")
	}

	body, err := json.Marshal(keys)
	if err != nil {
		return errors.Wrap(err, "encode the clone transform keys")
	}

	defer clear(body)

	ctx, cancel := context.WithTimeout(ctx, transformTimeout)
	defer cancel()

	httpClient := &http.Client{Transport: &http.Transport{
		TLSClientConfig:     tlsConfig,
		DisableKeepAlives:   true,
		DialContext:         (&net.Dialer{Timeout: dialTimeout}).DialContext,
		TLSHandshakeTimeout: tlsHandshakeTimeout,
	}}

	endpoint := url.URL{Scheme: "https", Host: peerAddr, Path: TransformPath + "/" + url.PathEscape(target) + "/" + url.PathEscape(job)}

	req, err := http.NewRequestWithContext(ctx, http.MethodPut, endpoint.String(), bytes.NewReader(body))
	if err != nil {
		return errors.Wrap(err, "build the clone transform request")
	}

	req.Header.Set("Content-Type", "application/json")

	resp, err := httpClient.Do(req)
	if err != nil {
		return errors.Wrapf(err, "PUT %s", endpoint.String())
	}

	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusNoContent {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 512))

		return errors.Wrapf(ErrTransformRefused, "%s answered %d: %s", peerAddr, resp.StatusCode, bytes.TrimSpace(msg))
	}

	return nil
}
