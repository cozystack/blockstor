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

// Package lagcache is a client for tests that answers reads like an
// informer cache that lags behind the API server, so a test can tell a
// direct read from a cached one (m2 of review r6).
package lagcache

import (
	"context"
	"reflect"
	"sync"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// Client answers Get from a snapshot taken by Freeze, until a write
// through it meets a conflict: an informer cache catches up eventually,
// and a writer that read the stale copy retries.
type Client struct {
	client.Client

	mu     sync.Mutex
	frozen map[client.ObjectKey]client.Object
}

// New wraps the client that stands for the API server.
func New(c client.Client) *Client {
	return &Client{Client: c, mu: sync.Mutex{}, frozen: map[client.ObjectKey]client.Object{}}
}

// Freeze keeps answering obj's key as it is now.
func (c *Client) Freeze(ctx context.Context, obj client.Object) error {
	key := client.ObjectKeyFromObject(obj)

	err := c.Client.Get(ctx, key, obj)
	if err != nil {
		return err //nolint:wrapcheck // a test helper
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	c.frozen[key] = obj.DeepCopyObject().(client.Object) //nolint:forcetypeassert // a copy of a client.Object

	return nil
}

// Thaw lets the cache catch up.
func (c *Client) Thaw() {
	c.mu.Lock()
	defer c.mu.Unlock()

	clear(c.frozen)
}

// Get implements client.Reader.
func (c *Client) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	c.mu.Lock()
	stale, ok := c.frozen[key]
	c.mu.Unlock()

	if !ok {
		return c.Client.Get(ctx, key, obj, opts...) //nolint:wrapcheck // a test helper
	}

	reflect.ValueOf(obj).Elem().Set(reflect.ValueOf(stale.DeepCopyObject()).Elem())

	return nil
}

// Update implements client.Writer.
func (c *Client) Update(ctx context.Context, obj client.Object, opts ...client.UpdateOption) error {
	return c.caught(c.Client.Update(ctx, obj, opts...))
}

// Status implements client.StatusClient.
func (c *Client) Status() client.SubResourceWriter {
	return &status{SubResourceWriter: c.Client.Status(), c: c}
}

// caught thaws on a conflict.
func (c *Client) caught(err error) error {
	if apierrors.IsConflict(err) {
		c.Thaw()
	}

	return err
}

type status struct {
	client.SubResourceWriter

	c *Client
}

func (s *status) Update(ctx context.Context, obj client.Object, opts ...client.SubResourceUpdateOption) error {
	return s.c.caught(s.SubResourceWriter.Update(ctx, obj, opts...))
}
