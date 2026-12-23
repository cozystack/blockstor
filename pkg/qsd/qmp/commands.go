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

package qmp

import (
	"context"
	"encoding/json"

	"github.com/cockroachdb/errors"
)

// QueryBlockExports lists the exports of the daemon.
func (c *Client) QueryBlockExports(ctx context.Context) ([]BlockExportInfo, error) {
	var out []BlockExportInfo

	err := c.Execute(ctx, "query-block-exports", nil, &out)

	return out, err
}

// QueryNamedBlockNodes lists the nodes of the block graph. It asks for
// the full entries: a flat one reports a backing depth of 0 whatever the
// node's chain is.
func (c *Client) QueryNamedBlockNodes(ctx context.Context) ([]BlockNode, error) {
	var out []BlockNode

	err := c.Execute(ctx, "query-named-block-nodes", nil, &out)

	return out, err
}

// QueryNodeStats returns the statistics of every named node, which
// carry the highest offset written so far.
func (c *Client) QueryNodeStats(ctx context.Context) ([]BlockStats, error) {
	var out []BlockStats

	err := c.Execute(ctx, "query-blockstats", map[string]any{"query-nodes": true}, &out)

	return out, err
}

// BlockResize sets the virtual size of node to size bytes.
func (c *Client) BlockResize(ctx context.Context, node string, size int64) error {
	return c.Execute(ctx, "block_resize", map[string]any{keyNodeName: node, "size": size}, nil)
}

// SetWriteThreshold arms BLOCK_WRITE_THRESHOLD on node at threshold
// bytes. Zero disarms it.
func (c *Client) SetWriteThreshold(ctx context.Context, node string, threshold int64) error {
	return c.Execute(ctx, "block-set-write-threshold",
		map[string]any{keyNodeName: node, "write-threshold": threshold}, nil)
}

// BlockExportAdd adds an export; opts is VDUSEExport, NBDExport or any
// other value that marshals to BlockExportOptions.
func (c *Client) BlockExportAdd(ctx context.Context, opts any) error {
	return c.Execute(ctx, "block-export-add", opts, nil)
}

// BlockExportDel asks for the deletion of an export. Deletion completes
// asynchronously, with BLOCK_EXPORT_DELETED.
func (c *Client) BlockExportDel(ctx context.Context, id string, mode ExportMode) error {
	return c.Execute(ctx, "block-export-del", map[string]any{keyID: id, "mode": mode}, nil)
}

// BlockdevAdd adds a node; opts marshals to BlockdevOptions.
func (c *Client) BlockdevAdd(ctx context.Context, opts any) error {
	return c.Execute(ctx, "blockdev-add", opts, nil)
}

// BlockdevSnapshot puts overlay over node: every parent of node, the
// export included, moves to overlay, whose backing becomes node, and
// node is reopened read-only (docs/shared-lun-snapshots.md 5.2). QEMU
// ignores a failure of that reopen, so the caller reads the graph back.
func (c *Client) BlockdevSnapshot(ctx context.Context, node, overlay string) error {
	return c.Execute(ctx, "blockdev-snapshot", map[string]any{"node": node, "overlay": overlay}, nil)
}

// BlockdevReopen reopens the nodes named in options, each with its
// complete options as at blockdev-add: an option left out goes back to
// its default, a qcow2 node's backing included. The reopen of all of
// them is one transaction: when it fails, none changed.
func (c *Client) BlockdevReopen(ctx context.Context, options []map[string]any) error {
	return c.Execute(ctx, "blockdev-reopen", map[string]any{"options": options}, nil)
}

// BlockdevDel removes a node nothing uses any more.
func (c *Client) BlockdevDel(ctx context.Context, node string) error {
	return c.Execute(ctx, "blockdev-del", map[string]any{keyNodeName: node}, nil)
}

// Quit asks the daemon to exit. The daemon may close the connection
// before its reply arrives; that counts as success.
func (c *Client) Quit(ctx context.Context) error {
	err := c.Execute(ctx, "quit", nil, nil)
	if err != nil && errors.Is(err, ErrClosed) {
		return nil
	}

	return err
}

// DecodeEvent unmarshals the data of ev into out.
func DecodeEvent(ev Event, out any) error {
	err := json.Unmarshal(ev.Data, out)
	if err != nil {
		return errors.Wrapf(err, "qmp: decode %s", ev.Name)
	}

	return nil
}
