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

//nolint:tagliatelle // QAPI spells member names in kebab case, a few statistics in snake case.
package qmp

// keyNodeName is the QAPI member naming a node of the block graph.
const keyNodeName = "node-name"

// ExportMode is how block-export-del treats an export still in use.
type ExportMode string

// Export deletion modes.
const (
	ExportModeSafe ExportMode = "safe"
	ExportModeHard ExportMode = "hard"
)

// BlockExportInfo is one entry of query-block-exports.
type BlockExportInfo struct {
	Type         string `json:"type"`
	ID           string `json:"id"`
	NodeName     string `json:"node-name"`
	ShuttingDown bool   `json:"shutting-down"`
}

// ImageInfo is the part of a node's image information blockstor reads.
type ImageInfo struct {
	Filename    string `json:"filename"`
	Format      string `json:"format"`
	VirtualSize int64  `json:"virtual-size"`
	ActualSize  int64  `json:"actual-size,omitempty"`
}

// BlockNode is one entry of query-named-block-nodes.
type BlockNode struct {
	NodeName       string    `json:"node-name"`
	Driver         string    `json:"drv"`
	File           string    `json:"file"`
	ReadOnly       bool      `json:"ro"`
	WriteThreshold int64     `json:"write_threshold"`
	Image          ImageInfo `json:"image"`
}

// BlockStats is the part of query-blockstats blockstor reads.
type BlockStats struct {
	NodeName string `json:"node-name"`
	Stats    struct {
		WrHighestOffset int64 `json:"wr_highest_offset"`
		WrBytes         int64 `json:"wr_bytes"`
		RdBytes         int64 `json:"rd_bytes"`
	} `json:"stats"`
}

// WriteThresholdEvent is the data of BLOCK_WRITE_THRESHOLD. The
// threshold is disarmed when the event fires.
type WriteThresholdEvent struct {
	NodeName       string `json:"node-name"`
	AmountExceeded int64  `json:"amount-exceeded"`
	WriteThreshold int64  `json:"write-threshold"`
}

// HighestOffset is the end of the write that crossed the threshold.
func (e WriteThresholdEvent) HighestOffset() int64 {
	return e.WriteThreshold + e.AmountExceeded
}

// ExportDeletedEvent is the data of BLOCK_EXPORT_DELETED.
type ExportDeletedEvent struct {
	ID string `json:"id"`
}

// VDUSEExport is block-export-add for a vduse-blk export.
type VDUSEExport struct {
	Type         string `json:"type"`
	ID           string `json:"id"`
	NodeName     string `json:"node-name"`
	Name         string `json:"name"`
	Writable     bool   `json:"writable"`
	Writethrough bool   `json:"writethrough"`
	NumQueues    int    `json:"num-queues,omitempty"`
	QueueSize    int    `json:"queue-size,omitempty"`
}

// NBDExport is block-export-add for an NBD export on a running server.
type NBDExport struct {
	Type         string `json:"type"`
	ID           string `json:"id"`
	NodeName     string `json:"node-name"`
	Name         string `json:"name"`
	Writable     bool   `json:"writable"`
	Writethrough bool   `json:"writethrough"`
}
