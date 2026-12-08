// SPDX-License-Identifier: Apache-2.0

package qmp_test

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/cozystack/blockstor/pkg/qsd/qmp"
)

func TestJobCommandArguments(t *testing.T) {
	srv, path := startServer(t)
	cli := dial(t, path)
	ctx := context.Background()

	steps := []struct {
		run  func() error
		cmd  string
		args string
	}{
		{func() error {
			return cli.BlockStream(ctx, &qmp.StreamJob{JobID: "merge", Device: "fmt", BaseNode: "fmt-1", OnError: qmp.OnErrorStop})
		}, "block-stream", `{"job-id":"merge","device":"fmt","base-node":"fmt-1","on-error":"stop","auto-dismiss":false}`},
		{func() error {
			return cli.BlockCommit(ctx, &qmp.CommitJob{
				JobID: "merge", Device: "fmt", TopNode: "fmt-2", BaseNode: "fmt-1", OnError: qmp.OnErrorStop,
			})
		}, "block-commit", `{"job-id":"merge","device":"fmt","top-node":"fmt-2","base-node":"fmt-1","on-error":"stop","auto-dismiss":false}`},
		{func() error { return cli.BlockJobPause(ctx, "merge") }, "block-job-pause", `{"device":"merge"}`},
		{func() error { return cli.BlockJobResume(ctx, "merge") }, "block-job-resume", `{"device":"merge"}`},
		{func() error { return cli.BlockJobCancel(ctx, "merge") }, "block-job-cancel", `{"device":"merge","force":true}`},
		{func() error { return cli.BlockJobDismiss(ctx, "merge") }, "block-job-dismiss", `{"id":"merge"}`},
		{func() error {
			return cli.BlockdevReopen(ctx, []map[string]any{
				{"driver": "host_device", "node-name": "proto-1", "filename": "/dev/vg/a", "read-only": false},
				{"driver": "qcow2", "node-name": "fmt-1", "file": "proto-1", "backing": nil, "read-only": false},
			})
		}, "blockdev-reopen", `{"options":[{"driver":"host_device","filename":"/dev/vg/a","node-name":"proto-1","read-only":false},` +
			`{"backing":null,"driver":"qcow2","file":"proto-1","node-name":"fmt-1","read-only":false}]}`},
	}

	for _, step := range steps {
		if err := step.run(); err != nil {
			t.Fatalf("%s: %v", step.cmd, err)
		}

		calls := srv.Calls()
		last := calls[len(calls)-1]

		if last.Command != step.cmd || string(last.Args) != step.args {
			t.Fatalf("sent %s %s, want %s %s", last.Command, last.Args, step.cmd, step.args)
		}
	}
}

func TestQueryBlockJobs(t *testing.T) {
	srv, path := startServer(t)
	srv.Handle("query-block-jobs", func(json.RawMessage) (any, *qmp.Error) {
		return []map[string]any{{
			"type": "commit", "device": "merge", "status": "concluded", "len": 100, "offset": 100,
			"busy": false, "paused": false, "ready": false, "io-status": "ok", "error": "Permission denied",
		}}, nil
	})

	jobs, err := dial(t, path).QueryBlockJobs(context.Background())
	if err != nil || len(jobs) != 1 || jobs[0].Status != qmp.JobConcluded || jobs[0].Error != "Permission denied" ||
		jobs[0].Device != "merge" || jobs[0].Len != 100 {
		t.Fatalf("jobs = %+v, err = %v", jobs, err)
	}
}
