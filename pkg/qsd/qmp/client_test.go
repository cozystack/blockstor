// SPDX-License-Identifier: Apache-2.0

package qmp_test

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/cozystack/blockstor/pkg/qsd/qmp"
	"github.com/cozystack/blockstor/pkg/qsd/qmp/qmptest"
)

func startServer(t *testing.T) (*qmptest.Server, string) {
	t.Helper()

	dir, err := qmptest.ShortTempDir()
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() { _ = os.RemoveAll(dir) })

	path := filepath.Join(dir, "q.sock")

	srv, err := qmptest.Listen(context.Background(), path)
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(srv.Close)

	return srv, path
}

func dial(t *testing.T, path string) *qmp.Client {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	cli, err := qmp.Dial(ctx, path)
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() { _ = cli.Close() })

	return cli
}

func TestDialNegotiatesCapabilities(t *testing.T) {
	srv, path := startServer(t)
	dial(t, path)

	got := srv.Commands()
	if len(got) != 1 || got[0] != "qmp_capabilities" {
		t.Fatalf("commands = %v, want [qmp_capabilities]", got)
	}
}

func TestDialRejectsNonQMP(t *testing.T) {
	srv, path := startServer(t)
	srv.BreakGreeting()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	_, err := qmp.Dial(ctx, path)
	if !errors.Is(err, qmp.ErrNoGreeting) {
		t.Fatalf("err = %v, want ErrNoGreeting", err)
	}
}

func TestDialMissingSocket(t *testing.T) {
	_, err := qmp.Dial(context.Background(), "/nonexistent/qmp.sock")
	if err == nil {
		t.Fatal("dial of a missing socket succeeded")
	}
}

func TestExecuteDecodesReturnAndError(t *testing.T) {
	srv, path := startServer(t)
	srv.Handle("query-block-exports", func(json.RawMessage) (any, *qmp.Error) {
		return []map[string]any{{"type": "vduse-blk", "id": "exp", "node-name": "fmt", "shutting-down": false}}, nil
	})
	srv.Handle("block_resize", func(json.RawMessage) (any, *qmp.Error) {
		return nil, &qmp.Error{Class: "GenericError", Desc: "Cannot shrink"}
	})

	cli := dial(t, path)
	ctx := context.Background()

	exports, err := cli.QueryBlockExports(ctx)
	if err != nil || len(exports) != 1 || exports[0].NodeName != "fmt" || exports[0].Type != "vduse-blk" {
		t.Fatalf("exports = %+v, err = %v", exports, err)
	}

	err = cli.BlockResize(ctx, "fmt", 1<<20)

	var qerr *qmp.Error
	if !errors.As(err, &qerr) || qerr.Class != "GenericError" {
		t.Fatalf("err = %v, want *qmp.Error GenericError", err)
	}
}

func TestCommandArguments(t *testing.T) {
	srv, path := startServer(t)
	cli := dial(t, path)
	ctx := context.Background()

	steps := []struct {
		run  func() error
		cmd  string
		args string
	}{
		{func() error { return cli.BlockResize(ctx, "fmt", 2<<30) }, "block_resize", `{"node-name":"fmt","size":2147483648}`},
		{func() error { return cli.SetWriteThreshold(ctx, "proto", 100) }, "block-set-write-threshold", `{"node-name":"proto","write-threshold":100}`},
		{func() error { return cli.BlockExportDel(ctx, "exp", qmp.ExportModeHard) }, "block-export-del", `{"id":"exp","mode":"hard"}`},
		{func() error { return cli.BlockdevDel(ctx, "nbd0") }, "blockdev-del", `{"node-name":"nbd0"}`},
		{
			func() error { return cli.NBDServerStart(ctx, "10.0.0.1:10809", "tls0") }, "nbd-server-start",
			`{"addr":{"data":{"host":"10.0.0.1","port":"10809"},"type":"inet"},"tls-creds":"tls0"}`,
		},
		{func() error { return cli.NBDServerStop(ctx) }, "nbd-server-stop", ``},
		{func() error {
			return cli.BlockExportAdd(ctx, qmp.VDUSEExport{
				Type: "vduse-blk", ID: "exp", NodeName: "fmt", Name: "v", Writable: true, Writethrough: true, NumQueues: 2,
			})
		}, "block-export-add", `{"type":"vduse-blk","id":"exp","node-name":"fmt","name":"v","writable":true,"writethrough":true,"num-queues":2}`},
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

func TestNBDServerStartRejectsBadAddress(t *testing.T) {
	_, path := startServer(t)
	cli := dial(t, path)

	if err := cli.NBDServerStart(context.Background(), "no-port", ""); err == nil {
		t.Fatal("address without port accepted")
	}

	if err := cli.NBDServerStart(context.Background(), "h:99999", ""); err == nil {
		t.Fatal("port out of range accepted")
	}
}

func TestEventsAreDelivered(t *testing.T) {
	srv, path := startServer(t)
	cli := dial(t, path)

	srv.Emit(qmp.EventBlockWriteThreshold, map[string]any{
		"node-name": "proto", "write-threshold": 104857600, "amount-exceeded": 393216,
	})

	select {
	case ev := <-cli.Events():
		var data qmp.WriteThresholdEvent
		if err := qmp.DecodeEvent(ev, &data); err != nil {
			t.Fatal(err)
		}

		if ev.Name != qmp.EventBlockWriteThreshold || data.NodeName != "proto" ||
			data.HighestOffset() != 104857600+393216 || ev.Time.IsZero() {
			t.Fatalf("event = %+v, data = %+v", ev, data)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no event")
	}
}

func TestEventOverflowIsCountedNotBlocking(t *testing.T) {
	srv, path := startServer(t)
	srv.Handle("query-block-exports", func(json.RawMessage) (any, *qmp.Error) { return []any{}, nil })
	cli := dial(t, path)

	for range 100 {
		srv.Emit(qmp.EventShutdown, map[string]any{"guest": false})
	}

	// A command still completes while nobody reads events.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if _, err := cli.QueryBlockExports(ctx); err != nil {
		t.Fatal(err)
	}

	if cli.Dropped() != 100-64 {
		t.Fatalf("dropped = %d, want 36", cli.Dropped())
	}
}

func TestContextTimeout(t *testing.T) {
	srv, path := startServer(t)
	block := make(chan struct{})

	t.Cleanup(func() { close(block) })

	srv.Handle("query-block-exports", func(json.RawMessage) (any, *qmp.Error) {
		<-block

		return nil, nil
	})

	cli := dial(t, path)

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	_, err := cli.QueryBlockExports(ctx)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want deadline exceeded", err)
	}
}

func TestDisconnectFailsPendingAndLaterCommands(t *testing.T) {
	srv, path := startServer(t)
	srv.Handle("query-block-exports", func(json.RawMessage) (any, *qmp.Error) {
		srv.Close()

		return nil, nil
	})

	cli := dial(t, path)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	_, err := cli.QueryBlockExports(ctx)
	if err != nil && !errors.Is(err, qmp.ErrClosed) {
		t.Fatalf("err = %v, want nil or ErrClosed", err)
	}

	<-cli.Done()

	if _, ok := <-cli.Events(); ok {
		t.Fatal("events channel still open after disconnect")
	}

	if !errors.Is(cli.Err(), qmp.ErrClosed) {
		t.Fatalf("Err() = %v", cli.Err())
	}

	if _, err := cli.QueryBlockExports(ctx); !errors.Is(err, qmp.ErrClosed) {
		t.Fatalf("err after disconnect = %v, want ErrClosed", err)
	}
}

func TestQuitTreatsHangupAsSuccess(t *testing.T) {
	srv, path := startServer(t)
	srv.Handle("quit", func(json.RawMessage) (any, *qmp.Error) {
		srv.Close() // the daemon exits before replying

		return nil, nil
	})

	cli := dial(t, path)

	if err := cli.Quit(context.Background()); err != nil {
		t.Fatalf("quit: %v", err)
	}
}

func TestQueryDecoders(t *testing.T) {
	srv, path := startServer(t)
	srv.Handle("query-named-block-nodes", func(json.RawMessage) (any, *qmp.Error) {
		return []map[string]any{{
			"node-name": "fmt", "drv": "qcow2", "file": "/dev/vg/lv", "ro": false, "write_threshold": 0,
			"image": map[string]any{"filename": "/dev/vg/lv", "format": "qcow2", "virtual-size": 1 << 30},
		}}, nil
	})
	srv.Handle("query-blockstats", func(json.RawMessage) (any, *qmp.Error) {
		return []map[string]any{{"node-name": "proto", "stats": map[string]any{"wr_highest_offset": 4096}}}, nil
	})

	cli := dial(t, path)
	ctx := context.Background()

	nodes, err := cli.QueryNamedBlockNodes(ctx)
	if err != nil || len(nodes) != 1 || nodes[0].Image.VirtualSize != 1<<30 || nodes[0].Driver != "qcow2" {
		t.Fatalf("nodes = %+v, err = %v", nodes, err)
	}

	stats, err := cli.QueryNodeStats(ctx)
	if err != nil || len(stats) != 1 || stats[0].Stats.WrHighestOffset != 4096 {
		t.Fatalf("stats = %+v, err = %v", stats, err)
	}

	calls := srv.Calls()
	if string(calls[len(calls)-1].Args) != `{"query-nodes":true}` {
		t.Fatalf("query-blockstats args = %s", calls[len(calls)-1].Args)
	}
}
