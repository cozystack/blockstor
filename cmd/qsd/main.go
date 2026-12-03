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

// Command qsd is the supervisor of the blockstor-qsd DaemonSet
// (docs/shared-lun.md 7.1): it runs one qemu-storage-daemon per thin
// volume the satellite of its node attached, restarts one that died with
// the spec it was started from, and brings back every daemon of its
// state directory after its own restart. The satellite talks to it over
// a unix socket in that directory.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/cozystack/blockstor/pkg/qsd/daemon"
	"github.com/cozystack/blockstor/pkg/qsd/server"
	"github.com/cozystack/blockstor/pkg/qsd/supervisor"
	"github.com/cozystack/blockstor/pkg/qsd/vdpa"
	"github.com/cozystack/blockstor/pkg/storage"
	"github.com/cozystack/blockstor/pkg/version"
)

const (
	defaultStateDir = "/run/blockstor/qsd"
	defaultInterval = 5 * time.Second
	stateDirMode    = 0o700
	shutdownGrace   = 5 * time.Second
)

func main() {
	stateDir := flag.String("state-dir", defaultStateDir, "state directory shared with the satellite (hostPath)")
	interval := flag.Duration("interval", defaultInterval, "how often the supervisor converges the daemons")

	flag.Parse()

	logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	logger.Info("blockstor-qsd starting", "blockstor_version", version.Version, "state_dir", *stateDir)

	err := run(*stateDir, *interval, logger)
	if err != nil {
		logger.Error("blockstor-qsd stopped", "err", err)
		os.Exit(1)
	}
}

func run(stateDir string, interval time.Duration, logger *slog.Logger) error {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()

	err := os.MkdirAll(stateDir, stateDirMode)
	if err != nil {
		return fmt.Errorf("create %s: %w", stateDir, err)
	}

	exec := storage.RealExec{}
	bus := &vdpa.Bus{Exec: exec}
	source := server.DirSource{Root: stateDir}
	sup := &supervisor.Supervisor{
		Source: source,
		Driver: supervisor.ManagerDriver{Manager: &daemon.Manager{
			Layout: daemon.Layout{Root: stateDir}, Launcher: daemon.ExecLauncher{}, Bus: bus,
		}},
	}

	sock := filepath.Join(stateDir, server.SocketName)

	err = os.Remove(sock)
	if err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("remove the stale socket: %w", err)
	}

	listener, err := (&net.ListenConfig{}).Listen(ctx, "unix", sock)
	if err != nil {
		return fmt.Errorf("listen on %s: %w", sock, err)
	}

	api := &http.Server{
		Handler:           (&server.Server{Source: source, Supervisor: sup, Disks: bus, Images: server.QemuImg{Exec: exec}}).Handler(),
		ReadHeaderTimeout: server.DefaultWait,
	}

	go func() {
		serveErr := api.Serve(listener)
		if serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			logger.Error("API stopped", "err", serveErr)
			stop()
		}
	}()

	// The daemons outlive this process on purpose: a supervisor that
	// is restarted or upgraded must not stall the volumes (D18).
	sup.Run(ctx, interval, func(err error) { logger.Warn("supervisor pass", "err", err) })

	shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), shutdownGrace)
	defer cancel()

	err = api.Shutdown(shutdownCtx)
	if err != nil {
		return fmt.Errorf("stop the API: %w", err)
	}

	return nil
}
