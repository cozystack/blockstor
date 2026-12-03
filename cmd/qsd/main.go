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
// (docs/shared-lun-qcow2.md 5.2): it runs one qemu-storage-daemon per
// qcow2 volume the satellite of its node attached, owns the consumer's
// device-mapper device and the growth loop, and serves its state
// directory's recorded set again after its own restart. The satellite
// talks to it over a unix socket in that directory.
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
	"github.com/cozystack/blockstor/pkg/qsd/dm"
	"github.com/cozystack/blockstor/pkg/qsd/permit"
	"github.com/cozystack/blockstor/pkg/qsd/server"
	"github.com/cozystack/blockstor/pkg/qsd/supervisor"
	"github.com/cozystack/blockstor/pkg/qsd/vdpa"
	"github.com/cozystack/blockstor/pkg/storage"
	"github.com/cozystack/blockstor/pkg/version"
)

const (
	defaultStateDir = "/run/blockstor/qsd"
	stateDirMode    = 0o700
	// shutdownGrace bounds the quit of every daemon on SIGTERM; it is
	// below the pod's terminationGracePeriodSeconds of 60.
	shutdownGrace = 45 * time.Second
	apiGrace      = 5 * time.Second
)

func main() {
	stateDir := flag.String("state-dir", defaultStateDir, "state directory shared with the satellite (hostPath)")

	flag.Parse()

	logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	logger.Info("blockstor-qsd starting", "blockstor_version", version.Version, "state_dir", *stateDir)

	err := run(*stateDir, logger)
	if err != nil {
		logger.Error("blockstor-qsd stopped", "err", err)
		os.Exit(1)
	}
}

func run(stateDir string, logger *slog.Logger) error {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()

	err := os.MkdirAll(stateDir, stateDirMode)
	if err != nil {
		return fmt.Errorf("create %s: %w", stateDir, err)
	}

	exec := storage.RealExec{}
	bus := &vdpa.Bus{Exec: exec}
	layout := daemon.Layout{Root: stateDir}
	sup := &supervisor.Supervisor{
		Store:   supervisor.Store{Root: stateDir},
		Permits: permit.In(stateDir),
		Daemons: supervisor.ManagerDaemons{Manager: &daemon.Manager{
			Layout: layout, Launcher: daemon.ExecLauncher{}, Bus: bus,
		}},
		Host:   supervisor.SysHost{Bus: bus},
		DM:     &dm.DM{Exec: exec},
		Layout: layout,
		Log:    logger,
	}

	// The actors outlive the signal: Shutdown below quits the daemons.
	err = sup.Start(context.WithoutCancel(ctx))
	if err != nil {
		return fmt.Errorf("load the recorded volumes: %w", err)
	}

	api, err := serve(ctx, stateDir, sup, exec, logger, stop)
	if err != nil {
		return err
	}

	<-ctx.Done()

	apiCtx, cancelAPI := context.WithTimeout(context.WithoutCancel(ctx), apiGrace)
	defer cancelAPI()

	err = api.Shutdown(apiCtx)
	if err != nil {
		logger.Warn("stop the API", "err", err)
	}

	// The daemons are children of this process and end with the
	// container. A planned stop quits each of them, in parallel: what
	// was in flight is written and the image is closed cleanly, and the
	// kernel devices stay for the next pod to reattach (5.5).
	quitCtx, cancelQuit := context.WithTimeout(context.WithoutCancel(ctx), shutdownGrace)
	defer cancelQuit()

	sup.Shutdown(quitCtx)

	return nil
}

func serve(
	ctx context.Context, stateDir string, sup *supervisor.Supervisor, exec storage.Exec, logger *slog.Logger,
	stop context.CancelFunc,
) (*http.Server, error) {
	sock := filepath.Join(stateDir, server.SocketName)

	err := os.Remove(sock)
	if err != nil && !os.IsNotExist(err) {
		return nil, fmt.Errorf("remove the stale socket: %w", err)
	}

	listener, err := (&net.ListenConfig{}).Listen(ctx, "unix", sock)
	if err != nil {
		return nil, fmt.Errorf("listen on %s: %w", sock, err)
	}

	api := &http.Server{
		Handler: (&server.Server{
			Supervisor: sup, Images: server.QemuImg{Exec: exec}, Prober: server.HostProber{Exec: exec},
		}).Handler(),
		ReadHeaderTimeout: server.DefaultWait,
	}

	go func() {
		serveErr := api.Serve(listener)
		if serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			logger.Error("API stopped", "err", serveErr)
			stop()
		}
	}()

	return api, nil
}
