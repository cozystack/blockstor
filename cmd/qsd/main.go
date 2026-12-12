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
// talks to it over a unix socket in that directory. During a surge
// update of the DaemonSet the new pod takes the volumes over from the
// old one, one at a time (5.6).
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
	"strconv"
	"syscall"
	"time"

	"github.com/cozystack/blockstor/pkg/qsd/client"
	"github.com/cozystack/blockstor/pkg/qsd/daemon"
	"github.com/cozystack/blockstor/pkg/qsd/dm"
	"github.com/cozystack/blockstor/pkg/qsd/holders"
	"github.com/cozystack/blockstor/pkg/qsd/hostdev"
	"github.com/cozystack/blockstor/pkg/qsd/owner"
	"github.com/cozystack/blockstor/pkg/qsd/peers"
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
	probeTimeout  = 5 * time.Second

	// podUIDEnv names the pod (the downward API's metadata.uid): it
	// keeps the pod's generation across restarts of its container.
	podUIDEnv = "POD_UID"

	// testFaultsEnv must hold testFaultsAck for any test-only fault
	// flag to take effect: a flag alone, copied into a manifest by
	// mistake, stops the pod instead of breaking volumes.
	testFaultsEnv = "BLOCKSTOR_QSD_TEST_FAULTS"
	testFaultsAck = "i-break-volumes-on-purpose"
)

func main() {
	stateDir := flag.String("state-dir", defaultStateDir, "state directory shared with the satellite (hostPath)")
	probe := flag.String("probe", "",
		"check this pod's supervisor and exit: ready or live (for the readiness and liveness probes)")
	armAtStart := flag.Bool("arm-at-start", false,
		"arm every standby device when it is created, instead of when something other than a loop device holds it "+
			"(docs/shared-lun-qcow2.md 9.2, QN8): every reader then takes the image, the host's probes included")

	stallDrain := flag.String("test-only-stall-drain", "",
		"TEST ONLY, never in production: the drain daemon of this VDUSE device answers no request, "+
			"so that its removal cannot drain; takes effect only with "+testFaultsEnv+"="+testFaultsAck)

	flag.Parse()

	if *probe != "" {
		os.Exit(runProbe(*stateDir, *probe))
	}

	logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	logger.Info("blockstor-qsd starting", "blockstor_version", version.Version, "state_dir", *stateDir)

	err := checkTestFaults(*stallDrain, os.Getenv)
	if err != nil {
		logger.Error("refusing to start", "err", err)
		os.Exit(1)
	}

	if *stallDrain != "" {
		logger.Warn("TEST-ONLY FAULT: the drain daemon of this device answers no request", "device", *stallDrain)
	}

	// udev leaves the devices of qcow2 volumes alone (9.2, R1). Without
	// the rules a standby device is read on every uevent and hands the
	// image back and forth; the pod still runs, and says so loudly.
	err = hostdev.InstallUdevRules(hostdev.DefaultUdevRulesDir)
	if err != nil {
		logger.Error("udev reads the devices of qcow2 volumes: install the rules", "err", err)
	}

	err = run(*stateDir, *armAtStart, *stallDrain, logger)
	if err != nil {
		logger.Error("blockstor-qsd stopped", "err", err)
		os.Exit(1)
	}
}

// errUnacknowledgedFault: a test-only fault flag was given without
// testFaultsEnv set to testFaultsAck.
var errUnacknowledgedFault = errors.New("a test-only fault was asked for without " + testFaultsEnv + "=" + testFaultsAck)

// checkTestFaults refuses a test-only fault that the environment does not
// acknowledge.
func checkTestFaults(stallDrain string, getenv func(string) string) error {
	if stallDrain != "" && getenv(testFaultsEnv) != testFaultsAck {
		return errUnacknowledgedFault
	}

	return nil
}

func run(stateDir string, armAtStart bool, stallDrain string, logger *slog.Logger) error {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()

	pods := peers.In(stateDir)

	self, retired, err := join(ctx, stateDir, pods, logger)
	if err != nil {
		return err
	}

	exec := storage.RealExec{}
	// The kubelet's directory is mounted at its own path, for the
	// backing files of its loop devices (9.2).
	bus := &vdpa.Bus{Exec: exec}
	layout := daemon.Layout{Root: stateDir, TestStallDrain: stallDrain}
	sup := &supervisor.Supervisor{
		Store:   supervisor.Store{Root: stateDir},
		Permits: permit.In(stateDir),
		Daemons: supervisor.ManagerDaemons{Manager: &daemon.Manager{
			Layout: layout, Launcher: daemon.ExecLauncher{}, Bus: bus,
		}},
		Host:       supervisor.SysHost{Bus: bus},
		DM:         &dm.DM{Exec: exec},
		Layout:     layout,
		Log:        logger,
		Owners:     supervisor.OwnerDir(owner.In(stateDir)),
		Peers:      peers.Peers{Dir: pods, Self: self},
		Generation: self.Generation,
		Retired:    retired,
		OnRetire:   func() error { return pods.Retire(self.ID) },
		ArmAtStart: armAtStart,
		// The pod runs with hostPID: QEMU's locks are read from the
		// fdinfo of the host's processes (docs/shared-lun-qcow2.md 9.2).
		Locks: supervisor.ProcLocks{Proc: holders.Proc{Root: "/proc"}},
	}

	// The actors outlive the signal: Shutdown below quits the daemons.
	err = sup.Start(context.WithoutCancel(ctx))
	if err != nil {
		return fmt.Errorf("load the recorded volumes: %w", err)
	}

	api, err := serve(ctx, stateDir, pods.Socket(self.ID), !sup.Retired, sup, exec, logger, stop)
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

// join finds this pod's generation and whether it is retired: it handed
// volumes out before, or an older pod restarted while a newer one runs,
// which has or takes its volumes (5.6).
func join(ctx context.Context, stateDir string, pods peers.Dir, logger *slog.Logger) (peers.Self, bool, error) {
	err := os.MkdirAll(stateDir, stateDirMode)
	if err != nil {
		return peers.Self{}, false, fmt.Errorf("create %s: %w", stateDir, err)
	}

	self, err := pods.Join(podID())
	if err != nil {
		return peers.Self{}, false, fmt.Errorf("join the pods of the node: %w", err)
	}

	newer, err := pods.Newer(ctx, self)
	if err != nil {
		return peers.Self{}, false, fmt.Errorf("look for a newer pod: %w", err)
	}

	logger.Info("blockstor-qsd pod", "pod", self.ID, "generation", self.Generation,
		"retired", self.Retired, "newer_pod_runs", newer)

	return self, self.Retired || newer, nil
}

// serve listens on the pod's own socket, where its peers find it, and
// unless it is retired puts it under the satellite's name with one
// rename, so that the satellite's calls move to the newer pod at once.
func serve(
	ctx context.Context, stateDir, sock string, public bool, sup *supervisor.Supervisor, exec storage.Exec,
	logger *slog.Logger, stop context.CancelFunc,
) (*http.Server, error) {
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
		IdleTimeout:       apiIdleTimeout,
	}

	go func() {
		serveErr := api.Serve(listener)
		if serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			logger.Error("API stopped", "err", serveErr)
			stop()
		}
	}()

	if public {
		err = publish(sock, filepath.Join(stateDir, server.SocketName))
		if err != nil {
			_ = api.Close()

			return nil, err
		}
	}

	return api, nil
}

// apiIdleTimeout is how long the pod keeps a connection open that no
// request uses: a satellite that leaks its clients leaves nothing behind
// here past it.
const apiIdleTimeout = 2 * time.Minute

// publish makes sock reachable under name: a hard link to a temporary
// name, renamed over name, so that name never is missing.
func publish(sock, name string) error {
	tmp := name + ".new"

	err := os.Remove(tmp)
	if err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("remove %s: %w", tmp, err)
	}

	err = os.Link(sock, tmp)
	if err != nil {
		return fmt.Errorf("link %s: %w", sock, err)
	}

	err = os.Rename(tmp, name)
	if err != nil {
		return fmt.Errorf("publish %s: %w", name, err)
	}

	return nil
}

// podID is the pod's UID, or the process id outside a pod.
func podID() string {
	if id := os.Getenv(podUIDEnv); id != "" {
		return id
	}

	return "pid-" + strconv.Itoa(os.Getpid())
}

// runProbe asks this pod's own supervisor and returns the exit code of
// an exec probe.
func runProbe(stateDir, what string) int {
	ctx, cancel := context.WithTimeout(context.Background(), probeTimeout)
	defer cancel()

	cli := client.New(peers.In(stateDir).Socket(podID()))

	var err error

	switch what {
	case "ready":
		err = cli.Ready(ctx)
	case "live":
		err = cli.Live(ctx)
	default:
		err = fmt.Errorf("%w: %q", errUnknownProbe, what)
	}

	if err != nil {
		fmt.Fprintln(os.Stderr, err)

		return 1
	}

	return 0
}

var errUnknownProbe = errors.New("unknown probe")
