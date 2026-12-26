// SPDX-License-Identifier: Apache-2.0

// Command csi runs the blockstor native CSI controller or node service.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	csipb "github.com/container-storage-interface/spec/lib/go/csi"
	"golang.org/x/sys/unix"
	"google.golang.org/grpc"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/config"

	blockstor "github.com/cozystack/blockstor/api/v1alpha1"
	csidriver "github.com/cozystack/blockstor/internal/csi"
	"github.com/cozystack/blockstor/pkg/version"
)

type options struct {
	mode        string
	socket      string
	nodeName    string
	kubeletRoot string
	stateDir    string
}

const privateFile = 0o600

var (
	errInvalidOptions = errors.New("invalid CSI options")
	errSocketOccupied = errors.New("CSI socket path is occupied by a non-socket")
	errSocketInUse    = errors.New("CSI socket already has a listener")
)

func main() {
	var opts options

	flag.StringVar(&opts.mode, "mode", "", "CSI service to run, controller or node")
	flag.StringVar(&opts.socket, "socket", "/csi/csi.sock", "Unix socket to serve CSI on")
	flag.StringVar(&opts.nodeName, "node-name", "", "Kubernetes node name for node mode")
	flag.StringVar(&opts.kubeletRoot, "kubelet-root", "/var/lib/kubelet", "kubelet root path in node mode")
	flag.StringVar(&opts.stateDir, "state-dir", "/csi/state", "directory for node publish records")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := serve(ctx, &opts)

	stop()

	if err != nil {
		slog.Error("CSI service exited", "error", err)
		os.Exit(1)
	}
}

func serve(ctx context.Context, opts *options) error {
	server, err := newServer(opts)
	if err != nil {
		return err
	}

	listener, lock, err := listen(ctx, opts.socket)
	if err != nil {
		return err
	}
	defer lock.Close()
	defer listener.Close()

	stop := context.AfterFunc(ctx, server.Stop)
	defer stop()

	slog.Info("serving CSI", "mode", opts.mode, "socket", opts.socket)

	err = server.Serve(listener)
	if err != nil && !errors.Is(err, grpc.ErrServerStopped) {
		return fmt.Errorf("serve CSI socket: %w", err)
	}

	return nil
}

func newServer(opts *options) (*grpc.Server, error) {
	scheme := runtime.NewScheme()

	err := blockstor.AddToScheme(scheme)
	if err != nil {
		return nil, fmt.Errorf("register blockstor types: %w", err)
	}

	cfg, err := config.GetConfig()
	if err != nil {
		return nil, fmt.Errorf("read Kubernetes configuration: %w", err)
	}

	kube, err := client.New(cfg, client.Options{Scheme: scheme})
	if err != nil {
		return nil, fmt.Errorf("create Kubernetes client: %w", err)
	}

	server := grpc.NewServer()
	csipb.RegisterIdentityServer(server, csidriver.Identity{Version: version.Version})

	switch opts.mode {
	case "controller":
		csipb.RegisterControllerServer(server, &csidriver.Controller{Client: kube})
	case "node":
		if opts.nodeName == "" {
			return nil, fmt.Errorf("%w: node mode requires --node-name", errInvalidOptions)
		}

		node, err := csidriver.NewNode(kube, opts.nodeName, opts.kubeletRoot, opts.stateDir)
		if err != nil {
			return nil, fmt.Errorf("create CSI node service: %w", err)
		}

		csipb.RegisterNodeServer(server, node)
	default:
		return nil, fmt.Errorf("%w: --mode must be controller or node", errInvalidOptions)
	}

	return server, nil
}

func listen(ctx context.Context, socket string) (*net.UnixListener, *os.File, error) {
	if !filepath.IsAbs(socket) {
		return nil, nil, fmt.Errorf("%w: CSI socket path must be absolute", errInvalidOptions)
	}

	lock, err := os.OpenFile(socket+".lock", os.O_CREATE|os.O_RDWR, privateFile)
	if err != nil {
		return nil, nil, fmt.Errorf("open CSI socket lock: %w", err)
	}

	listener, err := listenLocked(ctx, socket, lock)
	if err != nil {
		_ = lock.Close()

		return nil, nil, err
	}

	return listener, lock, nil
}

func listenLocked(ctx context.Context, socket string, lock *os.File) (*net.UnixListener, error) {
	err := unix.Flock(int(lock.Fd()), unix.LOCK_EX|unix.LOCK_NB) //nolint:gosec // the descriptor is a valid Linux int
	if err != nil {
		return nil, fmt.Errorf("lock CSI socket: %w", err)
	}

	err = removeStaleSocket(ctx, socket)
	if err != nil {
		return nil, err
	}

	listener, err := net.ListenUnix("unix", &net.UnixAddr{Name: socket, Net: "unix"})
	if err != nil {
		return nil, fmt.Errorf("listen on CSI socket: %w", err)
	}

	return listener, nil
}

func removeStaleSocket(ctx context.Context, socket string) error {
	info, err := os.Lstat(socket)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}

	if err != nil {
		return fmt.Errorf("inspect CSI socket: %w", err)
	}

	if info.Mode()&os.ModeSocket == 0 {
		return errSocketOccupied
	}

	dialer := net.Dialer{Timeout: time.Second}

	conn, err := dialer.DialContext(ctx, "unix", socket)
	if err == nil {
		_ = conn.Close()

		return errSocketInUse
	}

	if !errors.Is(err, syscall.ECONNREFUSED) {
		return fmt.Errorf("check whether the CSI socket is active: %w", err)
	}

	err = os.Remove(socket)
	if err != nil {
		return fmt.Errorf("remove stale CSI socket: %w", err)
	}

	return nil
}
