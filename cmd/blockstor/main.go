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

// Command blockstor is the storage CLI.
//
// It speaks the Kubernetes API directly — the CRDs are the source of
// truth, so there is no control-plane hop between the operator and the
// data. Reading straight from the API also sidesteps the informer-cache
// lag the multi-replica REST apiserver has to retry around: this client
// sees its own writes.
//
// The grammar mirrors the client operators already use, long and short:
//
//	blockstor resource list          blockstor r l
//	blockstor storage-pool list      blockstor sp l
//	blockstor node list --nodes n1   blockstor n l -n n1
//
// Exit codes follow the same convention as the client it replaces: 0
// success, 2 a client-side rejection (unknown command or flag), 10 an
// API-level failure.
package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"

	ctrl "sigs.k8s.io/controller-runtime"
	ctrlclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/config"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"

	authenticationv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	authenticationv1client "k8s.io/client-go/kubernetes/typed/authentication/v1"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"

	crdv1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/store"
	storek8s "github.com/cozystack/blockstor/pkg/store/k8s"

	"github.com/cozystack/blockstor/internal/cli"
)

func main() {
	// The store logs when a scoped read falls back to reading everything. Only
	// a cluster whose CRD predates the selectable fields takes that branch,
	// and both uncached readers reach it there: this client, and the servers'
	// node-scoped reads, which go to the manager's API reader and are refused
	// on the wire by the same API server. What the servers do not reach is the
	// cache half of it, since they register the indexes.
	//
	// Without a root logger controller-runtime buffers the line, then after
	// thirty seconds promotes to a null sink and prints its own "SetLogger
	// was never called" stack trace into operator-facing stderr instead. So
	// set one: quiet at the default level, and BLOCKSTOR_DEBUG turns the
	// V(1) lines on for the operator who is asking why a large cluster
	// crawls.
	logOpts := zap.Options{
		Development: os.Getenv("BLOCKSTOR_DEBUG") != "",
		DestWriter:  os.Stderr,
	}
	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&logOpts)))

	// The native pool commands write the shared-space node property; its
	// namespace comes from the same variable the servers default to.
	err := apiv1.SetSharedSpaceTopologyNamespace(apiv1.SharedSpaceTopologyNamespaceDefault())
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}

	app := &cli.App{
		Out:      os.Stdout,
		Err:      os.Stderr,
		In:       os.Stdin,
		StoreFor: openStore,
		KubeFor:  openKube,
		WhoAmI:   whoAmI,
	}

	os.Exit(app.Run(context.Background(), os.Args[1:]))
}

// openStore builds the CRD-backed store from the ambient kubeconfig
// (KUBECONFIG, ~/.kube/config, or the in-cluster service account).
//
// The client is deliberately NOT cached: a cache would reintroduce the
// read-your-writes lag the apiserver has to defend against, and a CLI
// process that lists once has nothing to gain from an informer.
func openStore(ctx context.Context) (store.Store, error) {
	c, _, err := openKube(ctx)
	if err != nil {
		return nil, err
	}

	return storek8s.New(c), nil
}

// openKube builds the raw client plus the namespace the controller
// runs in, for the few commands that reach objects outside the CRD
// surface (the cluster passphrase lives in a Secret).
func openKube(ctx context.Context) (ctrlclient.Client, string, error) {
	cfg, err := restConfig(cli.KubeTargetFrom(ctx))
	if err != nil {
		return nil, "", fmt.Errorf("load kubeconfig: %w", err)
	}

	scheme := runtime.NewScheme()

	err = crdv1alpha1.AddToScheme(scheme)
	if err != nil {
		return nil, "", fmt.Errorf("register scheme: %w", err)
	}

	err = corev1.AddToScheme(scheme)
	if err != nil {
		return nil, "", fmt.Errorf("register core scheme: %w", err)
	}

	c, err := ctrlclient.New(cfg, ctrlclient.Options{Scheme: scheme})
	if err != nil {
		return nil, "", fmt.Errorf("connect to the Kubernetes API: %w", err)
	}

	return c, namespace(), nil
}

// whoAmI is the caller's username as the Kubernetes API authenticates
// it, as `kubectl auth whoami` tells it: the requester a request to
// declare a pool's storage lost names, which the admission policy
// blockstor-storage-lost checks against the writer
// (docs/storage-pool-lost.md 4.6).
func whoAmI(ctx context.Context) (string, error) {
	cfg, err := restConfig(cli.KubeTargetFrom(ctx))
	if err != nil {
		return "", fmt.Errorf("load kubeconfig: %w", err)
	}

	auth, err := authenticationv1client.NewForConfig(cfg)
	if err != nil {
		return "", fmt.Errorf("connect to the Kubernetes API: %w", err)
	}

	review, err := auth.SelfSubjectReviews().Create(ctx, &authenticationv1.SelfSubjectReview{}, metav1.CreateOptions{})
	if err != nil {
		return "", fmt.Errorf("create a SelfSubjectReview: %w", err)
	}

	if review.Status.UserInfo.Username == "" {
		return "", errNoUsername
	}

	return review.Status.UserInfo.Username, nil
}

// errNoUsername is returned when the API server names no user.
var errNoUsername = errors.New("the Kubernetes API named no user for these credentials")

// restConfig loads the cluster configuration. Without --kubeconfig or
// --context it is the ambient one, in-cluster fallback included. With
// either, it is that file or context and nothing else, so a workstation
// with several clusters configured reads the one the operator named.
func restConfig(target cli.KubeTarget) (*rest.Config, error) {
	if target == (cli.KubeTarget{}) {
		return config.GetConfig() //nolint:wrapcheck // the caller wraps it
	}

	rules := clientcmd.NewDefaultClientConfigLoadingRules()
	rules.ExplicitPath = target.Kubeconfig

	return clientcmd.NewNonInteractiveDeferredLoadingClientConfig( //nolint:wrapcheck // the caller wraps it
		rules, &clientcmd.ConfigOverrides{CurrentContext: target.Context}).ClientConfig()
}

// namespace resolves where the controller's own objects live — the
// cluster passphrase Secret, today.
//
// BLOCKSTOR_NAMESPACE wins wherever it is set, including inside a pod:
// an operator debugging from a shell in some unrelated pod, or running
// against a deployment that does not use the default namespace, needs
// to be able to say so and have it obeyed. The pod's own
// service-account namespace comes next, and the deployment default
// last.
func namespace() string {
	if ns := os.Getenv("BLOCKSTOR_NAMESPACE"); ns != "" {
		return ns
	}

	data, err := os.ReadFile(serviceAccountNamespaceFile)
	if err == nil && len(data) > 0 {
		return strings.TrimSpace(string(data))
	}

	return defaultNamespace
}

// serviceAccountNamespaceFile is where kubelet projects a pod's own
// namespace.
const serviceAccountNamespaceFile = "/var/run/secrets/kubernetes.io/serviceaccount/namespace"

// defaultNamespace matches the deployment manifests.
const defaultNamespace = "blockstor-system"
