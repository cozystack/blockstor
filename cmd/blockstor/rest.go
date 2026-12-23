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

package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	corev1client "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/client-go/tools/portforward"
	"k8s.io/client-go/transport/spdy"

	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"
	"github.com/cozystack/blockstor/pkg/clienttls"

	"github.com/cozystack/blockstor/internal/cli"
)

// The apiserver Deployment as the manifests define it
// (stand/blockstor-apiserver-deploy.yaml; rest_test.go pins them): its
// pods carry apiServerPodSelector and serve plain HTTP on loopback port
// apiServerDebugPort, which only a port-forward reaches.
const (
	apiServerPodSelector = "app=blockstor-apiserver"
	apiServerDebugPort   = 3370
	apiServerTLSPort     = 3371
)

const (
	schemeHTTP  = "http"
	schemeHTTPS = "https"
)

// restTimeout bounds one REST call. sp lost waits up to 30 seconds for
// the satellites' probes before it answers.
const restTimeout = 2 * time.Minute

// portForwardTimeout bounds setting up the port-forward.
const portForwardTimeout = 30 * time.Second

var (
	errNoAPIServerPod     = errors.New("no ready blockstor-apiserver pod")
	errAPIServerAmbiguous = errors.New("more than one blockstor installation")
	errPartialCerts       = errors.New("--certfile, --keyfile and --cafile go together")
	errNoForwardedPort    = errors.New("the port-forward reported no local port")
)

// openREST reaches the REST apiserver: through --controllers (or
// LS_CONTROLLERS) as the linstor client does, else through a
// port-forward to an apiserver pod with the kubeconfig.
func openREST(ctx context.Context, target cli.RESTTarget) (cli.RESTCaller, error) {
	controllers := target.Controllers
	if controllers == "" {
		controllers = os.Getenv("LS_CONTROLLERS")
	}

	if controllers != "" {
		return controllerCaller(target, controllers)
	}

	return portForwardCaller(ctx, cli.KubeTargetFrom(ctx))
}

// httpCaller sends requests to base.
type httpCaller struct {
	base   string
	client *http.Client
	hint   string
	stop   func()
}

func (c *httpCaller) Do(ctx context.Context, method, path string, body []byte) (int, []byte, error) {
	var payload io.Reader = http.NoBody
	if body != nil {
		payload = bytes.NewReader(body)
	}

	req, err := http.NewRequestWithContext(ctx, method, c.base+path, payload)
	if err != nil {
		return 0, nil, fmt.Errorf("build request: %w", err)
	}

	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}

	if c.hint != "" {
		req.Header.Set(apiv1.HeaderRequesterHint, c.hint)
	}

	resp, err := c.client.Do(req)
	if err != nil {
		return 0, nil, fmt.Errorf("%s %s: %w", method, path, err)
	}

	defer func() { _ = resp.Body.Close() }()

	answer, err := io.ReadAll(resp.Body)
	if err != nil {
		return 0, nil, fmt.Errorf("read the answer: %w", err)
	}

	return resp.StatusCode, answer, nil
}

func (c *httpCaller) Close() error {
	if c.stop != nil {
		c.stop()
	}

	return nil
}

// controllerCaller calls the first of the comma-separated controllers,
// with the client certificate of the flags or of LS_USER_CERTIFICATE,
// LS_USER_KEY and LS_ROOT_CA.
func controllerCaller(target cli.RESTTarget, controllers string) (*httpCaller, error) {
	certs := clienttls.Config{CertFile: target.CertFile, KeyFile: target.KeyFile, CAFile: target.CAFile}

	switch {
	case certs.CertFile != "" && certs.KeyFile != "" && certs.CAFile != "":
	case certs.CertFile != "" || certs.KeyFile != "" || certs.CAFile != "":
		return nil, errPartialCerts
	default:
		certs, _ = clienttls.FromEnv()
	}

	withCerts := certs.CertFile != ""

	base, err := controllerURL(strings.TrimSpace(strings.Split(controllers, ",")[0]), withCerts)
	if err != nil {
		return nil, err
	}

	client := &http.Client{Timeout: restTimeout}

	if withCerts {
		tlsCfg, err := certs.TLSConfig("")
		if err != nil {
			return nil, fmt.Errorf("client certificate: %w", err)
		}

		client.Transport = &http.Transport{TLSClientConfig: tlsCfg, Proxy: http.ProxyFromEnvironment}
	}

	return &httpCaller{base: base, client: client}, nil
}

// controllerURL reads a controller as the linstor client does: a URL, a
// linstor:// or linstor+ssl:// one, or a bare host with an optional port,
// HTTPS when there is a client certificate.
func controllerURL(controller string, withCerts bool) (string, error) {
	scheme, port := schemeHTTP, apiServerDebugPort
	if withCerts {
		scheme, port = schemeHTTPS, apiServerTLSPort
	}

	hostPort, found := strings.CutPrefix(controller, "linstor+ssl://")
	if found {
		scheme, port = schemeHTTPS, apiServerTLSPort
	} else if hostPort, found = strings.CutPrefix(controller, "linstor://"); found {
		scheme, port = schemeHTTP, apiServerDebugPort
	} else if strings.Contains(controller, "://") {
		parsed, err := url.Parse(controller)
		if err != nil {
			return "", fmt.Errorf("--controllers %q: %w", controller, err)
		}

		return strings.TrimRight(parsed.String(), "/"), nil
	}

	hostPort = strings.TrimRight(hostPort, "/")

	_, _, err := net.SplitHostPort(hostPort)
	if err != nil {
		hostPort = net.JoinHostPort(hostPort, strconv.Itoa(port))
	}

	return scheme + "://" + hostPort, nil
}

// portForwardCaller forwards a local port to the debug port of a ready
// apiserver pod and calls through it. The call names the kubeconfig user
// as a hint the apiserver records as unverified; the kube-apiserver's
// audit log of the port-forward holds the identity.
func portForwardCaller(ctx context.Context, target cli.KubeTarget) (*httpCaller, error) {
	cfg, err := restConfig(target)
	if err != nil {
		return nil, fmt.Errorf("load kubeconfig: %w", err)
	}

	core, err := corev1client.NewForConfig(cfg)
	if err != nil {
		return nil, fmt.Errorf("connect to the Kubernetes API: %w", err)
	}

	namespaceName, pod, err := findAPIServerPod(ctx, core)
	if err != nil {
		return nil, err
	}

	local, stop, err := forward(ctx, cfg, namespaceName, pod)
	if err != nil {
		return nil, err
	}

	return &httpCaller{
		base:   "http://" + net.JoinHostPort("127.0.0.1", strconv.Itoa(int(local))),
		client: &http.Client{Timeout: restTimeout},
		hint:   "kube port-forward to " + namespaceName + "/" + pod + ", kubeconfig user " + strconv.Quote(kubeconfigUser(target)),
		stop:   stop,
	}, nil
}

// findAPIServerPod finds a ready apiserver pod and its namespace. When
// BLOCKSTOR_NAMESPACE is set, only that namespace is looked at. Otherwise
// the pods of the label are listed in every namespace, since blockstor
// runs in blockstor-system on its own manifests and in cozy-linstor on
// cozystack, and the other commands, which read cluster-scoped objects,
// need no namespace either. A pod in the namespace the CLI would use
// otherwise (its own pod's, or blockstor-system) is preferred; ready
// pods in several other namespaces are refused as ambiguous. When the
// kubeconfig user may not list pods across namespaces, that namespace is
// looked at alone.
func findAPIServerPod(ctx context.Context, core corev1client.PodsGetter) (string, string, error) {
	hint := namespace()

	if os.Getenv("BLOCKSTOR_NAMESPACE") != "" {
		return readyAPIServerPod(ctx, core, hint)
	}

	pods, err := core.Pods(metav1.NamespaceAll).List(ctx, metav1.ListOptions{LabelSelector: apiServerPodSelector})
	if apierrors.IsForbidden(err) {
		return readyAPIServerPod(ctx, core, hint)
	}

	if err != nil {
		return "", "", fmt.Errorf("list the apiserver pods: %w", err)
	}

	byNamespace := map[string]string{}

	for i := range pods.Items {
		pod := &pods.Items[i]
		if _, seen := byNamespace[pod.Namespace]; !seen && podReady(pod) {
			byNamespace[pod.Namespace] = pod.Name
		}
	}

	if pod, ok := byNamespace[hint]; ok {
		return hint, pod, nil
	}

	switch len(byNamespace) {
	case 0:
		return "", "", fmt.Errorf("%w in any namespace (selector %s); set BLOCKSTOR_NAMESPACE or pass --controllers",
			errNoAPIServerPod, apiServerPodSelector)
	case 1:
		for ns, pod := range byNamespace {
			return ns, pod, nil
		}
	}

	namespaces := slices.Sorted(maps.Keys(byNamespace))

	return "", "", fmt.Errorf("%w: ready apiserver pods in namespaces %s; set BLOCKSTOR_NAMESPACE to one of them "+
		"or pass --controllers", errAPIServerAmbiguous, strings.Join(namespaces, ", "))
}

// readyAPIServerPod finds a ready apiserver pod in namespaceName.
func readyAPIServerPod(ctx context.Context, core corev1client.PodsGetter, namespaceName string) (
	string, string, error,
) {
	pods, err := core.Pods(namespaceName).List(ctx, metav1.ListOptions{LabelSelector: apiServerPodSelector})
	if err != nil {
		return "", "", fmt.Errorf("list the apiserver pods in %s: %w", namespaceName, err)
	}

	for i := range pods.Items {
		if podReady(&pods.Items[i]) {
			return namespaceName, pods.Items[i].Name, nil
		}
	}

	return "", "", fmt.Errorf("%w in namespace %s (selector %s); set BLOCKSTOR_NAMESPACE or pass --controllers",
		errNoAPIServerPod, namespaceName, apiServerPodSelector)
}

func podReady(pod *corev1.Pod) bool {
	if pod.Status.Phase != corev1.PodRunning || pod.DeletionTimestamp != nil {
		return false
	}

	for _, cond := range pod.Status.Conditions {
		if cond.Type == corev1.PodReady {
			return cond.Status == corev1.ConditionTrue
		}
	}

	return false
}

// forward opens the port-forward and returns its local port and how to
// stop it.
func forward(ctx context.Context, cfg *rest.Config, namespaceName, pod string) (uint16, func(), error) {
	transport, upgrader, err := spdy.RoundTripperFor(cfg)
	if err != nil {
		return 0, nil, fmt.Errorf("port-forward transport: %w", err)
	}

	host, err := url.Parse(cfg.Host)
	if err != nil {
		return 0, nil, fmt.Errorf("kube API host %q: %w", cfg.Host, err)
	}

	host.Path = strings.TrimRight(host.Path, "/") + "/api/v1/namespaces/" + namespaceName + "/pods/" + pod + "/portforward"

	dialer := spdy.NewDialer(upgrader, &http.Client{Transport: transport}, http.MethodPost, host)
	stopCh, readyCh := make(chan struct{}), make(chan struct{})

	fwd, err := portforward.NewOnAddresses(dialer, []string{"127.0.0.1"},
		[]string{"0:" + strconv.Itoa(apiServerDebugPort)}, stopCh, readyCh, io.Discard, io.Discard)
	if err != nil {
		return 0, nil, fmt.Errorf("port-forward to %s/%s: %w", namespaceName, pod, err)
	}

	failed := make(chan error, 1)

	go func() { failed <- fwd.ForwardPorts() }()

	stop := func() { close(stopCh) }

	select {
	case <-readyCh:
	case err := <-failed:
		return 0, nil, fmt.Errorf("port-forward to %s/%s: %w", namespaceName, pod, err)
	case <-time.After(portForwardTimeout):
		stop()

		return 0, nil, fmt.Errorf("port-forward to %s/%s: %w", namespaceName, pod, context.DeadlineExceeded)
	case <-ctx.Done():
		stop()

		return 0, nil, fmt.Errorf("port-forward to %s/%s: %w", namespaceName, pod, ctx.Err())
	}

	ports, err := fwd.GetPorts()
	if err != nil || len(ports) == 0 {
		stop()

		return 0, nil, fmt.Errorf("port-forward to %s/%s: %w", namespaceName, pod, errors.Join(errNoForwardedPort, err))
	}

	return ports[0].Local, stop, nil
}

// kubeconfigUser names the user of the context the client talks as;
// in a pod, the service account.
func kubeconfigUser(target cli.KubeTarget) string {
	rules := clientcmd.NewDefaultClientConfigLoadingRules()
	rules.ExplicitPath = target.Kubeconfig

	raw, err := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(rules,
		&clientcmd.ConfigOverrides{CurrentContext: target.Context}).RawConfig()
	if err == nil {
		name := target.Context
		if name == "" {
			name = raw.CurrentContext
		}

		if kubeCtx, ok := raw.Contexts[name]; ok && kubeCtx.AuthInfo != "" {
			return kubeCtx.AuthInfo
		}
	}

	if os.Getenv("KUBERNETES_SERVICE_HOST") != "" {
		return "in-cluster service account"
	}

	return "unknown"
}
