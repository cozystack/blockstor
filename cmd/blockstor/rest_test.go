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
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	kubefake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"sigs.k8s.io/yaml"

	apiv1 "github.com/cozystack/blockstor/pkg/api/v1"

	"github.com/cozystack/blockstor/internal/cli"
)

// The port-forward finds the apiserver by the manifests' namespace, pod
// label and loopback debug port; a manifest change that moves one of
// them breaks `blockstor sp lost` without this test failing.
func TestTheAPIServerManifestMatchesThePortForward(t *testing.T) {
	t.Parallel()

	raw, err := os.ReadFile(filepath.Join("..", "..", "stand", "blockstor-apiserver-deploy.yaml"))
	if err != nil {
		t.Fatal(err)
	}

	var deploy *appsv1.Deployment

	for doc := range bytes.SplitSeq(raw, []byte("\n---")) {
		var obj appsv1.Deployment
		if yaml.Unmarshal(doc, &obj) == nil && obj.Kind == "Deployment" {
			deploy = &obj
		}
	}

	if deploy == nil {
		t.Fatal("no Deployment in the apiserver manifest")
	}

	if deploy.Namespace != defaultNamespace {
		t.Errorf("namespace %q, the CLI defaults to %q", deploy.Namespace, defaultNamespace)
	}

	key, value, _ := strings.Cut(apiServerPodSelector, "=")
	if deploy.Spec.Template.Labels[key] != value {
		t.Errorf("pod labels %v lack %s", deploy.Spec.Template.Labels, apiServerPodSelector)
	}

	bind := "--rest-bind-address=127.0.0.1:" + strconv.Itoa(apiServerDebugPort)
	tlsBind := "--tls-bind-address=:" + strconv.Itoa(apiServerTLSPort)

	args := deploy.Spec.Template.Spec.Containers[0].Args
	if !slices.Contains(args, bind) || !slices.Contains(args, tlsBind) {
		t.Errorf("args %v lack %s or %s", args, bind, tlsBind)
	}
}

func TestControllerURLReadsTheLinstorClientForms(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		in    string
		certs bool
		want  string
	}{
		{"ctl", false, "http://ctl:3370"},
		{"ctl", true, "https://ctl:3371"},
		{"ctl:9000", true, "https://ctl:9000"},
		{"linstor://ctl", true, "http://ctl:3370"},
		{"linstor+ssl://ctl", false, "https://ctl:3371"},
		{"https://ctl:3371/", false, "https://ctl:3371"},
	} {
		got, err := controllerURL(tc.in, tc.certs)
		if err != nil || got != tc.want {
			t.Errorf("%q certs=%v: %q %v, want %q", tc.in, tc.certs, got, err, tc.want)
		}
	}
}

// --controllers calls that apiserver and sends no requester hint: the
// connection's certificate names the caller there.
func TestControllersCallTheNamedAPIServer(t *testing.T) {
	var method, path, hint string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		method, path, hint = r.Method, r.URL.Path, r.Header.Get(apiv1.HeaderRequesterHint)
		_, _ = w.Write([]byte(`[]`))
	}))
	t.Cleanup(srv.Close)

	t.Setenv("LS_CONTROLLERS", "")

	caller, err := openREST(t.Context(), cli.RESTTarget{Controllers: srv.URL + ",http://other"})
	if err != nil {
		t.Fatal(err)
	}

	status, body, err := caller.Do(t.Context(), http.MethodDelete, "/v1/nodes/n1/storage-pools/lvm/lost", nil)
	if err != nil || status != http.StatusOK || string(body) != `[]` {
		t.Fatalf("%d %q %v", status, body, err)
	}

	if method != http.MethodDelete || path != "/v1/nodes/n1/storage-pools/lvm/lost" || hint != "" {
		t.Fatalf("%s %s hint %q", method, path, hint)
	}

	_, err = openREST(t.Context(), cli.RESTTarget{Controllers: srv.URL, CertFile: "c"})
	if err == nil {
		t.Fatal("a certificate without its key and CA was taken")
	}
}

// A request with a body sends it as JSON: the snapshot verbs on a shared
// qcow2 definition post theirs to the REST door.
func TestRESTCallerSendsTheBody(t *testing.T) {
	var got, contentType string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		got, contentType = string(body), r.Header.Get("Content-Type")
		_, _ = w.Write([]byte(`[]`))
	}))
	t.Cleanup(srv.Close)

	t.Setenv("LS_CONTROLLERS", "")

	caller, err := openREST(t.Context(), cli.RESTTarget{Controllers: srv.URL})
	if err != nil {
		t.Fatal(err)
	}

	_, _, err = caller.Do(t.Context(), http.MethodPost, "/v1/resource-definitions/pvc-q/snapshots", []byte(`{"name":"s1"}`))
	if err != nil || got != `{"name":"s1"}` || contentType != "application/json" {
		t.Fatalf("sent %q as %q: %v", got, contentType, err)
	}
}

func TestKubeconfigUserNamesTheContextsUser(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config")

	err := os.WriteFile(path, []byte(strings.ReplaceAll(twoClusters,
		"- name: staging\n  context: {cluster: staging, user: u}",
		"- name: staging\n  context: {cluster: staging, user: ops}")), 0o600)
	if err != nil {
		t.Fatal(err)
	}

	if got := kubeconfigUser(cli.KubeTarget{Kubeconfig: path}); got != "u" {
		t.Errorf("current context: %q", got)
	}

	if got := kubeconfigUser(cli.KubeTarget{Kubeconfig: path, Context: "staging"}); got != "ops" {
		t.Errorf("--context staging: %q", got)
	}
}

func apiServerPod(namespaceName, name string, ready bool) *corev1.Pod {
	status := corev1.ConditionFalse
	if ready {
		status = corev1.ConditionTrue
	}

	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespaceName, Labels: map[string]string{"app": "blockstor-apiserver"}},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning, Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: status}},
		},
	}
}

// Stand run 3: on cozystack the apiserver runs in cozy-linstor, and the
// REST door found it only with BLOCKSTOR_NAMESPACE set by hand. Without
// the variable the door looks in every namespace and prefers the
// default one; the variable, when set, is obeyed alone.
func TestThePortForwardFindsTheAPIServerInAnyNamespace(t *testing.T) {
	cases := []struct {
		name, env   string
		pods        []runtime.Object
		forbidAll   bool
		wantNS, pod string
		wantErr     error
	}{{
		name:   "cozystack",
		pods:   []runtime.Object{apiServerPod("cozy-linstor", "api-0", true), apiServerPod("other", "api-x", false)},
		wantNS: "cozy-linstor", pod: "api-0",
	}, {
		name:   "the default namespace first",
		pods:   []runtime.Object{apiServerPod("cozy-linstor", "api-0", true), apiServerPod(defaultNamespace, "api-1", true)},
		wantNS: defaultNamespace, pod: "api-1",
	}, {
		name:    "two other installations",
		pods:    []runtime.Object{apiServerPod("a", "api-0", true), apiServerPod("b", "api-1", true)},
		wantErr: errAPIServerAmbiguous,
	}, {
		name:    "none ready",
		pods:    []runtime.Object{apiServerPod("cozy-linstor", "api-0", false)},
		wantErr: errNoAPIServerPod,
	}, {
		name:   "the variable wins",
		env:    "cozy-linstor",
		pods:   []runtime.Object{apiServerPod("cozy-linstor", "api-0", true), apiServerPod(defaultNamespace, "api-1", true)},
		wantNS: "cozy-linstor", pod: "api-0",
	}, {
		name:      "no list across namespaces",
		forbidAll: true,
		pods:      []runtime.Object{apiServerPod("cozy-linstor", "api-0", true), apiServerPod(defaultNamespace, "api-1", true)},
		wantNS:    defaultNamespace, pod: "api-1",
	}}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("BLOCKSTOR_NAMESPACE", tc.env)

			clientset := kubefake.NewClientset(tc.pods...)
			if tc.forbidAll {
				clientset.PrependReactor("list", "pods", func(action k8stesting.Action) (bool, runtime.Object, error) {
					if action.GetNamespace() != metav1.NamespaceAll {
						return false, nil, nil
					}

					return true, nil, apierrors.NewForbidden(corev1.Resource("pods"), "", nil)
				})
			}

			ns, pod, err := findAPIServerPod(t.Context(), clientset.CoreV1())
			if tc.wantErr != nil {
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("want %v, got %q %q %v", tc.wantErr, ns, pod, err)
				}

				return
			}

			if err != nil || ns != tc.wantNS || pod != tc.pod {
				t.Fatalf("want %s/%s, got %q %q %v", tc.wantNS, tc.pod, ns, pod, err)
			}
		})
	}
}
