// SPDX-License-Identifier: Apache-2.0

//go:build integration

package integration

import (
	"bufio"
	"context"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/cache"
	watchtools "k8s.io/client-go/tools/watch"
	"sigs.k8s.io/controller-runtime/pkg/client"

	blockstoriov1alpha1 "github.com/cozystack/blockstor/api/v1alpha1"
	"github.com/cozystack/blockstor/pkg/satellite/controllers"
	"github.com/cozystack/blockstor/tests/integration/harness"
)

// TestHeartbeatControlPlaneScale measures the first concurrent stamp from
// N satellite heartbeat loops with N+4 unfiltered Node watches on a real
// kube-apiserver and etcd. See docs/heartbeat-control-plane-scale.md.
func TestHeartbeatControlPlaneScale(t *testing.T) {
	if os.Getenv("BLOCKSTOR_MEASURE_HEARTBEATS") != "1" {
		t.Skip("set BLOCKSTOR_MEASURE_HEARTBEATS=1 to run the scale experiment")
	}

	for _, count := range []int{3, 10, 30, 100} {
		t.Run(fmt.Sprintf("nodes-%d", count), func(t *testing.T) {
			measureHeartbeatScale(t, count)
		})
	}
}

func measureHeartbeatScale(t *testing.T, count int) {
	t.Helper()

	env := harness.Start(t)
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	var writers sync.WaitGroup
	defer writers.Wait()
	defer cancel()

	cfg := rest.CopyConfig(env.Cfg)
	cfg.QPS = -1 // measure the apiserver, not a shared synthetic client limiter

	watcher, err := client.NewWithWatch(cfg, client.Options{Scheme: env.Client.Scheme()})
	if err != nil {
		t.Fatal(err)
	}

	nodes := seedHeartbeatNodes(t, ctx, watcher, count)
	const controllerAndRESTWatchers = 4
	watchCount := count + controllerAndRESTWatchers

	var opened atomic.Int32
	results := startHeartbeatWatches(t, ctx, watcher, nodes.ResourceVersion, count, watchCount, &opened)
	metricsClient, err := rest.HTTPClientFor(cfg)
	if err != nil {
		t.Fatal(err)
	}

	before := readControlPlaneMetrics(t, ctx, metricsClient, cfg.Host, "nodes")
	started := time.Now()

	for i := range nodes.Items {
		runnable := &controllers.HeartbeatRunnable{Client: watcher, NodeName: nodes.Items[i].Name, Period: time.Hour}
		writers.Go(func() {
			_ = runnable.Start(ctx)
		})
	}

	for range watchCount {
		result := <-results
		if result != count {
			t.Fatalf("Node watch saw %d/%d heartbeat updates", result, count)
		}
	}

	elapsed := time.Since(started)
	after := readControlPlaneMetrics(t, ctx, metricsClient, cfg.Host, "nodes")
	storageRequests := after.storageCount - before.storageCount
	if storageRequests < float64(count) {
		t.Fatalf("kube-apiserver reported %.0f etcd Node requests for %d heartbeats", storageRequests, count)
	}

	t.Logf("nodes=%d watches=%d delivered=%d watch_restarts=%d elapsed=%s apiserver_cpu_seconds=%.3f etcd_node_requests=%.0f etcd_node_seconds=%.3f",
		count, watchCount, count*watchCount, int(opened.Load())-watchCount, elapsed.Round(time.Millisecond),
		after.cpu-before.cpu, storageRequests, after.storageSeconds-before.storageSeconds)
}

func seedHeartbeatNodes(t *testing.T, ctx context.Context, writer client.Client, count int) *blockstoriov1alpha1.NodeList {
	t.Helper()

	for i := range count {
		node := &blockstoriov1alpha1.Node{
			ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("heartbeat-%03d", i)},
			Spec:       blockstoriov1alpha1.NodeSpec{Type: "SATELLITE"},
		}
		if err := writer.Create(ctx, node); err != nil {
			t.Fatal(err)
		}
	}

	var nodes blockstoriov1alpha1.NodeList
	if err := writer.List(ctx, &nodes); err != nil {
		t.Fatal(err)
	}

	return &nodes
}

func startHeartbeatWatches(t *testing.T, ctx context.Context, watcher client.WithWatch, version string, nodes, watchers int, opened *atomic.Int32) <-chan int {
	t.Helper()

	source := &cache.ListWatch{
		WatchFuncWithContext: func(ctx context.Context, opts metav1.ListOptions) (watch.Interface, error) {
			opened.Add(1)
			return watcher.Watch(ctx, &blockstoriov1alpha1.NodeList{}, &client.ListOptions{Raw: &opts})
		},
	}

	results := make(chan int, watchers)
	for range watchers {
		stream, err := watchtools.NewRetryWatcherWithContext(ctx, version, source)
		if err != nil {
			t.Fatal(err)
		}

		go func() {
			defer stream.Stop()
			results <- countHeartbeatEvents(stream.ResultChan(), nodes)
		}()
	}

	return results
}

func countHeartbeatEvents(events <-chan watch.Event, count int) int {
	seen := make(map[string]struct{}, count)
	for event := range events {
		node, ok := event.Object.(*blockstoriov1alpha1.Node)
		if ok && event.Type == watch.Modified && node.Status.LastHeartbeatTime != nil {
			seen[node.Name] = struct{}{}
			if len(seen) == count {
				break
			}
		}
	}

	return len(seen)
}

type controlPlaneMetrics struct {
	cpu            float64
	storageCount   float64
	storageSeconds float64
}

func readControlPlaneMetrics(t *testing.T, ctx context.Context, metrics *http.Client, host, resource string) controlPlaneMetrics {
	t.Helper()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(host, "/")+"/metrics", http.NoBody)
	if err != nil {
		t.Fatal(err)
	}

	resp, err := metrics.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("read kube-apiserver metrics: %s", resp.Status)
	}

	var sampled controlPlaneMetrics
	scanner := bufio.NewScanner(resp.Body)
	for scanner.Scan() {
		sampleControlPlaneMetric(&sampled, scanner.Text(), resource)
	}

	if err := scanner.Err(); err != nil {
		t.Fatal(err)
	}

	return sampled
}

func sampleControlPlaneMetric(sampled *controlPlaneMetrics, line, resource string) {
	name, value, ok := strings.Cut(line, " ")
	if !ok {
		return
	}

	if name == "process_cpu_seconds_total" {
		sampled.cpu, _ = strconv.ParseFloat(value, 64)
		return
	}

	if !strings.Contains(name, `group="blockstor.org"`) {
		return
	}

	if resource != "" && !strings.Contains(name, "resource="+strconv.Quote(resource)) {
		return
	}

	switch {
	case strings.HasPrefix(name, "etcd_request_duration_seconds_count{"):
		count, _ := strconv.ParseFloat(value, 64)
		sampled.storageCount += count
	case strings.HasPrefix(name, "etcd_request_duration_seconds_sum{"):
		seconds, _ := strconv.ParseFloat(value, 64)
		sampled.storageSeconds += seconds
	}
}
