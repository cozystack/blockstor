# Heartbeat load on the control plane

This experiment isolates the first burst from Blockstor's satellite
`HeartbeatRunnable`. It runs a real kube-apiserver and etcd through envtest,
registers N Blockstor Node objects and opens N+4 unfiltered Node watches.
The four extra watches stand in for one controller and three REST replicas.
Each watch must observe a heartbeat from every node. The test stops after
the first burst so repeated stamps do not contribute to the measurement.

## Reproduce the measurement

Use the [integration test setup](../tests/integration/README.md) to install
envtest and set `KUBEBUILDER_ASSETS`, then run:

```bash
BLOCKSTOR_MEASURE_HEARTBEATS=1 go test -tags=integration -count=1 -v \
  ./tests/integration -run '^TestHeartbeatControlPlaneScale$'
```

The test reports time from launching the heartbeat loops until the last
watch receives its last update. The client-go retry watcher resumes a closed
stream from its last observed resource version. The test records the number
of stream reopens. It scrapes kube-apiserver's process CPU
counter and its etcd request duration histogram for Blockstor Node objects
before and after the burst. The etcd duration below is a sum across requests.

## Sample results

One local run used the kube-apiserver 1.35.0 envtest bundle under Ubuntu WSL
with `GOMAXPROCS=2`. Use repeated runs on the target hardware when comparing
timings.

| Nodes | Watches | Delivered updates | Stream reopens | Elapsed | Apiserver CPU | etcd Node requests | Sum of etcd request time |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 3 | 7 | 21 | 0 | 21 ms | 0.160 s | 3 | 0.009 s |
| 10 | 14 | 140 | 0 | 55 ms | 0.210 s | 10 | 0.120 s |
| 30 | 34 | 1,020 | 0 | 331 ms | 0.620 s | 30 | 0.196 s |
| 100 | 104 | 10,400 | 104 | 2,529 ms | 4.400 s | 100 | 2.524 s |

The measured burst produced one etcd Node request per stamp, while delivery
grew as `N × (N+4)`. At the default 10-second heartbeat cadence, the 100-node
configuration implies about 10 writes and 1,040 Node watch deliveries per
second on average when these watches stay open. The burst timing measures
simultaneous work on the local test setup. The watchers share one client
transport, so the stream reopens describe this test topology. At 100 nodes
the retry watchers recovered all updates through the reopens.

Further measurements for [#386](https://github.com/cozystack/blockstor/issues/386)
include heartbeat load alongside Resource status writes, volume provisioning
at different cluster sizes, slow API responses, and competing workloads on a
representative Cozystack deployment.
