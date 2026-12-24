# Control-plane cost of burst provisioning

`TestBurstProvisioningLatency` runs a real kube-apiserver and etcd with a
Blockstor REST server, a controller manager, and one satellite reconciler
per simulated node. It provisions any existing volumes first, then creates
16 volumes with 10 workers. Each volume has three diskful replicas, so
varying the cluster size keeps the per-volume placement count constant.

The test samples kube-apiserver's process CPU counter and the etcd request
duration histogram for the `blockstor.org` API group before and after the
burst. Storage counts include reads and writes across Blockstor resources.
The histogram sum includes concurrent requests and can exceed wall time.
The fixture's periodic node and pool status refreshes continue during the
burst.

## Reproduce the measurement

Set `KUBEBUILDER_ASSETS` using the [integration test setup](../tests/integration/README.md).

```bash
for nodes in 3 10; do
  for existing in 0 12; do
    GOMAXPROCS=2 BURST_BENCH=1 BURST_NODES="$nodes" BURST_EXISTING="$existing" \
      BURST_DRBDADM_MS=20 BURST_BUDGET_MS=90000 \
      go test -tags=integration -count=1 -v ./tests/integration \
      -run '^TestBurstProvisioningLatency$'
  done
done
```

## Sample results

One run per configuration used Kubernetes 1.35.0 envtest in Ubuntu WSL.

| Nodes | Existing volumes | Burst wall time | Apiserver CPU | etcd requests | Sum of etcd request time |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 3 | 0 | 3.018 s | 5.580 s | 2,588 | 10.034 s |
| 3 | 12 | 3.577 s | 6.610 s | 2,535 | 14.310 s |
| 10 | 0 | 3.427 s | 6.000 s | 2,750 | 9.952 s |
| 10 | 12 | 4.894 s | 7.980 s | 2,697 | 13.926 s |

The fixture simulates disks and DRBD commands. These samples describe this
control-plane workload and host. Capacity planning for a Cozystack deployment
also needs repeated runs with comparable control-plane limits, a real storage
backend, and concurrent Kubernetes workloads.

See [heartbeat load](heartbeat-control-plane-scale.md) for the separate
heartbeat experiment tracked by [#386](https://github.com/cozystack/blockstor/issues/386).
