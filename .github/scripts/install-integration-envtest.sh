#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
set -euo pipefail

# These integration jobs run on x86-64 Ubuntu. Pin the last version used
# by their 1.34.x lookup so installing it does not depend on the index.
version=1.34.1
archive="envtest-v${version}-linux-amd64.tar.gz"
checksum=c8500090806ed5ce4064eeeb2a5666476a5168c1f4ff0eadd54fe59b22c4baa7
destination=$(mktemp -d "${RUNNER_TEMP:?}/blockstor-envtest.XXXXXX")

curl --fail --silent --show-error --location --retry 3 --connect-timeout 15 --max-time 120 \
    --output "$destination/$archive" \
    "https://github.com/kubernetes-sigs/controller-tools/releases/download/envtest-v${version}/$archive"
printf '%s  %s\n' "$checksum" "$destination/$archive" | sha256sum --check
tar -xzf "$destination/$archive" -C "$destination"

assets="$destination/controller-tools/envtest"
for binary in kube-apiserver etcd kubectl; do
    if [[ ! -x "$assets/$binary" ]]; then
        printf 'Missing executable envtest binary: %s\n' "$assets/$binary" >&2
        exit 1
    fi
done

printf 'KUBEBUILDER_ASSETS=%s\n' "$assets" >> "${GITHUB_ENV:?}"
