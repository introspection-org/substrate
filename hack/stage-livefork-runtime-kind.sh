#!/usr/bin/env bash

# Copyright 2026 The Agent Substrate Authors
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Stages a gVisor runtime that can fork a running sandbox in the Kind
# cluster's rustfs, for the livefork e2e suite. No install ships one: it is
# built from TimeTravelContainer's ttcd, given as the only argument, plus a
# runsc that runs it. Prints the two variables the suite reads; in GitHub
# Actions it also exports them to later steps.
#
#   hack/stage-livefork-runtime-kind.sh path/to/ttcd

if [[ $# -ne 1 || ! -f "$1" ]]; then
  echo "usage: $0 path/to/ttcd" >&2
  exit 1
fi
ttcd="$1"

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
context="${KUBECTL_CONTEXT:-kind-${KIND_CLUSTER_NAME:-kind}}"
kubectl_args=(--context "${context}" -n ate-system)
# Keep in sync with manifests/ate-install/kind/rustfs.yaml.
bucket="${BUCKET_NAME:-ate-snapshots}"
aws_cli_image="amazon/aws-cli:2.38.5@sha256:c8156a0e74e13929a42d7e60f0d4e14e7d28d980cd21822505d4bff80e5460c1"

work="$(mktemp -d)"
install -m 0755 "${ttcd}" "${work}/ttcd"
(cd "${repo_root}" && CGO_ENABLED=0 go build -o "${work}/runsc" ./internal/e2e/fixtures/liveforkrunsc)
tarball="$(mktemp --suffix=.tar.gz)"
tar -C "${work}" -czf "${tarball}" runsc ttcd
sha256="$(sha256sum "${tarball}" | cut -d' ' -f1)"
url="s3://${bucket}/livefork-runtime/${sha256}.tar.gz"

# The upload runs in the network namespace of the node hosting rustfs, which
# its NetworkPolicy admits.
node="$(kubectl "${kubectl_args[@]}" get pods -l app=rustfs -o jsonpath='{.items[0].spec.nodeName}')"
cluster_ip="$(kubectl "${kubectl_args[@]}" get service rustfs -o jsonpath='{.spec.clusterIP}')"
if [[ -z "${node}" || -z "${cluster_ip}" ]]; then
  echo "error: no rustfs in ${context}; install Agent Substrate with --kind first" >&2
  exit 1
fi
docker run --rm -i --network "container:${node}" \
  -e AWS_ACCESS_KEY_ID=rustfsadmin -e AWS_SECRET_ACCESS_KEY=rustfsadmin \
  -e AWS_REGION=us-east-1 -e "AWS_ENDPOINT_URL=http://${cluster_ip}:9000" \
  "${aws_cli_image}" s3 cp - "${url}" < "${tarball}"

echo "E2E_LIVEFORK_GVISOR_URL=${url}"
echo "E2E_LIVEFORK_GVISOR_SHA256=${sha256}"
if [[ -n "${GITHUB_ENV:-}" ]]; then
  {
    echo "E2E_LIVEFORK_GVISOR_URL=${url}"
    echo "E2E_LIVEFORK_GVISOR_SHA256=${sha256}"
  } >> "${GITHUB_ENV}"
fi
