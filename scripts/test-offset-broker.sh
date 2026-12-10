#!/usr/bin/env bash
# Network isolation from host TCP is not a sandbox: use trusted code only.
# Host filesystem and Unix sockets remain accessible; cleanup is best effort.
set -euo pipefail
: "${KAFKA_HOME:?Set KAFKA_HOME to an unpacked Apache Kafka distribution}"
root=$(cd "$(dirname "$0")/.." && pwd)
outside=$(readlink /proc/self/ns/net)
[[ $outside =~ ^net:\[[0-9]+\]$ ]] || { echo 'Cannot identify outside network namespace' >&2; exit 1; }
export OFFSET_IT_OUTSIDE_NETNS="$outside"
exec unshare --user --map-root-user --net python3 "$root/scripts/test-offset-broker.py" "$root"
