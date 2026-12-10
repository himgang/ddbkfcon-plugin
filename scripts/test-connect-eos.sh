#!/usr/bin/env bash
# Network isolation from host TCP is not a sandbox: use trusted code only.
# Host filesystem and Unix sockets remain accessible; cleanup is best effort.
set -euo pipefail
: "${KAFKA_HOME:?Set KAFKA_HOME to an unpacked Apache Kafka distribution}"
root=$(cd "$(dirname "$0")/.." && pwd)
# Build the exact project JAR and dependency tree offline before isolation.
# Maven must already have all dependencies cached; validation gates remain enabled.
(cd "$root" && mvn -o -Duser.home="$HOME" -DskipTests package)
# Maven resolves the runtime classpath independently of test-tree mediation.
(cd "$root" && mvn -o -Duser.home="$HOME" -pl ddbkfcon-connector dependency:build-classpath -DincludeScope=runtime -Dmdep.outputFile=target/runtime-classpath.txt)
outside=$(readlink /proc/self/ns/net)
[[ $outside =~ ^net:\[[0-9]+\]$ ]] || { echo 'Cannot identify outside network namespace' >&2; exit 1; }
export OFFSET_IT_OUTSIDE_NETNS="$outside"
exec unshare --user --map-root-user --net python3 "$root/scripts/test-connect-eos.py" "$root"
