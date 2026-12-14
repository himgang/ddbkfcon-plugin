#!/usr/bin/env bash
# Trusted-code experiment: network isolation is not a filesystem sandbox.
set -euo pipefail
[[ $# == 0 ]] || { echo 'No arguments accepted' >&2; exit 2; }
: "${JAVA_HOME:?Set JAVA_HOME}" "${KAFKA_HOME:?Set KAFKA_HOME}" "${DDB_LOCAL_ARCHIVE:?Set DDB_LOCAL_ARCHIVE}"
root=$(cd "$(dirname "$0")/.." && pwd)
export DDB_LOCAL_ARCHIVE=$(realpath "$DDB_LOCAL_ARCHIVE")

(cd "$root" && mvn -o -Duser.home="$HOME" -DskipTests package)
(cd "$root" && mvn -o -Duser.home="$HOME" -pl ddbkfcon-connector dependency:build-classpath -DincludeScope=runtime -Dmdep.outputFile=target/runtime-classpath.txt)
outside=$(readlink /proc/self/ns/net)
[[ $outside =~ ^net:\[[0-9]+\]$ ]] || { echo 'Cannot identify outside namespace' >&2; exit 1; }
export OFFSET_IT_OUTSIDE_NETNS="$outside"
exec unshare --user --map-root-user --net python3 "$root/scripts/test-connect-eos.py" "$root" --local-streams
