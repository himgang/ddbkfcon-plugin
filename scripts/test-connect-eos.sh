#!/usr/bin/env bash
# Network isolation from host TCP is not a sandbox: use trusted code only.
# Host filesystem and Unix sockets remain accessible; cleanup is best effort.
set -euo pipefail
: "${KAFKA_HOME:?Set KAFKA_HOME to an unpacked Apache Kafka distribution}"
root=$(cd "$(dirname "$0")/.." && pwd)
mode=${1:-unshare}
maven_repo=()
if [[ -n ${CONNECT_EOS_M2:-} ]]; then
  maven_repo=(-Dmaven.repo.local="$(realpath -e "$CONNECT_EOS_M2")")
fi
case "$mode" in
  unshare) (( $# == 0 )) || exit 2 ;;
  --docker)
    (( $# == 1 )) || exit 2
    : "${JAVA_HOME:?Set JAVA_HOME to the host JDK}"
    : "${CONNECT_EOS_DOCKER_IMAGE:?Set to a local image with Python 3, Bash and coreutils}"
    : "${CONNECT_EOS_M2:?Set to the host Maven repository directory}"
    JAVA_HOME=$(realpath -e "$JAVA_HOME")
    KAFKA_HOME=$(realpath -e "$KAFKA_HOME")
    CONNECT_EOS_M2=$(realpath -e "$CONNECT_EOS_M2")
    [[ -d $CONNECT_EOS_M2 && -x $JAVA_HOME/bin/java && -x $KAFKA_HOME/bin/kafka-storage.sh ]]
    [[ $(id -u) != 0 ]] || { echo 'Run as a non-root host user' >&2; exit 1; }
    # Docker rejects a limit above the host CPU count.
    cpus=$(nproc)
    (( cpus <= 4 )) || cpus=4
    image=$(docker image inspect --format '{{.Id}}' "$CONNECT_EOS_DOCKER_IMAGE")
    maven_repo=(-Dmaven.repo.local="$CONNECT_EOS_M2")
    ;;
  *) echo 'Usage: test-connect-eos.sh [--docker]' >&2; exit 2 ;;
esac
# Build the exact project JAR and dependency tree offline before isolation.
# Maven must already have all dependencies cached; validation gates remain enabled.
(cd "$root" && mvn -o -Duser.home="$HOME" "${maven_repo[@]}" -DskipTests package)
# Maven resolves the runtime classpath independently of test-tree mediation.
(cd "$root" && mvn -o -Duser.home="$HOME" "${maven_repo[@]}" -pl ddbkfcon-connector dependency:build-classpath -DincludeScope=runtime -Dmdep.outputFile=target/runtime-classpath.txt)
outside=$(readlink /proc/self/ns/net)
[[ $outside =~ ^net:\[[0-9]+\]$ ]] || { echo 'Cannot identify outside network namespace' >&2; exit 1; }
if [[ $mode == --docker ]]; then
  # No host networking, engine socket, writeable host mounts, or published ports.
  # --network none provides an already-up loopback; no NET_ADMIN is needed.
  name="connect-eos-$(cat /proc/sys/kernel/random/uuid)"
  cleanup() {
    if docker container inspect "$name" >/dev/null 2>&1; then
      docker container stop --time 10 "$name" >/dev/null 2>&1 || true
      if docker container inspect "$name" >/dev/null 2>&1; then
        docker container rm -f "$name" >/dev/null
      fi
    fi
  }
  trap cleanup EXIT
  trap 'exit 130' INT
  trap 'exit 143' TERM
  trap 'exit 129' HUP
  docker create --pull never --rm --name "$name" --init --network none --ipc private \
    --cap-drop ALL --security-opt no-new-privileges --read-only --user "$(id -u):$(id -g)" \
    --tmpfs /tmp:rw,nosuid,nodev,size=1g,mode=1777 --cpus "$cpus" --pids-limit 512 \
    --mount "type=bind,src=$root,dst=$root,readonly,bind-recursive=disabled" \
    --mount "type=bind,src=$JAVA_HOME,dst=$JAVA_HOME,readonly,bind-recursive=disabled" \
    --mount "type=bind,src=$KAFKA_HOME,dst=$KAFKA_HOME,readonly,bind-recursive=disabled" \
    --mount "type=bind,src=$CONNECT_EOS_M2,dst=$CONNECT_EOS_M2,readonly,bind-recursive=disabled" \
    --env "JAVA_HOME=$JAVA_HOME" --env "KAFKA_HOME=$KAFKA_HOME" --env HOME=/tmp \
    --env "PATH=$JAVA_HOME/bin:/usr/local/bin:/usr/bin:/bin" \
    --env TMPDIR=/tmp --env PYTHONDONTWRITEBYTECODE=1 --env PYTHONUNBUFFERED=1 \
    --env "JAVA_TOOL_OPTIONS=-XX:ActiveProcessorCount=$cpus" \
    --env CONNECT_EOS_ISOLATION=container --env "OFFSET_IT_OUTSIDE_NETNS=$outside" \
    --env CONNECT_REAL_FIXED_SLOT_ONLY --env CONNECT_REAL_FIXED_SLOT_RESTART_ONLY --env CONNECT_REAL_FIXED_SLOT_CHECKPOINT_ONLY \
    --env CONNECT_REAL_FIXED_SLOT_CRASH_ONLY --env CONNECT_REAL_FIXED_SLOT_PRECOMMIT_CRASH_ONLY \
    --env CONNECT_LIVE_READER_ONLY --env CONNECT_LIVE_READER_PRECOMMIT_CRASH_ONLY --env CONNECT_LEDGER_ROLLOVER_ONLY --env CONNECT_LEDGER_FROZEN_WORKER_ONLY --env CONNECT_SUPERVISED_PLUGIN_ONLY --env CONNECT_AWS_REHEARSAL_ONLY \
    --env CONNECT_ABORT_ONLY --env CONNECT_REASSIGNMENT_ONLY --env CONNECT_FIXED_SLOT_ONLY --env CONNECT_FIXED_SLOT_CRASH_ONLY --env CONNECT_MULTI_TASK_ONLY --env CONNECT_MULTI_TASK_TRANSFER_ONLY --env CONNECT_MULTI_TASK_RESTART_ONLY \
    --entrypoint python3 "$image" "$root/scripts/test-connect-eos.py" "$root" >/dev/null
  echo "Docker container: $name"
  timeout --kill-after=20s 20m docker start --attach "$name" &
  launcher=$!
  wait "$launcher"
  exit
fi
export OFFSET_IT_OUTSIDE_NETNS="$outside"
export CONNECT_EOS_ISOLATION=unshare
exec unshare --user --map-root-user --net python3 "$root/scripts/test-connect-eos.py" "$root"
