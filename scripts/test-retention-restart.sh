#!/usr/bin/env bash
# Loopback isolation is not a sandbox. Use trusted inputs and code only.
set -euo pipefail
: "${KAFKA_HOME:?Set KAFKA_HOME to an unpacked Kafka 3.9.1 distribution}"
root=$(cd "$(dirname "$0")/.." && pwd)
KAFKA_HOME=$(realpath -e "$KAFKA_HOME")
export KAFKA_HOME PYTHONDONTWRITEBYTECODE=1
[[ -x $KAFKA_HOME/bin/kafka-storage.sh ]]
export OFFSET_IT_OUTSIDE_NETNS=$(readlink /proc/self/ns/net)
[[ $OFFSET_IT_OUTSIDE_NETNS =~ ^net:\[[0-9]+\]$ ]]
case "${1:-unshare}:$#" in
  unshare:0)
    export RETENTION_IT_MODE=unshare
    export TMPDIR="$root/target"
    mkdir -p "$TMPDIR"
    exec unshare --user --map-root-user --net python3 -B "$root/scripts/test-retention-restart.py"
    ;;
  --docker:1)
    : "${JAVA_HOME:?Set JAVA_HOME to an unpacked host JDK}"
    : "${RETENTION_DOCKER_IMAGE:?Set to a local image with Python 3, Bash and coreutils}"
    JAVA_HOME=$(realpath -e "$JAVA_HOME")
    [[ -x $JAVA_HOME/bin/java && $(id -u) != 0 ]]
    # Docker rejects a limit above the host CPU count.
    cpus=$(nproc)
    (( cpus <= 4 )) || cpus=4
    image=$(docker image inspect --format '{{.Id}}' "$RETENTION_DOCKER_IMAGE")
    name="retention-it-$(cat /proc/sys/kernel/random/uuid)"
    cleanup() {
      if docker container inspect "$name" >/dev/null 2>&1; then
        docker container rm -f "$name" >/dev/null
      fi
    }
    trap cleanup EXIT
    trap 'exit 130' INT
    trap 'exit 143' TERM
    trap 'exit 129' HUP
    timeout --kill-after=20s 8m docker run --pull never --rm --name "$name" --init \
      --network none --ipc private --cap-drop ALL --security-opt no-new-privileges \
      --read-only --user "$(id -u):$(id -g)" --cpus "$cpus" --pids-limit 512 \
      --tmpfs /tmp:rw,nosuid,nodev,size=1g,mode=1777 \
      --mount "type=bind,src=$root,dst=$root,readonly,bind-recursive=disabled" \
      --mount "type=bind,src=$JAVA_HOME,dst=$JAVA_HOME,readonly,bind-recursive=disabled" \
      --mount "type=bind,src=$KAFKA_HOME,dst=$KAFKA_HOME,readonly,bind-recursive=disabled" \
      --env "JAVA_HOME=$JAVA_HOME" --env "KAFKA_HOME=$KAFKA_HOME" --env HOME=/tmp \
      --env "PATH=$JAVA_HOME/bin:/usr/local/bin:/usr/bin:/bin" --env TMPDIR=/tmp \
      --env "JAVA_TOOL_OPTIONS=-XX:ActiveProcessorCount=$cpus" --env PYTHONUNBUFFERED=1 \
      --env RETENTION_IT_MODE=container --env "OFFSET_IT_OUTSIDE_NETNS=$OFFSET_IT_OUTSIDE_NETNS" \
      --entrypoint python3 "$image" -B "$root/scripts/test-retention-restart.py"
    ;;
  *) echo 'Usage: bash scripts/test-retention-restart.sh [--docker]' >&2; exit 2 ;;
esac
