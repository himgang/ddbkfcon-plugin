# Opt-in isolated Connect smoke test

Run from the repository root with JDK 25, Maven (`mvn`), Python 3, Docker Engine and Docker Compose v2 installed. Docker access is required; Docker daemon access is effectively root-equivalent. Images and Maven dependencies must be available locally or downloadable before startup. On Linux, the host must be able to reach Docker bridge container IPs directly; Docker Desktop, remote daemons and restrictive host firewalls may not support this. No host ports are published. This is not a production deployment.

```sh
python3 integration-tests/smoke.py
# If Docker group membership requires a new shell, and Compose is standalone:
sg docker -c 'COMPOSE_COMMAND=/path/to/docker-compose python3 integration-tests/smoke.py'
# Docker-free assertion tests:
python3 -m unittest discover -s integration-tests -p 'test_*.py'
```

`COMPOSE_COMMAND` defaults to `docker compose` and is split into arguments without a shell. `SMOKE_TIMEOUT` sets the seconds allowed for each discovery/status/deletion wait (default 180). Maven and individual Docker commands have separate timeouts. Nonzero exit means failure; missing Docker is an error, not a skip. `mvn verify` builds Java 25 code and runs the license policy gate and unit tests; `dependency:copy-dependencies` stages runtime dependencies after validation. The temporary plugin directory is a test fixture, not a distributable archive.

A unique Compose project starts Kafka and Connect on an **internal** Docker network, with fake AWS credentials and metadata lookup disabled. No real AWS credentials or endpoint are configured. The host accesses the Connect REST API directly through its container IP. This API is unauthenticated and reachable by the host and other privileged Docker users; run only on a trusted Docker host. Maven/image downloads occur on the host before the isolated stack runs. Project-scoped containers, network and volumes are removed on normal exit, errors, Ctrl-C and SIGTERM; SIGKILL, host crashes or a failed Docker daemon can prevent cleanup. In that case inspect `docker compose ls` for the printed `ddbsmoke...` project and remove only that project's resources manually.

The test checks exact plugin discovery, submits a syntactically valid config, waits for connector `FAILED` with the expected coordination/checkpointing diagnostic and zero tasks, then deletes it and verifies removal. It does **not** demonstrate streaming, AWS access, checkpoints or record processing. This test is not wired into default CI and does not depend on PR2 files.
