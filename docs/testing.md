# Local infrastructure smoke test

This stack starts a single-node Kafka KRaft broker, a distributed Kafka Connect
worker, and AWS DynamoDB Local. The pinned containers and the infrastructure
smokes below have been run successfully. **No connector exists in this
repository**, so neither connector compatibility nor a DynamoDB-to-Kafka
end-to-end path has been tested.

Requirements: Docker Engine with Compose v2, Python 3, free loopback ports
18000 and 18083, and internet access to pull images. The pinned
`apache/kafka:4.0.2`, `confluentinc/cp-kafka-connect:8.3.0`, and
`amazon/dynamodb-local:2.6.1` images have Linux arm64 and amd64 manifests.
DynamoDB Local needs no cloud token. See [AWS setup](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/DynamoDBLocal.DownloadingAndRunning.html),
[AWS usage notes](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/DynamoDBLocal.UsageNotes.html),
and [Apache Kafka image](https://hub.docker.com/r/apache/kafka).

From the repository root:

```sh
docker compose up -d
docker compose exec connect java -version
python3 scripts/smoke-local.py
python3 scripts/smoke-kafka.py
docker compose logs --tail=100 # if troubleshooting
```

The Connect container was verified to use Java 25.0.3; check the version in
your own environment before testing a Java 25 plugin. The local smoke waits up
to **240 seconds per readiness stage**; initial startup has taken over 90
seconds. Connect's `/connectors` endpoint verifies that the worker initialized
its Kafka-backed state; `/connector-plugins` also responds. The script creates a
uniquely named in-memory table, writes, updates and deletes an item, reads its
stream from TRIM_HORIZON, checks event order, keys and old/new images, and deletes
the table. Interruption may leave a table until the container is stopped.

The Kafka smoke creates a uniquely named test topic, produces one harmless
record, consumes it from the beginning, checks the exact output, and requests
topic deletion even if the produce or consume step fails. An interruption or
failed cleanup may leave the named test topic behind. Both scripts return a
nonzero status on failure. The Kafka script defaults to `docker compose`; if
Compose is installed as a standalone executable, set `COMPOSE_COMMAND`, for
example `COMPOSE_COMMAND=docker-compose python3 scripts/smoke-kafka.py`.

When finished, `docker compose down -v --remove-orphans` removes this Compose
project's containers and volumes; it destroys its ephemeral data. Do not run it
if the stack is shared or must remain running. Use a distinct `docker compose
-p NAME` consistently if needed (also set `COMPOSE_COMMAND='docker compose -p
NAME'` for the Kafka smoke). Ports are fixed, so parallel stacks require separate
port configuration.

Future plugins can be placed in separate subdirectories of
`integration/plugins` and the Connect service restarted. The mount is read-only;
install the plugin and its dependencies there, never credentials. No connector
is shipped and plugin/runtime compatibility is unverified. In-container endpoints
are `kafka:9092`, `http://dynamodb:8000`, and `http://connect:8083`.
Kafka is not exposed on the host. Connect and DynamoDB ports bind only to
localhost; avoid running untrusted workloads on the same machine/network.

The local smoke uses hardcoded fake credentials and a fixed loopback endpoint;
it never loads AWS credentials or forwards requests through a host proxy. The
services use a normal Docker bridge, which **permits outbound network access**.
They receive no host credentials or Docker socket from this Compose file, but
this is **not a security sandbox** for arbitrary plugins or workloads. Never put
real AWS credentials in this stack or its plugin directory.

DynamoDB Local is not AWS production: ARN semantics, throttling, shard lifecycle,
checkpoint behavior and stream retention must be validated against real AWS.
In-memory data is lost on restart, and single-node Kafka has no fault tolerance.

Connect uses the Confluent image's normal entrypoint and `CONNECT_*` environment
variables. Once a real Java 25 connector exists, build it for release 25, place
it and its dependencies in an isolated plugin directory, restart Connect, and
verify its expected class appears in `curl -fsS http://127.0.0.1:18083/connector-plugins`.
Discovery alone does not prove connector operation. No such plugin is currently
available to test.

Run validation unit tests, including optimized Python, with:

```sh
python3 -m unittest discover -s tests
python3 -O -m unittest discover -s tests
```
