# Testing

None of these tests contacts AWS. CI runs the first two groups on every pull request.

## Build and unit tests

With JDK 17 or later, Maven and Python 3. CI builds and tests on both 17 and 25:

```sh
mvn clean verify
python3 -m unittest discover -s tests/connect-eos -p 'test_*.py'
```

`mvn verify` also runs a licence check. It reads the declared licence names of compile, runtime, provided and system dependencies, including transitive ones, and fails on a name that is missing or not allowed. It is not a legal review.

## The installable archive

```sh
mvn clean verify
mvn -pl ddbkfcon-connector dependency:build-classpath -DincludeScope=runtime -Dmdep.outputFile=target/runtime-classpath.txt
python3 scripts/build_archive.py <output directory>
```

This writes `ddbkfcon-<version>.zip`: one folder with the connector, the libraries it needs, `LICENSE`, `NOTICE` and the licence of each library. Unpack it into a directory on the worker's `plugin.path`. A library without a licence entry fails the build.

The `CONNECT_ARCHIVE_ONLY` live mode installs the ZIP in a real worker that uses `plugin.discovery=service_load`, and runs the public connector with the [user guide](user-guide.md)'s own example configuration against a local stand-in for DynamoDB, through a worker crash.

## Live Kafka tests

`scripts/test-connect-eos.sh --docker` starts a real Kafka 3.9.1 broker and Connect workers in a container without a network, on the JDK in `JAVA_HOME`. CI uses 17, and 25 for the `configured` group. Each mode tests one behaviour, such as crash recovery, a frozen worker or a shard rollover.

- [Setup and the older modes](../tests/connect-eos/README.md)
- [The reader in a live worker](../tests/connect-eos/live-reader.md)
- [DynamoDB Local and LocalStack](../tests/connect-eos/emulators.md)
- [All modes that CI runs](../.github/workflows/connect-fixtures.yml)

## DynamoDB Local archive tests

[An older, opt-in test](dynamodb-local-stream-test.md) of stream reads. It needs an archive with a pinned checksum, and CI does not run it.

## Local infrastructure smoke test

This Compose stack starts a single-node Kafka broker, a Kafka Connect worker and
DynamoDB Local. It checks that they start and respond, **not** that the
connector works.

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

The Connect container was verified to use Java 25.0.3. The local smoke waits up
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
install the plugin and its dependencies there, never credentials. The
public connector has not been run in this stack. In-container endpoints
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
