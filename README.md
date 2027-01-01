# ddbkfcon-plugin

ddbkfcon-plugin: a Kafka Connect source connector for Amazon DynamoDB Streams.

## Status

**Not usable yet.** The public connector deliberately refuses to start, and nothing has been released. A separate test plugin built from the same code passed a [three-day test against DynamoDB Streams](docs/aws-test-results.md) on one small table. The [release plan](docs/release-plan.md) lists what is missing. There is no supported connector configuration, deployment artifact, snapshot, or sink. The Maven `groupId` is a placeholder pending the owner's approval; do not treat it as a published coordinate.

Building requires JDK 25, Maven, and Python 3. The project targets Java 25; compatibility with Kafka Connect workers or particular dependencies has not been established.

The proposed scope is change events from DynamoDB Streams into Kafka Connect, not an initial table snapshot or writes back to DynamoDB. See [the design](docs/design.md) for correctness risks, dependency experiments, and fallback options. In particular, DynamoDB Streams data expires after 24 hours. The connector is designed to stop before it could skip expired changes, but it cannot recover them.

## Prior art

- [Trustpilot's Kafka Connect DynamoDB](https://github.com/trustpilot/kafka-connect-dynamodb) is an existing DynamoDB source connector and a reference for independent evaluation; it is not evidence that this proposed design is compatible or correct.
- The [AWS DynamoDB Streams Kinesis Adapter](https://github.com/awslabs/dynamodb-streams-kinesis-adapter) is an upstream integration reference, not an implementation of this connector.

Assess prior art and its licenses independently before reuse.

## Contributing and license

The validate-phase license gate checks every declared license name for resolved
compile, runtime, provided and system dependencies, including transitives.
It reads reactor POMs before the local repository, avoiding stale installed
reactor metadata. This is a conservative raw-POM check, not Maven's effective
model: it follows literal parent coordinates and inherits license declarations,
but rejects expressions in license names, parent coordinates and reactor
coordinates rather than interpolating them. Such projects require explicit,
literal metadata. Test-scope nodes are excluded but their descendants are
still traversed. Maven omits the children field for an empty root; the build
normalizes it only for a verified parentless, profile-free, dependency-free
aggregator. The check is not a legal review of distributed artifacts.

See [CONTRIBUTING.md](CONTRIBUTING.md), [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md), [LICENSE](LICENSE), and [NOTICE](NOTICE). Contributions require a Developer Certificate of Origin sign-off.

## Local infrastructure smoke test

A Docker Compose environment exercises Kafka Connect readiness and DynamoDB
Local Streams, **not connector end-to-end behavior**. See
[local testing](docs/testing.md) for prerequisites, commands, cleanup, and
limitations.
