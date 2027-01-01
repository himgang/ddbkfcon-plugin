# Security policy

## Reporting a vulnerability

Please report it privately through [GitHub's vulnerability form](https://github.com/himgang/ddbkfcon-plugin/security/advisories/new). Do not open a public issue or pull request for it.

Useful details are the affected commit, what an attacker needs, what they could do, and steps to reproduce it. Use made-up data, and leave out real credentials and AWS account numbers.

This is a small project without a guaranteed response time.

## Supported versions

Nothing has been released. Fixes go to `master` only.

## What the connector trusts

- **Kafka:** anyone who can write to the ledger, witness or offsets topics can forge the connector's progress. Restrict those topics to the connector and worker.
- **The worker host:** the worker fingerprint and approval file catch mistakes. They do not stop someone who controls the host.
- **AWS credentials** come from the AWS SDK's default chain. They do not belong in the connector configuration. Reading needs only `DescribeStream`, `GetShardIterator` and `GetRecords` on one stream.
- **Events contain the table's data,** including old and new item images. Protect the output topic as you would the table.
