# AWS test setup within the free tier

**Not approved to run.** This prepares the [proposed AWS test](design-review.md#proposed-aws-test). `scripts/aws-test-table.sh` has run only against LocalStack, never against AWS.

## What the free tier covers

Per month, per Region and per paying account, [DynamoDB includes](https://aws.amazon.com/dynamodb/pricing/provisioned/) 25 write units, 25 read units, 25 GB of storage and 2.5 million stream reads. It covers **provisioned** capacity, not on-demand tables. Other tables, and other accounts under the same payer, share it.

| Resource | The test uses | Free |
|---|---|---|
| Write capacity | 20 units | 25 |
| Read capacity | 1 unit | 25 |
| Storage | Under 0.1 GB | 25 GB |
| Stream reads (`GetRecords` calls) | About 0.5 million with 1 open shard, 1.4 million with 4, 2.3 million with 7 | 2.5 million |
| Data sent out of AWS | About 2 GB | 100 GB across AWS |

The stream reads are an upper estimate:

- An idle open shard is read at most twice a second, so 7,200 times an hour. The connector runs for about 35 hours; this counts 40.
- Each of the 152,000 writes adds at most one read.
- `StreamCheck read` stops at 20,000 calls. This counts three runs.

DynamoDB decides how many shards exist. With 8 or more open for the whole test, reads pass the free amount and cost $0.02 per 100,000, about 6 cents for each extra shard. AWS bills capacity by what is provisioned, so writes above it are throttled, not charged.

IAM users cost nothing. The script creates no alarms, backups or autoscaling.

## Setup

Run this with your own AWS login. [AWS CloudShell](https://docs.aws.amazon.com/cloudshell/latest/userguide/welcome.html) already has the AWS CLI, so your admin login never has to reach the test machine.

```sh
bash aws-test-table.sh create <region> ddbkfcon-test-<name>
```

It shows the account and the capacity already provisioned there, refuses to go over 25 units, and asks you to type the table name before it creates anything:

- the table, with 20 write units, 1 read unit and a stream with new and old images
- `<table>-reader`, which can only read that table's stream
- `<table>-writer`, which can only put and delete items in that table
- `<table>.credentials`, a file with one access key for each

Users with keys replace the two roles planned earlier: the test runs unattended for about 35 hours, and a role's temporary credentials would expire. Copy the file to the test machine, `chmod 600` it, and never commit it or paste it into a chat. Then:

```sh
export AWS_SHARED_CREDENTIALS_FILE=<path to the file>
AWS_PROFILE=reader   # for the Connect worker and StreamCheck
AWS_PROFILE=writer   # for TestWriter
```

## Workload

20 write units allow the rates below. One key's large item costs about 744 units per 100 of its changes.

| Step of the test | `TestWriter` keys, writes a second, seconds | Average units a second |
|---|---|---|
| 2. Steady writes | 20, 10, 3600 | 14 |
| 3. Kill, freeze and replace workers | 20, 10, 3600 | 14 |
| Real throttling, after step 3 | 6, 50, 300 | Over 100, so DynamoDB must throttle |
| 4. Natural shard changes | 20, 2, 32400 | 3 |
| 5 and 6. Idle, then stopped | None | 0 |

DynamoDB lets a table save up some unused capacity, so throttling may take a minute or two to begin. The writer repeats a throttled write.

## While it runs

```sh
bash aws-test-table.sh status <region> <table>
```

It prints the stream reads CloudWatch has counted for this table this month. Check it after each step, and **stop above 2 million**. It does not see other tables, and CloudWatch lags by some minutes. The Billing console is the authority on charges. `StreamCheck watch` shows how many shards are open.

## Cleanup

```sh
bash aws-test-table.sh delete <region> <table>
```

It deletes the table, both users and their keys, after you type the table name. It refuses anything without this script's tag. Run it even if setup failed partway, then delete every copy of the credentials file.

`scripts/test-aws-test-table.sh` tests the script in a container without a network. LocalStack does not enforce IAM policies, so whether they allow exactly what the test needs is first checked on AWS.
