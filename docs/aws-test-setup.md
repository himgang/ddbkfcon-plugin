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

IAM roles cost nothing. The script creates no alarms, backups or autoscaling.

## Setup

[Running the AWS test](aws-test-run.md) has the whole sequence, including when to do this.

**1. Give the test machine an identity.** It is not an EC2 instance, so it cannot be handed a role; it needs a login that can switch to one. Install AWS CLI version 2 and set up a profile named `machine`. That login needs no permissions of its own. It must stay valid for the whole unattended run, about 35 hours.

**2. Create the table and roles** with your own admin login. [AWS CloudShell](https://docs.aws.amazon.com/cloudshell/latest/userguide/welcome.html) already has the AWS CLI, so the admin login never has to reach the test machine.

```sh
bash aws-test-table.sh create ap-south-1 ddbkfcon-test-<name> <ARN of the machine's user or role>
```

It shows the account and the capacity already provisioned there, refuses to go over 25 units, and asks you to type the table name before it creates anything:

- the table, with 20 write units, 1 read unit and a stream with new and old images
- `<table>-reader`, a role which can only read that table's stream
- `<table>-writer`, a role which can only put and delete items in that table
- `<table>.config`, the CLI profiles for the test machine, which hold no secret

Only the identity you name can use the two roles.

**3. Add the profiles** in that file to `~/.aws/config` on the test machine, then check both. Each command must print the matching role:

```sh
AWS_PROFILE=reader aws sts get-caller-identity   # for the Connect worker and StreamCheck
AWS_PROFILE=writer aws sts get-caller-identity   # for TestWriter
```

The plugin cannot assume a role itself, so these profiles have the AWS CLI do it. `aws` must be on the worker's `PATH`. The credentials last an hour and are renewed on their own. If renewal still fails after five tries, the connector's task fails and must be restarted.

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
bash aws-test-table.sh status ap-south-1 <table>
```

It prints the stream reads CloudWatch has counted for this table this month. Check it after each step, and **stop above 2 million**. It does not see other tables, and CloudWatch lags by some minutes. The Billing console is the authority on charges. `StreamCheck watch` shows how many shards are open.

## Cleanup

```sh
bash aws-test-table.sh delete ap-south-1 <table>
```

It deletes the table and both roles, after you type the table name. It refuses anything without this script's tag. Run it even if setup failed partway, then remove the profiles and the `machine` login from the test machine.

`scripts/test-aws-test-table.sh` tests the script in a container without a network. LocalStack does not enforce IAM policies, and its image has only version 1 of the CLI, so the permissions and the role profiles are first checked on AWS.
