# Running the AWS test

**It ran once, in December 2026: see the [results](aws-test-results.md). Running it again needs the owner's approval.** This is the exact sequence for the [AWS test](design-review.md#proposed-aws-test). Read [the setup and cost](aws-test-setup.md) first.

`scripts/aws_test_run.py` runs Kafka and the connector on this machine, on loopback only. It keeps everything in one directory and never deletes it.

## Sequence

"Owner" steps need your own AWS login or your approval.

| | Who | Command | Time |
|---|---|---|---|
| 1 | Owner, in CloudShell | `bash aws-test-table.sh create ap-south-1 ddbkfcon-test-<name> <machine ARN>` | 2 minutes |
| 2 | Owner | Add the printed profiles to `~/.aws/config` here | 1 minute |
| 3 | Test machine | Build, as below | 1 minute |
| 4 | Owner approves | `python3 scripts/aws_test_run.py prepare <directory> <stream ARN> --delivery <exactly-once or at-least-once>` | 1 minute |
| 5 | Test machine | `python3 scripts/aws_test_run.py start <directory> --until throttle` | About 2.5 hours |
| 6 | Owner and test machine | Review the report. In CloudShell: `bash aws-test-table.sh status ap-south-1 <table>` | |
| 7 | Test machine | `python3 scripts/aws_test_run.py start <directory> --until offline` | About 58 hours |
| 8 | Owner, in CloudShell | `bash aws-test-table.sh delete ap-south-1 <table>` | 2 minutes |

The connector starts for the first time in step 5. Start step 7 within 23 hours of the end of step 5. Later, the connector refuses to read, and the test needs a new table and directory. Each delivery guarantee needs its own run, with its own table and directory.

```sh
export JAVA_HOME=<JDK 25> KAFKA_HOME=<Kafka 3.9.1>
mvn package
mvn -pl ddbkfcon-connector dependency:build-classpath -DincludeScope=runtime -Dmdep.outputFile=target/runtime-classpath.txt
```

`prepare` checks that the clock is synchronized and that both profiles are the right roles. Typing the table name there **is the approval** for the connector to read that stream.

## Steps of the run

| Step | Time | Passes when |
|---|---|---|
| `listing` | 1 minute | The raw stream matches what the code assumes, before the connector reads it |
| `steady` | 1 hour | Every change is in Kafka once and in order. With at-least-once delivery, here and below, changes may repeat and the report counts them |
| `crash` | 1 hour | The same, while workers are killed, or frozen and replaced, about every 5 minutes |
| `throttle` | 5 minutes | The same, while DynamoDB refuses some writes. Says so if none was refused |
| `shards` | 9 hours | The same, and the raw stream is checked again. Says so if no shard changed |
| `idle` | 24 hours | The connector keeps running without changes, and then delivers new ones |
| `offline` | 24 hours | Started again with day-old unread changes, the connector refuses to read and writes nothing |

## While it runs

```sh
python3 scripts/aws_test_run.py status <directory>
python3 scripts/aws_test_run.py stop
```

It runs as the systemd user unit `ddbkfcon-aws-test`, so it outlives the terminal, but not a restart of the machine.

- **Stopped for good:** a change was lost, duplicated (unless delivery is at least once), reordered or wrong, the connector halted, or stream reads passed 2 million. It stops the connector and will not run again. Keep the directory.
- **Interrupted:** a process, the network or AWS failed, or someone stopped it. Nothing wrong was found. Use `start` again within 23 hours; it repeats the unfinished step.
- **Outage:** if the network or AWS fails for longer than the connector's own retries, the runner starts the worker again, at most 10 times. Each one is in the report.

The count of stream reads leaves out the AWS client's own retries. It adds 2,000 for the running worker and for each killed one, whose last reads are not reported yet or ever.

`report.log` has the results. The other logs in the directory have the details.
