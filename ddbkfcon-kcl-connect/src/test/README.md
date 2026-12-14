# Offline KCL regression

Run from the repository root with Java 25 and the Maven dependencies already cached:

```sh
mvn -o verify
```

`KclOfflineRegressionTest` supplies deny-all Java proxies in place of the AWS clients, without configuring credentials or SDK HTTP clients. It verifies that the adapter replaces a preinstalled lease factory, and that with one initialization attempt a scheduler terminates after its first DynamoDB `describeTable` request is denied. Cleanup and thread waits are bounded; a dedicated Surefire fork has a 45-second hard timeout and a 5-second exit timeout for leaked non-daemon threads.

This is only evidence for that denied-first startup path. It does not show complete fail-closed behavior, exercise later failures or processing, or demonstrate that coordination operations can be safely intercepted. The proxies are not a general network or credential sandbox; the offline Maven command also requires cached dependencies. No emulator or AWS account is used by this test.
