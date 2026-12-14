---
name: isolated-kafka-broker-test
description: Use when testing Kafka with an isolated broker.
---

# Disposable Kafka tests

- Run broker and clients in a fresh Linux user and network namespace with only loopback enabled; fail closed if namespace setup fails. Cache Maven dependencies first. This isolates host TCP networking, not host filesystem or Unix sockets: use trusted code only, not as a security sandbox.
- For the synthetic Connect supervisor, if `unshare` is unavailable use the documented `--docker` route instead of adding capabilities. Use `--network none`, non-root UID, zero capabilities, `no-new-privileges`, no port mappings, read-only nonrecursive mounts and disposable scratch. Verify the real outside/inside network identities, interface list and loopback usability before formatting the broker. Do not reuse this route to bypass any DynamoDB archive validation.
- Capture `/proc/self/ns/net` in the trusted outer runner before `unshare` and compare with the current identity inside; `/proc/1/ns/net` may be unreadable in a user namespace. Treat passed identities as accidental-invocation guards, not protection against spoofing; the runner is the supported entrypoint.
- Inspect current interfaces with `socket.if_nameindex()` or netlink, not `/sys/class/net`: inherited sysfs can expose the outer namespace's interfaces.
- Verify the broker cluster ID before any topic creation or writes; namespace isolation and an identity check address distinct risks.
- Supervise storage setup, broker and test processes in separate process groups; mask termination signals while registering children, then signal groups and use finite leader-reap deadlines. Clean up every fork in `finally`, escalate to forced termination after a bounded wait, and avoid pipe deadlocks when collecting output. Verify process-group exit before removing temporary data; retain and report the directory if exit cannot be confirmed. Cleanup is best effort: descendants can escape groups, processes can be uninterruptible, and filesystem removal may hang. Test interruptions and inspect observed processes and temporary data without claiming complete cleanup or absolute resource/disk bounds.
- Reject direct test invocation without the runner's namespace guard and loopback-only bootstrap. Treat an externally supplied namespace identity as a guard against accidental misuse, not an authentication boundary; never claim that a cluster-ID check alone prevents writes to a replacement broker after a port is reused.
- Test writes can create broker-internal topics as well as the named test topic; keep all of them within the disposable broker and scope the cleanup claim accordingly.
- Restrict local worker REST clients to the intended loopback endpoint, disable environment proxies and redirects, and bound requests; this prevents a trusted test from accidentally sending control traffic elsewhere.
- A mapped-root namespace can make Java resolve `user.home` to `/root`; explicitly set Maven's `-Duser.home` to the actual home directory.
- For Connect offset and transactional-fencing experiments, follow `references/connect-offsets.md`; distinguish worker, store, broker, and end-to-end evidence. For aborted-record visibility tests, use a non-compacted disposable topic and assert the old records are visible under `read_uncommitted` but not `read_committed`: compaction can otherwise make absence a false positive.
- When using cooperative task barriers, release them in a `finally` covering errors and termination, and identify task incarnations explicitly. A marker written just before a stale poll returns does not prove the worker handled its record: wait for attributable completion or label repeated post-release observations as bounded, not proof of fencing.
