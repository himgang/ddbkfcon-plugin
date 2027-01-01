# Contributing

This project is for testing only so far; the [release plan](docs/release-plan.md) lists what is missing. Please discuss substantial changes in an issue or pull request before investing in implementation. Keep changes focused, include tests for behavior changes, and describe how they were exercised. Do not claim compatibility or delivery guarantees without evidence.

## Developer Certificate of Origin

Every commit submitted for inclusion must carry your `Signed-off-by` trailer. By signing off you certify the [Developer Certificate of Origin 1.1](https://developercertificate.org/). Use your real name and an email address you are authorized to use:

```sh
git commit -s -m "Describe the change"
```

Sign off every commit in a series; an existing commit can be amended with `git commit --amend -s` before submission. Follow your organization's contribution policies as well.

## Provenance and licensing

Contributions are under the [Apache License 2.0](LICENSE), subject to its terms. Write original project code; do not copy AWS code into this repository. Refer to upstream APIs and documentation rather than copying implementation. Review licenses and required attribution before adding dependencies or distributing their artifacts; update NOTICE when appropriate. Do not change the Maven group ID or the package name without owner approval.

## Review

Explain design choices, relevant failure modes, and test results in the pull request. Follow the [Code of Conduct](CODE_OF_CONDUCT.md). The project does not yet have an established release or support process.
