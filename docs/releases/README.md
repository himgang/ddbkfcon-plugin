# Making a release

Build from a clean checkout of the release commit, with Java 17. On one machine, the same commit gives the same ZIP. CI builds one with another checksum.

```sh
mvn clean verify
mvn -pl ddbkfcon-connector dependency:build-classpath -DincludeScope=runtime -Dmdep.outputFile=target/runtime-classpath.txt
mkdir release && python3 scripts/build_archive.py release
```

Before publishing, run the `CONNECT_ARCHIVE_ONLY` [live test](../testing.md#live-kafka-tests) on the same commit and machine, and check that it prints the same SHA-256 as the ZIP.

## GitHub

Tag the commit `v<version>`. Attach the ZIP and a `.sha256` file, use the release notes in this folder, and mark it as a pre-release.

## Maven Central

**A version published here can never be changed or removed.** Publish on GitHub and check that release first.

Maven Central also needs sources, Javadoc and a signature for every file:

```sh
mvn -pl ddbkfcon-connector -Ddoclint=none -Dshow=package \
  org.apache.maven.plugins:maven-source-plugin:3.3.1:jar-no-fork \
  org.apache.maven.plugins:maven-javadoc-plugin:3.11.2:jar
python3 scripts/build_central_bundle.py release/ddbkfcon-<version>.zip release/central-bundle.zip --key <key ID>
```

Upload the bundle at [central.sonatype.com](https://central.sonatype.com/publishing) and wait for it to validate. Nothing is public until someone presses **Publish** there.

It holds the parent POM and `io.github.himgang:ddbkfcon-connector`, with the installable ZIP under the classifier `plugin`. The `ddbkfcon-kcl-connect` module holds earlier experiments and is not published.
