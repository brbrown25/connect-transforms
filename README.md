# Custom Kafka Connect Transforms

[![Maven Central](https://img.shields.io/maven-central/v/com.bbrownsound/connect-transforms)](https://central.sonatype.com/artifact/com.bbrownsound/connect-transforms)
[![Snapshots](https://img.shields.io/badge/snapshots-Sonatype%20Central-green)](https://central.sonatype.com/repository/maven-snapshots/)
[![CI](https://github.com/brbrown25/connect-transforms/actions/workflows/ci.yml/badge.svg)](https://github.com/brbrown25/connect-transforms/actions/workflows/ci.yml)
[![codecov](https://codecov.io/gh/brbrown25/connect-transforms/branch/main/graph/badge.svg)](https://codecov.io/gh/brbrown25/connect-transforms)
[![License](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](https://opensource.org/licenses/Apache-2.0)
[![GitHub release](https://img.shields.io/github/v/release/brbrown25/connect-transforms)](https://github.com/brbrown25/connect-transforms/releases)
[![Docs](https://img.shields.io/badge/docs-GitHub%20Pages-blue)](https://brbrown25.github.io/connect-transforms/)

Single Message Transforms (SMTs) for Apache Kafka Connect.

**[Documentation](https://brbrown25.github.io/connect-transforms/)**

| Transform | What it does |
| --- | --- |
| [`StructToJson`](https://brbrown25.github.io/connect-transforms/transforms/struct-to-json/) | Turns one or more fields of a record into JSON strings. Works with Protobuf, Avro, JSON Schema and schemaless records, on keys and values |

## Quick start

From version 0.2.0 on, each release publishes a Kafka Connect image with the plugin, and attaches the plugin JAR to the [GitHub release](https://github.com/brbrown25/connect-transforms/releases):

<!-- x-release-please-start-version -->
```bash
docker pull ghcr.io/brbrown25/connect-transforms:0.2.0
```
<!-- x-release-please-end-version -->

Then add the transform to a connector. This writes the field `payload` as JSON to a new field, `payload_json`:

```properties
transforms=toJson
transforms.toJson.type=com.bbrownsound.kafka.connect.transforms.StructToJson$Value
transforms.toJson.field.mappings=payload:payload_json
```

See [Getting Started](https://brbrown25.github.io/connect-transforms/getting-started/) for the other ways to install it, including Maven Central, and the [configuration reference](https://brbrown25.github.io/connect-transforms/reference/configuration/) for every option.

## Building and testing

You need JDK 17, and Docker for the integration tests.

```bash
make build              # build without tests
make test               # unit tests
make integration-test   # against real Kafka, Schema Registry and Kafka Connect
```

[CONTRIBUTING.md](CONTRIBUTING.md) has the rest.

## CI/CD

This project uses GitHub Actions for continuous integration and deployment:

### Workflows

| Workflow | Trigger | Description |
|----------|---------|-------------|
| **CI** | Push to main, PRs | Runs unit tests, integration tests, coverage reports |
| **PR Checks** | Pull requests | Checkstyle, dependency review, multi-JDK testing |
| **Release Please** | Push to main | Maintains a release pull request from Conventional Commits; merging it tags and creates the GitHub Release |
| **Release** | Tag push (`v*`) | Builds, signs and publishes to Maven Central, then attaches JARs to the GitHub Release and pushes the Docker image |
| **Docker** | PRs that change the image, releases | Builds the Kafka Connect image and checks that Connect finds the plugin; a release pushes it to `ghcr.io` |
| **Docs** | Changes to `docs/` | Builds the documentation site; a push to `main` publishes it |

### Creating a Release

Releases are driven by [release-please](https://github.com/googleapis/release-please): merging its release pull request **is** the release. Maintainers do not tag by hand or publish from a local machine.

1. Land changes on `main` with [Conventional Commit](https://www.conventionalcommits.org/) messages (`fix:`, `feat:`, `feat!:`/`BREAKING CHANGE:`, etc.) — these decide the next version.
2. Open [pull requests](https://github.com/brbrown25/connect-transforms/pulls) and find the one titled `chore(release): X.Y.Z`, opened by the release bot.
3. Review the `CHANGELOG.md` diff — it is the release notes.
4. Merge it.
5. The `Release Please` workflow creates tag `vX.Y.Z` and the GitHub Release. The tag push then triggers the `Release` workflow, which runs the full test suite, signs and publishes the library, sources and javadoc JARs to Maven Central, attaches the connect-plugin JAR (and the others) to the GitHub Release, and pushes the Docker image.

See [docs/RELEASING.md](docs/RELEASING.md) for the full process, the required secrets, and the hand-pushed-tag fallback.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md). AI-assisted contributions are welcome under the terms of [AI_POLICY.md](AI_POLICY.md).

## License

This project is licensed under the Apache License, Version 2.0.

## Trademarks

Apache Kafka and Apache Kafka Connect are either registered trademarks or trademarks of the Apache Software Foundation in the United States and/or other countries.
