# Contributing to connect-transforms

Thanks for your interest in contributing.

## Before you start

- **Found a bug?** Open a [bug report](https://github.com/brbrown25/connect-transforms/issues/new?template=bug_report.yml). The form asks for the Connect version, the converter you use (Protobuf, Avro, JSON Schema) and the config, because most reports cannot be reproduced without them.
- **Want a feature?** Open a [feature request](https://github.com/brbrown25/connect-transforms/issues/new?template=feature_request.yml) and describe the problem before the solution.
- **Found a vulnerability?** Do not open an issue. Follow [SECURITY.md](SECURITY.md).
- **Planning a change?** Link it to an issue. If none exists for what you want to do, open one first, even for a small fix, and wait for a response on anything non-trivial.

## AI-assisted contributions

AI tools are welcome; unreviewed AI output is not. Disclose AI use, understand and verify what you submit, and be the person who answers in review. Pull requests opened by autonomous agents are closed without review. The full rules are in [AI_POLICY.md](AI_POLICY.md) and they apply to issues as well as code.

## Building and testing

You need JDK 17 and, for the integration tests, a running Docker daemon. A `Makefile` wraps the Gradle tasks:

```bash
make build              # build the project (skip tests)
make test               # run unit tests
make integration-test   # run integration tests (requires Docker)
make all-tests          # unit + integration tests
make coverage-verify    # run tests and verify coverage thresholds
make lint               # checkstyle + spotless check
make lint-fix           # auto-fix formatting with Spotless
make ci                 # the full build GitHub Actions runs: lint, test, coverage-verify
```

Run `make help` for the full list, or call Gradle directly, e.g. `./gradlew test --tests '*StructToJsonTest'`.

- Tests use JUnit 5. Integration tests (`src/integration-test/java`) use Testcontainers to run against real Kafka, Schema Registry and Kafka Connect.
- Cover behaviour changes with tests. A bug fix starts with a test that fails without the fix.
- `make lint` runs checkstyle (`config/checkstyle/checkstyle.xml`) and Spotless formatting checks; run `make lint-fix` before committing if it fails.
- `make coverage-verify` enforces the project's JaCoCo coverage thresholds.

## Commits and pull requests

- Commits are scoped, e.g. `fix(struct-to-json): handle null nested fields. #123`, and reference the issue where one exists. The commit type (`feat`, `fix`, `deps`, `chore`, `docs`, `test`) drives the changelog once release-please is adopted.
- Use the body to say why the change is being made. The diff already shows what changed.
- Fill in the [pull request template](.github/pull_request_template.md), including the authorship confirmation.
- A pull request needs passing CI and one approving review.

## License

By contributing, you agree that your contributions are licensed under the [Apache License 2.0](LICENSE).
