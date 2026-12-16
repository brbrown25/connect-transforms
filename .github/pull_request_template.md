## Summary

<!-- What changed and why. Link the issue: Closes #NNN -->

## Authorship

AI tools are welcome here; unreviewed AI output is not, and neither are pull requests opened by unattended agents. See the [AI usage policy](https://github.com/brbrown25/connect-transforms/blob/main/AI_POLICY.md).

- [ ] This change comes from a person who understands what it does and why, has run it, and can discuss it in review
- AI assistance: <!-- "none", or the tool and what it did, e.g. "Claude Code drafted the transform; I rewrote the schema handling and wrote the tests" -->

## Checklist

- [ ] Tests added or updated (`make test` and/or `make integration-test`)
- [ ] Commit messages are scoped and reference the issue (`fix(struct-to-json): summary. #123`)
- [ ] `make lint` (checkstyle + Spotless) passes locally
- [ ] `make coverage-verify` passes locally if this touches `src/main`
- [ ] README updated if this adds or changes a transform, a config option, or installation steps
