# Contributing

Issues and pull requests are welcome at
[github.com/brbrown25/connect-transforms](https://github.com/brbrown25/connect-transforms).
[CONTRIBUTING.md](https://github.com/brbrown25/connect-transforms/blob/main/CONTRIBUTING.md) covers the workflow, the
build and the tests.

AI-assisted contributions are welcome under the
[AI usage policy](https://github.com/brbrown25/connect-transforms/blob/main/AI_POLICY.md). Report vulnerabilities
privately, as described in the [security policy](https://github.com/brbrown25/connect-transforms/blob/main/SECURITY.md).

## This site

The pages are in `docs/content`, and the navigation is in `docs/mkdocs.yml`. To check and preview a change:

```bash
make docs         # strict build, as in CI
make docs-serve   # preview at http://127.0.0.1:8000
```

Both need Python 3, and install MkDocs into `.venv`. The site is published when a change reaches `main`.
