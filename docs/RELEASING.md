# Releasing

How to cut a release of `connect-transforms`. Releases are driven by [release-please](https://github.com/googleapis/release-please): it keeps an open release pull request describing the next version, and **merging that pull request is the release**. Everything after the merge — tagging, the GitHub Release, signing, and publishing to [Maven Central](https://central.sonatype.com/artifact/com.bbrownsound/connect-transforms) — is automated. Maintainers do not tag by hand and do not publish from a local machine.

## TL;DR

1. Land your work on `main` with [Conventional Commit](https://www.conventionalcommits.org/) messages.
2. Open [pull requests](https://github.com/brbrown25/connect-transforms/pulls) and find the one titled `chore(release): X.Y.Z`, opened by the release bot.
3. Read the `CHANGELOG.md` diff. It is the release notes, and the version in the title is the version you are about to publish.
4. Merge it.
5. Watch the `Release` workflow (`gh run watch`). On success the tag, the GitHub Release with the JARs attached, and the Maven Central publish all exist.

There is no post-release version bump to remember — the next release pull request handles it.

## How versioning works

- **Conventional commits decide the version.** `fix:` bumps the patch, `feat:` bumps the minor, and a `!` or a `BREAKING CHANGE:` footer bumps the major. release-please reads every commit since the last release tag and computes the next version from the largest bump it finds.
- **`gradle.properties` records the last released version**, as `releaseVersion=X.Y.Z` between the `x-release-please-start-version` markers. release-please rewrites that line in the release pull request, along with the matching version strings in `README.md`. Do not edit either by hand.
- **The tag drives what gets published.** `release.yml` strips the leading `v` from the tag and passes the result as `-Pversion=`, so tag `v1.1.0` publishes `1.1.0`.
- Releases use standard [semver](https://semver.org/) and tags are always `vMAJOR.MINOR.PATCH`.

## What happens when you merge the release pull request

1. **release-please** (`.github/workflows/release-please.yml`) sees the merge, creates annotated tag `vX.Y.Z`, and creates the GitHub Release with the changelog entry as its body.
2. **`release.yml`** fires on the tag:
   - **build-and-test** runs `test integrationTest jacocoTestCoverageVerification` and builds the JARs, including the `connectPluginJar` fat JAR. A failure here aborts before anything is published.
   - **publish** builds the project at the tag version, then signs and publishes the library, sources and javadoc JARs to Sonatype (`publishSonatypePublicationToSonatypeRepository closeAndReleaseStagingRepositories`). A version already on Maven Central is skipped, so re-running a partly failed publish is safe. It then attaches every built JAR — including the `connect-plugin` fat JAR, which is a GitHub Release asset only and never goes to Maven Central — to the GitHub Release that already exists.
   - **docker** builds the Kafka Connect image with the plugin, checks that Connect finds it, and pushes it to `ghcr.io/brbrown25/connect-transforms` as `X.Y.Z` and `latest` (`.github/workflows/docker.yml`). It runs last, so a failure here leaves the Maven Central release intact; re-run the failed job.

A `concurrency` group keyed on the tag ensures only one publish per version is ever in flight.

## Snapshots

`.github/workflows/publish-snapshot.yml` publishes a snapshot after every successful `CI` run on `main` (via `workflow_run`, so it never re-runs the test suite). The version is `<next-patch>-<short-sha>-SNAPSHOT` — `build.gradle` derives `<next-patch>` from `releaseVersion` the same way a local build does (see `printVersion`), then the workflow appends the commit's short SHA so each snapshot is a distinct, immutable coordinate instead of a mutable `X.Y.Z-SNAPSHOT` that every push overwrites. It skips a `chore(release): X.Y.Z` commit (that tree is published as a real release by `release.yml` instead) and publishes straight to the Sonatype snapshot repository — no staging, no close/release step. Uses the same `SONATYPE_USERNAME`/`SONATYPE_PASSWORD`/`GPG_SIGNING_KEY`/`GPG_SIGNING_PASSPHRASE` secrets as `release.yml`; nothing additional to configure once those exist.

## Prerequisites (one-time, per repo)

A maintainer must add these secrets before the first real release; none of them exist yet in this repo, and no publish can be attempted without them.

| Secret | Purpose |
| --- | --- |
| `SONATYPE_USERNAME` | Sonatype Central Portal user token name. |
| `SONATYPE_PASSWORD` | Sonatype Central Portal user token secret. |
| `GPG_SIGNING_KEY` | **ASCII-armored** secret key: `gpg --armor --export-secret-keys KEY_ID`. |
| `GPG_SIGNING_PASSPHRASE` | Passphrase for that key. |
| `RELEASE_APP_PRIVATE_KEY` | Private key of the GitHub App that opens the release pull request. See below. |
| `RELEASE_PLEASE_TOKEN` | PAT used to enable auto-merge on Dependabot pull requests, so that those merges trigger CI, Release Please and the snapshot publish. Also opens the release pull request if the app is not set up. Needs read/write access to Contents and Pull requests. |

Notes:

- The GPG key must be ASCII-armored (starts with `-----BEGIN PGP...`).
- The signing public key must be published to a public keyserver so Sonatype can verify signatures.
- The release app, or its fallback, creates the tag and the GitHub Release. `GITHUB_TOKEN` (auto-provided) attaches the JARs.
- **The release app.** A GitHub App opens the release pull request, so that CI runs on it and any maintainer can approve it. Install the app on this repository with read/write access to Contents, Issues and Pull requests. Set the Actions variable `RELEASE_APP_CLIENT_ID` to its client ID, and the secret `RELEASE_APP_PRIVATE_KEY` to its private key. Without the variable, the workflow uses `RELEASE_PLEASE_TOKEN`, and the owner of that token cannot approve the pull request. Without that too, it uses `GITHUB_TOKEN`, and CI does not run on the pull request.
- **Branch protection.** The repository ruleset requires an approving review. The release app opens the pull request, so any maintainer can approve it, including the one who merges it.
- You must also register the `com.bbrownsound` namespace with Sonatype's Central Portal (via a verified GitHub namespace) before the first publish succeeds.

## Before you merge the release pull request

Run the full gate locally if you want early warning — it mirrors what CI and the Release workflow run:

```bash
gradle test integrationTest jacocoTestCoverageVerification checkstyleMain checkstyleTest
```

Then confirm:

- [ ] `main` CI is green for the commit the release pull request is based on.
- [ ] The computed version in the pull request title is the version you actually intend. If a commit was mislabelled (a `feat:` that should have been `fix:`, or a missing breaking-change footer), fix the history or override the version rather than merging the wrong number.
- [ ] The `CHANGELOG.md` diff reads as sensible release notes.

### Overriding the computed version

To force a specific version, add a `Release-As:` footer to a commit on `main` (an empty commit is fine) and release-please will retarget its pull request:

```bash
git commit --allow-empty -m "chore: release 1.0.0

Release-As: 1.0.0"
```

## Verifying the release

- **Workflow:** `gh run watch` (or the Actions tab) — all `release.yml` jobs green.
- **GitHub Release:** appears at `releases/tag/vX.Y.Z` with the changelog entry as the body and the library JAR `connect-transforms-X.Y.Z.jar`, the `-sources` and `-javadoc` JARs, and `connect-transforms-X.Y.Z-connect-plugin.jar` attached.
- **Maven Central:** the sync from Sonatype takes ~15–30 min (search indexing can take longer). Check `https://repo1.maven.org/maven2/com/bbrownsound/connect-transforms/X.Y.Z/`.
- **Docker image:** `docker pull ghcr.io/brbrown25/connect-transforms:X.Y.Z` works without signing in. If the first push created a private package, make it public under the package settings on GitHub.
- **Smoke test:** in a scratch project, resolve `com.bbrownsound:connect-transforms:X.Y.Z` from `mavenCentral()` and confirm it downloads.

## Fallback: releasing without release-please

If the bot is unavailable, the tag push path still works end to end:

```bash
git checkout main && git pull
git tag -a v1.1.0 -m "Release 1.1.0"
git push origin v1.1.0
```

`release.yml` waits ~60s for a GitHub Release to appear and, finding none, creates one itself with auto-generated notes and the JARs attached. Afterwards, update `releaseVersion` in `gradle.properties` and `.release-please-manifest.json` to the version you just published so release-please picks up from the right place.

Do not create the release through the GitHub UI: that pushes the tag and can leave release-please and this workflow racing to create the same release.

## Rollback / mistakes

- **Wrong version in the release pull request:** do not merge. Use a `Release-As:` footer (above) or correct the offending commit message, and release-please will update the pull request.
- **Bad build caught by the gate:** the tag and GitHub Release exist but nothing reached Central. Fix forward and release again; delete the tag and release only if you intend to reuse the version.

  ```bash
  gh release delete v1.1.0 --cleanup-tag
  ```
- **Already released to Maven Central:** the coordinates are **immutable** — you cannot overwrite `1.1.0`. Publish a new patch (`v1.1.1`) with the fix and note the bad version in the release notes.
- **GitHub Release created but Central publish failed:** check the `publish` job logs (signing-key format and Sonatype credentials are the usual causes). Fix the secret, then re-run the failed job from the Actions tab — no need to delete and re-push the tag. Wait until the version shows on `repo1.maven.org` (up to ~30 min) before re-running, so the job skips it instead of failing on a duplicate upload.

## Reference

- Release pull request workflow: [`.github/workflows/release-please.yml`](../.github/workflows/release-please.yml)
- Publish workflow: [`.github/workflows/release.yml`](../.github/workflows/release.yml)
- Snapshot publish workflow: [`.github/workflows/publish-snapshot.yml`](../.github/workflows/publish-snapshot.yml)
- release-please config: [`release-please-config.json`](../release-please-config.json), [`.release-please-manifest.json`](../.release-please-manifest.json)
- Build / publish config: [`build.gradle`](../build.gradle) (`nexusPublishing`, `publishing`, `signing` blocks, version derivation and `printVersion`)
- Version property: [`gradle.properties`](../gradle.properties) (`releaseVersion`)
