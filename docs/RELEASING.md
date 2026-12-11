# Releasing Passlet

Use the repository-local [release-passlet skill](../.agents/skills/release-passlet/SKILL.md) for the release checklist, including package metadata publication.

## Conventions

Following pareto-mac, distribution uses Developer ID Application signing,
hardened runtime, notarization and stapling. Following canario/trak/vend and
pareto-linux, CI uses pinned actions, minimal job permissions, concurrency
control, tests, coverage artifacts, and dependency update PRs. Pushing `vX.Y.Z-prepare` builds and signs the artifacts without publishing. Add the generated package metadata to the same PR, squash-merge it, then push `vX.Y.Z` at the merged commit to publish the prepared artifacts. The final tag includes the matching Nix package metadata and both plugin versions. Keep release immutability enabled.

Do not copy product-specific Fly deployments, Setapp distribution, Sentry symbol
uploads, or automatic dependency merging into this CLI project.

## One-time repository setup

1. The public repository is `paretosecurity/passlet`, licensed MIT. Do not
   publish development evidence, credentials, provisioning profiles, or builds.
2. Require CI's Linux and macOS test jobs on main; require reviewed PRs. Disable
   force pushes and branch deletion. Enable secret scanning/push protection where
   available. Use a `release` environment restricted to release tags (`v*`). Review the v0.2 [maintainer-policy settings proposal](REVIEW-POLICY.md) before enabling release signing. Repository settings have not been applied by this branch.
3. Register an explicit production Apple App ID such as `dev.passlet.app` on the
   signing team. Create a Developer ID provisioning profile authorizing its
   Keychain access group. The existing Mac Development profile is not a release
   credential and cannot be used for distribution.
4. Export the Developer ID Application certificate and its private key as a
   password-protected p12, using the team's approved credential handling process.
   Set environment secrets `APPLICATION_CERTIFICATE_DATA` (base64 p12),
   `APPLICATION_CERTIFICATE_PASSPHRASE`, `PROVISIONING_PROFILE_DATA` (base64 profile),
   `NOTARIZATION_USERNAME`, and `NOTARIZATION_PASSWORD` (Apple app-specific password).
   Set environment variables `PASSLET_SIGNING_IDENTITY` (certificate fingerprint)
   and `APPLE_TEAM_ID`. No GitHub App credentials are needed in CI.
5. The production bundle ID has a separate Keychain access group. Import user
   credentials through the production signed helper; do not silently broaden the
   prototype's Keychain ACL or copy stale bootstrap tokens. Fresh GitHub user
   authorization may be needed.

## Local checks

`make check` runs module verification, formatting, vet, race tests and coverage.
`make build` builds the local CLI and Linux amd64 CLI. Run these commands inside
`nix-shell`; all CI and release commands use the same `nix/flake.lock`. Apple
SDK, signing, and notarization tools come from the macOS runner.

Linux archives are built with the `agentonly` Go build tag, which leaves Approver out of the binary. `make check` also vets and tests that build, and `make build` cross-compiles it.

On macOS, `make macos` builds the development helper using
`PASSLET_PROVISIONING_PROFILE` and `PASSLET_SIGNING_IDENTITY`. The default keeps
the existing prototype identity. The icon source is `assets/passlet.png`;
`scripts/icon.sh` creates all required icon sizes and the icns bundle.

## Prepare and validate a release

Before pushing the preparation tag, update documentation and confirm the candidate's documentation preview build and link checks pass. Finalize documentation before signing, since publication only permits generated release-label replacements afterward. Website design and SEO audits are outside the release gate. Production PageSpeed audits run monthly through [the ops domain-health audit](https://github.com/teamniteo/ops/tree/main/.agents/skills-local/domain-health).

Open the release PR in this repository against main. Include concise, user-facing notes in `docs/releases/vX.Y.Z.md`, describing changes since the previous published release and linking to the full changelog. Both workflow phases require this nonempty file. Finalize the notes before preparation, because source verification rejects later changes to them. After its CI passes, push an unused preparation tag such as `v0.4.2-prepare` at its exact reviewed head commit. Preparation verifies the PR is still open, the tag points to its current head, and its latest PR CI run passed. Fork PRs are rejected. Review that commit, including workflow and build-script changes, before approving signing. Both preparation and final publication require approval under the existing `release` environment, restricted to `v*` tags. No signing credentials are available to PR workflows.

Preparation reuses the exact candidate’s passing product CI, builds Apple Silicon macOS binaries, verifies Developer ID signing, notarizes, staples, assesses Gatekeeper, and builds Linux archives, `.deb` and `.rpm` packages, and SHA-256 sums. It saves `passlet-release-assets` and `passlet-package-updates` as workflow artifacts. It does not create a GitHub release or the final version tag.

Preparation then tests the Linux archives themselves. Each archive runs natively on an amd64 and an arm64 runner, which checks its version and that `passlet approver` refuses to run. On the same runners, the `.deb` is installed and removed with apt, and the `.rpm` is installed with dnf in a Fedora container. The amd64 archive also replaces the source build as the Agent in the NixOS integration test, so the binary we publish pairs, requests grants and uses Git end to end. Publication only accepts a preparation run where all of these passed. To rerun them against an earlier preparation that includes the Linux packages, start the `Test Linux release archives` workflow with that run ID and version.

Stapling and ticket validation retry the observed Apple connection-loss error (`NSURLErrorDomain Code=-1005`, exit 68) up to four attempts, waiting 15, 30, and 45 seconds between attempts. Other failures stop immediately. These retries reuse the signed, notarized app without rebuilding or resubmitting it.

After successful preparation, the Release metadata workflow regenerates and verifies package metadata and docs version labels, commits them to the same PR, and dispatches CI. It refuses to update a PR whose head moved since preparation. It runs the release scripts from `main`, so merge changes to them before preparing a release that depends on them. The release JSON identifies the exact preparation run and source SHA, and records the digest of `passlet_X.Y.Z_SHA256SUMS`, which pins the `.deb` and `.rpm` packages. Do not edit generated files, invent checksums, or bump plugin versions separately.

CI verifies the successful preparation, unchanged source, archive checksums and exact regenerated metadata before reusing the preparation's product-test evidence. Generated metadata updates use this lightweight path. Source changes run the full platform tests. Required check names remain the same, and verification failures block them.

Review the generated metadata and squash-merge the release PR, then push the final `vX.Y.Z` tag at that commit on main. Only those five generated metadata files and the generated `AddedIn` version replacements may differ from the prepared source. Verification compares file contents rather than requiring the pre-squash commit to be an ancestor, so code and metadata can land as one commit. If a rebase or merge resolution changes other files, prepare a new release rather than publishing binaries for different code. Merge immediately before final publication: consumers following main can see the new package URLs before the assets are public, so do not leave this intermediate state deployed.

The publication job downloads assets from the recorded preparation run. It checks that the run succeeded in this repository's Release workflow, matches the preparation tag and source SHA, and that the tagged source tree has no unprepared changes, including changes introduced while rebasing or squashing. It verifies the archive checksums and regenerates all five metadata files, requiring exact matches with the final tag. Only then does it create a draft release with the reviewed notes from `docs/releases/vX.Y.Z.md`, upload the archives, Linux packages and checksum file, and publish. It never rebuilds the approved artifacts.

Do not publish an empty release in the GitHub UI. Publication makes the assets and final tag immutable. Never move either tag or overwrite release assets. If a run fails after draft creation, inspect its uploaded assets before choosing recovery; a blind rerun cannot replace existing assets. Expired preparation artifacts require a new preparation and fresh review of the release PR before publication. Release titles and notes can still be edited after publication.

Consumers can pin `github:ParetoSecurity/passlet/vX.Y.Z` after publication: the final tag contains the package hashes and plugin versions for that release. See [package maintenance](../packaging/README.md).

Keep the CLI and helper together inside the signed bundle.
`PassletHelper` stays the main executable because macOS accepts the Keychain
entitlement and provisioning profile only there. The bundle contains the CLI and approval helper only.
The build signs the CLI before the outer helper bundle.

Preparation and publication have separate tag triggers and environment approvals; publication reuses the verified signed artifacts. Keep
GitHub parent credentials, refresh tokens, and app client secrets out of all CI
secrets, artifacts, logs, and screenshots.

## Release validation

The v0.1.0 release workflow successfully built, signed, notarized, and attached
artifacts using the configured distribution credentials:
[successful release run](https://github.com/ParetoSecurity/passlet/actions/runs/41110201864).
That historical run used the previous publish-first trigger. The current workflow retains the signing environment, credentials, and Developer ID authority check while publishing only after asset upload. New toolchain changes still need validation
in the release workflow; local checks do not establish production Keychain behavior.

## Local preparation results

- Go module verification, vet and race tests passed; internal package statement
  coverage was 77.4%. CLI entry-point coverage is currently 0%; existing workflow
  tests exercise the underlying client/transport/credential components.
- Five signing-metadata tests passed, including rejection of development,
  expired, wildcard and prototype profiles for production releases.
- actionlint and shellcheck passed. Redacted gitleaks scans of cmd, internal,
  macos, scripts, skills and .github found no secrets. Local ignored bootstrap
  credentials still exist and must never be added to Git.
- The arm64 development helper builds, embeds the icon, and passes codesign
  verification with the existing development identity.
- Linux arm64 CLI cross-build
  passed. They have not been runtime-tested on those architectures.
- Developer ID signing and notarization passed in the release run linked above.
  Production Keychain interaction is a separate manual check.

For the packaged Claude skill, configure `PASSLET_ENDPOINT` on the agent machine
to the approving user's Mac before starting Claude. Existing installed personal
skills are not modified by editing the release source.

## v0.2 controls

See [REVIEW-POLICY.md](REVIEW-POLICY.md) for built-in PR/release approval settings, protected paths, and remaining administrator limitations. A matching CODEOWNERS list or roadmap statement is not enforcement. PR CI receives no signing credentials or cache-write secret. Release signing remains behind its protected environment. The historical v0.1 results above do not establish v0.2 validation.

## Documentation release labels

Preparation generates docs updates alongside package metadata in `passlet-package-updates`. Standalone `<AddedIn version="unreleased" />` components in MDX become `<AddedIn version="X.Y.Z" />`. Fenced examples and inline code are preserved. Copy the generated docs into the release PR together with the package files. Publication verification allows only the exact version replacements, rejecting any other documentation change after signing.

The website verifies published GitHub releases at build time. Numeric labels whose release is not yet published still read “Merged, not yet released”. A successful publication triggers a website rebuild so they become “Added in version X.Y.Z”. All unreleased markers in the prepared candidate belong to that release, so exclude docs for unshipped features before preparing a selective release.
