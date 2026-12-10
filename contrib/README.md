# Independently versioned crates

These workspace members have their own `0.x.y` versions and changelogs. They are
released alongside the Rust SDK, but their version numbers are not in lockstep
with it or with each other. `publish = false` continues to prevent publication.
`temporalio-streams` follows the same independent versioning policy, but lives in
[`crates/streams/`](../crates/streams/) because Core depends on it.

Every release bumps all contrib versions, even when a crate has no source changes:

- `cargo prepare-release minor` bumps SDK, Core/Protos, and each contrib crate's
  minor version, resetting patches to zero.
- `cargo prepare-release patch` bumps patches in all groups, including on backport branches.
- Breaking contrib changes require a minor bump, never a patch bump.

SDK dependencies use `~major.minor.patch` requirements so existing contrib releases
do not automatically adopt a new SDK minor line. SDK patch releases must preserve
compatibility. On a backport branch, release preparation bumps the versions on
that branch rather than the versions on `main`.

## Changelogs

Each crate owns `CHANGELOG.md` and fragments under `changelog/<category>/`.
Use the same categories and file format as the [SDK fragments](../changelog/README.md).
Describe contrib-only changes here instead of in the root SDK changelog; changes
to both contrib and SDK behavior may need entries in both places.
Historical entries from before this split remain in the [Rust SDK changelog](../CHANGELOG.md).

For example:

```bash
cargo changelog-check --changelog contrib/aws-s3driver/CHANGELOG.md \
  --fragments contrib/aws-s3driver/changelog
cargo run -p changelog-release-notes --bin changelog-tool -- check-independent
cargo release-notes --version 0.4.0 \
  --changelog contrib/aws-s3driver/CHANGELOG.md
```

`cargo prepare-release` prepares all of these changelogs, including empty releases.
Contrib Git tags use `<package-name>-v<version>`, for example
`temporalio-aws-s3driver-v0.4.0`, with a separate draft GitHub release per published crate.
