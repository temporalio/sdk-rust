# Shared SDK changelog tooling

`changelog-tool` provides release-note operations for SDK repositories. Invoke the
binary from the pinned sdk-rust checkout, passing the parent SDK repository explicitly:

```bash
cargo run --manifest-path <sdk-rust>/crates/changelog-release-notes/Cargo.toml \
  --bin changelog-tool -- <command> --repo <sdk-repository>
```

Commands:

* `update-core --submodule <path> [--revision <ref>] [--fragments changelog]
  [--from <core-revision>]` fetches `origin/main`, updates the Core checkout, and
  imports entries from `crates/sdk-core/CHANGELOG.md` into category fragments.
  The default target is the fetched `origin/main`; an explicit target must resolve
  locally after that fetch. The range starts at the checked-out Core commit unless
  `--from` supplies a migration baseline. Updates must move forward along the
  current history, including when an explicit baseline is supplied.
  Core must be initialized and clean. Unchanged pins create no fragments.
  Filenames are generated from petname's large word lists, with collision retries;
  affected categories share a stem. Each complete Core entry becomes one line,
  without its source list marker and prefixed with `Core: ` to distinguish it
  from language SDK changes. Inline Markdown is preserved; unsupported block
  Markdown and unknown categories cause an error before the checkout changes.
  Core entries beginning with `[lang-internal]` (after the list marker) are meant
  only for language SDK maintainers and are skipped; `core-notes` and the
  `changelog-release-notes` range interface skip them as well.
  Review and commit the pin and generated fragments together. The command does
  not stage, commit, update language lockfiles, or resolve bridge compatibility.
  Import failures remove newly created files and restore the original checkout;
  any rollback failures are reported for manual recovery.

* `check [--changelog CHANGELOG.md] [--fragments changelog] [--base <sha> --head HEAD] [--require-new | --require-no-fragments]`
  validates changelog fragments and (if provided) the changelog itself.
  For PRs, `--require-new` requires an added fragment since `--base` rather
  than only edits or deletions. The checkout must match `--head`. The calling
  workflow handles override labels and checks out the PR's synthetic merge result.
  For releases, run `check --require-no-fragments` on the checkout to be published.
  It fails and lists any pending fragments. The fragment directory's `README.md`
  does not count.
* `prepare --version <version> --date YYYY-MM-DD [--changelog CHANGELOG.md]
  [--fragments changelog]`
  validates all pending notes, writes the dated release into the changelog, and
  removes the consumed fragments. Empty releases are allowed; duplicate versions
  are always rejected. Validation failures leave the
  changelog and fragments intact.
* `release-notes --version <version> [--date YYYY-MM-DD] [--submodule <path>] [--changelog CHANGELOG.md]
  [--from <ref>] [--to <ref>] [--output <file>]` generates publishing notes.
  It extracts the body of `## [<version>]` from the SDK changelog and places it
  under `## Notable Changes` in the generated output. It rejects Unreleased sections,
  duplicate release sections, and missing release sections; `--date` also verifies
  the selected release date.

  With `--submodule`, `--from` and `--to` identify revisions in the SDK repository.
  The command reads the Core submodule pins at those revisions and appends Core
  commit links under `### SDK Core Commits` if there are any. When `--from` is
  omitted, it selects the greatest numeric SDK release tag below the requested
  version, accepting an optional `v` prefix (for example, `1.9.0` or `v1.9.0`).

  Without `--submodule`, the output contains only the completed changelog notes;
  Git history is not read. `--from` and `--to` apply only with `--submodule`.
  Rust's publishing workflow supplies this output to `gh release create` using
  `--notes-file` alongside `--generate-notes`, so GitHub appends its generated
  release summary.

  `--to` defaults to `HEAD`. Core changelog entries are imported by `update-core`
  and included in the prepared SDK changelog; this command extracts completed
  notes and adds commit links.
  Output goes to stdout unless a file is supplied. Relative output paths resolve
  against `--repo`; absolute output paths are also supported.
* `core-notes --version <version> --submodule <path> [--from <tag> --to HEAD]`
  resolves Core revisions from the parent repository's Git links and produces
  the existing Core changelog/commit notes. Without `--from`, it selects the
  greatest numeric release tag below the requested version, with or without a `v`
  prefix. SDKs with other tag
  conventions should pass their previous tag explicitly.

Changelog and fragment paths are relative to `--repo`. Fragments are `.md` files
directly inside `added`, `stabilized`, `changed`, `deprecated`, `breaking-changes`,
`fixed`, or `security` folders. Use `stabilized` for features that are no longer
experimental. The folder supplies the category. Write a concise entry,
ideally one or two sentences, without a leading list marker (`-`). Write each entry
entirely on one line: assembly turns each nonempty line into a separate list item.
A fragment may contain multiple entries; their order is preserved and blank lines
are ignored.
Entries can contain inline Markdown and documentation links.
Use fun, whimsical lowercase kebab-case filenames such as `dancing-marshmallow.md`.
The root fragment-directory README is ignored. Empty files, unexpected folders,
misplaced files, nested folders, and symlinks are rejected.

Assembly inserts a dated release immediately after `# Changelog`, groups notes in
the folder order above, and sorts filenames within categories. Existing releases
are unchanged. Breaking changes use the heading `### :boom: Breaking Changes`.
Migrate pending Unreleased notes into fragments and remove that
section before adopting `prepare`; there is no new Unreleased section.

SDK adapters update their version files and refresh their lockfile first, then
invoke `prepare` with the new version and release date. The tool owns changelog
writes and fragment consumption; adapters retain Git commits and PR creation.
If validation fails, SDK-specific version and lock changes remain in the local
worktree for inspection. File-system failures can also leave partial preparation;
stop before committing and inspect the changes before retrying. If fragments
land after preparation but are part of the commit you intend to release, fold
their entries into the prepared section and remove the fragment files before publishing.

To migrate an SDK, build the new command from a separate sdk-rust checkout and
invoke `update-core` with `--repo <sdk>`, `--revision <new-tool-commit>`, and
`--from <Core-pin-at-the-latest-SDK-release>`. This backfills changes already pinned
since the last release while adopting the new tool. Use the explicit baseline
only once, to avoid importing the same entries again. Subsequent updates run the
tool from the SDK's pinned submodule and use the checked-out commit as the baseline.

The existing `changelog-release-notes --from <sha> --to <sha>
[--changelog rust|core]` interface remains available. Its history traversal includes
fragments beside the selected master changelog, allowing ranges across migration
and assembly without duplicating notes. Rust SDK contributions use root `changelog/`
fragments. Its `prepare-release minor|patch` adapter derives versions from the current
branch's manifests and applies the same bump to all three groups: lockstep SDK,
lockstep Core/Protos, and independently versioned crates (`contrib/` members and
`crates/streams/`). It rejects existing mismatches within lockstep groups and
invokes shared preparation for the root and per-crate independent changelogs.
Patch bumps reject independent crate breaking-change fragments. `--dry-run`
validates all notes and previews version changes without
writing files.

Preparation builds a `ReleasePlan` containing version updates and fully rendered
`PreparedChangelog` values before making changes. Applying the plan writes those
same contents and consumes their recorded fragments without re-reading or
re-rendering them. `ReleaseGroup` owns package classification; versions and paths
remain typed internally, with GitHub Actions JSON formatting at the output boundary.

`plan-release-publish` emits `packages` (unpublished crates.io packages) and
`releases` (SDK, Core, and each publishable independent crate's notes paths and tag)
as JSON-valued GitHub Actions outputs. Release metadata includes already-published
versions so publication retries can still complete tags and drafts.
Core's changelog retains its Unreleased workflow.
See the repository [contributing guide](../../CONTRIBUTING.md#preparing-a-release).

## Rust workspace workflow commands

These commands implement repository-specific policy without adding it to the shared
fragment format:

* `changelog-tool select-checks --base <sha> [--head HEAD]` emits `sdk` and `core`
  GitHub Actions outputs based on changed notes.
* `changelog-tool check-independent [--base <sha>] [--head HEAD]` validates every
  independently versioned crate's changelog and fragment directory, including
  streams under `crates/`. With `--base`, each
  changed independent crate must have a newly added fragment; editing an existing
  fragment is not sufficient.
* `release-workflow validate-branch --git-ref <ref>` requires `main` or a
  `releases/<major>.<minor>.x` branch matching the SDK manifest version.
* `release-workflow notes --output-dir <directory>` validates all publishable
  release notes before writing them. Core uses the previous reachable Core tag,
  falling back to the previous SDK tag; other crates use their completed changelogs.
* `release-workflow publish --packages '<JSON array>'` invokes Cargo with the
  selected packages. An empty array is a no-op for publication retries.
* `release-workflow tag --commit <sha> --remote <remote>` validates existing
  local and destination-remote release tags, including annotated-tag targets.
  Missing tags are pushed together without force using an atomic push; remotes
  without atomic-push support are rejected. Matching remote tags are left unchanged,
  so retries preserve annotations even when those tags are absent locally.
* `release-workflow draft --tag <tag> --notes-dir <directory>` requires an existing
  tag and uses the package's notes. It skips existing GitHub releases and adds
  GitHub-generated notes only for the SDK release. GitHub API errors are not
  treated as evidence that a release is absent.

Invoke these binaries with `cargo run --locked -p changelog-release-notes --bin
<binary> -- <command>`. They also accept `--repo <directory>`. Only `publish`
builds SDK crates and needs protoc; the other commands build just this tooling
crate. `publish`, `tag`, and `draft` perform external writes and are intended to
run in the release workflow after approval.
