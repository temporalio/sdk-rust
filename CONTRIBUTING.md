# Contributing to Temporal SDKs

Thanks for your interest in contributing to Temporal SDKs.

This guide describes expectations that apply across Temporal SDK repositories. Each
repository may have additional local conventions, but the guidance below should help
you open issues and pull requests that maintainers can evaluate efficiently.

> [!IMPORTANT]
> Non-Temporal contributors must not solicit user or customer information, including but not limited to workload, use-case, or failure information. Doing so will result in a ban from all Temporal repositories at Temporal's sole discretion.

## Before You Open an Issue

Search the existing issues first. If you find an issue that describes the same bug,
feature request, or design topic, add any relevant details there instead of opening a
duplicate. Use an upvote on the issue to show that it affects you too.

Issues are assigned to people when they are actively working on them. Before taking
on an issue, check whether it is already assigned so you do not duplicate someone
else's work.

Use GitHub issues for actionable bugs and feature work. For usage questions, help
debugging an application, or general discussion, join the relevant
language-specific channel in the
[Temporal community Slack](https://temporal.io/slack) or use the support channel
available to you.

## Bug Reports

When reporting a bug, include enough detail for someone else to reproduce or
understand the problem:

* A short summary of the problem.
* A minimal reproduction, preferably as code that can be copied into a small
  project or test.
* What you expected to happen and what actually happened.
* The SDK version.
* The language runtime version.
* The operating system and architecture.
* Temporal Server or Temporal Cloud details, if the issue depends on service
  behavior.
* Logs, stack traces, workflow histories, or other diagnostics that show the
  failure.
* Whether the behavior is a regression, and the last version where it worked if
  known.

## Feature Requests and Design Changes

Open or join a GitHub issue before starting substantial feature work, behavior
changes, or API design changes. This gives maintainers and other SDK users a chance
to discuss the approach before you invest in a larger implementation.

The relevant language-specific channel in Temporal community Slack is also a good
place for early discussion, but important decisions should still be captured in a
GitHub issue so they are visible and searchable.

Small bug fixes, documentation fixes, and narrowly scoped maintenance changes can go
straight to a pull request.

## Pull Requests

Good pull requests are focused and easy to review:

* Keep each pull request scoped to one logical change.
* Include tests for behavior changes.
* Update public API documentation or doc comments when public behavior changes.
* Add a high-level changelog entry for user-facing changes. The changelogs are split
  by audience: fragments under `changelog/<category>/` serve users of the Rust SDK,
  and the `## Unreleased` section of `crates/sdk-core/CHANGELOG.md` serves users of the
  other Temporal SDKs, whose workers and clients run on Core. The test is whether a user
  of that SDK can observe the change — behavior, an option they set, a log or metric, a
  different interaction with the server. Because the Rust SDK runs on Core too, a
  user-observable change in Core behavior normally belongs in both files; an internal Rust
  API change that a language SDK absorbs inside its own bridge is invisible to its users
  and belongs in neither as a user-facing entry. If language SDK maintainers need to know
  about it (for example, a breaking change to a Rust API a bridge calls), start its Core
  entry with `[lang-internal]`; such entries are not imported into language SDK changelogs
  or release notes. Write each entry from the perspective of the file's audience,
  wording a change that goes in both changelogs separately for each. See
  [the fragment guide](changelog/README.md) for SDK categories and the comment at the
  top of the Core changelog for its headings.
  Independently versioned crates under `contrib/`, and `crates/streams/`, keep their
  own changelogs and fragments; see [contrib guidance](contrib/README.md).
* Describe what changed, why it changed, and what validation you ran.

Run the relevant local checks when practical. CI must pass before a pull request can
be merged.

## Changelog Fragments

Choose a fun, whimsical lowercase kebab-case filename for each Rust SDK fragment.
Keep entries concise, ideally one or two sentences. Each nonempty line becomes one
bullet; keep each entry on one line without a leading list marker. Use `stabilized/`
when a feature is no longer experimental. Do not put pending entries in the root
`CHANGELOG.md`. Run `cargo changelog-check` to validate fragments.

PR CI selects the SDK and Core checks from their changed notes and validates all
independent crate changelogs. Changed independent crates need a new fragment in
their own fragment directory. Internal changes and release preparation PRs can
use the `skip-changelog` label.

## Preparing a Release

Install the pinned `cargo-edit` with `mise install cargo:cargo-edit`, then run:

```bash
cargo prepare-release minor
# For a compatible patch or backport:
cargo prepare-release patch
```

The adapter derives all versions from the current branch's manifests and applies
the requested minor or patch bump to every release group. SDK crates remain in
lockstep, Core/Protos remain in lockstep on `0.x`, and each independently versioned
crate is bumped from its own `0.x` version. A minor bump resets the patch to zero.
Existing version mismatches within a lockstep group are rejected rather than
silently repaired.
Independent crates include `contrib/` members and `crates/streams/`; streams stays
under `crates/` because Core depends on it. Unpublished independent crates are
bumped too; `publish = false` still prevents publication. Patch bumps reject their
`breaking-changes` fragments.

Preparation creates dated sections in the SDK and each independent crate's
changelog and consumes their respective fragments; empty releases are allowed.
Core continues to turn over its existing `Unreleased` section. Use `--dry-run` to validate notes
and preview version/dependency updates without writing files. Preparation also records
the new versions in the tracked lockfiles of the nested Cargo workspaces, for example the WASM fixtures.
Review and commit the manifests, lockfiles, changelogs, and fragment deletions together. If preparation
fails after version updates, inspect the working tree before retrying.

The Create Release workflow validates and generates SDK, Core, and publishable
independent crate release notes before publishing crates. Separate jobs then
create Git tags and draft GitHub releases. SDK tags remain `v<version>`, Core tags
remain `core-v<version>`, and independent crates' tags use
`<package-name>-v<version>`. Draft creation requires the tag to exist; retrying skips
existing drafts and rejects tags that point to another commit. SDK drafts also
append GitHub-generated notes.
The workflow delegates branch checks, notes, publishing arguments, tags, and
drafts to the Rust `release-workflow` binary. Rust also owns changelog check
selection and independent crate validation; these tool-only jobs do not install protoc.
To generate the SDK changelog portion manually:

```bash
cargo release-notes --version 1.2.0 --output release-notes.md
```

Fragments merged after preparation remain pending for the next release. Core
publishing retains its existing range-based notes.

## Things to Avoid

Avoid changes that make review harder without improving the contribution:

* Unrelated refactors mixed into a behavior change.
* Style-only churn.
* Large feature pull requests that were not discussed first.
* License, copyright, or other legal changes without maintainer discussion.

## AI-Generated Contributions

Using AI tools while contributing is acceptable. You are responsible for the
correctness, quality, and maintainability of everything you submit.

Contributors must fully understand the issue they are fixing and be able to explain
the proposed change. We expect that human understanding to be evident in pull
request responses and design discussions. If a contribution's interaction appears
entirely AI-driven, maintainers may close it: it does not provide a benefit over
maintainers using AI tooling themselves.

Thoroughly self-review AI-generated code and documentation before opening a pull
request. Make sure it is correct, tested where appropriate, and consistent with the
style and patterns of the codebase.

Keep AI-assisted changes concise and scoped. Avoid verbose generated prose,
unnecessary comments, or broad rewrites that make the change harder to review.

## Contributor License Agreement

All contributors must complete the Temporal Contributor License Agreement (CLA)
before changes can be merged. A link to the CLA will be posted in the pull request.

## Security Issues

Do not open public GitHub issues for suspected security vulnerabilities. Report them
to security@temporal.io instead.

## Review and CI

Maintainers review pull requests for correctness, compatibility, test coverage,
documentation, and long-term maintainability. Review may require changes before a
pull request can be merged, and it may take maintainers some time to review a
contribution.

CI is the final validation gate. If CI fails, update the pull request or ask for help
if the failure appears unrelated to your change. Some CI gates may wait for a
maintainer to approve or run them.

## Inactive Pull Requests

Maintainers may close inactive pull requests after follow-up if they are no longer
moving forward. If that happens, you are welcome to reopen the pull request or open a
new one when you are ready to continue.

## Community Conduct

Keep discussions respectful, constructive, and focused on the work. Clear context,
specific examples, and patience with review feedback help everyone move faster.
