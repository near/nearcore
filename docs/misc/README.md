# Overview

This chapter holds various assorted bits of docs. If you want to document
something, but don't know where to put it, put it here!

## Crate Versioning and Publishing

Public crates in the workspace share a single version set in
`[workspace.package].version` in the [workspace manifest](../../Cargo.toml),
inherited by each crate via `version.workspace = true`. The `neard` binary
has its own, independent version in `neard/Cargo.toml` since its release
cadence differs from the public crates. On `master` both are set to `0.0.0`
as a placeholder; a published release will refuse to run (see below) until
release prep bumps them.

Internal path-based entries in `[workspace.dependencies]` that reference
publishable crates (and any direct path dep on a publishable crate in a
member manifest, such as `near-store` in `runtime/runtime/Cargo.toml`)
carry an explicit `version = "0.0.0"`. Native `cargo publish --workspace`
requires each published dependency to declare a version, and it must match
`[workspace.package].version`. Entries pointing at `publish = false` crates
stay version-less so that any `[dev-dependencies]` inheriting them via
`.workspace = true` are dropped from the published manifest.

### Release prep version bump
Use [`cargo set-version`](https://github.com/killercup/cargo-edit) from
`cargo-edit` to bump the shared crates version in a single command -- it
updates `[workspace.package].version` and every matching `version = "..."`
field in `[workspace.dependencies]` and in member path deps (such as the
direct `near-store` entry in `runtime/runtime/Cargo.toml`) together:

```
cargo install cargo-edit  # one-time
cargo set-version --workspace --exclude neard <CRATES_VERSION>
```

Then bump `version` in `neard/Cargo.toml` by hand to the neard binary
version, which is independent of the crates version. `cargo publish`
requires the version fields to match, which `cargo set-version` enforces
for the shared crates but not for `neard`.

### Publish workflow
[`.github/workflows/near_crates_publish.yml`](../../.github/workflows/near_crates_publish.yml)
runs on `release: published` and on manual `workflow_dispatch`. It reads
the shared version from `near-primitives`, refuses to proceed if that
version is still `0.0.0` or already on crates.io, then runs
`cargo publish --workspace`. `publish = false` crates (e.g. `neard`) are
skipped automatically.

## Issue Labels

Issue labels are of the following format `<type>-<content>` where `<type>` is a
capital letter indicating the type of the label and `<content>` is a hyphened
phrase indicating what this label is about. For example, in the label `C-bug`,
`C` means category and `bug` means that the label is about bugs. Common types
include `C`, which means category, `A`, which means area and `T`, which means team.

An issue can have multiple labels including which area it touches, which team
should be responsible for the issue, and so on. Each issue should have at least
one label attached to it after it is triaged and the label could be a general
one, such as `C-enhancement` or `C-bug`.
