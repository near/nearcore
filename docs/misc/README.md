# Overview

This chapter holds various assorted bits of docs. If you want to document
something, but don't know where to put it, put it here!

## Crate Versioning and Publishing

Public crates in the workspace share a single version set in
`[workspace.package].version` in the [workspace manifest](../../Cargo.toml),
inherited by each crate via `version.workspace = true`. The `neard` binary
has its own, independent version in `neard/Cargo.toml` since its release
cadence differs from the public crates.

On every merge to master, CI attempts to publish the public crates to
crates.io via `cargo publish --workspace` (see
[`.github/workflows/near_crates_publish.yml`](../../.github/workflows/near_crates_publish.yml)).
Crates that should be exempt from publishing must set `publish = false` in
their package manifest -- `cargo publish --workspace` skips them automatically.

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
