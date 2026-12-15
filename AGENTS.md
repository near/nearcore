# nearcore

## Rust

- Follow the style guidelines in `docs/practices/style.md`.

## Pull Requests

Always use the `/pr` skill to create pull requests. It handles branch creation,
title format, description, and confirmation. Check memory for description
formatting preferences before creating PRs.

## Protocol Schema Check

- Do NOT run the protocol schema check unless explicitly asked. It is expensive.
- When asked to update the schema, first read `tools/protocol-schema-check/README.md`, then follow its instructions exactly. Do NOT guess the command.

## Testing

- To run specific tests, use `cargo test --package {package} --features test_features -- {path::to::test} --exact --show-output`. Include `--features test_features` only if the package defines it. Use `--features nightly` if needed.
- For SPICE tests use `--features protocol_feature_spice,nightly,test_features`. Without it, they are skipped as ignored.
- Ignore a test under SPICE with `#[ignore_spice("<reason>")]` above `#[test]`. The reason starts with one of two labels:
  - `TODO(spice-test)` while a fix or SPICE support is pending. Add the area's tag when another area owns the fix, and what is missing after a colon, for example `#[ignore_spice("TODO(spice-test, spice-resharding): <what is missing>")]`.
  - `intentional: <reason>` when SPICE does not apply to the test. Keep these ignores. For a test that pins a protocol version before SPICE, use exactly `#[ignore_spice("intentional: pins pre-spice version")]`.
- A SPICE-only test uses `#[spice_only_test]` in place of `#[test]`.
- The attributes come from `near-test-macros`. A crate that uses them for the first time needs it as a dev-dependency and `#[cfg(test)] #[macro_use] extern crate near_test_macros;` in its `lib.rs`.
- In `nightly/*.txt`, a commented-out `protocol_feature_spice` line needs a `TODO(spice-test)` or `ignore-spice-intentional: <reason>` comment above it. Every pytest, expensive or mocknet line there also needs a SPICE version, or one of those comments above it. `scripts/check_spice_ignores.py` checks both in CI.
- Do not skip a test at runtime with `if ProtocolFeature::Spice.enabled(PROTOCOL_VERSION) { return; }` or its `!` form: it passes without running. Use `#[ignore_spice]` or `#[spice_only_test]` instead. A test helper that should do nothing in one of the two builds needs `// spice-return-ok: <reason>` right above the `if`. The check catches only this spelling, so do not skip with `cfg!` or a local protocol version either.
- Before removing a `TODO(spice-test)` ignore, check that the test runs SPICE blocks and fails when the SPICE path it covers is skipped. A test can pass under SPICE without exercising it.

## Formatting

- For Rust run `cargo fmt` after making changes. It's cheap.
- For Python run `scripts/formatting --fix`.

## Clippy

- Only run clippy prior to making a commit. It is somewhat expensive.
- Run exact command `RUSTFLAGS="-D warnings" cargo clippy --all-features --all-targets`
- Never run clippy on individual packages

## Reference Docs

Before working in these areas, read the relevant documentation first. Keep
these documents up to date when making changes to the corresponding code.

- **Dynamic resharding**: `docs/architecture/how/dynamic_resharding.md`
- **Sync**: `docs/architecture/how/sync.md`
- **Test-loop tests**: `test-loop-tests/README.md` for the framework, and read examples in `test-loop-tests/src/examples/` for latest API patterns and best practices.
- **Chain**: `chain/chain/AGENTS.md` — read before working in `chain/chain/`.
- **Runtime**: `runtime/runtime/AGENTS.md` — read before working in `runtime/runtime/`.

## OpenAPI Spec

- Do NOT update the OpenAPI spec unless explicitly asked.
- When asked, follow the `openapi-spec` recipe in the `Justfile`.

## Protocol Model

- Do NOT edit files under `protocol-model/` in code PRs, even when a change makes a reference there stale. The model describes one release commit (see the header of `protocol-model/README.md`). It is regenerated separately for each release by following `protocol-model/REGENERATION.md`.
