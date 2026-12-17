# FIXME: some of these tests don't work very well on MacOS at the moment. Should fix
# them at earliest convenience :)
platform_excludes := if os() == "macos" {
    "--exclude runtime-params-estimator --exclude near-network --exclude estimator-warehouse"
} else if os() == "windows" {
    "--exclude near-runtime --exclude runtime-params-estimator --exclude near-network --exclude estimator-warehouse --exclude integration-tests"
} else {
    ""
}

# TODO(spice): Make spice run part of nightly once it's close to being done.
# Releasing spice may take awhile and we should be able to test features without
# spice until it's close to being done.
spice_test_flags := "--features protocol_feature_spice,nightly,test_features"
nightly_test_flags := "--features nightly,test_features"
stable_test_flags := "--features test_features"

export RUST_BACKTRACE := env("RUST_BACKTRACE", "short")
export RUST_LOG := env("RUST_LOG", "info,test_loop=warn")
ci_hack_nextest_profile := if env("CI_HACKS", "0") == "1" { "--profile ci" } else { "" }

# all the tests, as close to CI as possible
test *FLAGS: (test-ci FLAGS) test-extra

# only the tests that are exactly the same as the ones in CI
test-ci *FLAGS: check-cargo-fmt \
                check-import-blocks \
                python-style-checks \
                check-cargo-deny \
                check-themis \
                check-cargo-machete \
                check-cargo-clippy \
                check-non-default \
                check-nearcore-no-default-features \
                check-cargo-udeps \
                (nextest "stable" FLAGS) \
                (nextest "nightly" FLAGS) \
                (nextest "spice" FLAGS) \
                doctests
# order them with the fastest / most likely to fail checks first
# when changing this, remember to adjust the CI workflow in parallel, as CI runs each of these in a separate job

# tests that are as close to CI as possible, but not exactly the same code
test-extra: check-lychee

# all cargo tests,
# TYPE is one of "stable", "nightly"
nextest TYPE *FLAGS:
    env RUSTFLAGS="-D warnings" \
    cargo nextest run \
        --locked \
        --workspace \
        --cargo-profile dev-release \
        {{ ci_hack_nextest_profile }} \
        {{ platform_excludes }} \
        {{ if TYPE == "nightly" { nightly_test_flags } \
           else if TYPE == "stable" { stable_test_flags } \
           else if TYPE == "spice" { spice_test_flags } \
           else { error("TYPE is neither 'spice, 'nightly' nor 'stable'") } }} \
        {{ FLAGS }}

nextest-slow TYPE *FLAGS: (nextest TYPE "--ignore-default-filter -E 'default() + test(/^(.*::slow_test|slow_test)/)'" FLAGS)
nextest-all TYPE *FLAGS: (nextest TYPE "--ignore-default-filter -E 'all()'" FLAGS)

doctests:
    cargo test --doc

# check various build configurations compile as anticipated
check-non-default:
    # Ensure that near-vm-runner always builds without default features enabled
    RUSTFLAGS="-D warnings" \
    cargo check -p near-vm-runner --no-default-features
    # Ensure that near-store builds without RocksDB (in-memory store only)
    RUSTFLAGS="-D warnings" \
    cargo check -p near-store --no-default-features
    # Ensure that near-runtime builds on its own and does not pull RocksDB or cloud
    # storage, so it can be used with only near-store's in-memory store
    RUSTFLAGS="-D warnings" \
    cargo check -p near-runtime
    deps="$(cargo tree -p near-runtime -e normal --target all --prefix none --format '{p}')" \
        && ! printf '%s\n' "$deps" | grep -E '^(rocksdb|object_store) v'

# check that nearcore builds without the JSON-RPC and Rosetta RPC servers
check-nearcore-no-default-features:
    RUSTFLAGS="-D warnings" \
    cargo check -p nearcore --no-default-features

# check rust formatting
check-cargo-fmt:
    cargo fmt -- --check

# check that use imports form a single block without blank line separators
check-import-blocks:
    python3 scripts/check_import_blocks.py

# check clippy lints
check-cargo-clippy *FLAGS:
    CARGO_TARGET_DIR="target/clippy" \
    RUSTFLAGS="-D warnings" \
    cargo clippy --all-features --all-targets --locked {{ FLAGS }}

# check cargo deny lints
check-cargo-deny:
    cargo deny --all-features --locked check bans

# themis-based checks
check-themis:
    env CARGO_TARGET_DIR="target/themis" cargo run --locked -p themis

# generate a codecov report for RULE
codecov RULE:
    #!/usr/bin/env bash
    set -euxo pipefail
    # Note: macos seems to not support `source <()` as a way to set environment variables, but
    # this variant seems to work on both linux and macos.
    # TODO: remove the RUSTFLAGS hack, see also https://github.com/rust-lang/cargo/issues/13040
    # `--no-rustc-wrapper`: the instrumentation flags come from our own wrapper below, which
    # applies them to the workspace crates only.
    cargo llvm-cov show-env --no-rustc-wrapper --sh | grep -v RUSTFLAGS= > env
    source ./env
    export RUSTC_WORKSPACE_WRAPPER="{{ absolute_path("scripts/coverage-wrapper-rustc") }}"
    {{ just_executable() }} {{ RULE }}
    mkdir -p coverage/codecov
    # If coverage profiling produced corrupted/empty .profraw (e.g. due to a segfault),
    # `cargo llvm-cov report` can fail. Fall back to an empty JSON so CI proceeds.
    cargo llvm-cov report --profile dev-release --codecov --output-path coverage/codecov/new.json || echo '{}' > coverage/codecov/new.json

# generate a codecov report for RULE, CI version
codecov-ci RULE:
    {{ just_executable() }} codecov "{{ RULE }}"

# style checks from python scripts
python-style-checks:
    python3 scripts/check_nightly.py
    python3 scripts/check_pytests.py
    python3 scripts/check_borsh_bounded.py
    python3 scripts/check_spice_ignores.py
    python3 scripts/test_check_spice_ignores.py
    ./scripts/formatting --check

install-rustc-nightly:
    rustup toolchain install nightly
    rustup target add wasm32-unknown-unknown --toolchain nightly
    rustup component add rust-src --toolchain nightly

# verify there is no unused dependency specified in a Cargo.toml
check-cargo-udeps: install-rustc-nightly
    env CARGO_TARGET_DIR={{justfile_directory()}}/target/udeps RUSTFLAGS='--cfg=udeps --cap-lints=allow' cargo +nightly udeps

check-cargo-machete:
    cargo machete

# lychee-based url validity checks
check-lychee:
    # This is not actually run in CI. GITHUB_TOKEN can still be set locally by people who want
    # to reproduce CI behavior in a better way.
    git ls-files | grep 'md$\|mkd$\|html\?$' | xargs lychee {{ if env("GITHUB_TOKEN", "") != "" { "" } else { "-a 429" } }}
    @echo {{ if env("GITHUB_TOKEN", "") != "" { "" } \
             else { "Note: 'Too Many Requests' errors are allowed here but not in CI, set GITHUB_TOKEN to check them" } }}

# check tools/protocol-schema-check/res/protocol_schema.toml
protocol_schema_env := "CARGO_TARGET_DIR=" + justfile_directory() + "/target/schema-check"
check-protocol-schema:
    env {{protocol_schema_env}} cargo test -p protocol-schema-check --profile dev-artifacts
    env {{protocol_schema_env}} cargo run -p protocol-schema-check --profile dev-artifacts

publishable := "cargo metadata --no-deps --format-version 1 | jq -r '.packages[] | select(.publish == null or (.publish | length > 0)) | .name'"
# `check-publishable-separately` with PUBLISHABLE_PART=1 checks only these
# packages and with PUBLISHABLE_PART=2 all the other ones. The packages that
# share most dependencies are kept together, so that the two parts take about
# the same time.
publishable_part_1 := "near-async-derive near-cache near-crypto near-external-storage near-o11y near-primitives near-schema-checker-core near-stdx near-time near-vm-runner"
check-publishable-separately *OPTIONS:
    #!/usr/bin/env bash
    REPORT=""
    FINAL_RESULT=0
    for pkg in $({{ publishable }}); do
        pkg_name=$(echo $pkg | tr -d '\n' | tr -d '\r') # remove trailing newline from package name
        in_part_1=false
        if [[ " {{ publishable_part_1 }} " == *" $pkg_name "* ]]; then
            in_part_1=true
        fi
        if [ "${PUBLISHABLE_PART:-}" == "1" ] && [ $in_part_1 == false ]; then
            continue
        fi
        if [ "${PUBLISHABLE_PART:-}" == "2" ] && [ $in_part_1 == true ]; then
            continue
        fi
        echo "Checking $pkg_name..."
        # Skip the `cargo check -p near-vm-runner --all-features` check on windows, it's broken:
        # See https://near.zulipchat.com/#narrow/channel/295302-general/topic/Crates.20windows.20support/near/509548123
        # TODO - fix by removing the old broken crate
        if [ "{{ os() }}" == "windows" ] && [ "$pkg_name" == "near-vm-runner" ] && [[ "{{ OPTIONS }}" == *"--all-features"* ]]; then
            echo "Skipping"
            REPORT="$REPORT\n$pkg_name: SKIPPED"
            continue
        fi
        check_args="--examples --tests {{ OPTIONS }}"
        # near-store's RocksDB backend doesn't build on Windows, and the tests of
        # near-store and near-runtime pull it in through dev-dependencies. Check
        # only their libraries there, with near-store on its in-memory store.
        if [ "{{ os() }}" == "windows" ] && [ "$pkg_name" == "near-store" ]; then
            check_args="--no-default-features"
        fi
        if [ "{{ os() }}" == "windows" ] && [ "$pkg_name" == "near-runtime" ]; then
            check_args="{{ OPTIONS }}"
        fi
        env RUSTFLAGS="-D warnings" \
        cargo check -p $pkg_name $check_args
        res=$?
        if [ $res -eq 0 ]; then
            REPORT="$REPORT\n$pkg_name: OK"
        else
            REPORT="$REPORT\n$pkg_name: FAIL"
            FINAL_RESULT=1
        fi
    done
    echo -e $REPORT
    exit $FINAL_RESULT

openapi-spec:
    #!/usr/bin/env bash
    cargo run -p near-jsonrpc-openapi-spec > chain/jsonrpc/openapi/openapi.json
    git diff --exit-code
    res=$?
    if [ $res -ne 0 ]; then
        echo "OpenAPI spec has changed, please ensure the code doesn't break Near JSON RPC clients and run 'cargo run -p near-jsonrpc-openapi-spec > chain/jsonrpc/openapi/openapi.json' to update it. Also update spec version accordingly in chain/jsonrpc/openapi/src/main.rs."
        exit 1
    fi

check-cspell:
    # You will need the cspell npm package.
    # For nixpkgs users that's `nodePackages.cspell`
    git ls-files | cspell --no-progress --file-list stdin

# zizmor-based security checks of the GitHub Actions workflows
check-zizmor:
    zizmor --min-severity high .github/

# Derives COMPOSE_PROFILES from NUM_VALIDATORS; plain `docker compose up`
# users must sync it manually.
# Bring up the bug-bounty localnet (4 validators by default; edit tools/bounty-localnet/.env to change).
bounty-localnet:
    #!/usr/bin/env bash
    set -euo pipefail
    cd tools/bounty-localnet
    [ -f .env ] || cp .env.example .env
    set -a
    source .env
    set +a
    if (( NUM_VALIDATORS > 1 )); then
        export COMPOSE_PROFILES="min${NUM_VALIDATORS}"
    else
        # empty export, not unset: shell env must win over the .env value
        export COMPOSE_PROFILES=""
    fi
    docker compose up --build

# Tear down the bug-bounty localnet and wipe its generated state.
bounty-localnet-reset:
    cd tools/bounty-localnet && ./reset.sh
