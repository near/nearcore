#!/usr/bin/env python3
"""Checks that every test skipped under SPICE says why.

A Rust test ignored under SPICE, by a `cfg_attr(<predicate>, ignore)` whose
predicate names the spice feature outside a `not`, for example

    #[cfg_attr(feature = "protocol_feature_spice", ignore)]
    #[cfg_attr(any(feature = "protocol_feature_spice", feature = "nightly"), ignore)]

and a NayDuck run line with `protocol_feature_spice` that is commented out in
`nightly/*.txt` both need a comment right above them with one of:

    TODO(spice-test): <what is missing>
    spice-ignore-ok: <reason>

Every active pytest or mocknet line in `nightly/*.txt` also needs a SPICE
version: the same command with `protocol_feature_spice`, active or commented
out, or a `spice-ignore-ok: <reason>` comment right above it.

A test that returns at once under SPICE, with
`if ProtocolFeature::Spice.enabled(PROTOCOL_VERSION) { return; }`, passes
without running, so it fails the check: ignore it under SPICE instead.

`TODO(spice-test)` marks a test that should run under SPICE once a fix or
SPICE support lands. Another area's tag may follow it, for example
`TODO(spice-test, spice-resharding)`. `spice-ignore-ok` marks a test that SPICE
does not apply to. Returns with failure if any skipped test has neither.
"""

import pathlib
import re
import subprocess
import sys
import typing

MARKERS = ("TODO(spice-test", "spice-ignore-ok:")
NAYDUCK_RUN_LINE = re.compile(r"^#\s*(?:pytest|expensive|mocknet)\s")


def has_marker(lines: list[str]) -> bool:
    return any(marker in line for line in lines for marker in MARKERS)


SPICE_FEATURE = 'feature = "protocol_feature_spice"'
# A test body that returns at once under SPICE passes without running.
SPICE_EARLY_RETURN = re.compile(
    r"if\s+ProtocolFeature::Spice\.enabled\(PROTOCOL_VERSION\)\s*\{\s*return;\s*\}"
)


def split_top_level(text: str) -> list[str]:
    """Splits `text` at the commas that are not inside brackets or strings."""
    parts, depth, start, in_string = [], 0, 0, False
    for idx, char in enumerate(text):
        if char == '"':
            in_string = not in_string
        elif in_string:
            continue
        elif char in "([":
            depth += 1
        elif char in ")]":
            depth -= 1
        elif char == "," and depth == 0:
            parts.append(text[start:idx])
            start = idx + 1
    parts.append(text[start:])
    return [part.strip() for part in parts if part.strip()]


def enables_under_spice(predicate: str, negated: bool = False) -> bool:
    """Whether the cfg `predicate` names the spice feature outside an odd number of `not`s."""
    predicate = predicate.strip()
    for combinator in ("not", "any", "all"):
        if predicate.startswith(combinator + "(") and predicate.endswith(")"):
            inner = split_top_level(predicate[len(combinator) + 1:-1])
            if combinator == "not":
                negated = not negated
            return any(enables_under_spice(part, negated) for part in inner)
    return re.sub(r"\s+", " ", predicate) == SPICE_FEATURE and not negated


def spice_ignores(text: str) -> typing.Iterator[int]:
    """Yields the offset of each `cfg_attr` that ignores a test under spice."""
    for match in re.finditer(r"#\[cfg_attr\(", text):
        depth, end = 1, match.end()
        while depth and end < len(text):
            depth += {"(": 1, ")": -1}.get(text[end], 0)
            end += 1
        predicate, *attributes = split_top_level(text[match.end():end - 1])
        is_ignore = any(
            re.fullmatch(r"ignore(\s*=.*)?", attribute, re.S)
            for attribute in attributes)
        if is_ignore and enables_under_spice(predicate):
            yield match.start()


def is_test_path(path: str) -> bool:
    """Whether `path` holds tests or the helpers they call."""
    parts = pathlib.PurePath(path).parts
    name = parts[-1]
    return (parts[0] in ("test-loop-tests", "integration-tests") or
            "tests" in parts[:-1] or name == "tests.rs" or
            name.endswith("_tests.rs"))


TEST_MODULE = re.compile(
    r"#\[cfg\(test\)\]\s*(?:#\[[^\]]*\]\s*)*(?:pub(?:\([^)]*\))?\s+)?mod\s+\w+\s*\{"
)


def test_module_spans(text: str) -> list[tuple[int, int]]:
    """The offsets of the bodies of the `#[cfg(test)]` modules in `text`."""
    spans = []
    for match in TEST_MODULE.finditer(text):
        depth, end = 1, match.end()
        while depth and end < len(text):
            depth += {"{": 1, "}": -1}.get(text[end], 0)
            end += 1
        spans.append((match.end(), end))
    return spans


def rust_violations() -> list[str]:
    files = subprocess.run(["git", "ls-files", "*.rs"],
                           check=True,
                           capture_output=True,
                           text=True).stdout.split()
    violations = []
    for path in files:
        text = pathlib.Path(path).read_text()
        lines = text.splitlines()
        for offset in spice_ignores(text):
            idx = text.count("\n", 0, offset)
            # The attributes and `//` comments directly above the ignore.
            above = []
            k = idx - 1
            while k >= 0:
                line = lines[k].strip()
                is_comment = line.startswith("//") and not line.startswith(
                    ("///", "//!"))
                if not (line.startswith("#[") or is_comment):
                    break
                above.append(line)
                k -= 1
            if not has_marker(above):
                violations.append(f"{path}:{idx + 1}")
        in_test_path = is_test_path(path)
        spans = [] if in_test_path else test_module_spans(text)
        for match in SPICE_EARLY_RETURN.finditer(text):
            if not in_test_path and not any(start <= match.start() < end
                                            for start, end in spans):
                continue
            line = text.count("\n", 0, match.start()) + 1
            violations.append(
                f"{path}:{line} (returns early under spice; ignore the test instead)"
            )
    return violations


def nayduck_violations() -> list[str]:
    violations = []
    for path in sorted(pathlib.Path("nightly").glob("*.txt")):
        lines = path.read_text().splitlines()
        for idx, line in enumerate(lines):
            text = line.strip()
            if not NAYDUCK_RUN_LINE.match(
                    text) or "protocol_feature_spice" not in text:
                continue
            # The comment lines directly above the commented-out run line.
            above = []
            k = idx - 1
            while k >= 0:
                prev = lines[k].strip()
                if not prev.startswith("#") or NAYDUCK_RUN_LINE.match(prev):
                    break
                above.append(prev)
                k -= 1
            if not has_marker(above):
                violations.append(f"{path}:{idx + 1}")
    return violations


PYTEST_RUN_LINE = re.compile(r"^#?\s*(?:pytest|mocknet)\s")


def pytest_command(line: str) -> str:
    """The run line without its comment mark and `--features`, to pair it with its spice version."""
    text = line.strip().lstrip("#").strip()
    text = re.sub(r"\s+--features\s+\S+", "", text)
    return re.sub(r"\s+", " ", text)


def missing_spice_version_violations() -> list[str]:
    """Active pytest lines without a spice version and without `spice-ignore-ok` above them."""
    violations = []
    for path in sorted(pathlib.Path("nightly").glob("*.txt")):
        lines = path.read_text().splitlines()
        spice_commands = {
            pytest_command(line)
            for line in lines
            if PYTEST_RUN_LINE.match(line.strip()) and
            "protocol_feature_spice" in line
        }
        for idx, line in enumerate(lines):
            text = line.strip()
            if text.startswith("#") or not PYTEST_RUN_LINE.match(text):
                continue
            if "protocol_feature_spice" in text or pytest_command(
                    text) in spice_commands:
                continue
            # The comment lines directly above the run line.
            above = []
            k = idx - 1
            while k >= 0:
                prev = lines[k].strip()
                if not prev.startswith("#") or PYTEST_RUN_LINE.match(prev):
                    break
                above.append(prev)
                k -= 1
            if not any("spice-ignore-ok:" in prev for prev in above):
                violations.append(f"{path}:{idx + 1} (no spice version)")
    return violations


def main() -> int:
    violations = (rust_violations() + nayduck_violations() +
                  missing_spice_version_violations())
    if not violations:
        return 0
    print("Tests skipped under SPICE without a reason:", file=sys.stderr)
    for violation in violations:
        print(f"  {violation}", file=sys.stderr)
    print(
        "\nAdd a comment right above each one: `TODO(spice-test): <what is missing>` or\n"
        "`spice-ignore-ok: <reason>`. For a pytest line with no spice version, add the\n"
        "spice version (commented out under a `TODO(spice-test)` if it does not pass yet)\n"
        "or a `spice-ignore-ok` comment. See the Testing section of AGENTS.md.",
        file=sys.stderr,
    )
    return 1


if __name__ == "__main__":
    sys.exit(main())
