#!/usr/bin/env python3
"""Checks that every test skipped under SPICE says why.

A Rust test ignored with

    #[cfg_attr(feature = "protocol_feature_spice", ignore)]

and a NayDuck run line with `protocol_feature_spice` that is commented out in
`nightly/*.txt` both need a comment right above them with one of:

    TODO(spice-test): <what is missing>
    spice-ignore-ok: <reason>

Every active pytest or mocknet line in `nightly/*.txt` also needs a SPICE
version: the same command with `protocol_feature_spice`, active or commented
out, or a `spice-ignore-ok: <reason>` comment right above it.

`TODO(spice-test)` marks a test that should run under SPICE once a fix or
SPICE support lands. Another area's tag may follow it, for example
`TODO(spice-test, spice-resharding)`. `spice-ignore-ok` marks a test that SPICE
does not apply to. Returns with failure if any skipped test has neither.
"""

import pathlib
import re
import subprocess
import sys

IGNORE_ATTRIBUTE = '#[cfg_attr(feature = "protocol_feature_spice", ignore)]'
MARKERS = ("TODO(spice-test", "spice-ignore-ok:")
NAYDUCK_RUN_LINE = re.compile(r"^#\s*(?:pytest|expensive|mocknet)\s")


def has_marker(lines: list[str]) -> bool:
    return any(marker in line for line in lines for marker in MARKERS)


def rust_violations() -> list[str]:
    files = subprocess.run(["git", "ls-files", "*.rs"],
                           check=True,
                           capture_output=True,
                           text=True).stdout.split()
    violations = []
    for path in files:
        lines = pathlib.Path(path).read_text().splitlines()
        for idx, line in enumerate(lines):
            if line.strip() != IGNORE_ATTRIBUTE:
                continue
            # The attributes and `//` comments directly above the ignore.
            above = []
            k = idx - 1
            while k >= 0:
                text = lines[k].strip()
                is_comment = text.startswith("//") and not text.startswith(
                    ("///", "//!"))
                if not (text.startswith("#[") or is_comment):
                    break
                above.append(text)
                k -= 1
            if not has_marker(above):
                violations.append(f"{path}:{idx + 1}")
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
