#!/usr/bin/env python3
"""Checks derive lists that have `BorshDeserializeBounded` but not `BorshDeserialize`.

Such a list usually means the type has a custom `impl BorshDeserialize` elsewhere, often with extra
checks. The derived `BorshDeserializeBounded` decodes the fields directly and skips those checks, so
it can accept bytes the custom impl rejects. Such a type needs a custom `BorshDeserializeBounded`
next to its custom `BorshDeserialize`.
"""

import pathlib
import re
import subprocess
import sys

REPO_DIR = pathlib.Path(__file__).resolve().parent.parent

# `#[derive(...)]` or `#[cfg_attr(<cfg>, derive(...))]`. Group 1 is the derive list.
DERIVE = re.compile(r"#\[(?:cfg_attr\([^\]]*?)?derive\((.*?)\)\)?\]", re.DOTALL)
COMMENT = re.compile(r"//[^\n]*|/\*.*?\*/", re.DOTALL)

# (source, lines the check must report)
SELF_TESTS = [
    ("#[derive(BorshDeserialize, BorshDeserializeBounded)]", []),
    ("#[derive(borsh::BorshDeserialize, borsh::BorshDeserializeBounded)]", []),
    ("#[derive(BorshSerialize, BorshDeserializeBounded)]", [1]),
    ("#[derive(\n    BorshSerialize, // wire format\n    BorshDeserializeBounded,\n)]",
     [1]),
    ("#[derive(\n    BorshSerialize, // see f()\n    BorshDeserializeBounded,\n)]",
     [1]),
    ("#[derive(\n    BorshSerialize,\n    /* note */ BorshDeserializeBounded,\n)]",
     [1]),
    ("#[derive(\n    // not BorshDeserialize\n    BorshDeserializeBounded,\n)]",
     [1]),
    ('#[cfg_attr(feature = "x", derive(BorshDeserializeBounded))]', [1]),
    ('#[cfg_attr(feature = "x", derive(BorshDeserialize, BorshDeserializeBounded))]',
     []),
    ('#[cfg_attr(feature = "x", serde(rename = "a"))]\n#[derive(BorshDeserializeBounded)]',
     [2]),
    ("// #[derive(BorshDeserializeBounded)]", []),
    ("/// #[derive(BorshDeserializeBounded)]", []),
    ("#[derive(Debug)]\nstruct A;\n#[derive(BorshDeserializeBounded)]", [3]),
]


def violations(text: str) -> list[int]:
    """Returns the line of each derive list that has `BorshDeserializeBounded` but not
    `BorshDeserialize`. Derives inside `//` comments are skipped."""
    lines = []
    for match in DERIVE.finditer(text):
        line_start = text.rfind("\n", 0, match.start()) + 1
        if "//" in text[line_start:match.start()]:
            continue
        names = set(re.findall(r"\w+", COMMENT.sub(" ", match.group(1))))
        if "BorshDeserializeBounded" in names and "BorshDeserialize" not in names:
            lines.append(text.count("\n", 0, match.start()) + 1)
    return lines


def candidate_files() -> list[str]:
    """Tracked and untracked, not ignored, .rs files that mention `BorshDeserializeBounded`."""
    result = subprocess.run(
        [
            "git", "grep", "-l", "-z", "--untracked", "-e",
            "BorshDeserializeBounded", "--", "*.rs"
        ],
        cwd=REPO_DIR,
        capture_output=True,
        text=True,
    )
    # git grep exits with 1 when nothing matches.
    if result.returncode == 1:
        return []
    result.check_returncode()
    return [path for path in result.stdout.split("\0") if path]


def main() -> int:
    for source, expected in SELF_TESTS:
        found = violations(source)
        if found != expected:
            print(
                f"self-test failed: got {found}, want {expected} for:\n{source}"
            )
            return 1
    errors = []
    for path in candidate_files():
        text = (REPO_DIR / path).read_text(encoding="utf-8")
        errors.extend(f"{path}:{line}" for line in violations(text))
    for error in errors:
        print(
            f"{error}: derives BorshDeserializeBounded but not BorshDeserialize. "
            "If the type has a custom BorshDeserialize, write the decoder by hand "
            "as BorshDeserializeBounded instead of deriving it, and implement "
            "BorshDeserialize with borsh_bounded::deserialize_unbounded.")
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
