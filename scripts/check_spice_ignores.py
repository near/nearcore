#!/usr/bin/env python3
"""Checks that every test skipped under SPICE carries a label.

A Rust test ignored under SPICE, by a `cfg_attr(<predicate>, ignore)` that
turning the spice feature on can turn on, needs a reason that starts with a
label:

    #[cfg_attr(feature = "protocol_feature_spice", ignore = "TODO(spice-test)")]
    #[cfg_attr(feature = "protocol_feature_spice", ignore = "spice-ignore-ok: <reason>")]

`TODO(spice-test)` marks a test that should run under SPICE once a fix or SPICE
support lands. Another area's tag may follow it, and a reason may follow a
colon, for example `TODO(spice-test, spice-resharding): <what is missing>`.
`spice-ignore-ok` marks a test that SPICE does not apply to. Clippy's
`ignore_without_reason` also rejects an ignore with no reason in CI.

A NayDuck run line with `protocol_feature_spice` that is commented out in
`nightly/*.txt` needs one of those labels in a comment right above it. Every
active pytest, expensive or mocknet line there also needs a SPICE version: the
same command with `protocol_feature_spice`, active or commented out, or a
comment right above it: `TODO(spice-test)` if the SPICE version is still to be
written, `spice-ignore-ok` if SPICE does not apply.

Test code that returns early on the SPICE feature, with
`if ProtocolFeature::Spice.enabled(PROTOCOL_VERSION) { ... return; }` or its
`!` form, passes without running, so it fails the check: ignore the test with
`cfg_attr` instead. A helper that should do nothing with or without SPICE
needs a `spice-return-ok: <reason>` comment right above the `if`. Test code is any file under a test directory and
any `#[cfg(test)]` module.
"""

import collections
import itertools
import os
import pathlib
import re
import subprocess
import sys
import typing

# The checks read repository paths, so run them from the repository root.
REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent

NAYDUCK_RUN_LINE = re.compile(r"^#\s*(?:pytest|expensive|mocknet)\s")

# Counts for the report, keyed by what was counted.
REPORT: collections.Counter = collections.Counter()


def label(lines: list[str]) -> typing.Optional[str]:
    """`ok` for `spice-ignore-ok: <reason>`, `todo:<area tags>` for `TODO(spice-test...)`.

    Each line may start with a comment mark. The label must start the line and match
    exactly: `TODO(spice-test)` or `TODO(spice-test, <area>, ...)`, optionally followed by
    `: <text>`, or `spice-ignore-ok: <reason>`. Returns None if no line has one.
    """
    for line in lines:
        text = re.sub(r"^(?://+|#+)\s*", "", line.strip())
        if re.fullmatch(r"spice-ignore-ok: \S.*", text, re.S):
            return "ok"
        todo = re.fullmatch(r"TODO\(spice-test((?:, [\w-]+)*)\)(?:: \S.*)?",
                            text, re.S)
        if todo:
            tags = [
                tag.strip() for tag in todo.group(1).split(",") if tag.strip()
            ]
            return "todo:" + ", ".join(tags)
    return None


SPICE_FEATURE = 'feature = "protocol_feature_spice"'
# A test body that returns at once under SPICE passes without running.
SPICE_EARLY_RETURN = re.compile(
    r"if\s+!?\s*ProtocolFeature::Spice\.enabled\(PROTOCOL_VERSION\)\s*\{"
    r"(?:\s*[\w:]+!\s*\([^;]*?\)\s*;)*"  # logging before the return
    r"\s*return\b[^;]*;\s*\}")


def string_end(text: str, idx: int) -> typing.Optional[int]:
    """If a string literal starts at `idx`, the offset just past it, else None.

    Handles `"..."` with escapes, raw strings `r"..."` and `r#"..."#`, and char
    literals such as `'"'`, which would otherwise look like the start of a string.
    """
    first = text[idx]
    if first not in "\"r'":
        return None
    raw = re.match(r'r(#*)"', text[idx:idx + 260]) if first == "r" else None
    if raw and (idx == 0 or
                not (text[idx - 1].isalnum() or text[idx - 1] == "_")):
        closing = '"' + raw.group(1)
        end = text.find(closing, idx + raw.end())
        return len(text) if end == -1 else end + len(closing)
    char = re.match(r"'(?:\\.[^']*|[^\\'])'",
                    text[idx:idx + 12]) if first == "'" else None
    if char:
        return idx + char.end()
    if text.startswith('"', idx):
        end = idx + 1
        while end < len(text) and text[end] != '"':
            end += 2 if text[end] == "\\" else 1
        return end + 1
    return None


def matching_close(text: str, start: int, opening: str, closing: str) -> int:
    """The offset just past the bracket that closes the one before `start`, skipping strings."""
    depth, idx = 1, start
    while depth and idx < len(text):
        end = string_end(text, idx)
        if end is not None:
            idx = end
            continue
        if text[idx] == opening:
            depth += 1
        elif text[idx] == closing:
            depth -= 1
        idx += 1
    return idx


def split_top_level(text: str) -> list[str]:
    """Splits `text` at the commas that are not inside brackets or strings."""
    parts, depth, start, idx = [], 0, 0, 0
    while idx < len(text):
        end = string_end(text, idx)
        if end is not None:
            idx = end
            continue
        if text[idx] in "([":
            depth += 1
        elif text[idx] in ")]":
            depth -= 1
        elif text[idx] == "," and depth == 0:
            parts.append(text[start:idx])
            start = idx + 1
        idx += 1
    parts.append(text[start:])
    return [part.strip() for part in parts if part.strip()]


def normalize_atom(atom: str) -> str:
    """`atom` with one space on each side of its `=`, so `feature="x"` matches `feature = "x"`."""
    return re.sub(r"\s*=\s*", " = ", re.sub(r"\s+", " ", atom.strip()))


def cfg_atoms(predicate: str) -> set[str]:
    """The leaf conditions of the cfg `predicate`, such as `feature = "nightly"`."""
    predicate = predicate.strip()
    for combinator in ("not", "any", "all"):
        if predicate.startswith(combinator + "(") and predicate.endswith(")"):
            parts = split_top_level(predicate[len(combinator) + 1:-1])
            return set().union(*(cfg_atoms(part) for part in parts))
    return {normalize_atom(predicate)}


def evaluate_cfg(predicate: str, values: dict[str, bool]) -> bool:
    """The value of the cfg `predicate` when each atom has the value in `values`."""
    predicate = predicate.strip()
    for combinator in ("not", "any", "all"):
        if predicate.startswith(combinator + "(") and predicate.endswith(")"):
            parts = [
                evaluate_cfg(part, values)
                for part in split_top_level(predicate[len(combinator) + 1:-1])
            ]
            if combinator == "not":
                return not parts[0]
            # Rust's `all()` is true and `any()` is false, as Python's are.
            return any(parts) if combinator == "any" else all(parts)
    return values[normalize_atom(predicate)]


def enables_under_spice(predicate: str) -> bool:
    """Whether turning the spice feature on can turn the cfg `predicate` on.

    That is, whether for some value of its other atoms the predicate holds with spice
    on and not with spice off. `not(spice)` and `not(all(spice, nightly))` restrict a
    test to spice builds rather than skip it there, so they do not count.
    """
    atoms = cfg_atoms(predicate)
    if SPICE_FEATURE not in atoms:
        return False
    others = sorted(atoms - {SPICE_FEATURE})
    for bits in itertools.product((False, True), repeat=len(others)):
        values = dict(zip(others, bits))
        if evaluate_cfg(predicate, {
                **values, SPICE_FEATURE: True
        }) and not evaluate_cfg(predicate, {
                **values, SPICE_FEATURE: False
        }):
            return True
    return False


def ignore_reason(attribute: str) -> tuple[bool, typing.Optional[str]]:
    """Whether `attribute` is `ignore`, and its reason if it has one."""
    match = re.fullmatch(r"ignore(?:\s*=\s*(.*))?", attribute, re.S)
    if not match:
        return False, None
    value = match.group(1)
    if value is None:
        return True, None
    raw = re.fullmatch(r'r(#*)"(.*)"\1', value, re.S)
    if raw:
        return True, raw.group(2)
    if value.startswith('"') and value.endswith('"'):
        return True, re.sub(r"\\(.)", r"\1", value[1:-1])
    return True, value


def spice_ignores(
        text: str) -> typing.Iterator[tuple[int, typing.Optional[str]]]:
    """Yields the offset and the reason of each `cfg_attr` that ignores a test under spice."""
    # Find attributes in code only, then read their reasons, which are strings, from the
    # text with only comments blanked. Both keep the offsets of `text`.
    code = blank_comments(text, strings=True)
    with_strings = blank_comments(text)
    for match in re.finditer(r"#\[cfg_attr\(", code):
        end = matching_close(code, match.end(), "(", ")")
        predicate, *attributes = split_top_level(with_strings[match.end():end -
                                                              1])
        for attribute in attributes:
            is_ignore, reason = ignore_reason(attribute)
            if is_ignore:
                if enables_under_spice(predicate):
                    yield match.start(), reason
                break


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
        spans.append((match.end(), matching_close(text, match.end(), "{", "}")))
    return spans


SPECIAL = re.compile(r"[\"r'/]")


def blank_comments(text: str, strings: bool = False) -> str:
    """`text` with its Rust comments replaced by spaces, keeping line breaks and offsets.

    With `strings`, string and char literals are blanked too, so only code is left: an
    attribute or an `if` quoted in a literal is not mistaken for a real one.
    """
    out = list(text)
    idx, size = 0, len(text)
    while idx < size:
        # Jump to the next character that can start a string, a char or a comment.
        next_idx = SPECIAL.search(text, idx)
        if next_idx is None:
            break
        idx = next_idx.start()
        end = string_end(text, idx)
        if end is not None:
            if strings:
                out[idx:end] = [c if c == "\n" else " " for c in text[idx:end]]
            idx = end
        elif text.startswith("//", idx):
            end = text.find("\n", idx)
            end = size if end == -1 else end
            out[idx:end] = " " * (end - idx)
            idx = end
        elif text.startswith("/*", idx):
            end = text.find("*/", idx + 2)
            end = size if end == -1 else end + 2
            out[idx:end] = [c if c == "\n" else " " for c in text[idx:end]]
            idx = end
        else:
            idx += 1
    return "".join(out)


def rust_violations() -> list[str]:
    files = subprocess.run(["git", "ls-files", "*.rs"],
                           check=True,
                           capture_output=True,
                           text=True).stdout.split()
    violations = []
    for path in files:
        text = pathlib.Path(path).read_text()
        lines = text.splitlines()
        for offset, reason in spice_ignores(text):
            idx = text.count("\n", 0, offset)
            kind = label([reason or ""])
            REPORT[("rust", kind and kind.split(":")[0])] += 1
            if kind and kind.startswith("todo:"):
                REPORT[("rust-todo-tag", kind[5:] or "no area tag")] += 1
                if not kind[5:]:
                    is_bare = re.fullmatch(r"TODO\(spice-test\)", reason)
                    REPORT[("rust-untagged-reason",
                            "bare" if is_bare else "reason")] += 1
                    module = pathlib.PurePath(path).with_suffix("").parts
                    module = module[module.index("tests") +
                                    1] if ("tests"
                                           in module[:-1]) else module[-1]
                    REPORT[("rust-untagged-module", module)] += 1
            parts = pathlib.PurePath(path).parts
            location = "/".join(
                parts[:2]) if parts[0] in ("chain", "core", "runtime",
                                           "tools") else parts[0]
            REPORT[("rust-location", location)] += 1
            if kind is None:
                violations.append(f"{path}:{idx + 1}")
        in_test_path = is_test_path(path)
        code = blank_comments(text, strings=True)
        spans = [] if in_test_path else test_module_spans(code)
        for match in SPICE_EARLY_RETURN.finditer(code):
            if not in_test_path and not any(start <= match.start() < end
                                            for start, end in spans):
                continue
            idx = text.count("\n", 0, match.start())
            # The `//` comments directly above the `if`.
            above = []
            k = idx - 1
            while k >= 0 and lines[k].strip().startswith("//"):
                above.append(lines[k].strip())
                k -= 1
            is_ok = any("spice-return-ok:" in line for line in above)
            REPORT[("early-return", "ok" if is_ok else None)] += 1
            if not is_ok:
                violations.append(
                    f"{path}:{idx + 1} (returns early on the spice feature: ignore the test "
                    "with cfg_attr instead, or mark a helper that should do nothing "
                    "there with `spice-return-ok: <reason>`)")
    return violations


def nayduck_violations() -> list[str]:
    violations = []
    for path in sorted(pathlib.Path("nightly").glob("*.txt")):
        lines = path.read_text().splitlines()
        for idx, line in enumerate(lines):
            text = line.strip()
            enabled = re.match(r"(pytest|expensive|mocknet)\s", text)
            if enabled and "protocol_feature_spice" in text:
                REPORT[("nayduck-enabled", enabled.group(1))] += 1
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
            kind = label(above)
            REPORT[("nayduck-commented", kind and kind.split(":")[0])] += 1
            if kind is None:
                violations.append(f"{path}:{idx + 1}")
    return violations


RUN_LINE = re.compile(r"^#?\s*(?:pytest|expensive|mocknet)\s")

# Features a run line and its spice version may differ in.
SPICE_RUN_FEATURES = {"nightly", "protocol_feature_spice"}


def pytest_command(line: str) -> tuple[str, frozenset[str]]:
    """The key that pairs a run line with its spice version.

    The command without its comment mark and `--features`, and its features other
    than `nightly` and `protocol_feature_spice`. A `--features sandbox` line pairs
    only with a spice version that also enables `sandbox`.
    """
    text = line.strip().lstrip("#").strip()
    features = set()
    for match in re.finditer(r"\s--features(?:\s+|=)(\S+)", text):
        features.update(
            feature for feature in match.group(1).split(",") if feature)
    text = re.sub(r"\s--features(?:\s+|=)\S+", "", text)
    return re.sub(r"\s+", " ", text), frozenset(features - SPICE_RUN_FEATURES)


def missing_spice_version_violations() -> list[str]:
    """Active run lines without a spice version and without a label above them."""
    violations = []
    for path in sorted(pathlib.Path("nightly").glob("*.txt")):
        lines = path.read_text().splitlines()
        spice_commands = {
            pytest_command(line)
            for line in lines
            if RUN_LINE.match(line.strip()) and "protocol_feature_spice" in line
        }
        for idx, line in enumerate(lines):
            text = line.strip()
            if text.startswith("#") or not RUN_LINE.match(text):
                continue
            if "protocol_feature_spice" in text or pytest_command(
                    text) in spice_commands:
                continue
            # The comment lines directly above the run line.
            above = []
            k = idx - 1
            while k >= 0:
                prev = lines[k].strip()
                if not prev.startswith("#") or RUN_LINE.match(prev):
                    break
                above.append(prev)
                k -= 1
            kind = label(above)
            REPORT[("no-spice-version", kind and kind.split(":")[0])] += 1
            if kind is None:
                violations.append(f"{path}:{idx + 1} (no spice version)")
    return violations


def print_report() -> None:
    names = {
        "todo": "TODO(spice-test)",
        "ok": "spice-ignore-ok",
        None: "unlabeled"
    }

    def by_label(kind: str) -> str:
        return ", ".join(
            f"{names[label]}: {REPORT[(kind, label)]}" for label in ("todo",
                                                                     "ok", None)
            if REPORT[(kind, label)])

    def entries(kind: str) -> list[tuple[str, int]]:
        return sorted((
            (key[1], count) for key, count in REPORT.items() if key[0] == kind),
                      key=lambda entry: -entry[1])

    rust_total = sum(REPORT[("rust", label)] for label in ("todo", "ok", None))
    print("Spice test ignore report:")
    print(f"  Rust tests ignored under spice: {rust_total}")
    print(f"    {by_label('rust')}")
    tags = ", ".join(
        f"{tag}: {count}" for tag, count in entries("rust-todo-tag"))
    print(f"    TODO(spice-test) by area: {tags}")
    untagged = REPORT[("rust-todo-tag", "no area tag")]
    if untagged:
        print(f"    no area tag: {untagged}")
        print(f"      bare TODO(spice-test): "
              f"{REPORT[('rust-untagged-reason', 'bare')]}, with a reason: "
              f"{REPORT[('rust-untagged-reason', 'reason')]}")
        modules = entries("rust-untagged-module")
        shown = ", ".join(
            f"{module}: {count}" for module, count in modules[:10])
        rest = sum(count for _, count in modules[10:])
        print(f"      by module: {shown}" +
              (f", other: {rest}" if rest else ""))
    locations = ", ".join(
        f"{location}: {count}" for location, count in entries("rust-location"))
    print(f"    by location: {locations}")
    returns = REPORT[("early-return", "ok")] + REPORT[("early-return", None)]
    print(f"  Rust early returns on the spice feature in test code: {returns} "
          f"(spice-return-ok: {REPORT[('early-return', 'ok')]}, "
          f"unlabeled: {REPORT[('early-return', None)]})")
    print("  NayDuck spice lines:")
    enabled = entries("nayduck-enabled")
    kinds = ", ".join(f"{kind}: {count}" for kind, count in enabled)
    print(f"    enabled: {sum(count for _, count in enabled)} ({kinds})")
    commented = sum(
        REPORT[("nayduck-commented", label)] for label in ("todo", "ok", None))
    print(f"    commented out: {commented} ({by_label('nayduck-commented')})")
    missing = sum(
        REPORT[("no-spice-version", label)] for label in ("todo", "ok", None))
    print(f"    run lines without a spice version: {missing} "
          f"({by_label('no-spice-version')})")


def main() -> int:
    os.chdir(REPO_ROOT)
    violations = (rust_violations() + nayduck_violations() +
                  missing_spice_version_violations())
    print_report()
    sys.stdout.flush()
    if not violations:
        return 0
    print("Tests skipped under SPICE without a label:", file=sys.stderr)
    for violation in violations:
        print(f"  {violation}", file=sys.stderr)
    print(
        "\nGive a Rust ignore a reason that starts with `TODO(spice-test)` or\n"
        "`spice-ignore-ok: <reason>`, and a NayDuck line one of those in a comment above\n"
        "it. For a NayDuck line with no spice version, add the\n"
        "spice version (commented out under a `TODO(spice-test)` if it does not pass yet)\n"
        "or a `spice-ignore-ok` comment. See the Testing section of AGENTS.md.",
        file=sys.stderr,
    )
    return 1


if __name__ == "__main__":
    sys.exit(main())
