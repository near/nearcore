#!/usr/bin/env python3
"""Checks that every test skipped under SPICE carries a label.

A Rust test is ignored under SPICE with the `near-test-macros` attribute
`#[ignore_spice("<reason>")]`, which checks at compile time that the reason
starts with a label:

    #[ignore_spice("TODO(spice-test)")]
    #[ignore_spice("intentional: <reason>")]

`TODO(spice-test)` marks a test that should run under SPICE once a fix or SPICE
support lands. Another area's tag may follow it, and a reason may follow a
colon, for example `TODO(spice-test, spice-resharding): <what is missing>`.
`intentional` marks a test that SPICE does not apply to. A raw
`cfg_attr(<predicate>, ignore)` that turning the spice feature on can turn on
fails the check: it skips that label check.

A NayDuck run line with `protocol_feature_spice` that is commented out in
`nightly/*.txt` needs a label in a comment right above it: `TODO(spice-test)`
or `ignore-spice-intentional: <reason>`. Every active pytest, expensive or
mocknet line there also needs a SPICE version: the same command with
`protocol_feature_spice`, active or commented out, or one of those labels in a
comment right above it.

Test code that returns early on the SPICE feature, with
`if ProtocolFeature::Spice.enabled(PROTOCOL_VERSION) { ... return; }` or its
`!` form, whatever comes before the return, passes without running, so it
fails the check: use `#[ignore_spice]` or `#[spice_only_test]` instead. A helper that should do nothing in one of the two builds
needs a `spice-return-ok: <reason>` comment right above the `if`. Only this
spelling is caught: `cfg!(feature = "protocol_feature_spice")`, a local protocol
version or a flag computed first are not. Nor is a test defined inside a
macro body, which tree-sitter does not parse. A plain `#[ignore = "..."]` on a
test inside an item gated on `protocol_feature_spice` is not checked either:
clippy requires a reason there, but not a label. Test code is any file under a
test directory or `test-utils`, any `tests.rs` or `test_utils.rs`, and any
`#[cfg(test)]` module, inline or in its own file.
"""

import collections
import itertools
import os
import pathlib
import re
import subprocess
import sys
import typing

import tree_sitter
import tree_sitter_rust

# The checks read repository paths, so run them from the repository root.
REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent

NAYDUCK_RUN_LINE = re.compile(r"^#\s*(?:pytest|expensive|mocknet)\s")

# Counts for the report, keyed by what was counted.
REPORT: collections.Counter = collections.Counter()

# The label of an intended ignore: in a Rust `ignore_spice` reason, and in a
# NayDuck comment, where nothing else says it is about SPICE.
RUST_INTENTIONAL = "intentional"
NAYDUCK_INTENTIONAL = "ignore-spice-intentional"


def label(lines: list[str],
          intentional: str = NAYDUCK_INTENTIONAL) -> typing.Optional[str]:
    """`ok` for `<intentional>: <reason>`, `todo:<area tags>` for `TODO(spice-test...)`.

    Each line may start with a comment mark. The label must start the line and match
    exactly: `TODO(spice-test)` or `TODO(spice-test, <area>, ...)`, optionally followed by
    `: <text>`, or `<intentional>: <reason>`. Returns None if no line has one.
    """
    for line in lines:
        text = re.sub(r"^(?://+|#+)\s*", "", line.strip())
        if re.fullmatch(re.escape(intentional) + r": \S.*", text, re.S):
            return "ok"
        todo = re.fullmatch(r"TODO\(spice-test((?:, [\w-]+)*)\)(?:: \S.*)?",
                            text, re.S)
        if todo:
            tags = [
                tag.strip() for tag in todo.group(1).split(",") if tag.strip()
            ]
            return "todo:" + ", ".join(tags)
    return None


SPICE_FEATURE = 'feature="protocol_feature_spice"'
SPICE_CHECK = "ProtocolFeature::Spice.enabled(PROTOCOL_VERSION)"

RUST = tree_sitter.Language(tree_sitter_rust.language())
PARSER = tree_sitter.Parser(RUST)
ATTRIBUTES = tree_sitter.Query(
    RUST,
    "(attribute_item (attribute (identifier) @name arguments: (token_tree) @args)) @item"
)
IFS = tree_sitter.Query(RUST, "(if_expression) @if")

# Files that tree-sitter-rust cannot fully parse, with the syntax it fails on. It
# still parses the rest of each file, so the check still reads them, but it may
# misread the code near the error. A new file that does not parse must be added
# here, and a listed file that parses again must be removed.
PARSE_ERROR_FILES = {
    "chain/chain/src/tests/doomslug.rs":
        "`x as T <= y`, read as generic arguments",
    "chain/network/src/concurrency/demux.rs":
        "`dyn 'static + Send + ...`, a lifetime first",
    "core/o11y/src/subscriber.rs":
        "`impl A + for<'a> B<'a>`, a higher-ranked bound",
}

# A cfg predicate: an atom such as `feature="nightly"`, or `(op, operands)` for
# `not`, `any` and `all`.
Predicate = typing.Union[str, tuple[str, list["Predicate"]]]


def text(node: tree_sitter.Node) -> str:
    return node.text.decode()


def arguments(token_tree: tree_sitter.Node) -> list[list[tree_sitter.Node]]:
    """The comma-separated arguments of `(...)`, each as its list of tokens."""
    args: list[list[tree_sitter.Node]] = [[]]
    for token in token_tree.children[1:-1]:
        if token.type == ",":
            args.append([])
        elif token.type not in ("line_comment", "block_comment"):
            args[-1].append(token)
    return [arg for arg in args if arg]


def predicate(tokens: list[tree_sitter.Node]) -> Predicate:
    """The cfg predicate that `tokens` spell."""
    if (len(tokens) == 2 and text(tokens[0]) in ("not", "any", "all") and
            tokens[1].type == "token_tree"):
        return text(tokens[0]), [predicate(arg) for arg in arguments(tokens[1])]
    return "".join(text(token) for token in tokens)


def atoms(cfg: Predicate) -> set[str]:
    if isinstance(cfg, str):
        return {cfg}
    return set().union(*(atoms(operand) for operand in cfg[1]))


def evaluate(cfg: Predicate, values: dict[str, bool]) -> bool:
    if isinstance(cfg, str):
        return values[cfg]
    op, operands = cfg
    results = [evaluate(operand, values) for operand in operands]
    if op == "not":
        return not results[0]
    # Rust's `all()` is true and `any()` is false, as Python's are.
    return any(results) if op == "any" else all(results)


def enables_under_spice(cfg: Predicate) -> bool:
    """Whether turning the spice feature on can turn the cfg predicate on.

    That is, whether for some value of its other atoms the predicate holds with spice
    on and not with spice off. `not(spice)` and `not(all(spice, nightly))` restrict a
    test to spice builds rather than skip it there, so they do not count.
    """
    others = sorted(atoms(cfg) - {SPICE_FEATURE})
    if SPICE_FEATURE not in atoms(cfg):
        return False
    for bits in itertools.product((False, True), repeat=len(others)):
        values = dict(zip(others, bits))
        if evaluate(cfg, {
                **values, SPICE_FEATURE: True
        }) and not evaluate(cfg, {
                **values, SPICE_FEATURE: False
        }):
            return True
    return False


def string_value(literal: tree_sitter.Node) -> str:
    """The value of a string literal, with its escapes resolved."""
    raw = re.fullmatch(r'[bc]?r(#*)"(.*)"\1', text(literal), re.S)
    if raw:
        return raw.group(2)
    return re.sub(r"\\(.)", r"\1", re.sub(r'^[bc]?"|"$', "", text(literal)))


def spice_ignores(tree: tree_sitter.Tree) -> typing.Iterator[int]:
    """Yields the line of each `cfg_attr` that ignores a test under spice."""
    for _, captures in tree_sitter.QueryCursor(ATTRIBUTES).matches(
            tree.root_node):
        if text(captures["name"][0]) != "cfg_attr":
            continue
        if any(
                enables_under_spice(cfg)
                for cfg, _ in cfg_attr_ignores(captures["args"][0])):
            yield captures["item"][0].start_point[0] + 1


BARE_ATTRIBUTES = tree_sitter.Query(
    RUST, "(attribute_item (attribute (identifier) @name !arguments)) @item")


def spice_only_tests_with_test(tree: tree_sitter.Tree) -> typing.Iterator[int]:
    """Yields the line of each `#[spice_only_test]` on an item that also has `#[test]`.

    `#[test]` above `#[spice_only_test]` expands first, so the test is registered twice
    and one copy runs without spice. The macro cannot see that `#[test]`.
    """
    for _, captures in tree_sitter.QueryCursor(BARE_ATTRIBUTES).matches(
            tree.root_node):
        if text(captures["name"][0]) != "spice_only_test":
            continue
        item = captures["item"][0]
        siblings = []
        for step in ("prev_named_sibling", "next_named_sibling"):
            node = getattr(item, step)
            while node and node.type in ("attribute_item", "line_comment",
                                         "block_comment"):
                siblings.append(node)
                node = getattr(node, step)
        if any(re.sub(r"\s", "", text(node)) == "#[test]" for node in siblings):
            yield item.start_point[0] + 1


def ignore_spice_attributes(
        tree: tree_sitter.Tree) -> typing.Iterator[tuple[int, str]]:
    """Yields the line and the reason of each `#[ignore_spice("<reason>")]`.

    Skips any other argument list: the macro fails to compile on it.
    """
    for _, captures in tree_sitter.QueryCursor(ATTRIBUTES).matches(
            tree.root_node):
        if text(captures["name"][0]) != "ignore_spice":
            continue
        args = arguments(captures["args"][0])
        if (len(args) == 1 and len(args[0]) == 1 and
                "string_literal" in args[0][0].type):
            yield captures["item"][0].start_point[0] + 1, string_value(
                args[0][0])


def cfg_attr_ignores(
    args: tree_sitter.Node
) -> typing.Iterator[tuple[Predicate, typing.Optional[str]]]:
    """Yields the predicate and the reason of each `ignore` in `cfg_attr(<args>)`.

    A nested `cfg_attr(a, cfg_attr(b, ignore))` ignores under `all(a, b)`.
    """
    cfg, *attributes = arguments(args) or [[]]
    if not cfg:
        return
    for attribute in attributes:
        name = text(attribute[0])
        if name == "ignore":
            reason = None
            if len(attribute) == 3 and "string_literal" in attribute[2].type:
                reason = string_value(attribute[2])
            yield predicate(cfg), reason
        elif (name == "cfg_attr" and len(attribute) == 2 and
              attribute[1].type == "token_tree"):
            for inner, reason in cfg_attr_ignores(attribute[1]):
                yield ("all", [predicate(cfg), inner]), reason


def is_test_path(path: str) -> bool:
    """Whether `path` holds tests or the helpers they call."""
    parts = pathlib.PurePath(path).parts
    name = parts[-1]
    return (parts[0] in ("test-loop-tests", "integration-tests", "test-utils")
            or "tests" in parts[:-1] or name in ("tests.rs", "test_utils.rs") or
            name.endswith("_tests.rs"))


MOD_DECLARATIONS = tree_sitter.Query(
    RUST, "(mod_item name: (identifier) @name !body) @mod")


def test_module_files(path: str, tree: tree_sitter.Tree) -> list[str]:
    """The files of the `#[cfg(test)] mod <name>;` declarations in `path`: `<name>.rs`
    and everything under `<name>/`, next to `path`, or under its directory for a
    `mod.rs`, `lib.rs` or `main.rs`."""
    source = pathlib.PurePath(path)
    base = source.parent if source.name in (
        "mod.rs", "lib.rs", "main.rs") else source.parent / source.stem
    files = []
    for _, captures in tree_sitter.QueryCursor(MOD_DECLARATIONS).matches(
            tree.root_node):
        if is_test_module(captures["mod"][0]):
            name = text(captures["name"][0])
            files += [str(base / f"{name}.rs"), str(base / name) + "/"]
    return files


def is_test_module(node: tree_sitter.Node) -> bool:
    """Whether `node` is a `mod` item with a `#[cfg(test)]` attribute."""
    if node.type != "mod_item":
        return False
    sibling = node.prev_named_sibling
    while sibling and sibling.type in ("attribute_item", "line_comment",
                                       "block_comment"):
        if re.sub(r"\s", "", text(sibling)) == "#[cfg(test)]":
            return True
        sibling = sibling.prev_named_sibling
    return False


def is_spice_early_return(node: tree_sitter.Node) -> bool:
    """Whether `node` is `if [!]<SPICE_CHECK> { ... return; }`: a block on the spice
    check that ends in a return, whatever comes before it."""
    condition = re.sub(r"\s", "", text(node.child_by_field_name("condition")))
    if condition.removeprefix("!") != SPICE_CHECK:
        return False
    statements = [
        child
        for child in node.child_by_field_name("consequence").named_children
        if child.type not in ("line_comment", "block_comment")
    ]
    if not statements:
        return False
    last = statements[-1]
    if last.type == "expression_statement":
        last = last.named_children[0]
    return last.type == "return_expression"


def spice_early_returns(tree: tree_sitter.Tree,
                        in_test_path: bool) -> typing.Iterator[int]:
    """Yields the line of each early return on the spice feature in test code."""
    for _, captures in tree_sitter.QueryCursor(IFS).matches(tree.root_node):
        node = captures["if"][0]
        if not is_spice_early_return(node):
            continue
        parent = node.parent
        in_test_module = False
        while parent and not in_test_module:
            in_test_module = is_test_module(parent)
            parent = parent.parent
        if in_test_path or in_test_module:
            yield node.start_point[0] + 1


def is_marked_return(lines: list[str], line: int) -> bool:
    """Whether a `spice-return-ok: <reason>` comment is in the `//` lines directly
    above line `line`."""
    for above in reversed(lines[:line - 1]):
        if not above.strip().startswith("//"):
            return False
        if re.search(r"spice-return-ok: \S", above):
            return True
    return False


def rust_violations() -> list[str]:
    files = subprocess.run(["git", "ls-files", "*.rs"],
                           check=True,
                           capture_output=True,
                           text=True).stdout.split()
    violations = [
        f"{path} (no longer exists: remove it from PARSE_ERROR_FILES)"
        for path in PARSE_ERROR_FILES
        if path not in files
    ]
    sources = {path: pathlib.Path(path).read_bytes() for path in files}
    trees = {path: PARSER.parse(source) for path, source in sources.items()}
    test_files = [
        file for path in files for file in test_module_files(path, trees[path])
    ]
    for path in files:
        source, tree = sources[path], trees[path]
        if tree.root_node.has_error and path not in PARSE_ERROR_FILES:
            violations.append(
                f"{path} (tree-sitter cannot parse it: add it to PARSE_ERROR_FILES "
                "with the syntax it fails on)")
        elif not tree.root_node.has_error and path in PARSE_ERROR_FILES:
            violations.append(
                f"{path} (tree-sitter parses it now: remove it from PARSE_ERROR_FILES)"
            )
        lines = source.decode().splitlines()
        for line in spice_only_tests_with_test(tree):
            violations.append(
                f"{path}:{line} (#[spice_only_test] with #[test]: remove #[test], "
                "or the test also runs without spice)")
        for line in spice_ignores(tree):
            REPORT[("rust-raw", None)] += 1
            violations.append(
                f"{path}:{line} (a raw cfg_attr ignore under spice: use "
                "#[ignore_spice(\"<label>...\")] instead)")
        for line, reason in ignore_spice_attributes(tree):
            kind = label([reason], RUST_INTENTIONAL)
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
                violations.append(
                    f"{path}:{line} (ignore_spice reason without a label)")
        for line in spice_early_returns(
                tree,
                is_test_path(path) or
                any(path == file or
                    (file.endswith("/") and path.startswith(file))
                    for file in test_files)):
            is_ok = is_marked_return(lines, line)
            REPORT[("early-return", "ok" if is_ok else None)] += 1
            if not is_ok:
                violations.append(
                    f"{path}:{line} (returns early on the spice feature: use "
                    "#[ignore_spice] or #[spice_only_test] instead, or mark a helper "
                    "that should do nothing "
                    "there with `spice-return-ok: <reason>`)")
    return violations


def nayduck_lists() -> dict[str, list[str]]:
    """The lines of each NayDuck list, by path."""
    return {
        str(path): path.read_text().splitlines()
        for path in sorted(pathlib.Path("nightly").glob("*.txt"))
    }


def nayduck_violations(lists: dict[str, list[str]]) -> list[str]:
    """Commented-out spice run lines without a label above them."""
    violations = []
    for path, lines in lists.items():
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


def missing_spice_version_violations(lists: dict[str, list[str]]) -> list[str]:
    """Active run lines without a spice version and without a label above them."""
    violations = []
    for path, lines in lists.items():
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
    names = {"todo": "TODO(spice-test)", "ok": "intentional", None: "unlabeled"}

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
    if REPORT[("rust-raw", None)]:
        print(f"    raw cfg_attr ignores: {REPORT[('rust-raw', None)]}")
    tags = ", ".join(
        f"{tag}: {count}" for tag, count in entries("rust-todo-tag"))
    print(f"    TODO(spice-test) by area: {tags}")
    untagged = REPORT[("rust-todo-tag", "no area tag")]
    if untagged:
        print(f"      no area tag, bare TODO(spice-test): "
              f"{REPORT[('rust-untagged-reason', 'bare')]}, with a reason: "
              f"{REPORT[('rust-untagged-reason', 'reason')]}")
        modules = entries("rust-untagged-module")
        shown = ", ".join(
            f"{module}: {count}" for module, count in modules[:10])
        rest = sum(count for _, count in modules[10:])
        print(f"      no area tag, by module: {shown}" +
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
    lists = nayduck_lists()
    violations = (rust_violations() + nayduck_violations(lists) +
                  missing_spice_version_violations(lists))
    print_report()
    sys.stdout.flush()
    if not violations:
        return 0
    print("Tests skipped under SPICE without a label:", file=sys.stderr)
    for violation in violations:
        print(f"  {violation}", file=sys.stderr)
    print(
        "\nIgnore a Rust test under SPICE with `#[ignore_spice(\"TODO(spice-test)\")]` or\n"
        "`#[ignore_spice(\"intentional: <reason>\")]` above `#[test]`, and give a NayDuck line\n"
        "a `TODO(spice-test)` or `ignore-spice-intentional: <reason>` comment above it. For a\n"
        "NayDuck line with no spice version, add the spice version (commented out under a\n"
        "`TODO(spice-test)` if it does not pass yet) or an `ignore-spice-intentional` comment.\n"
        "See the Testing section of AGENTS.md.",
        file=sys.stderr,
    )
    return 1


if __name__ == "__main__":
    sys.exit(main())
