#!/usr/bin/env python3
"""Tests for check_spice_ignores.py."""

import pathlib
import sys
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))

import check_spice_ignores  # noqa: E402

SPICE = 'feature = "protocol_feature_spice"'
NIGHTLY = 'feature = "nightly"'


class SpiceIgnoreTest(unittest.TestCase):

    def ignores(self, source):
        tree = check_spice_ignores.PARSER.parse(source.encode())
        return list(check_spice_ignores.spice_ignores(tree))

    def test_predicates(self):
        cases = [
            (SPICE, True),
            (f"not({SPICE})", False),
            (f"any({SPICE}, {NIGHTLY})", True),
            (f"all({SPICE}, {NIGHTLY})", True),
            (f"not(all({SPICE}, {NIGHTLY}))", False),
            (f'any(not({SPICE}), feature = "byzantine_asserts")', False),
            (f"not(any({SPICE}, {NIGHTLY}))", False),
            (f"not(not({SPICE}))", True),
            (NIGHTLY, False),
            (f"all({SPICE}, all())", True),
            (f"all({SPICE}, any())", False),
            (f"any({SPICE}, any())", True),
            ("all()", False),
            ('feature="protocol_feature_spice"', True),
        ]
        for predicate, expected in cases:
            with self.subTest(predicate=predicate):
                source = f"#[cfg_attr({predicate}, ignore)]\nfn t() {{}}\n"
                self.assertEqual(bool(self.ignores(source)), expected)

    def test_attributes(self):
        cases = [
            (f"#[cfg_attr({SPICE}, ignore)]", True),
            (f'#[cfg_attr({SPICE}, ignore = "slow")]', True),
            (f"#[cfg_attr({SPICE}, allow(dead_code))]", False),
            (f"#[cfg_attr({NIGHTLY}, cfg_attr({SPICE}, ignore))]", True),
            (f"#[cfg_attr({SPICE}, cfg_attr({NIGHTLY}, ignore))]", True),
            (f"#[cfg_attr(not({SPICE}), cfg_attr({NIGHTLY}, ignore))]", False),
            (f"#[cfg_attr(\n    any(\n        {SPICE},\n        {NIGHTLY}\n    ),\n    ignore\n)]",
             True),
        ]
        for attribute, expected in cases:
            with self.subTest(attribute=attribute):
                found = self.ignores(f"{attribute}\nfn t() {{}}\n")
                self.assertEqual(bool(found), expected)

    def test_reasons(self):
        cases = [
            (f"#[cfg_attr({SPICE}, ignore)]", None),
            (f'#[cfg_attr({SPICE}, ignore = "TODO(spice-test)")]',
             "TODO(spice-test)"),
            (f'#[cfg_attr(\n    {SPICE},\n    ignore = "intentional: a \\"quoted\\" reason"\n)]',
             'intentional: a "quoted" reason'),
            (f'#[cfg_attr({SPICE}, ignore = r"TODO(spice-test)")]',
             "TODO(spice-test)"),
            (f'#[cfg_attr({SPICE}, ignore = r#"intentional: say "hi")"#)]',
             'intentional: say "hi")'),
        ]
        for attribute, expected in cases:
            with self.subTest(attribute=attribute):
                [(line, reason)] = self.ignores(f"\n{attribute}\nfn t() {{}}\n")
                self.assertEqual((line, reason), (2, expected))

    def test_sibling_nested_ignores(self):
        source = (
            f"#[cfg_attr({NIGHTLY}, cfg_attr(not({SPICE}), ignore = \"a\"), "
            f"cfg_attr({SPICE}, ignore = \"b\"))]\nfn t() {{}}\n")
        self.assertEqual(self.ignores(source), [(1, "b")])

    def test_ignore_spice_attributes(self):
        source = (
            '#[ignore_spice("TODO(spice-test)")]\n#[test]\nfn a() {}\n'
            '#[ignore_spice(\n    "intentional: a reason"\n)]\n#[test]\nfn b() {}\n'
            '#[spice_only_test]\nfn c() {}\n'
            '#[ignore_spice("TODO(spice-test)", "extra")]\nfn d() {}\n'
            '#[ignore_spice()]\nfn e() {}\n')
        tree = check_spice_ignores.PARSER.parse(source.encode())
        self.assertEqual(
            list(check_spice_ignores.ignore_spice_attributes(tree)),
            [(1, "TODO(spice-test)"), (4, "intentional: a reason")])
        self.assertEqual(self.ignores(source), [])

    def test_labels(self):
        label = check_spice_ignores.label
        self.assertEqual(label(["TODO(spice-test)"]), "todo:")
        self.assertEqual(label(["TODO(spice-test, spice-ecc)"]),
                         "todo:spice-ecc")
        self.assertEqual(label(["ignore-spice-intentional: runs before spice"]),
                         "ok")
        self.assertEqual(
            label(["intentional: runs before spice"], "intentional"), "ok")
        self.assertIsNone(label(["intentional: runs before spice"]))
        self.assertIsNone(label(["TODO(spice): old tag"]))
        self.assertIsNone(label(["some other reason"]))
        self.assertIsNone(label(["TODO(spice-testing)"]))
        self.assertIsNone(label(["ignore-spice-intentional:"]))
        self.assertIsNone(label(["ignore-spice-intentional: "]))
        self.assertIsNone(label(["see TODO(spice-test) later"]))
        self.assertEqual(label(["# TODO(spice-test): Assess"]), "todo:")

    def early_returns(self, source, in_test_path=True):
        tree = check_spice_ignores.PARSER.parse(source.encode())
        return list(check_spice_ignores.spice_early_returns(tree, in_test_path))

    def test_early_returns(self):
        check = "if ProtocolFeature::Spice.enabled(PROTOCOL_VERSION) {"
        cases = [
            (f"{check} return; }}", True),
            (f'{check}\n    tracing::info!("skipping");\n    return;\n}}',
             True),
            (f"{check}\n    // waiting for spice support\n    return;\n}}",
             True),
            (f"{check} return false; }}", True),
            (f"{check} do_work(); }}", False),
            (f"{check} do_work(); return; }}", True),
            ("if !ProtocolFeature::Spice.enabled(PROTOCOL_VERSION) { return; }",
             True),
        ]
        for body, expected in cases:
            with self.subTest(body=body):
                found = self.early_returns(f"fn f() {{\n{body}\n}}\n")
                self.assertEqual(bool(found), expected)

    def test_return_markers(self):
        marked = check_spice_ignores.is_marked_return
        self.assertTrue(marked(["// spice-return-ok: a helper", "if"], 2))
        self.assertTrue(marked(["// spice-return-ok: a", "// more", "if"], 3))
        self.assertFalse(marked(["// spice-return-ok:", "if"], 2))
        self.assertFalse(
            marked(["// spice-return-ok: a", "let x = 1;", "if"], 3))
        self.assertFalse(marked(["if"], 1))

    def test_test_modules(self):
        check = "if ProtocolFeature::Spice.enabled(PROTOCOL_VERSION) { return; }"
        source = (
            f"#[cfg(test)]\nmod tests {{\n"
            f"    fn a() {{ {check} }}\n}}\nfn b() {{ {check} }}\n"
            f"#[cfg(not(test))]\nmod other {{\n    fn c() {{ {check} }}\n}}\n")
        self.assertEqual(self.early_returns(source, in_test_path=False), [3])

    def test_nayduck_lists(self):
        spice = "--features nightly,protocol_feature_spice"
        lists = {
            "list.txt": [
                "pytest a.py",
                "# TODO(spice-test): Assess",
                f"# pytest a.py {spice}",
                "pytest b.py",
                f"# pytest b.py {spice}",
                "pytest c.py",
                "# ignore-spice-intentional: not relevant",
                "pytest d.py",
            ]
        }
        self.assertEqual(check_spice_ignores.nayduck_violations(lists),
                         ["list.txt:5"])
        self.assertEqual(
            check_spice_ignores.missing_spice_version_violations(lists),
            ["list.txt:6 (no spice version)"])

    def test_test_module_files(self):
        source = "#[cfg(test)]\nmod tests;\nmod other;\n"
        tree = check_spice_ignores.PARSER.parse(source.encode())
        self.assertEqual(
            check_spice_ignores.test_module_files("a/src/lib.rs", tree),
            ["a/src/tests.rs", "a/src/tests/"])
        self.assertEqual(
            check_spice_ignores.test_module_files("a/src/foo.rs", tree),
            ["a/src/foo/tests.rs", "a/src/foo/tests/"])

    def test_pairing_keeps_other_features(self):
        command = check_spice_ignores.pytest_command
        self.assertEqual(
            command("pytest sandbox/x.py --features sandbox"),
            command(
                "#pytest sandbox/x.py --features sandbox,nightly,protocol_feature_spice"
            ))
        self.assertNotEqual(
            command("pytest sandbox/x.py --features sandbox"),
            command(
                "#pytest sandbox/x.py --features nightly,protocol_feature_spice"
            ))


if __name__ == "__main__":
    unittest.main()
