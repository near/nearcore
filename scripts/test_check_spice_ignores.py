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
        ]
        for predicate, expected in cases:
            with self.subTest(predicate=predicate):
                self.assertEqual(
                    check_spice_ignores.enables_under_spice(predicate),
                    expected)

    def test_attributes(self):
        cases = [
            (f"#[cfg_attr({SPICE}, ignore)]", True),
            (f'#[cfg_attr({SPICE}, ignore = "slow")]', True),
            (f"#[cfg_attr({SPICE}, allow(dead_code))]", False),
            (f"#[cfg_attr(\n    any(\n        {SPICE},\n        {NIGHTLY}\n    ),\n    ignore\n)]",
             True),
            (f"/// #[cfg_attr({SPICE}, ignore)]", False),
            (f"// #[cfg_attr({SPICE}, ignore)]", False),
            (f"/* #[cfg_attr({SPICE}, ignore)] */", False),
            (f"let c = '\"'; #[cfg_attr({SPICE}, ignore)]", True),
            (f'const EXAMPLE: &str = r#"#[cfg_attr({SPICE}, ignore)]"#;',
             False),
            (f'const EXAMPLE: &str = "#[cfg_attr({SPICE}, ignore)]";', False),
        ]
        for attribute, expected in cases:
            with self.subTest(attribute=attribute):
                found = list(check_spice_ignores.spice_ignores(attribute))
                self.assertEqual(bool(found), expected)

    def test_reasons(self):
        cases = [
            (f"#[cfg_attr({SPICE}, ignore)]", None),
            (f'#[cfg_attr({SPICE}, ignore = "TODO(spice-test)")]',
             "TODO(spice-test)"),
            (f'#[cfg_attr(\n    {SPICE},\n    ignore = "spice-ignore-ok: a \\"quoted\\" reason"\n)]',
             'spice-ignore-ok: a "quoted" reason'),
            (f'#[cfg_attr({SPICE}, ignore = "TODO(spice-test): see foo(")]',
             "TODO(spice-test): see foo("),
            (f'#[cfg_attr({SPICE}, ignore = r"TODO(spice-test)")]',
             "TODO(spice-test)"),
            (f'#[cfg_attr({SPICE}, ignore = r#"spice-ignore-ok: say "hi")"#)]',
             'spice-ignore-ok: say "hi")'),
            ('#[cfg_attr(feature="protocol_feature_spice", ignore = "TODO(spice-test)")]',
             "TODO(spice-test)"),
        ]
        for attribute, expected in cases:
            with self.subTest(attribute=attribute):
                [(_, reason)
                ] = list(check_spice_ignores.spice_ignores(attribute))
                self.assertEqual(reason, expected)

    def test_labels(self):
        label = check_spice_ignores.label
        self.assertEqual(label(["TODO(spice-test)"]), "todo:")
        self.assertEqual(label(["TODO(spice-test, spice-ecc)"]),
                         "todo:spice-ecc")
        self.assertEqual(label(["spice-ignore-ok: runs before spice"]), "ok")
        self.assertIsNone(label(["TODO(spice): old tag"]))
        self.assertIsNone(label(["some other reason"]))
        self.assertIsNone(label(["TODO(spice-testing)"]))
        self.assertIsNone(label(["spice-ignore-ok:"]))
        self.assertIsNone(label(["spice-ignore-ok: "]))
        self.assertIsNone(label(["see TODO(spice-test) later"]))
        self.assertEqual(label(["# TODO(spice-test): Assess"]), "todo:")

    def test_early_returns(self):
        check = "if ProtocolFeature::Spice.enabled(PROTOCOL_VERSION) {"
        cases = [
            (f"{check} return; }}", True),
            (f'{check}\n    tracing::info!("skipping");\n    return;\n}}',
             True),
            (f"{check}\n    // waiting for spice support\n    return;\n}}",
             True),
            (f"{check} return false; }}", True),
            (f"// {check} return; }}", False),
            (f"/* {check} return; }} */", False),
            (f'let url = "http://x"; {check} return; }}', True),
            (f"{check} do_work(); }}", False),
            ("if !ProtocolFeature::Spice.enabled(PROTOCOL_VERSION) { return; }",
             True),
            ('let example = r#"' + check + ' return; }"#;', False),
        ]
        for source, expected in cases:
            with self.subTest(source=source):
                found = check_spice_ignores.SPICE_EARLY_RETURN.search(
                    check_spice_ignores.blank_comments(source, strings=True))
                self.assertEqual(bool(found), expected)

    def test_test_module_span_ignores_comments(self):
        source = ("#[cfg(test)]\nmod tests {\n    // example closing brace: }\n"
                  "    fn helper() {}\n}\nfn after() {}\n")
        code = check_spice_ignores.blank_comments(source, strings=True)
        [(start, end)] = check_spice_ignores.test_module_spans(code)
        self.assertIn("fn helper", source[start:end])
        self.assertNotIn("fn after", source[start:end])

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
