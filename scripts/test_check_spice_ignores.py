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
        ]
        for attribute, expected in cases:
            with self.subTest(attribute=attribute):
                found = list(check_spice_ignores.spice_ignores(attribute))
                self.assertEqual(bool(found), expected)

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
        ]
        for source, expected in cases:
            with self.subTest(source=source):
                found = check_spice_ignores.SPICE_EARLY_RETURN.search(
                    check_spice_ignores.blank_comments(source))
                self.assertEqual(bool(found), expected)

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
