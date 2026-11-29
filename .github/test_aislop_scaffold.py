import hashlib
import json
import unittest
from pathlib import Path


REPOSITORY_ROOT = Path(__file__).resolve().parent.parent
SCRIPTS_DIR = REPOSITORY_ROOT / "scripts"

BOOTSTRAP_SHA256 = "58a6946d3eb48733e8e2536ef0c5b9a91545c5fac5dd5a87114cc982b49c4ae5"
CHECKER_SHA256 = "1eaa5b36136bf79669264fd53e04c694278c91558f4148d89542dec5d3e84e82"
CHECKER_TEST_SHA256 = "f15430a1affbfba3bb96cd9a2fa5173f0eaf9849db1ed89fd2667c2436c9ac33"


def read_json(path):
    return json.loads(path.read_text(encoding="utf-8"))


class AislopScaffoldTest(unittest.TestCase):
    def test_package_manifest_pins_aislop_and_declares_gate_scripts(self):
        package = read_json(REPOSITORY_ROOT / "package.json")
        self.assertEqual(package["devDependencies"]["aislop"], "0.22.2")
        self.assertEqual(
            package["scripts"]["check:aislop"],
            "node scripts/aislop-check-bootstrap.mjs check",
        )
        self.assertEqual(
            package["scripts"]["test:aislop"],
            "node scripts/aislop-check-bootstrap.mjs test",
        )

    def test_lockfile_pins_the_same_aislop_version(self):
        lock = read_json(REPOSITORY_ROOT / "package-lock.json")
        self.assertEqual(lock["packages"]["node_modules/aislop"]["version"], "0.22.2")

    def test_pin_records_the_fixed_reference_and_hashes(self):
        pin = read_json(SCRIPTS_DIR / "aislop-check-pin.json")
        self.assertEqual(set(pin.keys()), {"ref", "files"})
        self.assertEqual(pin["ref"], "aislop-check-v6")
        self.assertEqual(
            pin["files"],
            {
                "check-aislop.mjs": CHECKER_SHA256,
                "check-aislop.test.mjs": CHECKER_TEST_SHA256,
                "bootstrap.mjs": BOOTSTRAP_SHA256,
            },
        )

    def test_bootstrap_is_the_unmodified_upstream_copy(self):
        digest = hashlib.sha256(
            (SCRIPTS_DIR / "aislop-check-bootstrap.mjs").read_bytes()
        ).hexdigest()
        self.assertEqual(digest, BOOTSTRAP_SHA256)
        pin = read_json(SCRIPTS_DIR / "aislop-check-pin.json")
        self.assertEqual(digest, pin["files"]["bootstrap.mjs"])
