import hashlib
import json
import unittest
from pathlib import Path


REPOSITORY_ROOT = Path(__file__).resolve().parent.parent
SCRIPTS_DIR = REPOSITORY_ROOT / "scripts"

BOOTSTRAP_SHA256 = "3b9687a00459eb4ee84148eb76350e1e9ddcefe82b734337ee469194d427f57d"
CHECKER_SHA256 = "e4d261ba7970e07f2e8c4c5f91bd8ed9d4b7762d5f21f15a0fed72fb92fe4437"
CHECKER_TEST_SHA256 = "0af09dbe52df884a005cf1dc4fe334d626e4b36e9b184a18e5914d07c8ab6b22"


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
        self.assertEqual(pin["ref"], "aislop-check-v8")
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
