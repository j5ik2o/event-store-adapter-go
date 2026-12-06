import hashlib
import json
import unittest
from pathlib import Path


REPOSITORY_ROOT = Path(__file__).resolve().parent.parent
SCRIPTS_DIR = REPOSITORY_ROOT / "scripts"

BOOTSTRAP_SHA256 = "04188dfc7f00c93c2938bba3d3a036ddbb4f16a85b2015dea236b1ab035c7e35"
CHECKER_SHA256 = "3062a34a31ed52b7c4bb312b8236e0dc13d7b01f15e80d1496009cdd98185023"
CHECKER_TEST_SHA256 = "4ca0ad0be6238b6bb596aeb1f9a7bf7f030f6d984ad90264f53d4b55663257a6"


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
        self.assertEqual(pin["ref"], "aislop-check-v11")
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
