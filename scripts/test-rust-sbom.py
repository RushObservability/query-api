import sys
import unittest
from uuid import UUID

sys.dont_write_bytecode = True
from rust_sbom import CRATES_IO, TARGETS, inventory

ROOT = "0|rush-api v1.2.3 (/private/build-path)"
TREE = ROOT + """
1|first v1.0.0
2|shared v2.0.0+build (proc-macro)
1|second v1.0.0
2|shared v2.0.0+build (proc-macro) (*)
2|shared v1.0.0"""
LOCK = [{"name": "rush-api", "version": "1.2.3"}] + [
    {"name": name, "version": ver, "source": CRATES_IO, "checksum": "a" * 64}
    for name, ver in (("first", "1.0.0"), ("second", "1.0.0"), ("shared", "1.0.0"),
                      ("shared", "2.0.0+build"), ("dev-only", "1.0.0"))]


class RustInventory(unittest.TestCase):
    def test_cyclonedx_attestation_fields(self):
        bom = inventory("1.2.3", TARGETS["amd64"], LOCK, TREE)
        self.assertEqual(bom["bomFormat"], "CycloneDX")
        self.assertEqual(bom["specVersion"], "1.6")
        self.assertEqual(UUID(bom["serialNumber"]).urn, bom["serialNumber"])

    def test_selected_versions_hashes_and_repeated_edges(self):
        bom = inventory("1.2.3", TARGETS["amd64"], LOCK, TREE)
        self.assertNotIn("private", str(bom))
        self.assertNotIn("dev-only", str(bom))
        self.assertEqual(len(bom["components"]), 4)
        for crate in bom["components"]:
            self.assertEqual(crate["hashes"], [{"alg": "SHA-256", "content": "a" * 64}])
        edges = {e["ref"]: e["dependsOn"] for e in bom["dependencies"]}
        app = bom["metadata"]["component"]
        self.assertEqual(edges[app["bom-ref"]], ["pkg:cargo/first@1.0.0", "pkg:cargo/second@1.0.0"])
        shared = "pkg:cargo/shared@2.0.0%2Bbuild"
        self.assertEqual(edges["pkg:cargo/first@1.0.0"], [shared])
        self.assertEqual(edges["pkg:cargo/second@1.0.0"], ["pkg:cargo/shared@1.0.0", shared])

    def test_incomplete_or_ambiguous_input_fails(self):
        for tree in ("", ROOT, TREE.replace("0|rush-api", "0|other"), TREE + "\nunknown",
                     TREE + "\n1|unknown v1", TREE.replace("1|first", "3|first")):
            with self.subTest(tree=tree), self.assertRaises(ValueError):
                inventory("1.2.3", TARGETS["arm64"], LOCK, tree)
        for lock in (LOCK + [LOCK[1]], [LOCK[0], dict(LOCK[1], checksum=""), *LOCK[2:]],
                     [LOCK[0], dict(LOCK[1], source="git+https://example.org"), *LOCK[2:]]):
            with self.assertRaises(ValueError):
                inventory("1.2.3", TARGETS["arm64"], lock, TREE)
        with self.assertRaises(ValueError):
            inventory("1.2.4", TARGETS["arm64"], LOCK, TREE)


if __name__ == "__main__":
    unittest.main()
