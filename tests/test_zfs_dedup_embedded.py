"""Embedded compressed ZFS blocks do not yield dedup or reflink savings."""
import json
import os
import random
import subprocess
import sys
import tempfile
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "lib", "backends"))
import dedup_advisor as adv


class EmbeddedBlocks(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)

    def write(self, name, data):
        with open(os.path.join(self.tmp.name, name), "wb") as f:
            f.write(data)

    def advise(self, mode="full"):
        p = subprocess.run(
            [os.path.join(ROOT, "bin", "grailctl"), "zfs-dedup-advisor",
             "--mode", mode, "--sample-rate", "1", "--min-saved-bytes", "0", self.tmp.name],
            check=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        return json.loads(p.stdout)["datasets"][0]["analysis"]

    def test_compression_distinguishes_embedded_and_allocated_blocks(self):
        c = adv.Compressor()
        self.addCleanup(c.close)
        self.assertEqual(c.disk(b"small package metadata\n" * 20), 0)
        self.assertEqual(c.disk(b"large compressible block\n" * 5000), 0)
        self.assertEqual(c.disk(random.Random(1).randbytes(120)), 4096)

    def test_embedded_duplicates_recommend_off(self):
        for i in range(10):
            data = (f"synthetic license text {i}\n".encode()) * 8
            for copy in range(3):
                self.write(f"{i}-{copy}", data)
        for mode in ("full", "auto", "hybrid", "content"):
            with self.subTest(mode=mode):
                a = self.advise(mode)
                e = a["estimated"]
                self.assertTrue(a["complete"])
                self.assertEqual(a["recommendation"], "off")
                self.assertEqual(a["rules_dedup"], "off")
                for key in ("compressed_bytes", "dedup_saved_bytes",
                            "reflink_saved_bytes", "unique_nonzero_blocks", "ddt_core_bytes"):
                    self.assertEqual(e[key], 0, key)

    def test_mixed_dataset_preserves_allocated_block_savings(self):
        r = random.Random(107)
        data = r.randbytes(16384)
        embedded = b"package cache metadata " * 20
        for copy in range(2):
            self.write(f"data-{copy}", data)
            self.write(f"meta-{copy}", embedded)
            # A larger file whose second, zero-padded block is embedded.
            self.write(f"multi-{copy}", b"x" * 131072 + b"tail")
        for mode in ("full", "auto", "hybrid", "content"):
            with self.subTest(mode=mode):
                a = self.advise(mode)
                e = a["estimated"]
                self.assertEqual(e["compressed_bytes"], 2 * 16384)
                self.assertEqual(e["unique_compressed_bytes"], 16384)
                self.assertEqual(e["dedup_saved_bytes"], 16384)
                self.assertEqual(e["unique_nonzero_blocks"], 1)
                # data and multi duplicates; multi is fully embedded.
                self.assertEqual(e["reflink_saved_bytes"], 16384)
                self.assertEqual(a["recommendation"], "reflink")

    def test_incompressible_small_duplicates_still_save_space(self):
        data = random.Random(3).randbytes(120)
        self.write("a", data)
        self.write("b", data)
        a = self.advise()
        self.assertEqual(a["estimated"]["dedup_saved_bytes"], 4096)
        self.assertEqual(a["estimated"]["reflink_saved_bytes"], 4096)
        self.assertEqual(a["estimated"]["unique_nonzero_blocks"], 1)

    def test_sparse_tail_duplicates(self):
        data = random.Random(4).randbytes(131072) + b"short tail"
        self.write("a", data)
        self.write("b", data)
        for mode in ("full", "hybrid", "content"):
            with self.subTest(mode=mode):
                e = self.advise(mode)["estimated"]
                self.assertEqual(e["compressed_bytes"], 262144)
                self.assertEqual(e["dedup_saved_bytes"], 131072)
                self.assertEqual(e["reflink_saved_bytes"], 131072)
                self.assertEqual(e["unique_nonzero_blocks"], 1)


if __name__ == "__main__":
    unittest.main()
