"""Round 13: advisor constants must match the vendored DEDUP-RULES.json (schema 3.0)."""
import json, os, re, sys, unittest
HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "lib", "backends"))
import dedup_advisor as adv

RULES = json.load(open(os.path.join(HERE, "..", "lib", "backends", "dedup_rules.json")))


class DedupRulesAlignment(unittest.TestCase):
    def setUp(self):
        self.proc = " ".join(RULES["decision"]["procedure"])

    def test_schema(self):
        self.assertEqual(RULES["schema_version"], "3.0")

    def test_thresholds(self):
        m = re.search(r"threshold = ([\d.]+) if recordsize is 16K, ([\d.]+) if 32K, ([\d.]+) if 128K", self.proc)
        self.assertIsNotNone(m)
        t16, t32, t128 = map(float, m.groups())
        self.assertEqual(adv.threshold(16384), t16)
        self.assertEqual(adv.threshold(32768), t32)
        self.assertEqual(adv.threshold(65536), t32)
        self.assertEqual(adv.threshold(131072), t128)
        self.assertEqual(adv.threshold(1048576), t128)

    def test_ddt_costs(self):
        self.assertEqual(adv.DDT_DISK, int(re.search(r"unique_nonzero_blocks \* (\d+)\. \1 is the measured DDT", self.proc).group(1)))
        self.assertEqual(adv.DDT_CORE, int(re.search(r"estimated_ddt_core_bytes = unique_nonzero_blocks \* (\d+)", self.proc).group(1)))

    def test_ram_fraction(self):
        frac = float(re.search(r"<= ([\d.]+) \* host_ram_bytes", self.proc).group(1))
        self.assertEqual(adv.RAM_FRACTION, frac)
        self.assertEqual(RULES["ram_rule"]["max_fraction_of_host_ram"], frac)

    def test_fast_dedup_min_version(self):
        v = re.search(r"OpenZFS >= ([\d.]+) with fast dedup", self.proc).group(1)
        self.assertEqual(tuple(int(x) for x in v.split(".")), (2, 3))


if __name__ == "__main__":
    unittest.main()
