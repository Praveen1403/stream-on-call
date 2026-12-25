import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parents[1] / "bench"))
from inject import INCIDENTS, LEAK, short


class Inject(unittest.TestCase):
    def test_all_fifteen(self):
        self.assertEqual(list(INCIDENTS), "K1 K2 K3 K4 K5 K6 F1 F2 F3 F4 C1 C2 H1 H2 H3".split())

    def test_leak_search_finds_ids_and_causes(self):
        for text in ("running K3 now", "topic hot-partition", "bad message at 7", "Injected", "[F2]"):
            self.assertTrue(LEAK.search(text), text)
        for text in ("a3f9-K3-x", "MESSAGE_TOO_LARGE", "default", "ReplicaFetcherK1x", "partition 1"):
            self.assertFalse(LEAK.search(text), text)

    def test_short_counts_only_missing(self):
        self.assertEqual(short({1: 5, 2: 5, 3: 5}, {1: 5, 2: 6}), {3: 5})


if __name__ == "__main__":
    unittest.main()
