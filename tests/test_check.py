import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parents[1] / "scripts"))
from check_phase1 import problems


def row(minute, orders=300):
    return {"window_start": f"2026-12-22T10:{minute:02d}:00Z", "orders": orders}


class Problems(unittest.TestCase):
    def test_unbroken_flow_passes(self):
        self.assertEqual(problems([row(0, 4), row(1), row(2)], 3), [])

    def test_gap_thin_and_short_fail(self):
        self.assertEqual(len(problems([row(0), row(2, 1)], 3)), 3)


if __name__ == "__main__":
    unittest.main()
