"""Exercise the shared MicroPython and CircuitPython PIR state machine."""
from pathlib import Path
import runpy
import unittest

DRIVER = Path(__file__).resolve().parents[1] / "bindings" / "micropython" / "pir.py"
MODULE = runpy.run_path(str(DRIVER))
Pir = MODULE["Pir"]


class PirTest(unittest.TestCase):
    def test_baseline_and_edges_after_clock_wrap(self):
        tick = [250]
        level = [1]
        elapsed = lambda now, start: (now - start) & 255
        pir = Pir(lambda: level[0], warmup_ms=20, clock_ms=lambda: tick[0], elapsed_ms=elapsed)
        self.assertEqual(pir.update(), MODULE["NONE"])
        tick[0] = 13
        self.assertEqual(pir.update(), MODULE["NONE"])
        self.assertFalse(pir.ready)
        self.assertIsNone(pir.level)
        tick[0] = 14
        self.assertEqual(pir.update(), MODULE["NONE"])
        self.assertTrue(pir.ready)
        self.assertTrue(pir.motion)
        level[0] = 0
        self.assertEqual(pir.update(), MODULE["MOTION_END"])
        self.assertEqual(pir.update(), MODULE["NONE"])
        level[0] = 1
        self.assertEqual(pir.update(), MODULE["MOTION_START"])
        level[0] = 2
        with self.assertRaises(ValueError):
            pir.update()
        self.assertEqual(pir.level, 1)


if __name__ == "__main__":
    unittest.main()
