"""Mock the shared MicroPython and CircuitPython sound inputs."""
from pathlib import Path
import runpy
import unittest

DRIVER = Path(__file__).resolve().parents[1] / "bindings" / "micropython" / "sound.py"
MODULE = runpy.run_path(str(DRIVER))
Sound = MODULE["Sound"]


class SoundTest(unittest.TestCase):
    def test_windows_and_independent_comparator(self):
        values = iter((350, 351, 200, 150, 500, 535, 800, 820))
        level = [1]
        sound = Sound(lambda: next(values), lambda: level[0], active_high=False,
                      samples=2, trigger=50, release=20)
        self.assertIsNone(sound.peak)
        self.assertEqual(sound.sample(), MODULE["WAIT"])
        self.assertEqual(sound.sample(), MODULE["WINDOW"])
        self.assertEqual(sound.peak, 1)
        self.assertFalse(sound.active)
        self.assertEqual(sound.sample(), MODULE["WAIT"])
        self.assertEqual(sound.sample(), MODULE["START"])
        self.assertTrue(sound.active)
        self.assertFalse(sound.comparator())
        level[0] = 0
        self.assertTrue(sound.comparator())
        self.assertEqual(sound.sample(), MODULE["WAIT"])
        self.assertEqual(sound.sample(), MODULE["WINDOW"])
        self.assertTrue(sound.active)
        self.assertEqual(sound.sample(), MODULE["WAIT"])
        self.assertEqual(sound.sample(), MODULE["END"])
        self.assertFalse(sound.active)
        self.assertEqual(sound.peak, 20)

    def test_digital_only(self):
        sound = Sound(read_digital=lambda: 1)
        self.assertTrue(sound.comparator())
        self.assertIsNone(sound.analog())
        with self.assertRaises(RuntimeError):
            sound.sample()
        with self.assertRaises(RuntimeError):
            sound.window(2, 100, 0)


if __name__ == "__main__":
    unittest.main()
