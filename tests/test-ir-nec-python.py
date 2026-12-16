# SPDX-License-Identifier: MIT
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "bindings" / "micropython"))
from ir_nec import carrier_words, encode, encode_repeat


class InfraredEncoding(unittest.TestCase):
    def test_wire_order_and_timings(self):
        for address, command, extended, octets in (
            (0x00, 0x45, False, (0x00, 0xFF, 0x45, 0xBA)),
            (0x1234, 0xA5, True, (0x34, 0x12, 0xA5, 0x5A)),
        ):
            pulses = encode(address, command, extended)
            self.assertEqual(pulses.typecode, "H")
            self.assertEqual(len(pulses), 67)
            self.assertEqual(list(pulses[:2]), [9000, 4500])
            self.assertEqual(list(pulses[2::2]), [560] * 33)
            recovered = []
            spaces = pulses[3::2]
            for start in range(0, 32, 8):
                group = spaces[start:start + 8]
                self.assertTrue(all(length in (560, 1690) for length in group))
                recovered.append(sum((length == 1690) << bit for bit, length in enumerate(group)))
            self.assertEqual(tuple(recovered), octets)
        self.assertEqual(list(encode_repeat()), [9000, 2250, 560])

    def test_rejects_bad_addresses_and_commands(self):
        for args in ((256, 1), (-1, 1), (0, 256), (0, -1), (0, 1.5),
                     (0xFF00, 1, True), (65536, 1, True)):
            with self.subTest(args=args), self.assertRaises(ValueError):
                encode(*args)

    def test_pio_words_preserve_every_carrier_period(self):
        for pulses in (encode(0, 0x45), encode_repeat(), encode(0x1234, 0xA5, True)):
            words = carrier_words(pulses)
            self.assertEqual(words.itemsize, 4)
            self.assertEqual(words[-1], 0)
            waveform = "".join(f"{word:032b}" for word in words)
            cursor = 0
            for index, length in enumerate(pulses):
                periods = round(length * 0.038)
                expected = ("100" if index % 2 == 0 else "000") * periods
                self.assertEqual(waveform[cursor:cursor + len(expected)], expected)
                cursor += len(expected)
            self.assertTrue(32 <= len(waveform) - cursor < 64)
            self.assertNotIn("1", waveform[cursor:])
        for pulses in ([], [0], [-560]):
            with self.assertRaises(ValueError):
                carrier_words(pulses)


if __name__ == "__main__":
    unittest.main()
