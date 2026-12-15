"""Exercise the shared DS1307 binding against MicroPython and CircuitPython bus APIs."""
from pathlib import Path
import runpy
import unittest

DRIVER = Path(__file__).resolve().parents[1] / "bindings" / "micropython" / "uno_kit.py"
DS1307 = runpy.run_path(str(DRIVER))["DS1307"]


class MicroPythonBus:
    def __init__(self):
        self.register = bytearray(64)

    def readfrom_mem(self, address, reg, count):
        assert address == 0x68
        return self.register[reg:reg + count]

    def writeto_mem(self, address, reg, data):
        assert address == 0x68
        self.register[reg:reg + len(data)] = data


class CircuitPythonBus:
    def __init__(self):
        self._bus = MicroPythonBus()
        self.register = self._bus.register
        self.locked = False

    def try_lock(self):
        if self.locked:
            return False
        self.locked = True
        return True

    def unlock(self):
        assert self.locked
        self.locked = False

    def writeto_then_readfrom(self, address, pointer, output):
        assert self.locked
        output[:] = self._bus.readfrom_mem(address, pointer[0], len(output))

    def writeto(self, address, data):
        assert self.locked
        self._bus.writeto_mem(address, data[0], data[1:])


class ClockTests(unittest.TestCase):
    def test_calendar_ram_and_square_wave(self):
        for bus_type in MicroPythonBus, CircuitPythonBus:
            with self.subTest(bus=bus_type):
                bus = bus_type()
                clock = DS1307(bus)
                leap_date = (2024, 2, 29, 23, 58, 59, 5)
                clock.adjust(*leap_date)
                self.assertEqual(clock.now(), leap_date)
                bus.register[2] = 0x72
                self.assertEqual(clock.now()[3], 12)
                bus.register[2] = 0x52
                self.assertEqual(clock.now()[3], 0)
                clock.running = False
                self.assertFalse(clock.running)
                self.assertEqual(bus.register[0], 0xD9)
                clock.running = True
                self.assertTrue(clock.running)
                clock.square_wave(DS1307.SQUARE_1_HZ)
                self.assertEqual(bus.register[7], 0x10)
                pattern = bytes(range(56))
                clock.write_ram(0, pattern)
                self.assertEqual(clock.read_ram(0, 56), pattern)
                with self.assertRaises(ValueError):
                    clock.adjust(2025, 2, 29, 10, 0, 0, 6)
                with self.assertRaises(ValueError):
                    clock.write_ram(55, b"ab")


if __name__ == "__main__":
    unittest.main()
