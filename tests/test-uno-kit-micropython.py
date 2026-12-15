"""Exercise the shared DS1307 binding against MicroPython and CircuitPython bus APIs."""
from pathlib import Path
import runpy
import unittest

DRIVER = Path(__file__).resolve().parents[1] / "bindings" / "micropython" / "uno_kit.py"
driver = runpy.run_path(str(DRIVER))
DS1307 = driver["DS1307"]
QMI8658C = driver["QMI8658C"]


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


class FakeImu:
    def __init__(self):
        self.register = bytearray(256)
        self.register[0] = 5
        self.fail_data = False

    def readfrom_mem(self, address, reg, count):
        if address != 0x6B:
            raise OSError("NACK")
        if reg == 0x33 and self.fail_data:
            raise OSError("short transfer")
        out = self.register[reg:reg + count]
        if reg == 0x2D and self.register[reg] & 1:
            self.register[reg] |= 2
        if reg + count == 0x41:
            self.register[0x2D] &= 0xFC
        return out

    def writeto_mem(self, address, reg, data):
        self.register[reg:reg + len(data)] = data
        if reg == 0x60:
            self.register[0x4D] = 0x80
        if reg == 0x0A:
            self.register[0x2D] = 0x80 if data[0] else 0


class ImuTests(unittest.TestCase):
    def test_address_fallback_and_locked_sample(self):
        class Imu(QMI8658C):
            _wait_ms = staticmethod(lambda ms: None)

        chip = FakeImu()
        imu = Imu(chip)
        self.assertEqual(chip.register[2:10], bytes((0x40, 6, 0x46, 0, 0x55, 0, 0x83, 0x80)))
        self.assertIsNone(imu.read())
        chip.register[0x33:0x41] = bytes.fromhex("8018004000c00080800080ff0080")
        chip.register[0x2D] = 1
        self.assertEqual(imu.read(), ((1, -1, -2), (1, -1, -256), 24.5))
        chip.fail_data = True
        chip.register[0x2D] = 1
        with self.assertRaises(OSError):
            imu.read()
        self.assertEqual(chip.register[0x2D], 0)
        imu.close()
        self.assertEqual(chip.register[8], 0)


class DisplayTests(unittest.TestCase):
    def test_formats_and_errors(self):
        number = driver["seven_segment_number"]
        text = driver["seven_segment_text"]
        self.assertEqual(number(-5, 2), bytes.fromhex("40bf3f6d"))
        self.assertEqual(number(17, leading_zeroes=True), bytes.fromhex("3f3f0607"))
        self.assertEqual(text("Ab.C-"), bytes.fromhex("77fc3940"))
        for invalid in (-1000, 10000):
            with self.assertRaises(ValueError):
                number(invalid)
        with self.assertRaises(ValueError):
            text("A..")


class AnalogTests(unittest.TestCase):
    def test_scale_and_temperature(self):
        analog = runpy.run_path(str(DRIVER.with_name("analog_kit.py")))
        self.assertEqual(analog["analog_scale"](512, 0, 1023), 500)
        self.assertEqual(analog["joystick_axis"](768), 481)
        self.assertEqual(analog["joystick_axis"](246), -500)
        self.assertEqual(analog["ntc_temperature"](512), 250)
        self.assertEqual(analog["ntc_temperature"](935, False), -200)
        self.assertIsNone(analog["ntc_temperature"](1023))


if __name__ == "__main__":
    unittest.main()
