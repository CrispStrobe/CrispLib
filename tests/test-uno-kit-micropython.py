"""Exercise the shared DS1307 binding against MicroPython and CircuitPython bus APIs."""
from pathlib import Path
import runpy
import unittest
from unittest.mock import patch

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

    def test_device_calibration(self):
        analog = runpy.run_path(str(DRIVER.with_name("analog_kit.py")))
        light = analog["Photoresistor"](lambda: 400)
        water = analog["WaterLevel"](lambda: 753)
        self.assertEqual(light.raw(), 400)
        with self.assertRaises(RuntimeError):
            light.lux()
        light.calibrate((100, 0), (300, 100), (700, 1100))
        water.calibrate((943, 0), (813, 20), (583, 40))
        self.assertEqual(light.lux(), 350)
        self.assertEqual(water.millimeters(), 25)
        self.assertEqual(water.millimeters(1023), 0)
        self.assertEqual(water.millimeters(0), 40)
        with self.assertRaises(ValueError):
            light.calibrate((100, 0), (100, 100), (700, 1100))
        self.assertEqual(light.lux(), 350)


class RgbLedTests(unittest.TestCase):
    def test_scaling_polarity_and_invalid_write(self):
        rgb_led = runpy.run_path(str(DRIVER.with_name("rgb_led.py")))["RgbLed"]
        for anode in (False, True):
            channels = ([], [], [])
            led = rgb_led(*(channel.append for channel in channels), common_anode=anode)

            def expect(*levels):
                duties = tuple((255 - level if anode else level) * 257 for level in levels)
                self.assertEqual(tuple(channel[-1] for channel in channels), duties)

            expect(0, 0, 0)
            led.write(64, 128, 255)
            expect(64, 128, 255)
            led.set_brightness(128)
            expect(32, 64, 128)
            count = len(channels[0])
            with self.assertRaises(ValueError):
                led.write(255, -1, 0)
            self.assertEqual(tuple(map(len, channels)), (count, count, count))
            led.set_brightness(255)
            expect(64, 128, 255)
            led.clear()
            expect(0, 0, 0)


class ServoTests(unittest.TestCase):
    def test_calibrated_pulses_and_detach(self):
        servo_class = runpy.run_path(str(DRIVER.with_name("servo_sg90.py")))["ServoSG90"]
        duties = []
        servo = servo_class(duties.append, 1050, 2050)
        self.assertEqual(duties, [0])
        with self.assertRaises(RuntimeError):
            servo.write_microseconds(1500)
        servo.attach()
        self.assertEqual(servo.pulse_us, 1550)
        servo.write_angle(45)
        self.assertEqual(servo.pulse_us, 1300)
        self.assertAlmostEqual(duties[-1] * 20000 / 65535, 1300, delta=0.16)
        with self.assertRaises(ValueError):
            servo.write_microseconds(1000)
        self.assertEqual(servo.pulse_us, 1300)
        servo.set_endpoints(1400, 1800)
        self.assertEqual(servo.pulse_us, 1400)
        servo.detach()
        self.assertIsNone(servo.pulse_us)
        self.assertEqual(duties[-1], 0)


class TimedOutputTests(unittest.TestCase):
    def test_interleaving_and_cancel_across_clock_wrap(self):
        outputs = runpy.run_path(str(DRIVER.with_name("timed_outputs.py")))
        timed_output = outputs["TimedOutput"]
        note_class = outputs["PassiveBuzzer"]
        clock = [250]
        levels, frequencies, duties = [], [], []
        with patch.dict(timed_output.update.__globals__,
                        {"_clock": lambda: clock[0], "_elapsed": lambda now, then: (now - then) & 255}):
            relay = timed_output(levels.append, active_high=False)
            buzzer = note_class(frequencies.append, duties.append)
            self.assertEqual(levels, [True])
            self.assertEqual(duties, [0])
            relay.pulse(25)
            buzzer.start(1000, 10)
            self.assertEqual(levels[-1], False)
            self.assertEqual(frequencies, [1000])
            self.assertEqual(duties[-1], 32768)
            clock[0] = 4
            self.assertTrue(relay.update())
            self.assertFalse(buzzer.update())
            self.assertEqual(duties[-1], 0)
            relay.cancel()
            self.assertFalse(relay.update())
            self.assertEqual(levels[-1], True)
            with self.assertRaises(ValueError):
                relay.pulse(0)
            self.assertEqual(levels[-1], True)


if __name__ == "__main__":
    unittest.main()
