"""Exercise the shared ELEGOO drivers and Python board examples."""
from contextlib import redirect_stdout
from io import StringIO
from pathlib import Path
import runpy
import sys
from types import SimpleNamespace
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
PYTHON = ROOT / "bindings" / "micropython"
DRIVER = PYTHON / "uno_kit.py"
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


class KeypadWiring:
    """Passive matrix model, including electrical phantom paths."""

    def __init__(self):
        self.row = None
        self.closed = set()
        self.fail = False

    def drive(self, row, active):
        if active:
            assert self.row is None
            self.row = row
        else:
            assert self.row in (None, row)
            self.row = None

    def read(self, column):
        assert self.row is not None
        if self.fail:
            raise OSError("GPIO fault")
        low_rows = {self.row}
        low_columns = set()
        while True:
            columns = {col for row, col in self.closed if row in low_rows}
            if columns == low_columns:
                return column not in columns
            low_columns = columns
            low_rows.update(row for row, col in self.closed if col in columns)


class KeypadTests(unittest.TestCase):
    def setUp(self):
        module = runpy.run_path(str(PYTHON / "keypad4x4.py"))
        self.clock = 1010
        self.wiring = KeypadWiring()
        self.keypad = module["Keypad4x4"](
            [lambda active, row=row: self.wiring.drive(row, active) for row in range(4)],
            [lambda column=column: self.wiring.read(column) for column in range(4)],
            debounce_ms=20, hold_ms=75, clock_ms=lambda: self.clock,
            elapsed_ms=lambda now, then: (now - then + 512) % 1024 - 512,
        )

    def update(self, milliseconds):
        self.clock = (self.clock + milliseconds) % 1024
        events = self.keypad.update()
        self.assertIsNone(self.wiring.row)
        return events

    def test_press_hold_release_and_clock_wrap(self):
        self.wiring.closed = {(0, 0), (3, 3)}
        self.assertEqual(self.update(0), (0, 0, 0))
        self.wiring.closed.clear()
        self.assertEqual(self.update(7), (0, 0, 0))
        self.wiring.closed = {(0, 0), (3, 3)}
        self.assertEqual(self.update(1), (0, 0, 0))
        self.assertEqual(self.update(19), (0, 0, 0))
        keys = 1 | (1 << 15)
        self.assertEqual(self.update(1), (keys, 0, 0))
        self.assertEqual(self.keypad.labels(keys), ("1", "D"))
        self.assertEqual(self.update(74), (0, 0, 0))
        self.assertEqual(self.update(1), (0, 0, keys))
        self.assertEqual(self.update(90), (0, 0, 0))
        self.wiring.closed = {(3, 3)}
        self.assertEqual(self.update(0), (0, 0, 0))
        self.assertEqual(self.update(20), (0, 1, 0))
        self.assertEqual(self.keypad.down, 1 << 15)
        self.wiring.closed.add((0, 0))
        self.assertEqual(self.update(0), (0, 0, 0))
        self.assertEqual(self.update(20), (1, 0, 0))
        self.assertEqual(self.update(75), (0, 0, 1))

    def test_matrix_ghost_suppresses_events(self):
        self.wiring.closed = {(0, 0)}
        self.update(0)
        self.assertEqual(self.update(20), (1, 0, 0))
        self.wiring.closed.update({(0, 1), (1, 0)})
        self.assertEqual(self.update(80), (0, 0, 0))
        self.assertEqual(self.keypad.down, 1)
        self.wiring.closed.remove((0, 1))
        self.assertEqual(self.update(1), (0, 0, 0))
        self.assertEqual(self.update(20), (16, 0, 0))
        self.assertEqual(self.update(54), (0, 0, 1))
        self.assertEqual(self.update(21), (0, 0, 16))

    def test_scan_fault_releases_the_active_row(self):
        self.wiring.fail = True
        with self.assertRaises(OSError):
            self.keypad.update()
        self.assertIsNone(self.wiring.row)
        self.wiring.fail = False
        self.assertEqual(self.update(0), (0, 0, 0))


class CircuitPythonDht11Tests(unittest.TestCase):
    def test_example_retries_and_releases_sensor(self):
        class Sensor:
            def __init__(self, pin):
                self.pin = pin
                self.readings = 0
                self.exited = False

            @property
            def temperature(self):
                self.readings += 1
                return 24

            @property
            def humidity(self):
                if self.readings == 1:
                    raise RuntimeError("checksum")
                return 57

            def exit(self):
                self.exited = True

        intervals = []

        def sleep(seconds):
            intervals.append(seconds)
            if len(intervals) == 3:
                raise KeyboardInterrupt

        pin = object()
        sensor = Sensor(pin)
        dht_module = SimpleNamespace(DHT11=lambda gpio: sensor if gpio is pin else None)
        modules = {"board": SimpleNamespace(GP15=pin), "adafruit_dht": dht_module,
                   "time": SimpleNamespace(sleep=sleep)}
        output = StringIO()
        with patch.dict(sys.modules, modules), redirect_stdout(output):
            with self.assertRaises(KeyboardInterrupt):
                runpy.run_path(str(ROOT / "examples/circuit/elegoo-uno-kit/circuitpython_dht11.py"),
                               run_name="__main__")

        self.assertEqual(intervals, [2, 2, 2])
        self.assertEqual(output.getvalue().splitlines(),
                         ["DHT11 read failed: checksum", "Temperature: 24 C  Humidity: 57 %RH"])
        self.assertTrue(sensor.exited)


class ParallelDisplayTests(unittest.TestCase):
    def test_lcd_entry_commands_and_clear(self):
        lcd_type = runpy.run_path(str(PYTHON / "lcd1602.py"))["LCD1602"]
        nibbles, delays = [], []
        lcd = lcd_type(lambda rs, value: nibbles.append((rs, value)), delays.append)
        with self.assertRaises(RuntimeError):
            lcd.write("Start")
        lcd.begin()
        self.assertEqual(nibbles[:4], [(0, 3), (0, 3), (0, 3), (0, 2)])
        self.assertEqual(delays[:5], [45000, 5000, 150, 150, 150])
        nibbles.clear()
        lcd.set_cursor(2, 0)
        lcd.right_to_left()
        lcd.write("CBA")
        lcd.autoscroll()
        lcd.clear()
        lcd.autoscroll(False)
        lcd.home()
        lcd.create_char(2, [0, 4, 14, 31, 14, 4, 0, 0])
        lcd.set_cursor(0, 1)
        lcd.write(2)
        self.assertTrue(all(high[0] == low[0] for high, low in zip(nibbles[::2], nibbles[1::2])))
        transactions = [(high[0], high[1] * 16 + low[1])
                        for high, low in zip(nibbles[::2], nibbles[1::2])]
        self.assertEqual(transactions[:9],
                         [(0, 0x82), (0, 4), (1, 67), (1, 66), (1, 65),
                          (0, 5), (0, 1), (0, 6), (0, 2)])
        self.assertEqual(transactions[9:],
                         [(0, 0x50)] + [(1, row) for row in (0, 4, 14, 31, 14, 4, 0, 0)] +
                         [(0, 0xC0), (1, 2)])
        pulse_count = len(nibbles)
        with self.assertRaises(ValueError):
            lcd.write("Aé")
        self.assertEqual(len(nibbles), pulse_count)

    def test_matrix_order_noop_and_fault(self):
        matrix_type = runpy.run_path(str(PYTHON / "max7219.py"))["Max7219Matrix"]
        transactions = []
        failing = [False]

        def write(frame):
            self.assertIs(transactions[-1], False)
            if failing[0]:
                raise OSError("SPI fault")
            transactions.append(bytes(frame))

        matrix = matrix_type(write, transactions.append, devices=2)
        matrix.begin()
        self.assertEqual(transactions[:4], [True, False, bytes((12, 0, 12, 0)), True])
        transactions.clear()
        matrix.row(0, 0x80)
        matrix.row(0, 8, device=1)
        matrix.pixel(0, 1, device=1)
        matrix.pixel(0, 0, False)
        matrix.column(7, 0x80, device=1)
        matrix.sleep(True, 1)
        self.assertEqual(transactions[1:12:3],
                         [bytes.fromhex(word) for word in ("00000180", "01080000", "01480000", "00000100")])
        self.assertEqual(transactions[13], bytes.fromhex("01490000"))
        self.assertEqual(transactions[-2], bytes.fromhex("0c000000"))
        count = len(transactions)
        with self.assertRaises(ValueError):
            matrix.row(0, 8, device=2)
        self.assertEqual(len(transactions), count)
        failing[0] = True
        with self.assertRaises(OSError):
            matrix.pixel(0, 1)
        self.assertIs(transactions[-1], True)
        with self.assertRaises(RuntimeError):
            matrix.pixel(0, 1)
        failing[0] = False
        matrix.begin()
        matrix.pixel(0, 1)
        self.assertEqual(transactions[-2], bytes.fromhex("00000140"))


class RotaryEncoderTests(unittest.TestCase):
    def test_detents_bounce_reversal_and_limits(self):
        encoder_type = runpy.run_path(str(PYTHON / "rotary_encoder.py"))["QuadratureEncoder"]
        for divisor in (1, 2, 4):
            state = [3]
            encoder = encoder_type(lambda: state[0], divisor)

            def edges(*samples):
                for sample in samples:
                    state[0] = sample
                    encoder.capture()

            edges(2, 3)
            self.assertEqual(encoder.position, 0)
            edges(2, 0, 1, 3)
            self.assertEqual(encoder.position, 4 // divisor)
            edges(1, 0, 2, 3)
            self.assertEqual(encoder.position, 0)
            edges(0)
            self.assertEqual(encoder.position, 0)
            encoder.reset(32767)
            edges(1, 3, 2, 0)
            self.assertEqual(encoder.position, 32767)
            edges(2, 3, 1, 0)
            self.assertEqual(encoder.position, 32767 - 4 // divisor)

    def test_switch_ignores_bounce_and_survives_clock_wrap(self):
        switch_type = runpy.run_path(str(PYTHON / "rotary_encoder.py"))["DebouncedSwitch"]
        tick, level = [250], [1]
        switch = switch_type(lambda: level[0], lambda: tick[0], lambda now, then: (now - then) & 255)
        level[0] = 0
        self.assertFalse(switch.update())
        level[0], tick[0] = 1, 253
        self.assertFalse(switch.update())
        level[0], tick[0] = 0, 254
        self.assertFalse(switch.update())
        tick[0] = 17
        self.assertFalse(switch.update())
        tick[0] = 18
        self.assertTrue(switch.update())
        self.assertTrue(switch.pressed)
        self.assertFalse(switch.update())


if __name__ == "__main__":
    unittest.main()
