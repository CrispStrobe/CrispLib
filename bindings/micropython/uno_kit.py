"""Starter-kit drivers for MicroPython. DS1307 also accepts a CircuitPython I2C bus."""


class _I2CRegisters:
    def __init__(self, i2c, address):
        self._i2c = i2c
        self._address = address

    def _read(self, register, count):
        if hasattr(self._i2c, "readfrom_mem"):
            return self._i2c.readfrom_mem(self._address, register, count)
        data = bytearray(count)
        if not self._i2c.try_lock():
            raise OSError("I2C bus busy")
        try:
            self._i2c.writeto_then_readfrom(self._address, bytes((register,)), data)
        finally:
            self._i2c.unlock()
        return data

    def _write(self, register, data):
        if hasattr(self._i2c, "writeto_mem"):
            self._i2c.writeto_mem(self._address, register, data)
            return
        if not self._i2c.try_lock():
            raise OSError("I2C bus busy")
        try:
            self._i2c.writeto(self._address, bytes((register,)) + bytes(data))
        finally:
            self._i2c.unlock()


class DS1307(_I2CRegisters):
    ADDRESS = 0x68
    RAM_SIZE = 56
    SQUARE_1_HZ = 0x10
    SQUARE_4096_HZ = 0x11
    SQUARE_8192_HZ = 0x12
    SQUARE_32768_HZ = 0x13
    OUTPUT_LOW = 0
    OUTPUT_HIGH = 0x80

    def __init__(self, i2c):
        super().__init__(i2c, self.ADDRESS)

    @staticmethod
    def _decimal(value):
        high, low = divmod(value, 16)
        if high > 9 or low > 9:
            raise ValueError("Invalid BCD from DS1307")
        return high * 10 + low

    @staticmethod
    def _validate(value):
        year, month, day, hour, minute, second, weekday = value
        if not 2000 <= year <= 2099 or not 1 <= month <= 12:
            raise ValueError("Date must be between 2000 and 2099")
        days = (31, 28 + (year % 4 == 0), 31, 30, 31, 30, 31, 31, 30, 31, 30, 31)
        if not (1 <= day <= days[month - 1] and 0 <= hour <= 23 and
                0 <= minute <= 59 and 0 <= second <= 59 and 1 <= weekday <= 7):
            raise ValueError("Invalid clock fields")

    def now(self):
        """Return (year, month, day, hour, minute, second, weekday)."""
        sec, minute, hr, weekday, day, month, year = self._read(0, 7)
        if hr & 0x40:
            hour = self._decimal(hr & 0x1F)
            if not 1 <= hour <= 12:
                raise ValueError("Invalid 12-hour clock reading")
            hour = hour % 12 + (12 if hr & 0x20 else 0)
        else:
            hour = self._decimal(hr & 0x3F)
        value = (2000 + self._decimal(year), self._decimal(month & 0x1F),
                 self._decimal(day & 0x3F), hour, self._decimal(minute & 0x7F),
                 self._decimal(sec & 0x7F), weekday & 7)
        self._validate(value)
        return value

    def adjust(self, year, month, day, hour, minute, second, weekday):
        """Set all fields and start the clock. Use weekday 1 through 7."""
        self._validate((year, month, day, hour, minute, second, weekday))
        self._write(0, bytes((value // 10) * 16 + value % 10 for value in
                             (second, minute, hour, weekday, day, month, year - 2000)))

    @property
    def running(self):
        return not bool(self._read(0, 1)[0] & 0x80)

    @running.setter
    def running(self, enabled):
        seconds = self._read(0, 1)[0]
        if bool(seconds & 0x80) == bool(enabled):
            self._write(0, bytes((seconds ^ 0x80,)))

    def square_wave(self, mode):
        if mode not in (0, 0x80, 0x10, 0x11, 0x12, 0x13):
            raise ValueError("Invalid DS1307 square-wave mode")
        self._write(7, bytes((mode,)))

    def read_ram(self, offset, count):
        if offset < 0 or count < 0 or offset + count > self.RAM_SIZE:
            raise ValueError("RAM offsets run from 0 to 55")
        return bytes(self._read(8 + offset, count)) if count else b""

    def write_ram(self, offset, data):
        if offset < 0 or offset + len(data) > self.RAM_SIZE:
            raise ValueError("RAM offsets run from 0 to 55")
        if data:
            self._write(8 + offset, data)


class HC_SR04:
    def __init__(self, trigger, echo):
        from machine import Pin
        self._trigger = Pin(trigger, Pin.OUT, value=0)
        self._echo = Pin(echo, Pin.IN)

    def distance_mm(self, timeout_us=30000):
        from machine import time_pulse_us
        from time import sleep_us
        self._trigger.on()
        sleep_us(10)
        self._trigger.off()
        try:
            pulse = time_pulse_us(self._echo, 1, timeout_us)
        except OSError as error:
            if error.args and error.args[0] == 110:
                return None
            raise
        mm = (pulse * 343 + 1000) // 2000
        return mm if 20 <= mm <= 4000 else None

    def distance_cm(self, timeout_us=30000):
        mm = self.distance_mm(timeout_us)
        return None if mm is None else mm / 10


class ShiftRegister595:
    def __init__(self, data, clock, latch):
        from machine import Pin
        self._data = Pin(data, Pin.OUT, value=0)
        self._clock = Pin(clock, Pin.OUT, value=0)
        self._latch = Pin(latch, Pin.OUT, value=0)
        self._output = 0
        self.write(0)

    @property
    def output(self):
        return self._output

    def write(self, value):
        self.write_chain(bytes((value,)))

    def write_chain(self, data):
        for byte in data:
            if not 0 <= byte <= 255:
                raise ValueError("Shift register values must be bytes")
        if not data:
            return
        self._latch.off()
        for byte in data:
            for bit in range(7, -1, -1):
                self._data.value((byte >> bit) & 1)
                self._clock.on()
                self._clock.off()
        self._latch.on()
        self._output = data[-1]

    def write_pin(self, pin, enabled):
        if not 0 <= pin < 8:
            raise ValueError("Pin must be Q0 through Q7")
        mask = 1 << pin
        self.write(self._output | mask if enabled else self._output & ~mask)


class Stepper28BYJ48:
    _COILS = (1, 3, 2, 6, 4, 12, 8, 9)

    def __init__(self, in1, in2, in3, in4, half_steps_per_second=250):
        from machine import Pin
        from time import ticks_us
        self._pins = tuple(Pin(pin, Pin.OUT, value=0) for pin in (in1, in2, in3, in4))
        self._last = ticks_us()
        self._phase = self._position = self._target = 0
        self.set_speed(half_steps_per_second)

    @property
    def position(self):
        return self._position

    @property
    def moving(self):
        return self._position != self._target

    def set_speed(self, half_steps_per_second):
        if not 1 <= half_steps_per_second <= 1000:
            raise ValueError("Speed must be 1 through 1000 half-steps per second")
        self._interval = 1000000 // half_steps_per_second

    def move_to(self, position):
        self._target = position

    def stop(self):
        self._target = self._position

    def run(self):
        from time import ticks_diff, ticks_us
        now = ticks_us()
        if not self.moving or ticks_diff(now, self._last) < self._interval:
            return False
        direction = 1 if self._target > self._position else -1
        self._phase = (self._phase + direction) % 8
        coils = self._COILS[self._phase]
        for index, pin in enumerate(self._pins):
            pin.value((coils >> index) & 1)
        self._position += direction
        self._last = now
        return True

    def release(self):
        self.stop()
        for pin in self._pins:
            pin.off()


class QMI8658C(_I2CRegisters):
    """Six-axis, hardware-locked samples over MicroPython or CircuitPython I2C."""

    def __init__(self, i2c, address=None, accel_g=2, gyro_dps=256, rate_hz=112,
                 accel_filter=3, gyro_filter=3):
        accel_ranges = (2, 4, 8, 16)
        gyro_ranges = (16, 32, 64, 128, 256, 512, 1024)
        rates = (7174, 3587, 1794, 897, 448, 224, 112, 56, 28)
        if address not in (None, 0x6A, 0x6B):
            raise ValueError("QMI8658C address must be 0x6A or 0x6B")
        if (accel_g not in accel_ranges or gyro_dps not in gyro_ranges or rate_hz not in rates or
                accel_filter not in range(5) or gyro_filter not in range(5)):
            raise ValueError("Unsupported QMI8658C range, rate or filter")
        super().__init__(i2c, address)
        for candidate in (0x6A, 0x6B) if address is None else (address,):
            self._address = candidate
            try:
                chip_id = self._read(0, 1)[0]
            except OSError:
                continue
            if chip_id == 5:
                break
        else:
            raise OSError("QMI8658C not detected")
        self._active = False
        self._accel_g = accel_g
        self._gyro_dps = gyro_dps
        rate = rates.index(rate_hz)
        self._write_byte(0x60, 0xB0)
        self._wait_ms(20)
        if self._read(0x4D, 1)[0] != 0x80:
            raise OSError("QMI8658C reset did not complete")
        self._write_byte(2, 0x40)
        self._write_byte(3, (accel_ranges.index(accel_g) << 4) | rate)
        self._write_byte(4, (gyro_ranges.index(gyro_dps) << 4) | rate)
        self._write_byte(6, self._filter(accel_filter) | (self._filter(gyro_filter) << 4))
        self._write_byte(9, 0x80)
        self._clock_gating(False)
        self._write_byte(8, 0x83)
        self._active = True

    @staticmethod
    def _filter(value):
        return 2 * value - 1 if value else 0

    @staticmethod
    def _wait_ms(ms):
        import time
        if hasattr(time, "sleep_ms"):
            time.sleep_ms(ms)
        else:
            time.sleep(ms / 1000)

    def _write_byte(self, register, value):
        self._write(register, bytes((value,)))

    def _wait_status(self, mask, expected, attempts):
        for _ in range(attempts):
            if bool(self._read(0x2D, 1)[0] & mask) == expected:
                return
            self._wait_ms(1)
        raise OSError("QMI8658C status timed out")

    def _clock_gating(self, enabled):
        self._write_byte(0x0B, int(not enabled))
        self._write_byte(0x0A, 0x12)
        self._wait_status(0x80, True, 25)
        self._write_byte(0x0A, 0)
        self._wait_status(0x80, False, 25)

    @staticmethod
    def _word(data, offset):
        value = data[offset] | (data[offset + 1] << 8)
        return value - 65536 if value & 0x8000 else value

    def read_raw(self):
        """Return (acceleration counts, gyro counts, temperature counts), or None."""
        if not self._active:
            raise OSError("QMI8658C is stopped")
        status = self._read(0x2D, 1)[0]
        if not status & 3:
            return None
        if not status & 2:
            self._wait_status(2, True, 4)
        try:
            data = self._read(0x33, 14)
        except OSError:
            try:
                self._read(0x40, 1)  # Release a lock left by a short read.
            except OSError:
                pass
            raise
        acceleration = tuple(self._word(data, i) for i in (2, 4, 6))
        gyro = tuple(self._word(data, i) for i in (8, 10, 12))
        return acceleration, gyro, self._word(data, 0)

    def read(self):
        """Return (acceleration in g, gyro in degrees/s, die temperature in C), or None."""
        raw = self.read_raw()
        if raw is None:
            return None
        acceleration, gyro, temperature = raw
        return (tuple(axis * self._accel_g / 32768 for axis in acceleration),
                tuple(axis * self._gyro_dps / 32768 for axis in gyro), temperature / 256)

    def close(self):
        """Stop both sensors and restore clock gating."""
        if self._active:
            self._write_byte(8, 0)
            self._active = False
            self._read(0x40, 1)
            self._clock_gating(True)


_SEGMENTS = dict(zip("0123456789ABCDEFHLPU -_", (
    0x3F, 0x06, 0x5B, 0x4F, 0x66, 0x6D, 0x7D, 0x07, 0x7F, 0x6F,
    0x77, 0x7C, 0x39, 0x5E, 0x79, 0x71, 0x76, 0x38, 0x73, 0x3E, 0, 0x40, 0x08,
)))


def seven_segment_text(text, width=4):
    """Encode supported glyphs with A as bit 0 and decimal point as bit 7."""
    if not 1 <= width <= 4:
        raise ValueError("Display width must be 1 through 4")
    result = []
    for char in text:
        if char == ".":
            if not result or result[-1] & 0x80:
                raise ValueError("A decimal point needs a preceding glyph")
            result[-1] |= 0x80
        else:
            glyph = _SEGMENTS.get(char.upper())
            if glyph is None or len(result) == width:
                raise ValueError("Text does not fit the seven-segment display")
            result.append(glyph)
    return bytes(result + [0] * (width - len(result)))


def seven_segment_number(value, decimals=0, leading_zeroes=False, width=4):
    """Format a scaled integer. For example (123, 2) gives 1.23."""
    sign = "-" if value < 0 else ""
    if not 1 <= width <= 4 or not 0 <= decimals < width - len(sign):
        raise ValueError("Number does not fit the seven-segment display")
    digits = str(abs(value))
    places = width - len(sign) if leading_zeroes else decimals + 1
    digits = "0" * max(0, places - len(digits)) + digits
    if len(digits) + len(sign) > width:
        raise ValueError("Number does not fit the seven-segment display")
    pad = " " * (width - len(sign) - len(digits))
    if decimals:
        digits = digits[:-decimals] + "." + digits[-decimals:]
    return seven_segment_text(pad + sign + digits, width)


class SevenSegment4:
    """Refresh a four-digit display through a ShiftRegister595 and digit drivers."""

    def __init__(self, segments, digit_pins, common_anode=False, digit_active_high=True):
        from machine import Pin
        from time import ticks_us
        if len(digit_pins) != 4:
            raise ValueError("Provide four digit pins in left-to-right order")
        self._segments = segments
        self._active = int(digit_active_high)
        self._pins = tuple(Pin(pin, Pin.OUT, value=1 - self._active) for pin in digit_pins)
        self._invert = 255 if common_anode else 0
        self._segments.write(self._invert)
        self._patterns = bytes(4)
        self._digit = 3
        self._started = ticks_us()
        self._showing = False
        self._on_us = 2500

    def _blank(self):
        if self._showing:
            self._pins[self._digit].value(1 - self._active)
            self._showing = False

    def brightness(self, percent):
        if not 0 <= percent <= 100:
            raise ValueError("Brightness must be 0 through 100")
        self._on_us = 25 * percent
        if not percent:
            self._blank()

    def set_number(self, value, decimals=0, leading_zeroes=False):
        self._patterns = seven_segment_number(value, decimals, leading_zeroes)

    def set_text(self, text):
        self._patterns = seven_segment_text(text)

    def clear(self):
        self._patterns = bytes(4)
        self._blank()

    def refresh(self):
        from time import ticks_diff, ticks_us
        now = ticks_us()
        elapsed = ticks_diff(now, self._started)
        if elapsed < 2500:
            if elapsed >= self._on_us:
                self._blank()
            return
        self._blank()
        self._digit = (self._digit + 1) & 3
        self._started = now
        pattern = self._patterns[self._digit]
        self._segments.write(pattern ^ self._invert)
        if self._on_us and pattern:
            self._pins[self._digit].value(self._active)
            self._showing = True
