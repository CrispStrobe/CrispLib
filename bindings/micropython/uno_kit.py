"""Starter-kit drivers for MicroPython. DS1307 also accepts a CircuitPython I2C bus."""


class DS1307:
    ADDRESS = 0x68
    RAM_SIZE = 56
    SQUARE_1_HZ = 0x10
    SQUARE_4096_HZ = 0x11
    SQUARE_8192_HZ = 0x12
    SQUARE_32768_HZ = 0x13
    OUTPUT_LOW = 0
    OUTPUT_HIGH = 0x80

    def __init__(self, i2c):
        self._i2c = i2c

    def _read(self, register, count):
        if hasattr(self._i2c, "readfrom_mem"):
            return self._i2c.readfrom_mem(self.ADDRESS, register, count)
        data = bytearray(count)
        if not self._i2c.try_lock():
            raise OSError("I2C bus busy")
        try:
            self._i2c.writeto_then_readfrom(self.ADDRESS, bytes((register,)), data)
        finally:
            self._i2c.unlock()
        return data

    def _write(self, register, data):
        if hasattr(self._i2c, "writeto_mem"):
            self._i2c.writeto_mem(self.ADDRESS, register, data)
            return
        if not self._i2c.try_lock():
            raise OSError("I2C bus busy")
        try:
            self._i2c.writeto(self.ADDRESS, bytes((register,)) + bytes(data))
        finally:
            self._i2c.unlock()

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
