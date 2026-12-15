# SPDX-License-Identifier: MIT
"""MAX7219 matrix chain over an SPI write callback and active-low LOAD."""


class Max7219Matrix:
    def __init__(self, write, select, devices=1):
        if not isinstance(devices, int) or not 1 <= devices <= 255:
            raise ValueError("use 1 to 255 matrix modules")
        self._write = write
        self._select = select
        self._devices = devices
        self._rows = bytearray(devices * 8)
        self._frame = bytearray(devices * 2)
        self._ready = False

    @property
    def devices(self):
        return self._devices

    @staticmethod
    def _checked(value, maximum):
        if not isinstance(value, int) or not 0 <= value <= maximum:
            raise ValueError("matrix parameter out of range")

    def _send(self, register, value, device=None):
        for index in range(self.devices):
            position = (self.devices - index - 1) * 2
            addressed = device is None or device == index
            self._frame[position] = register if addressed else 0
            self._frame[position + 1] = value if addressed else 0
        try:
            self._select(False)
            try:
                self._write(self._frame)
            finally:
                self._select(True)
        except Exception:
            self._ready = False
            raise

    def begin(self, intensity=4):
        self._checked(intensity, 15)
        self._ready = False
        self._select(True)
        for register, value in ((12, 0), (15, 0), (9, 0), (11, 7), (10, intensity)):
            self._send(register, value)
        for row in range(1, 9):
            self._send(row, 0)
        self._send(12, 1)
        for index in range(len(self._rows)):
            self._rows[index] = 0
        self._ready = True

    def _device(self, device):
        if not self._ready:
            raise RuntimeError("call begin() before addressing the matrix")
        self._checked(device, self.devices - 1)

    def brightness(self, intensity, device=0):
        self._device(device)
        self._checked(intensity, 15)
        self._send(10, intensity, device)

    def sleep(self, enabled, device=0):
        self._device(device)
        self._send(12, 0 if enabled else 1, device)

    def row(self, index, pattern, device=0):
        self._device(device)
        self._checked(index, 7)
        self._checked(pattern, 255)
        self._send(index + 1, pattern, device)
        self._rows[device * 8 + index] = pattern

    def pixel(self, row, column, on=True, device=0):
        self._device(device)
        self._checked(row, 7)
        self._checked(column, 7)
        previous = self._rows[device * 8 + row]
        mask = 0x80 >> column
        self.row(row, previous | mask if on else previous & ~mask, device)

    def column(self, index, pattern, device=0):
        self._device(device)
        self._checked(index, 7)
        self._checked(pattern, 255)
        for row in range(8):
            self.pixel(row, index, bool(pattern & (0x80 >> row)), device)

    def clear(self, device=0):
        self._device(device)
        for row in range(8):
            self.row(row, 0, device)
