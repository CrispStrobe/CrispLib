# SPDX-License-Identifier: MIT
"""Write-only parallel HD44780 LCD with R/W grounded."""


class LCD1602:
    def __init__(self, write_nibble, delay_us):
        self._write_nibble = write_nibble
        self._delay = delay_us
        self._ready = False

    @staticmethod
    def _check_byte(value):
        if not isinstance(value, int) or not 0 <= value <= 255:
            raise ValueError("expected an LCD byte from 0 to 255")

    def _check_ready(self):
        if not self._ready:
            raise RuntimeError("call begin() before writing to the LCD")

    def _send(self, rs, value, delay=50):
        try:
            self._write_nibble(rs, value >> 4)
            self._write_nibble(rs, value & 15)
            self._delay(delay)
        except Exception:
            self._ready = False
            raise

    def begin(self):
        self._ready = False
        self._delay(45000)
        for nibble, delay in ((3, 5000), (3, 150), (3, 150), (2, 150)):
            self._write_nibble(0, nibble)
            self._delay(delay)
        for command in (0x28, 8, 1, 6, 12):
            self._send(0, command, 2000 if command == 1 else 50)
        self._entry = 2
        self._display = 4
        self._ready = True

    def command(self, value):
        self._check_ready()
        self._check_byte(value)
        self._send(0, value, 2000 if 1 <= value <= 3 else 50)
        if value == 1:
            self._entry |= 2
        elif 4 <= value <= 7:
            self._entry = value & 3
        elif 8 <= value <= 15:
            self._display = value & 7

    def write(self, text):
        """Write ASCII text, ROM bytes, or one raw LCD character code."""
        self._check_ready()
        if isinstance(text, str):
            if any(ord(character) > 127 for character in text):
                raise ValueError("use ASCII text or explicit LCD character codes")
            text = text.encode()
        elif isinstance(text, int):
            self._check_byte(text)
            text = bytes((text,))
        elif not isinstance(text, (bytes, bytearray)):
            raise TypeError("expected ASCII text, bytes, or one character code")
        for byte in text:
            self._send(1, byte)

    def clear(self):
        self.command(1)

    def home(self):
        self.command(2)

    def set_cursor(self, column, row):
        if not (isinstance(column, int) and isinstance(row, int) and
                0 <= column <= 15 and 0 <= row <= 1):
            raise ValueError("LCD cursor needs column 0..15 and row 0..1")
        self.command(0x80 + row * 0x40 + column)

    def _entry_flag(self, mask, enabled):
        self._check_ready()
        self.command(4 | (self._entry | mask if enabled else self._entry & ~mask))

    def left_to_right(self):
        self._entry_flag(2, True)

    def right_to_left(self):
        self._entry_flag(2, False)

    def autoscroll(self, enabled=True):
        self._entry_flag(1, enabled)

    def _display_flag(self, mask, enabled):
        self._check_ready()
        self.command(8 | (self._display | mask if enabled else self._display & ~mask))

    def display(self, enabled=True):
        self._display_flag(4, enabled)

    def cursor(self, enabled=True):
        self._display_flag(2, enabled)

    def blink(self, enabled=True):
        self._display_flag(1, enabled)

    def scroll_left(self):
        self.command(0x18)

    def scroll_right(self):
        self.command(0x1C)

    def create_char(self, slot, rows):
        if not isinstance(slot, int) or not 0 <= slot <= 7:
            raise ValueError("LCD glyph slots are 0 to 7")
        rows = bytes(rows)
        if len(rows) != 8:
            raise ValueError("an LCD glyph needs eight rows")
        self.command(0x40 + 8 * slot)
        for row in rows:
            self._send(1, row & 31)
