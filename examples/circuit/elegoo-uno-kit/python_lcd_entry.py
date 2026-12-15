# SPDX-License-Identifier: MIT
"""Pico parallel LCD1602 on GP12, GP11, GP5, GP4, GP3, GP2."""

import time
from lcd1602 import LCD1602

try:
    from machine import Pin
except ImportError:
    import board
    import digitalio

    pins = [digitalio.DigitalInOut(pin) for pin in
            (board.GP12, board.GP11, board.GP5, board.GP4, board.GP3, board.GP2)]
    for pin in pins:
        pin.switch_to_output(value=False)

    def write_pin(index, value):
        pins[index].value = bool(value)
else:
    pins = [Pin(pin, Pin.OUT, value=0) for pin in (12, 11, 5, 4, 3, 2)]

    def write_pin(index, value):
        pins[index].value(value)

delay_us = getattr(time, "sleep_us", lambda us: time.sleep(us / 1000000))


def nibble(rs, value):
    write_pin(0, rs)
    for bit in range(4):
        write_pin(2 + bit, (value >> bit) & 1)
    delay_us(1)
    write_pin(1, 1)
    delay_us(1)
    write_pin(1, 0)
    delay_us(1)


lcd = LCD1602(nibble, delay_us)
lcd.begin()
lcd.right_to_left()
lcd.set_cursor(2, 0)
lcd.write("CBA")
time.sleep(1)
lcd.autoscroll()
lcd.set_cursor(3, 1)
lcd.write("!")
time.sleep(1)
lcd.create_char(2, (0, 4, 14, 31, 14, 4, 0, 0))
lcd.clear()
lcd.autoscroll(False)
lcd.left_to_right()
lcd.set_cursor(0, 0)
lcd.write(b"Ready \x02")
