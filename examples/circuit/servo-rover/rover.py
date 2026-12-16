# SPDX-License-Identifier: MIT
# MicroPython for Raspberry Pi Pico. On ESP32 use GPIO18 and GPIO21.
from machine import Pin, PWM
from time import sleep_ms

LEFT_PIN = 16
RIGHT_PIN = 17
LEFT_NEUTRAL_US = 1500
RIGHT_NEUTRAL_US = 1500

left = PWM(Pin(LEFT_PIN), freq=50, duty_ns=LEFT_NEUTRAL_US * 1000)
right = None
try:
    right = PWM(Pin(RIGHT_PIN), freq=50, duty_ns=RIGHT_NEUTRAL_US * 1000)

    def drive(left_offset, right_offset, milliseconds):
        left.duty_ns((LEFT_NEUTRAL_US + left_offset) * 1000)
        right.duty_ns((RIGHT_NEUTRAL_US + right_offset) * 1000)
        sleep_ms(milliseconds)

    drive(0, 0, 500)
    for _ in range(4):
        drive(200, -200, 1000)
        drive(0, 0, 200)
        drive(150, 150, 500)
        drive(0, 0, 200)
finally:
    left.duty_ns(LEFT_NEUTRAL_US * 1000)
    if right is not None:
        right.duty_ns(RIGHT_NEUTRAL_US * 1000)
    sleep_ms(500)
    left.deinit()
    if right is not None:
        right.deinit()
