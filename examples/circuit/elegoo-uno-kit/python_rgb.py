# SPDX-License-Identifier: MIT
"""Copy rgb_led.py to a Pico running MicroPython or CircuitPython."""

import time
from rgb_led import RgbLed

COMMON_ANODE = False
off = 65535 if COMMON_ANODE else 0

try:
    from machine import Pin, PWM
except ImportError:
    import board
    import pwmio

    outputs = [pwmio.PWMOut(pin, frequency=500, duty_cycle=off)
               for pin in (board.GP6, board.GP5, board.GP3)]

    def writer(output):
        def set_duty(value):
            output.duty_cycle = value
        return set_duty

    duties = [writer(output) for output in outputs]
else:
    outputs = [PWM(Pin(pin), freq=500, duty_u16=off) for pin in (6, 5, 3)]
    duties = [output.duty_u16 for output in outputs]

led = RgbLed(*duties, common_anode=COMMON_ANODE)
while True:
    led.set_brightness(255)
    led.write(64, 128, 255)
    time.sleep(1)
    led.set_brightness(128)
    time.sleep(1)
    led.clear()
    time.sleep(1)
